package control

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestBootstrapRejectsCompleteMalformedPayloadWithoutRetry(t *testing.T) {
	for _, test := range []struct {
		name   string
		tag    transport.Tag
		monMap bool
	}{
		{name: "HELLO", tag: transport.Hello},
		{name: "SERVER_IDENT", tag: transport.ServerIdent},
		{name: "MonMap", monMap: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			options := mockOptions(t, 20, [16]byte{1})
			var attempts atomic.Int32
			options.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
				client, peer := net.Pipe()
				cfg := clienttest.Peer{FSID: [16]byte{1}, Release: 20, Role: 1}
				if attempts.Add(1) == 1 {
					if test.monMap {
						cfg.MonMap = []byte{0} // Complete message; missing the blob length.
					} else {
						cfg.Payload = func(tag transport.Tag, payload []byte) []byte {
							if tag == test.tag {
								return payload[:len(payload)-1]
							}
							return payload
						}
					}
				}
				go clienttest.DaemonUntilDisconnect(peer, cfg)
				return client, ctx.Err()
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			c, err := Dial(ctx, options)
			if c != nil {
				_ = c.Close()
			}
			if !errors.Is(err, message.ErrFrame) || !errors.Is(err, io.ErrUnexpectedEOF) || attempts.Load() != 1 {
				t.Fatal("malformed complete payload was retried as transport loss", attempts.Load(), err)
			}
		})
	}
}

func TestBootstrapRejectsMalformedHandshakeDespiteCleanupDeadline(t *testing.T) {
	options := mockOptions(t, 20, [16]byte{1})
	// Leave ample time to reach the failure gate even on a slow CI runner.
	// This single regression exercises a real per-endpoint setup deadline.
	options.ConnectTimeout = 5 * time.Second
	validDial := options.DialContext
	var attempts atomic.Int32
	type setup struct {
		ctx  context.Context
		conn *clienttest.DetachedCleanupConn
	}
	started := make(chan setup, 1)
	release := make(chan struct{})
	var once sync.Once
	finish := func() { once.Do(func() { close(release) }) }
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		if attempts.Add(1) > 1 {
			return validDial(ctx, network, endpoint)
		}
		client, peer := net.Pipe()
		held := &clienttest.DetachedCleanupConn{Conn: client, Closing: make(chan struct{}), Cleaned: make(chan struct{}), Release: release}
		started <- setup{ctx: ctx, conn: held}
		go clienttest.DaemonUntilDisconnect(peer, clienttest.Peer{FSID: [16]byte{1}, Release: 20, Role: 1, Payload: func(tag transport.Tag, payload []byte) []byte {
			if tag == transport.Hello {
				return payload[:len(payload)-1]
			}
			return payload
		}})
		return held, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	type outcome struct {
		client *Client
		err    error
	}
	finished := make(chan outcome, 1)
	done := make(chan struct{})
	var first setup
	t.Cleanup(func() {
		// Release the Close owner before canceling or closing any connection.
		// Join Dial even when a Fatal path never consumes its buffered result.
		finish()
		cancel()
		<-done
		select {
		case result := <-finished:
			if result.client != nil {
				_ = result.client.Close()
			}
		default:
		}
		if first.conn == nil {
			select {
			case first = <-started:
			default:
			}
		}
		if first.conn != nil {
			_ = first.conn.Close()
		}
	})
	go func() {
		client, err := Dial(ctx, options)
		finished <- outcome{client: client, err: err}
		close(done)
	}()
	select {
	case first = <-started:
	case <-ctx.Done():
		t.Fatal("bootstrap did not begin its first setup", ctx.Err())
	}
	select {
	case <-first.conn.Closing:
	case <-ctx.Done():
		t.Fatal("malformed HELLO did not reach failure cleanup", ctx.Err())
	}
	if first.ctx.Err() != nil {
		t.Fatal("setup deadline preceded the malformed payload refusal", first.ctx.Err())
	}
	// The complete malformed frame has already caused Close. Let only this
	// endpoint's deadline expire while Close remains at the cleanup barrier.
	select {
	case <-first.ctx.Done():
	case <-ctx.Done():
		t.Fatal("endpoint deadline did not expire independently", ctx.Err())
	}
	finish()
	select {
	case result := <-finished:
		if result.client != nil {
			_ = result.client.Close()
		}
		if result.client != nil || !errors.Is(result.err, message.ErrFrame) || !errors.Is(result.err, io.ErrUnexpectedEOF) || attempts.Load() != 1 {
			t.Fatal("malformed complete HELLO became a retryable timeout", attempts.Load(), result.err)
		}
		select {
		case <-first.conn.Cleaned:
		default:
			t.Fatal("bootstrap returned before connection cleanup")
		}
	case <-ctx.Done():
		t.Fatal("bootstrap did not finish its failure cleanup", ctx.Err())
	}
}

func TestCompleteMalformedMapsRetainProtocolAndDecodeCauses(t *testing.T) {
	for _, typ := range []uint16{ceph.MonMapMessage, ceph.MgrMapMessage} {
		c := &Client{core: &client.Core{Changed: make(chan struct{}), Mon: new(messenger.Session)}}
		_, err := c.core.HandleMap(c.core.Mon, message.Message{Type: typ, Front: []byte{0}})
		if !errors.Is(err, message.ErrFrame) || !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Errorf("map %d decoder truncation was classified as transport loss: %v", typ, err)
		}
	}
}

func TestUnsupportedMonitorReleaseRemainsPolicyFailure(t *testing.T) {
	c := &Client{core: &client.Core{Changed: make(chan struct{}), Mon: new(messenger.Session)}}
	_, err := c.core.HandleMap(c.core.Mon, message.Message{Type: ceph.MonMapMessage, Front: clienttest.MonMap(19, [16]byte{1})})
	if !errors.Is(err, maps.ErrRelease) || errors.Is(err, message.ErrFrame) || messenger.RetryableSetupError(err) {
		t.Fatal("valid older-release map was relabeled as corruption or transient loss", err)
	}
}

func TestBootstrapRetriesPartiallyTransmittedHandshakeFrame(t *testing.T) {
	options := mockOptions(t, 20, [16]byte{1})
	validDial := options.DialContext
	var attempts atomic.Int32
	peerDone := make(chan error, 1)
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		if attempts.Add(1) > 1 {
			return validDial(ctx, network, endpoint)
		}
		client, peer := net.Pipe()
		go func() {
			defer cleanuptest.Close(peer)
			_ = peer.SetDeadline(time.Now().Add(2 * time.Second))
			banner := transport.Banner{Supported: 3, Required: 1}
			if _, err := transport.ReadBanner(peer, banner); err != nil {
				peerDone <- err
				return
			}
			if err := transport.WriteFull(peer, banner.Encode()); err != nil {
				peerDone <- err
				return
			}
			if _, err := transport.NewReader(peer, 0).Read(); err != nil {
				peerDone <- err
				return
			}
			hello := wire.Encoder{}
			hello.U8(1)
			codec.EncodeAddress(&hello, ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.2:0")})
			var frame bytes.Buffer
			if err := transport.NewWriter(&frame, 0).Write(transport.Frame{Tag: transport.Hello, Segments: [][]byte{hello.Data}}); err != nil {
				peerDone <- err
				return
			}
			// Preserve the valid declared length; close before the last byte of
			// the frame arrives. This is a real network read truncation.
			peerDone <- transport.WriteFull(peer, frame.Bytes()[:frame.Len()-1])
		}()
		return client, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, err := Dial(ctx, options)
	if err != nil {
		t.Fatal("partial network frame was not retried", err)
	}
	defer cleanuptest.Close(c)
	if err := <-peerDone; err != nil || attempts.Load() != 2 {
		t.Fatal("partial network loss did not lead to exactly one retry", attempts.Load(), err)
	}
	if _, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status"}`)}); err != nil {
		t.Fatal("recovered bootstrap session unusable", err)
	}
}
