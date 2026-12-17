package control

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestBootstrapLimitRefusalStopsBeforeAuthentication(t *testing.T) {
	for _, limit := range []uint32{64 << 10, 2 << 20} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			options := mockOptions(t, 20, [16]byte{1})
			options.Monitors = []string{"127.0.0.1:3300"}
			options.MaxFrameSize = limit
			options.ConnectTimeout = 2 * time.Second
			client, peer := net.Pipe()
			defer cleanuptest.Close(client)
			defer cleanuptest.Close(peer)
			var dials atomic.Uint32
			options.DialContext = func(context.Context, string, string) (net.Conn, error) {
				dials.Add(1)
				return client, nil
			}
			type observation struct {
				authSent bool
				err      error
			}
			done := make(chan observation, 1)
			go func() {
				var observed observation
				defer func() { _ = peer.Close(); done <- observed }()
				if observed.err = peer.SetDeadline(time.Now().Add(4 * time.Second)); observed.err != nil {
					return
				}
				banner := transport.Banner{Supported: transport.Revision1 | transport.Compression, Required: transport.Revision1}
				if _, observed.err = transport.ReadBanner(peer, banner); observed.err != nil {
					return
				}
				if observed.err = transport.WriteFull(peer, banner.Encode()); observed.err != nil {
					return
				}
				r := transport.NewReader(peer, 2<<20)
				frame, err := r.Read()
				if err != nil || frame.Tag != transport.Hello {
					observed.err = fmt.Errorf("expected client HELLO, got tag %d: %v", frame.Tag, err)
					return
				}
				hello := wire.Encoder{}
				hello.U8(1)
				codec.EncodeAddress(&hello, ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.2:0")})
				// Valid HELLO fields with an extended address envelope. This
				// exceeds the fixed transcript bound but fits the larger frame
				// bound, so both public error paths have distinct causes.
				extra := bytes.Repeat([]byte{0x47}, 1<<20)
				size := binary.LittleEndian.Uint32(hello.Data[4:8])
				binary.LittleEndian.PutUint32(hello.Data[4:8], size+uint32(len(extra)))
				hello.Raw(extra)
				// Rejection closes the peer while it writes the remaining body.
				_ = transport.NewWriter(peer, 2<<20).Write(transport.Frame{Tag: transport.Hello, Segments: [][]byte{hello.Data}})
				frame, err = r.Read()
				observed.authSent = err == nil && frame.Tag == transport.AuthRequest
			}()
			c, err := Dial(ctx, options)
			if c != nil {
				_ = c.Close()
				t.Fatal("limit refusal returned a client")
			}
			var unknown *messenger.OutcomeUnknownError
			if !errors.Is(err, messenger.ErrLimitExceeded) || errors.Is(err, message.ErrFrame) || errors.As(err, &unknown) || !strings.Contains(err.Error(), "hello") {
				t.Fatal("bootstrap limit lost its known pre-authentication classification", err)
			}
			select {
			case observed := <-done:
				if observed.err != nil || observed.authSent || dials.Load() != 1 {
					t.Fatal("limit refusal retried or sent authentication", observed.err, observed.authSent, dials.Load())
				}
			case <-ctx.Done():
				t.Fatal("rejected handshake did not release its peer", ctx.Err())
			}
		})
	}
}
