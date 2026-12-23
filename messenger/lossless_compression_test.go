package messenger

import (
	"bytes"
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/messengertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

type countedConn struct {
	net.Conn
	in, out *atomic.Int64
}

func (c countedConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.in.Add(int64(n))
	return n, err
}

func (c countedConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	c.out.Add(int64(n))
	return n, err
}

// The dialing side's order decides among the methods both sides list, and
// either side's empty list leaves the session uncompressed. A resumption
// negotiates again.
func TestLosslessCompressionFollowsBothConfigurations(t *testing.T) {
	const size = 256 << 10
	zstd, snappy := CompressionZstd, CompressionSnappy
	for name, c := range map[string]struct {
		offers, accepts []Compression
		want            Compression
	}{
		"off by default":          {nil, nil, CompressionNone},
		"nothing accepted":        {[]Compression{zstd, snappy}, nil, CompressionNone},
		"nothing offered":         {nil, []Compression{snappy}, CompressionNone},
		"no common method":        {[]Compression{zstd}, []Compression{snappy}, CompressionNone},
		"the one common method":   {[]Compression{zstd, snappy}, []Compression{snappy}, snappy},
		"the dialer's preference": {[]Compression{zstd, snappy}, []Compression{snappy, zstd}, zstd},
	} {
		t.Run(name, func(t *testing.T) {
			key := messengertest.Key(t, cephx.AES256K, 0x41)
			var in, out atomic.Int64
			server := newMonEndpoint(t, 1, key, nil)
			server.mu.Lock()
			server.accepts = c.accepts
			server.mu.Unlock()
			client := newMonEndpoint(t, 2, key, func(config *LosslessConfig) {
				config.Compression = c.offers
				dial := config.Dial
				config.Dial = func(ctx context.Context, a ceph.Address) (net.Conn, error) {
					conn, err := dial(ctx, a)
					if err != nil {
						return nil, err
					}
					return countedConn{conn, &in, &out}, nil
				}
			})
			a := client.dial(t, server)
			b := server.published(t)
			exchange := func(want Compression) {
				t.Helper()
				in.Store(0)
				out.Store(0)
				m := message.Message{Type: ceph.PingMessage, Version: 1, CompatVersion: 1, Data: make([]byte, size)}
				for _, pair := range [][2]*Link{{a, b}, {b, a}} {
					sendAcked(t, pair[0], m)
					if got := next(t, pair[1]); !bytes.Equal(got.Message.Data, m.Data) {
						t.Fatal("payload changed")
					}
				}
				if got := [2]Compression{a.State().Compression, b.State().Compression}; got != [2]Compression{want, want} {
					t.Fatalf("selected %v, want %v", got, want)
				}
				if compressed := want != CompressionNone; in.Load() < size/2 != compressed || out.Load() < size/2 != compressed {
					t.Fatalf("onwire bytes in %d out %d with method %v", in.Load(), out.Load(), want)
				}
			}
			exchange(c.want)
			resumed := c.want
			if c.want == zstd {
				server.mu.Lock()
				server.accepts = []Compression{snappy}
				server.mu.Unlock()
				resumed = snappy
			}
			a.Break()
			exchange(resumed)
			if a.State().Resumes != 1 || a.Identity().Generation != 1 {
				t.Fatalf("not resumed: %+v", a.State())
			}
		})
	}
}

// An acceptor selects only a method it lists, never another one of the
// offer, and reads the peer's compressed frames within its own limit.
func TestAcceptSelectsAConfiguredCompressionMethod(t *testing.T) {
	for name, c := range map[string]struct {
		offers []Compression
		want   Compression
	}{
		"methods without a codec here": {[]Compression{CompressionZlib, CompressionLZ4, CompressionBrotli}, CompressionNone},
		"a listed method after others": {[]Compression{CompressionZlib, CompressionZstd, CompressionSnappy}, CompressionSnappy},
	} {
		t.Run(name, func(t *testing.T) {
			f := newAcceptFixture(t, cephx.AES256K, CRCMode)
			f.offers, f.policy.Compression = c.offers, map[uint8][]Compression{4: {CompressionSnappy}}
			client, server := messengertest.TCPPair(t)
			defer func() { _ = client.Close() }()
			done := f.accept(server)
			channel, reply, err := f.osdPeer(client, CRCMode, osdIdent{id: 3})
			r := <-done
			if err != nil || r.err != nil || reply.Tag != transport.ServerIdent {
				t.Fatal(reply.Tag, err, r.err)
			}
			if got := [3]Compression{Compression(channel.compression), r.transport.Compression, r.peer.Compression}; got != [3]Compression{c.want, c.want, c.want} {
				t.Fatalf("selected %v, want %v", got, c.want)
			}
			if c.want == CompressionNone {
				return
			}
			channel.w.SetLimit(8 << 20)
			go func() {
				_ = channel.w.Write(transport.Frame{Tag: transport.Message, Segments: [][]byte{make([]byte, 4<<20)}})
			}()
			if _, err := r.transport.reader.Read(); !errors.Is(err, wire.ErrLimit) {
				t.Fatalf("a 4 MiB frame under a 1 MiB limit: %v", err)
			}
		})
	}
	f := newAcceptFixture(t, cephx.AES256K, CRCMode)
	f.policy.Compression = map[uint8][]Compression{4: {CompressionZlib}}
	client, server := messengertest.TCPPair(t)
	defer func() { _ = client.Close() }()
	if _, _, err := Accept(context.Background(), server, f.policy); err == nil {
		t.Fatal("accepted a policy listing a method without a codec")
	}
}

func TestAcceptDeclinesSecureCompressionOffer(t *testing.T) {
	var in, out bytes.Buffer
	// The peer explicitly enables snappy even though the policy is secure.
	if err := transport.NewWriter(&in, 1024).Write(transport.Frame{Tag: transport.CompressionRequest, Segments: [][]byte{{1, 1, 0, 0, 0, 1, 0, 0, 0}}}); err != nil {
		t.Fatal(err)
	}
	a := acceptor{r: transport.NewReader(&in, 1024), w: transport.NewWriter(&out, 1024), peer: AcceptedPeer{PeerType: 4}, policy: AcceptPolicy{Mode: SecureMode, Compression: map[uint8][]Compression{4: {CompressionSnappy}}}}
	if err := a.negotiateCompression(); err != nil {
		t.Fatal(err)
	}
	f, err := transport.NewReader(&out, 1024).Read()
	if err != nil || f.Tag != transport.CompressionDone || !bytes.Equal(f.Segments[0], make([]byte, 5)) {
		t.Fatal(f, err)
	}
}

func TestDialRejectsUnofferedCompression(t *testing.T) {
	var in, out bytes.Buffer
	if err := transport.NewWriter(&in, 1024).Write(transport.Frame{Tag: transport.CompressionDone, Segments: [][]byte{compressionDonePayload(CompressionSnappy)}}); err != nil {
		t.Fatal(err)
	}
	c := authenticatedChannel{r: transport.NewReader(&in, 1024), w: transport.NewWriter(&out, 1024)}
	if _, err := c.negotiateCompression(CRCMode, []Compression{CompressionZstd}); err == nil {
		t.Fatal("accepted unoffered snappy")
	}
}
