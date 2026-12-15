package messenger

import (
	"bytes"
	"context"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/messengertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"io"
	"net"
	"net/netip"
	"testing"
	"time"
)

// When a CRC-mode peer selects an offered codec in COMPRESSION_DONE, the
// handshake publishes it and both directions use it: the client's large frame
// goes onwire flagged compressed, and the client decodes the peer's compressed
// frame and a small uncompressed frame that follows on the same connection.
// This is the negotiation path against a test peer; live daemons decline
// compression toward clients (internal/transport/compression.go).
func TestCRCHandshakePublishesAndUsesTheSelectedCompression(t *testing.T) {
	large := transport.Frame{Tag: transport.Message, Segments: [][]byte{bytes.Repeat([]byte("compressible "), 200)}}
	small := transport.Frame{Tag: transport.Message, Segments: [][]byte{[]byte("small")}}
	for _, method := range transport.SupportedCompressionMethods {
		t.Run(map[transport.CompressionAlgorithm]string{transport.CompAlgZstd: "zstd", transport.CompAlgSnappy: "snappy"}[method], func(t *testing.T) {
			client, peer := net.Pipe()
			fixture := fixtureAuthData()
			fixture.Secret = nil
			peerDone := make(chan error, 1)
			go func() {
				peerDone <- handshakePeer(peer, fixture, messengertest.PeerConfig{
					Mode: 1, OfferedMode: uint32(CRCMode), ServerFlags: 1, AcceptedCompression: method,
					AfterIdent: func(conn net.Conn, _ *transport.Reader, w *transport.Writer) error {
						preamble := make([]byte, 32)
						if _, err := io.ReadFull(conn, preamble); err != nil {
							return err
						}
						if preamble[26]&transport.FrameEarlyDataCompressed == 0 {
							return errors.New("client sent a large frame uncompressed")
						}
						r := transport.NewReader(io.MultiReader(bytes.NewReader(preamble), conn), 0)
						if err := r.EnableCompression(method); err != nil {
							return err
						}
						f, err := r.Read()
						if err != nil || !bytes.Equal(f.Segments[0], large.Segments[0]) {
							return errors.New("client frame did not decompress to its payload")
						}
						if err := w.Write(large); err != nil {
							return err
						}
						return w.Write(small)
					},
				})
			}()
			tr, err := testHandshake(context.Background(), client, ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.1:3300")}, 1, 0, fixture, CRCMode, 1<<20, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			defer cleanuptest.Close(tr.Conn)
			if tr.Compression != Compression(method) {
				t.Fatalf("published compression %d, want %d", tr.Compression, method)
			}
			if err := tr.writer.Write(large); err != nil {
				t.Fatal(err)
			}
			for _, want := range []transport.Frame{large, small} {
				f, err := tr.reader.Read()
				if err != nil || !bytes.Equal(f.Segments[0], want.Segments[0]) {
					t.Fatalf("peer frame of %d bytes: %v", len(want.Segments[0]), err)
				}
			}
			if err := <-peerDone; err != nil {
				t.Fatal(err)
			}
		})
	}
}

// A peer banner without the COMPRESSION feature means no compression frames
// follow AUTH_SIGNATURE: the client goes straight to CLIENT_IDENT in either
// mode, and publishes no codec.
func TestHandshakeSkipsCompressionWhenPeerBannerLacksIt(t *testing.T) {
	for _, mode := range []ConnectionMode{SecureMode, CRCMode} {
		client, peer := net.Pipe()
		fixture := fixtureAuthData()
		if mode == CRCMode {
			fixture.Secret = nil
		}
		peerDone := make(chan error, 1)
		go func() {
			peerDone <- handshakePeer(peer, fixture, messengertest.PeerConfig{
				Mode: uint32(mode), OfferedMode: uint32(mode), ServerFlags: 1, BannerSupported: uint64(transport.Revision1),
			})
		}()
		tr, err := testHandshake(context.Background(), client, ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.1:3300")}, 1, 0, fixture, mode, 4096, time.Second)
		if err != nil {
			t.Fatalf("mode %d: %v", mode, err)
		}
		if tr.Compression != CompressionNone {
			t.Fatalf("mode %d published compression %d", mode, tr.Compression)
		}
		_ = tr.Conn.Close()
		if err := <-peerDone; err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("mode %d peer: %v", mode, err)
		}
	}
}
