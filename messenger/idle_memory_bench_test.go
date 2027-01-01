package messenger

import (
	"context"
	"io"
	"net"
	"net/netip"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/messengertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

// BenchmarkIdleSessionMemory reports the live heap one idle session keeps,
// before and after every session sent a burst of 32 concurrent small messages.
// Goroutine stacks are left out. The peers only discard bytes and add the same
// small share to both figures. ns/op has no meaning here.
func BenchmarkIdleSessionMemory(b *testing.B) {
	const count = 64
	// The second collection also empties the victims of storage pools.
	live := func() float64 {
		runtime.GC()
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return float64(m.HeapAlloc)
	}
	for b.Loop() {
		before := live()
		sessions := make([]*Session, count)

		var discards, burst sync.WaitGroup
		for i := range sessions {
			client, peer := messengertest.TCPPair(b)

			discards.Go(func() {
				err := handshakePeer(peer, fixtureAuthData(), messengertest.PeerConfig{Mode: 2, ServerFlags: sessionFlagLossy, AfterIdent: func(conn net.Conn, _ *transport.Reader, _ *transport.Writer) error {
					if err := conn.SetDeadline(time.Time{}); err != nil {
						return err
					}
					_, err := io.CopyBuffer(struct{ io.Writer }{io.Discard}, struct{ io.Reader }{conn}, make([]byte, 512))
					return err
				}})
				if err != nil {
					b.Error(err)
				}
			})
			tr, err := testHandshake(b.Context(), client, ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.1:3300")}, uint8(ceph.EntityTypeMon), 0, fixtureAuthData(), SecureMode, 4096, 5*time.Second)
			if err != nil {
				b.Fatal(err)
			}
			sessions[i] = New(tr, Config{})
			sessions[i].Start()
		}
		idle := live()
		for _, s := range sessions {
			for range 32 {
				burst.Go(func() {
					if err := s.Deliver(context.Background(), message.Message{Type: ceph.TellCommandReplyMessage, Front: make([]byte, 200)}); err != nil {
						b.Error(err)
					}
				})
			}
		}
		burst.Wait()
		after := live()
		b.ReportMetric((idle-before)/count, "idle-B/session")
		b.ReportMetric((after-before)/count, "after-burst-B/session")
		for _, s := range sessions {
			s.Fail(ErrClosed)
			s.Wait()

		}
		discards.Wait()
	}
}

func BenchmarkSessionRoundTrip(b *testing.B) {
	for _, tc := range []struct {
		name string
		size int
	}{{"small", 117}, {"256KiB", 256 << 10}} {
		b.Run(tc.name, func(b *testing.B) {
			client, peer := messengertest.TCPPair(b)
			s := New(&Transport{Conn: client, reader: transport.NewReader(client, 0), writer: transport.NewWriter(client, 0)}, Config{Replies: testReplies})
			s.Start()
			defer func() { s.Fail(ErrClosed); s.Wait(); _ = peer.Close() }()
			r, w := transport.NewReader(peer, 0), transport.NewWriter(peer, 0)
			done := make(chan error, 1)
			go func() {
				for {
					f, err := r.Read()
					if err != nil {
						done <- err
						return
					}
					if f.Tag == transport.Ack {
						continue
					}
					m, err := transport.DecodeMessage(f)
					if err != nil {
						done <- err
						return
					}
					m.Type = ceph.MonCommandReplyMessage
					m.AckSequence = m.Sequence
					if err = w.Write(transport.MessageFrame(m)); err != nil {
						done <- err
						return
					}
				}
			}()
			m := message.Message{Type: ceph.MonCommandMessage, Data: make([]byte, tc.size)}
			b.ReportAllocs()
			b.SetBytes(int64(tc.size))
			for b.Loop() {
				ctx, cancel := context.WithTimeout(b.Context(), 5*time.Second)
				reply, err := s.Call(ctx, m)
				cancel()
				if err != nil || len(reply.Data) != tc.size {
					b.Fatal("round trip", err)
				}
			}
			s.Fail(ErrClosed)
			if err := <-done; err != io.EOF {
				b.Fatal(err)
			}
		})
	}
}
