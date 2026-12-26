package messenger

import (
	"context"
	"io"
	"net"
	"runtime"
	"sync"
	"testing"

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
		peers := make([]net.Conn, count)
		var discards, burst sync.WaitGroup
		for i := range sessions {
			client, peer := messengertest.TCPPair(b)
			peers[i] = peer
			discards.Go(func() {
				_, _ = io.CopyBuffer(struct{ io.Writer }{io.Discard}, struct{ io.Reader }{peer}, make([]byte, 512))
			})
			sessions[i] = New(&Transport{Conn: client, reader: transport.NewReader(client, 0), writer: transport.NewWriter(client, 0)}, Config{})
			sessions[i].Start()
		}
		idle := live()
		for _, s := range sessions {
			for range 32 {
				burst.Go(func() {
					if err := s.Deliver(context.Background(), message.Message{Type: 98, Front: make([]byte, 200)}); err != nil {
						b.Error(err)
					}
				})
			}
		}
		burst.Wait()
		after := live()
		b.ReportMetric((idle-before)/count, "idle-B/session")
		b.ReportMetric((after-before)/count, "after-burst-B/session")
		for i, s := range sessions {
			s.Fail(ErrClosed)
			s.Wait()
			_ = peers[i].Close()
		}
		discards.Wait()
	}
}
