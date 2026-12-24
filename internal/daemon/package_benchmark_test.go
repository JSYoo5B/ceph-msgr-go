package daemon

import (
	"fmt"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/message"
)

func BenchmarkQueueDelivery(b *testing.B) {
	for _, n := range []int{1, 64} {
		b.Run(fmt.Sprintf("messages=%d", n), func(b *testing.B) {
			q := NewCountedQueue[message.Message](1<<20, n)
			ctx := b.Context()
			m := message.Message{Front: make([]byte, 256)}
			b.ReportAllocs()
			for b.Loop() {
				for i := range n {
					m.Transaction = uint64(i + 1)
					if !q.Push(m, Cost(m)) {
						b.Fatal("queue refused message")
					}
				}
				for i := range n {
					got, err := q.Next(ctx, nil, nil)
					if err != nil || got.Transaction != uint64(i+1) {
						b.Fatalf("unexpected transaction %d, error %v", got.Transaction, err)
					}
				}
			}
		})
	}
}
