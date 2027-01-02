package mds

import (
	"context"
	"fmt"
	"sync"
	"testing"

	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func BenchmarkDecodeXattrs(b *testing.B) {
	for _, count := range []int{1, 128} {
		b.Run(fmt.Sprintf("attrs=%dx256B", count), func(b *testing.B) {
			var e wire.Encoder
			e.U32(uint32(count))
			for i := range count {
				e.String(fmt.Sprintf("user.key%d", i))
				e.Bytes(make([]byte, 256))
			}
			b.ReportAllocs()
			b.SetBytes(int64(len(e.Data)))
			for b.Loop() {
				got, err := DecodeXattrs(e.Data)
				if err != nil || len(got) != count || len(got["user.key0"]) != 256 {
					b.Fatalf("decode attributes: %v", err)
				}
			}
		})
	}
}

func BenchmarkReplyDispatch(b *testing.B) {
	for _, n := range []int{0, 63} {
		b.Run(fmt.Sprintf("other-waiters=%d", n), func(b *testing.B) {
			s, stop := payloadSession(wire.DefaultLimit)
			defer stop()
			s.conn.cephfs = s
			s.changed = make(chan struct{})
			s.requests = make(map[uint64]*RequestCall)
			ctx, cancel := context.WithCancel(b.Context())
			var workers sync.WaitGroup
			defer workers.Wait()
			defer cancel()
			for i := range n {
				ready := make(chan struct{}, 1)
				wait := clienttest.ObserveWait(ctx, ready)
				call := &RequestCall{session: s, transaction: uint64(i + 2)}
				s.requests[call.transaction] = call
				workers.Go(func() { _, _ = call.WaitSafe(wait) })
				<-ready
			}
			msg := cephfsReply(cephmds.OpGetattr, 1, 0, true, nil)
			b.ReportAllocs()
			for b.Loop() {
				call := &RequestCall{session: s, transaction: 1, op: cephmds.OpGetattr}
				s.requests[1] = call
				s.conn.client.core.Calls <- struct{}{}
				if err := s.conn.dispatchCephFS(msg); err != nil {
					b.Fatal(err)
				}
				if got, err := call.WaitSafe(ctx); err != nil || got.Transaction != 1 {
					b.Fatal("wait", err)
				}
			}
		})
	}
}

func BenchmarkOldestRequest(b *testing.B) {
	for _, n := range []int{1, 64, 1024} {
		b.Run(fmt.Sprintf("pending=%d", n), func(b *testing.B) {
			s := Session{requests: make(map[uint64]*RequestCall, n)}
			for i := range n {
				s.requests[uint64(i+1)] = &RequestCall{op: cephmds.OpGetattr}
			}
			for b.Loop() {
				if got := s.oldestPendingLocked(); got != 1 {
					b.Fatal(got)
				}
			}
		})
	}
}
