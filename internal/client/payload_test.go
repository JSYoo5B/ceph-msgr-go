package client_test

import (
	"bytes"
	"context"
	"errors"
	"math"
	"runtime"
	"sync/atomic"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestPayloadBudget(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c := &client.Core{Ctx: ctx, Config: client.Config{MaxInFlightBytes: math.MaxUint64 - 1}}
	if _, err := c.Reserve(ctx, nil, math.MaxUint64); !errors.Is(err, messenger.ErrLimitExceeded) {
		t.Fatal(err)
	}
	large, err := c.Reserve(ctx, nil, math.MaxUint64-3)
	if err != nil {
		t.Fatal(err)
	}
	small, err := c.Reserve(ctx, nil, 2)
	if err != nil {
		t.Fatal(err)
	}
	writer := large.Hold()
	large.Release()
	for _, end := range []string{"cancel", "owner", "capacity", "close"} {
		op, stop := context.WithCancel(t.Context())
		wait := &targetWaitContext{Context: op, waiting: make(chan struct{})}
		owner := make(chan struct{})
		done := make(chan error, 1)
		go func() {
			l, err := c.Reserve(wait, owner, 3)
			l.Release()
			done <- err
		}()
		select {
		case <-wait.waiting:
		case err := <-done:
			t.Fatal("admitted over budget", err)
		}
		var want error
		switch end {
		case "cancel":
			stop()
			want = context.Canceled
		case "owner":
			close(owner)
			want = messenger.ErrClosed
		case "capacity":
			writer.Release()
		case "close":
			cancel()
			want = messenger.ErrClosed
		}
		err := <-done
		stop()
		if !errors.Is(err, want) {
			t.Fatal(end, err)
		}
		if end == "capacity" {
			writer, err = c.Reserve(ctx, nil, math.MaxUint64-3)
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	writer.Release()
	small.Release()

}

// BenchmarkPayloadBudget models parallel one MiB owned inputs without
// framing. Peak counts live logical copies, independent of GC timing.
func BenchmarkPayloadBudget(b *testing.B) {
	const size = 1 << 20
	input := make([]byte, size)
	for name, limit := range map[string]uint64{"off": 0, "one": size, "two": 2 * size} {
		b.Run(name, func(b *testing.B) {
			c := &client.Core{Ctx: b.Context(), Config: client.Config{MaxInFlightBytes: limit}}
			var live, peak atomic.Int64
			b.SetBytes(size)
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					l, err := c.Reserve(b.Context(), nil, size)
					if err != nil {
						b.Error(err)
						return
					}
					data := bytes.Clone(input)
					n := live.Add(size)
					for old := peak.Load(); n > old && !peak.CompareAndSwap(old, n); old = peak.Load() {
					}
					runtime.Gosched()
					runtime.KeepAlive(data)
					live.Add(-size)
					l.Release()
				}
			})
			if limit != 0 && uint64(peak.Load()) > limit {
				b.Fatal("over budget")
			}
			b.ReportMetric(float64(peak.Load()), "peak-B")
		})
	}
}
