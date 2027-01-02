package control_test

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func fixtureFDCount() int {
	// Development-only fixture metric; no product path uses /proc or /dev/fd.
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		entries, err = os.ReadDir("/dev/fd")
		if err != nil {
			return -1
		}
	}
	return len(entries)
}

// TestCephRepeatedShutdownUnderTrafficIntegration checks responses and close
// outcomes during the configured shutdown cycles under concurrent traffic.
//
//scenario:covers Messenger/CephX
func TestCephRepeatedShutdownUnderTrafficIntegration(t *testing.T) {
	if os.Getenv("CEPH_MSGR_CONTROL_DIR") == "" {
		t.Skip("repeated shutdown requires the disposable fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	baselineWorkers, baselineFDs := cleanuptest.Workers(), fixtureFDCount()
	runtime.GC()
	var initial runtime.MemStats
	runtime.ReadMemStats(&initial)
	for cycle := 0; cycle < 12; cycle++ {
		c, err := control.Dial(ctx, controltest.NativeOptions(t))
		if err != nil {
			t.Fatalf("bootstrap during shutdown cycle %d: %v", cycle+1, err)
		}
		var completed atomic.Int64
		ready := make(chan struct{})
		var readyOnce sync.Once
		const concurrency = 16
		failures := make(chan error, concurrency)
		var workers sync.WaitGroup
		for i := range concurrency {
			workers.Add(1)
			go func(i int) {
				defer workers.Done()
				call, prefix := c.MonCommand, "status"
				if i%2 != 0 {
					call, prefix = c.MgrCommand, "pg stat"
				}
				encoded, _ := json.Marshal(map[string]string{"prefix": prefix, "format": "json"})
				for client.Of(c).Ctx.Err() == nil && ctx.Err() == nil {
					callCtx, stop := context.WithTimeout(ctx, 2*time.Second)
					result, err := call(callCtx, ceph.Command{JSON: encoded})
					stop()
					if err != nil {
						var network *net.OpError
						closing := client.Of(c).Ctx.Err() != nil
						if !errors.Is(err, messenger.ErrClosed) && (!closing || !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, net.ErrClosed) && !errors.As(err, &network)) {
							failures <- err
						}
						return
					}
					if !json.Valid(result.Data) {
						failures <- errors.New("invalid response while closing client")
						return
					}
					if completed.Add(1) >= 32 {
						readyOnce.Do(func() { close(ready) })
					}
				}
			}(i)
		}
		select {
		case <-ready:
		case err := <-failures:
			t.Errorf("shutdown request: %v", err)
		case <-ctx.Done():
			t.Error("traffic did not start", ctx.Err())
		}
		closed := make(chan error, 1)
		go func() {
			err := c.Close()
			workers.Wait()
			closed <- errors.Join(err, c.Close())
		}()
		select {
		case err := <-closed:
			if err != nil {
				t.Fatal("repeated close", err)
			}
		case <-ctx.Done():
			t.Fatal("shutdown blocked under traffic", ctx.Err())
		}
		close(failures)
		for err := range failures {
			t.Errorf("shutdown request: %v", err)
		}
		if t.Failed() {
			return
		}
		if after := fixtureFDCount(); baselineFDs >= 0 && after > baselineFDs+2 {
			t.Fatalf("file descriptors accumulate after cycle %d: before=%d after=%d", cycle+1, baselineFDs, after)
		}
	}
	runtime.GC()
	var final runtime.MemStats
	runtime.ReadMemStats(&final)
	cleanuptest.CheckWorkers(t, baselineWorkers)
	if final.HeapAlloc > initial.HeapAlloc+8<<20 {
		t.Errorf("heap retained across client shutdowns: before=%d after=%d", initial.HeapAlloc, final.HeapAlloc)
	}
	t.Logf("shutdown-cycles=12 baseline-fds=%d final-fds=%d heap-before=%d heap-after=%d", baselineFDs, fixtureFDCount(), initial.HeapAlloc, final.HeapAlloc)
}
