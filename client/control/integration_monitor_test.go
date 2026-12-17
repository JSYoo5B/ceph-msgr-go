package control_test

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"io"
	"net"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// TestCephRepeatedMonitorRecoveryIntegration checks valid responses across
// repeated monitor disruptions for the bounded recovery cycles.
//
//scenario:covers CLIENT to MON/MGR
//fixture:shareable restarts the current MON 8 times; each restart control waits until the 3-MON quorum is back
func TestCephRepeatedMonitorRecoveryIntegration(t *testing.T) {
	controlDir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if controlDir == "" {
		t.Skip("MON restart requires the disposable fixture")
	}
	baseline := runtime.NumGoroutine()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	c, err := control.Dial(ctx, controltest.NativeOptions(t))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	var calls, unknown atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				callCtx, stop := context.WithTimeout(ctx, 5*time.Second)
				result, err := c.MonCommand(callCtx, ceph.Command{JSON: []byte(`{"prefix":"status","format":"json"}`)})
				stop()
				var uncertain *messenger.OutcomeUnknownError
				if errors.As(err, &uncertain) {
					unknown.Add(1)
				} else if err == nil {
					if !json.Valid(result.Data) {
						t.Error("invalid MON output during recovery")
						cancel()
						return
					}
					calls.Add(1)
				} else if ctx.Err() == nil {
					var connection *net.OpError
					if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, net.ErrClosed) && !errors.As(err, &connection) {
						t.Errorf("unexpected MON recovery error: %v", err)
						cancel()
						return
					}
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(20 * time.Millisecond):
				}
			}
		}()
	}
	for i := 0; i < 8; i++ {
		client.Of(c).Mu.Lock()
		old := client.Of(c).Mon
		if old == nil {
			client.Of(c).Mu.Unlock()
			t.Error("no current MON during recovery")
			break
		}
		endpoint := old.RemoteAddr().String()
		client.Of(c).Mu.Unlock()
		_, role, err := testcluster.SplitPeer(endpoint)
		name := map[string]string{"mon.a": "a", "mon.b": "b", "mon.c": "c"}[role]
		if err != nil || name == "" {
			t.Errorf("unexpected fixture MON endpoint: %s", endpoint)
			break
		}
		if err := testcluster.RestartMonitor(ctx, controlDir, name); err != nil {
			t.Errorf("restart MON %s: %v", name, err)
			break
		}
		select {
		case <-old.Done():
		case <-ctx.Done():
			t.Error("restarted MON did not close its previous session")
		}
		result, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"quorum_status","format":"json"}`)})
		if err != nil || !json.Valid(result.Data) {
			t.Errorf("MON recovery %d failed: %v", i+1, err)
			break
		}
		if _, err := c.MgrCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"pg stat","format":"json"}`)}); err != nil {
			t.Errorf("MGR after MON recovery %d: %v", i+1, err)
			break
		}
		t.Logf("MON restart=%d name=%s completed-calls=%d unknown=%d", i+1, name, calls.Load(), unknown.Load())
	}
	cancel()
	wg.Wait()
	_ = c.Close()
	if calls.Load() == 0 {
		t.Error("no concurrent MON requests completed")
	}
	if after := runtime.NumGoroutine(); after > baseline+4 {
		t.Errorf("workers remain after repeated MON recovery: before=%d after=%d", baseline, after)
	}
}
