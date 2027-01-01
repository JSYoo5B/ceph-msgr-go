package control

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
)

type snapshotAuthenticationError struct {
	onAs func()
	err  *ceph.AuthenticationError
}

func (e snapshotAuthenticationError) Error() string { return e.err.Error() }
func (e snapshotAuthenticationError) As(target any) bool {
	e.onAs()
	if pointer, ok := target.(**ceph.AuthenticationError); ok {
		*pointer = e.err
		return true
	}
	return false
}

func TestSnapshotReadinessAndIsolation(t *testing.T) {
	options := mockOptions(t, 20, [16]byte{1, 2, 3})
	dial := options.DialContext
	var attempts atomic.Int32
	var blocked atomic.Bool
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		attempts.Add(1)
		if blocked.Load() {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return dial(ctx, network, endpoint)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, err := Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	state := clienttest.AwaitState(t, ctx, c.Snapshot, func(s State) bool { return s.Manager.Available })
	if state.Closed || state.FSID.String() != "01020300-0000-0000-0000-000000000000" || state.GlobalID != 42 || !state.Monitor.Ready || state.Manager.Ready || state.Manager.PeerSupported != 0 || state.AuthRejection != nil {
		t.Fatal("unexpected bootstrap state", state)
	}
	if state.Monitor.MapEpoch != 1 || state.Monitor.MinimumRelease != 20 || state.Monitor.Endpoints[0] != "192.0.2.1:3300" || state.Manager.GlobalID != 99 || state.Manager.Name != "a" {
		t.Fatal("authenticated maps were not exposed", state)
	}
	if !state.AuthTicket.Expires.After(state.AuthTicket.RenewAfter) || !state.MgrTicket.Expires.After(state.MgrTicket.RenewAfter) {
		t.Fatal("ticket scheduling was lost", state)
	}
	before := attempts.Load()
	state.Monitor.Endpoints[0], state.Manager.Endpoints[0] = "changed", "changed"
	for i := 0; i < 10; i++ {
		if c.Snapshot().Manager.Ready || attempts.Load() != before {
			t.Fatal("local snapshot opened a MGR connection")
		}
	}
	if _, err := c.MgrCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status"}`)}); err != nil {
		t.Fatal(err)
	}
	state = c.Snapshot()
	if !state.Manager.Ready || state.Manager.PeerSupported != clienttest.Profile(20).Supported || state.Manager.Endpoint == "" || state.Monitor.Endpoints[0] != "192.0.2.1:3300" || state.Manager.Endpoints[0] != "192.0.2.1:6800" {
		t.Fatal("snapshot mutation affected the client or MGR readiness", state)
	}
	blocked.Store(true)
	c.core.RejectAuthentication(errors.Join(errors.New("renewal"), &ceph.AuthenticationError{Method: 2, Code: -cephEACCES, AllowedMethods: []uint32{2}, AllowedModes: []uint32{1}}))
	state = c.Snapshot()
	if state.AuthRejection == nil || state.AuthRejection.Code != -cephEACCES || state.Monitor.Ready || state.Manager.Ready || state.Closed {
		t.Fatal("rejected authentication was reported as ready", state)
	}
	state.AuthRejection.Code = 0
	state.AuthRejection.AllowedMethods[0], state.AuthRejection.AllowedModes[0] = 0, 0
	if got := c.Snapshot().AuthRejection; got.Code != -cephEACCES || got.AllowedMethods[0] != 2 || got.AllowedModes[0] != 1 {
		t.Fatal("snapshot altered the published authentication rejection")
	}
	_ = c.Close()
	state = c.Snapshot()
	if !state.Closed || state.Monitor.Ready || state.Manager.Ready || state.GlobalID != 42 || state.FSID == (ceph.FSID{}) || !state.Manager.Available {
		t.Fatal("Close lost known state or retained readiness", state)
	}
}

func TestSnapshotConcurrentCommandsAndClose(t *testing.T) {
	setup, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, err := Dial(setup, mockOptions(t, 20, [16]byte{1}))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				state := c.Snapshot()
				if state.Closed {
					if state.Monitor.Ready || state.Manager.Ready {
						t.Error("closed client reported a ready session")
					}
					return
				}
				if len(state.Manager.Endpoints) > 0 {
					state.Manager.Endpoints[0] = "caller owns this slice"
				}
			}
		}()
	}
	for i := 0; i < 10; i++ {
		ctx, stop := context.WithTimeout(t.Context(), 3*time.Second)
		_, err := c.MgrCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status"}`)})
		stop()
		if err != nil {
			t.Error(err)
			break
		}
	}
	_ = c.Close()
	wg.Wait()
}

func TestSnapshotManagerReadinessRequiresMonitorAdmission(t *testing.T) {
	options := mockOptions(t, 20, [16]byte{1})
	dial := options.DialContext
	var reconnecting atomic.Bool
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		if reconnecting.Load() {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return dial(ctx, network, endpoint)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, err := Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	if _, err := c.MgrCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status"}`)}); err != nil {
		t.Fatal(err)
	}
	c.core.Mu.Lock()
	mon, mgr := c.core.Mon, c.core.Mgr
	c.core.Mu.Unlock()
	reconnecting.Store(true)
	mon.Fail(net.ErrClosed)
	state := c.Snapshot()
	if state.Monitor.Ready || state.Manager.Ready || !state.Manager.Available || state.Closed || mgr.Err() != nil {
		t.Fatal("live MGR session concealed its blocked MON admission dependency", state)
	}
}

func TestSnapshotAuthenticationCallbacksRunOutsideClientLock(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, err := Dial(ctx, mockOptions(t, 20, [16]byte{1}))
	if err != nil {
		t.Fatal(err)
	}
	_ = c.Close() // Stop other lock owners before testing the custom callback.
	c.core.AuthErr = snapshotAuthenticationError{err: &ceph.AuthenticationError{Method: 2, Code: -cephEACCES}, onAs: func() {
		if !c.core.Mu.TryLock() {
			t.Error("Snapshot invoked a custom authentication error under its client lock")
			return
		}
		c.core.Mu.Unlock()
	}}
	state := c.Snapshot()
	if state.AuthRejection == nil || state.AuthRejection.Method != 2 || state.AuthRejection.Code != -cephEACCES {
		t.Fatal("custom authentication error lost its typed rejection", state)
	}
}
