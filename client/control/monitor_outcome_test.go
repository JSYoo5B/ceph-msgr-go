package control

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestInvalidMonitorReplyEndsSource(t *testing.T) {
	for _, tc := range []struct {
		name      string
		kind      uint16
		wrongFSID bool
	}{
		{"statfs truncated", ceph.StatfsReplyMessage, false},
		{"statfs foreign cluster", ceph.StatfsReplyMessage, true},
		{"pool operation truncated", ceph.PoolOpReplyMessage, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			fsid := [16]byte{1}
			options := mockOptions(t, 20, fsid)
			options.DialContext = func(context.Context, string, string) (net.Conn, error) {
				local, remote := net.Pipe()
				clienttest.DaemonUntilDisconnect(t, remote, clienttest.Peer{Role: uint8(ceph.EntityTypeMon), FSID: fsid, Release: 20, Action: clienttest.ControlScript, Reply: func(m *message.Message) {
					if m.Type != tc.kind {
						return
					}
					if tc.wrongFSID {
						m.Front[0] ^= 1 // MStatfsReply starts with the cluster FSID.
					} else {
						m.Front = m.Front[:len(m.Front)-1]
					}
				}})
				return local, nil
			}
			c, err := Dial(ctx, options)
			if err != nil {
				t.Fatal(err)
			}
			defer cleanuptest.Close(c)
			c.core.Mu.Lock()
			source := c.core.Mon
			c.core.Mu.Unlock()
			if tc.kind == ceph.StatfsReplyMessage {
				_, err = c.Statfs(ctx, nil)
			} else {
				_, err = c.PoolOp(ctx, PoolOpRequest{Pool: 4, Op: SelfManagedSnapshotCreate})
			}
			var unknown *messenger.OutcomeUnknownError
			if !errors.As(err, &unknown) || !errors.Is(err, message.ErrFrame) || !errors.Is(source.Err(), message.ErrFrame) {
				t.Fatalf("call %v, source %v", err, source.Err())
			}
			if tc.wrongFSID && !strings.Contains(err.Error(), "FSID differs") {
				t.Fatal(err)
			}
		})
	}
}

func TestNamedManagerEmptyMapAndWaitTermination(t *testing.T) {
	for _, exit := range []string{"cancel", "close", "auth rejection", "publication"} {
		t.Run(exit, func(t *testing.T) {
			f := mapWaitTestFixture(t)
			c := f.c
			c.core.Mu.Lock()
			active := c.core.MgrMap
			c.core.MgrMap.Epoch = 0
			c.core.Mu.Unlock()
			ctx, cancel := context.WithCancel(f.ctx)
			defer cancel()
			gateReady := make(chan struct{}, 1)
			gate := clienttest.ObserveWait(ctx, gateReady)
			done := make(chan error, 1)
			go func() {
				binding, err := c.namedManagerBinding(gate, active.Name)
				if err == nil && binding == nil {
					err = errors.New("missing binding")
				}
				done <- err
			}()
			select {
			case <-gateReady:
			case err := <-done:
				t.Fatal("empty map did not wait", err)
			case <-f.ctx.Done():
				t.Fatal(f.ctx.Err())
			}
			var want error
			switch exit {
			case "cancel":
				cancel()
				want = context.Canceled
			case "close":
				if err := c.Close(); err != nil {
					t.Fatal(err)
				}
				want = messenger.ErrClosed
				if _, err := c.PingMonitor(f.ctx, "a"); !errors.Is(err, want) {
					t.Fatal("closed ping", err)
				}
			case "auth rejection":
				mon := mapWaitTestStart(t, f, f.ctx, false, 1)
				mgr := mapWaitTestStart(t, f, f.ctx, true, 1)
				rejection := &ceph.AuthenticationError{Method: ceph.AuthMethodCephX, Code: -cephEACCES}
				c.core.RejectAuthentication(rejection)
				want = rejection
				for _, wait := range []<-chan mapWaitTestResult{mon, mgr} {
					if got := mapWaitTestReceive(t, f, wait); !errors.Is(got.err, want) {
						t.Fatalf("map wait: %v", got.err)
					}
				}
			case "publication":
				f.primary.send(t, f.ctx, mapWaitTestManagerMessage(t, active, active.Epoch+1))
			}
			select {
			case err := <-done:
				if !errors.Is(err, want) {
					t.Fatalf("binding: %v, want %v", err, want)
				}
			case <-f.ctx.Done():
				t.Fatal(f.ctx.Err())
			}
		})
	}
}

// A lookup that starts with an unavailable MON must use the addresses
// admitted with the next map, even when the requested name survives.
func TestNamedMonitorWaitsForReadmission(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	// Publish both the session and its map here, without a supervisor that
	// may independently re-admit the original endpoint.
	fsid := ceph.FSID{1}
	c := &Client{core: &client.Core{FSID: fsid, Changed: make(chan struct{}), Mon: new(messenger.Session)}}
	c.core.MonMap = maps.Mon{FSID: fsid, Epoch: 1, Members: []maps.MonMember{{Name: "b", Addresses: []ceph.Address{namedTestAddressB()}}}}
	gateReady := make(chan struct{}, 1)
	gate := clienttest.ObserveWait(ctx, gateReady)
	type lookup struct {
		fsid      ceph.FSID
		addresses []ceph.Address
		err       error
	}
	done := make(chan lookup, 1)
	go func() {
		fsid, addresses, err := c.namedMonitorAddresses(gate, "b")
		done <- lookup{fsid, addresses, err}
	}()
	select {
	case <-gateReady:
	case result := <-done:
		t.Fatal("lookup used the unready map", result)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	replacement := namedTestAddressB()
	replacement.Nonce++
	c.core.Mu.Lock()
	c.core.Mon = new(messenger.Session)
	c.core.MonMap.Epoch++
	c.core.MonMap.Members[0].Addresses[0] = replacement
	c.core.MonReady = true
	c.core.Signal()
	c.core.Mu.Unlock()
	select {
	case got := <-done:
		if got.err != nil || got.fsid != fsid || len(got.addresses) != 1 || got.addresses[0] != replacement {
			t.Fatal("expected replacement address", got)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestNamedLookupRechecksPrimaryBeforeReadingMaps(t *testing.T) {
	refusal := &ceph.AuthenticationError{Method: ceph.AuthMethodCephX, Code: -cephEACCES}
	for _, exit := range []string{"closed", "rejected", "replacement", "readmission", "rejection during readmission"} {
		t.Run(exit, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			core := &client.Core{Mon: new(messenger.Session), MonReady: true, Changed: make(chan struct{})}
			c := &Client{core: core}
			primary, err := core.Monitor(ctx)
			if err != nil {
				t.Fatal(err)
			}
			// Change admission after selection but before taking the map lock.
			switch exit {
			case "closed", "rejected":
				core.AuthErr = refusal
				var want error = refusal
				if exit == "closed" {
					core.Closed = true
					want = messenger.ErrClosed
				}
				if err := c.lockMapForPrimary(ctx, primary); !errors.Is(err, want) {
					t.Fatal("map recheck", err)
				}
				if binding, err := c.namedManagerBinding(ctx, "a"); binding != nil || !errors.Is(err, want) {
					t.Fatal("manager lookup", binding, err)
				}
				if fsid, addresses, err := c.namedMonitorAddresses(ctx, "a"); fsid != (ceph.FSID{}) || addresses != nil || !errors.Is(err, want) {
					t.Fatal("monitor lookup", fsid, addresses, err)
				}
				return
			case "replacement":
				// Even with MonReady still true the replacement may have
				// failed before the supervisor starts readmission.
				local, remote := net.Pipe()
				defer cleanuptest.Close(remote)
				core.Mon = messenger.New(&messenger.Transport{Conn: local}, messenger.Config{})
				core.Mon.Fail(messenger.ErrClosed)
			default:
				core.MonReady = false
			}
			waiting := make(chan struct{}, 1)
			gate := clienttest.ObserveWait(ctx, waiting)
			done := make(chan error, 1)
			go func() {
				err := c.lockMapForPrimary(gate, primary)
				if err == nil {
					if !core.MonReady || core.MonMap.Epoch != 2 {
						err = errors.New("used a map before readmission")
					}
					core.Mu.Unlock()
				}
				done <- err
			}()
			select {
			case <-waiting:
			case err := <-done:
				t.Fatal("lookup did not wait", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			var want error
			core.Mu.Lock()
			if exit == "rejection during readmission" {
				core.AuthErr, want = refusal, refusal
			} else {
				core.Mon, core.MonReady, core.MonMap.Epoch = new(messenger.Session), true, 2
			}
			core.Signal()
			core.Mu.Unlock()
			if err := clienttest.Receive(t, done); !errors.Is(err, want) {
				t.Fatalf("readmission: %v, want %v", err, want)
			}
		})
	}
}

func TestNamedManagerClientLifetimeEndsFirstMapWait(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	lifetime, stop := context.WithCancel(ctx)
	defer stop()
	core := &client.Core{Ctx: lifetime, Mon: new(messenger.Session), MonReady: true, Changed: make(chan struct{})}
	c := &Client{core: core}
	waiting := make(chan struct{}, 1)
	gate := clienttest.ObserveWait(ctx, waiting)
	done := clienttest.Go(func() (*client.ManagerBinding, error) { return c.namedManagerBinding(gate, "a") })
	select {
	case <-waiting:
	case result := <-done:
		t.Fatal("did not wait for first MgrMap", result)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// Leave Changed open to isolate the lifetime signal from map publication.
	stop()
	if got := clienttest.Receive(t, done); got.Value != nil || !errors.Is(got.Err, messenger.ErrClosed) {
		t.Fatal("client shutdown", got)
	}
}

func TestMapWaitTerminationPrecedence(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	rejection := &ceph.AuthenticationError{Method: ceph.AuthMethodCephX, Code: -cephEACCES}
	if err := mapWaitError(ctx, false, rejection); !errors.Is(err, rejection) {
		t.Fatal("auth rejection", err)
	}
	if err := mapWaitError(ctx, true, rejection); !errors.Is(err, messenger.ErrClosed) {
		t.Fatal("client closed", err)
	}
	cancel()
	if err := mapWaitError(ctx, true, rejection); !errors.Is(err, context.Canceled) {
		t.Fatal("local cancellation", err)
	}
}

func TestPingMonitorRefusedBeforeSetup(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	core := &client.Core{Ctx: ctx, Calls: make(chan struct{}, 1)}
	c := &Client{core: core}
	canceled, stop := context.WithCancel(ctx)
	stop()
	if reply, err := c.PingMonitor(canceled, "a"); !errors.Is(err, context.Canceled) || reply != nil || len(core.Calls) != 0 {
		t.Fatal("canceled ping", reply, err, len(core.Calls))
	}
	// Close has marked the client closed, but the core context is still live.
	// The slot acquired by PingMonitor must be released when BeginSetup fails.
	core.Closed = true
	if reply, err := c.PingMonitor(ctx, "a"); !errors.Is(err, messenger.ErrClosed) || reply != nil || len(core.Calls) != 0 {
		t.Fatal("closed during admission", reply, err, len(core.Calls))
	}
}
