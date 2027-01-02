package control

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestWaitMapSameAndStaleEpochsDoNotSatisfyWait(t *testing.T) {
	f := mapWaitTestFixture(t)
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	mon := mapWaitTestStart(t, f, ctx, false, 1)
	mgr := mapWaitTestStart(t, f, ctx, true, 1)
	members := []namedTestMember{{"same", mapWaitTestPrimaryAddresses(f)}}
	active, err := maps.DecodeMgr(clienttest.MgrMap(1, 99, 6800), 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, epoch := range []uint32{0, 1} {
		f.primary.send(t, f.ctx, memberStateMap(epoch, members))
		f.primary.send(t, f.ctx, mapWaitTestManagerMessage(t, active, epoch))
	}
	f.c.core.Mu.Lock()
	f.c.core.Signal()
	f.c.core.Mu.Unlock()
	// The reply follows both stale publications on the same MON stream.
	if _, err := f.c.MonCommand(f.ctx, ceph.Command{JSON: []byte(`{"prefix":"status"}`)}); err != nil {
		t.Fatal(err)
	}
	f.primary.next(t, f.ctx, ceph.MonCommandMessage)
	for _, wait := range []<-chan mapWaitTestResult{mon, mgr} {
		select {
		case got := <-wait:
			t.Fatal("stale publication satisfied wait", got)
		default:
		}
	}
	cancel()
	for _, result := range []<-chan mapWaitTestResult{mon, mgr} {
		got := mapWaitTestReceive(t, f, result)
		if !errors.Is(got.err, context.Canceled) || !reflect.DeepEqual(got.mon, MonitorState{}) || !reflect.DeepEqual(got.mgr, ManagerState{}) {
			t.Fatal("same/stale map or unrelated wake satisfied a strict epoch wait", got)
		}
	}
	mapWaitTestLocalOnly(t, f, 0)
}

func TestWaitMapCancellationLeavesOtherWaitsAndClientAlive(t *testing.T) {
	f := mapWaitTestFixture(t)
	ctx, cancel := context.WithCancel(f.ctx)
	canceled := mapWaitTestStart(t, f, ctx, false, 1)
	mon := mapWaitTestStart(t, f, f.ctx, false, 1)
	mgr := mapWaitTestStart(t, f, f.ctx, true, 1)
	cancel()
	if got := mapWaitTestReceive(t, f, canceled); !errors.Is(got.err, context.Canceled) {
		t.Fatal("operation cancellation did not release its wait", got)
	}
	if _, err := f.c.WaitMgrMap(ctx, 0); !errors.Is(err, context.Canceled) {
		t.Fatal("already canceled operation consumed an existing map", err)
	}
	f.primary.send(t, f.ctx, memberStateMap(2, []namedTestMember{{"a", mapWaitTestPrimaryAddresses(f)}}))
	f.primary.send(t, f.ctx, message.Message{Type: ceph.MgrMapMessage, Version: 1, Front: clienttest.MgrMap(2, 99, 6800)})
	if got := mapWaitTestReceive(t, f, mon); got.err != nil || got.mon.MapEpoch != 2 {
		t.Fatal("one canceled wait terminated another MON wait", got)
	}
	if got := mapWaitTestReceive(t, f, mgr); got.err != nil || got.mgr.MapEpoch != 2 {
		t.Fatal("one canceled wait terminated the MGR wait", got)
	}
	if s := f.c.Snapshot(); !s.Monitor.Ready || s.Closed || s.Manager.Ready {
		t.Fatal("wait cancellation changed client lifetime or dialed MGR", s)
	}
	mapWaitTestLocalOnly(t, f, 0)
}

func TestWaitMapCloseReleasesBothRoles(t *testing.T) {
	f := mapWaitTestFixture(t)
	mon := mapWaitTestStart(t, f, f.ctx, false, ^uint32(0))
	mgr := mapWaitTestStart(t, f, f.ctx, true, ^uint32(0))
	if err := f.c.Close(); err != nil {
		t.Fatal(err)
	}
	for _, result := range []<-chan mapWaitTestResult{mon, mgr} {
		got := mapWaitTestReceive(t, f, result)
		if !errors.Is(got.err, messenger.ErrClosed) || !reflect.DeepEqual(got.mon, MonitorState{}) || !reflect.DeepEqual(got.mgr, ManagerState{}) {
			t.Fatal("Close did not release an unsatisfied map wait", got)
		}
	}
	if _, err := f.c.WaitMonMap(f.ctx, 0); !errors.Is(err, messenger.ErrClosed) {
		t.Fatal("closed client returned retained MON map as success", err)
	}
	mapWaitTestLocalOnly(t, f, 0)
}

func TestMapWaitDropsSnapshotOnTerminationAfterEpochSample(t *testing.T) {
	for _, exit := range []string{"cancel", "close", "authentication rejection"} {
		t.Run(exit, func(t *testing.T) {
			f := mapWaitTestFixture(t)
			s := f.c.Snapshot()
			if s.Monitor.MapEpoch == 0 || s.Manager.MapEpoch == 0 {
				t.Fatal("missing admitted maps")
			}
			ctx, cancel := context.WithCancel(f.ctx)
			defer cancel()
			var want error
			switch exit {
			case "cancel":
				cancel()
				want = context.Canceled
			case "close":
				if err := f.c.Close(); err != nil {
					t.Fatal(err)
				}
				want = messenger.ErrClosed
			default:
				refusal := &ceph.AuthenticationError{Method: ceph.AuthMethodCephX, Code: -cephEACCES}
				f.c.core.RejectAuthentication(refusal)
				want = refusal
			}
			for _, mgr := range []bool{false, true} {
				got, err := f.c.mapWaitSnapshot(ctx, mgr)
				if !errors.Is(err, want) || !reflect.DeepEqual(got, State{}) {
					t.Fatalf("mgr=%t: got %v and %v, want an empty snapshot and %v", mgr, got, err, want)
				}
			}
		})
	}
}
