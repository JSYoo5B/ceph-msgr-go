package control

import (
	"context"
	"errors"
	"maps"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

func TestRestoreRenewsBothControlMapsWithoutWatches(t *testing.T) {
	gate := make(chan struct{})
	owner := make(chan struct{})
	c, ctx, peers := subscriptionFixture(t, func(i int, p *subscriptionPeer) {
		p.controlItems = make(chan map[string]uint64, 4)
		if i == 0 {
			p.managerDials = make(chan string, 4)
			return
		}
		p.owner, p.release, p.rejectGate = owner, 16, gate
	})
	old := nextSubscriptionPeer(t, ctx, peers)
	registration := func() {
		select {
		case got := <-old.controlItems:
			if !maps.Equal(got, map[string]uint64{"monmap": 0, "mgrmap": 0}) {
				t.Fatal(got)
			}
		case <-ctx.Done():
			t.Fatal("missing control subscriptions")
		}
	}
	registration()
	command := func(want string) {
		if _, err := c.MgrCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status"}`)}); err != nil {
			t.Fatal(err)
		}
		select {
		case got := <-old.managerDials:
			if got != want {
				t.Fatal(got, want)
			}
		default:
			t.Fatal("manager command reused stale session")
		}
	}
	command("192.0.2.1:6800")
	result := make(chan error, 1)
	go func() { result <- c.core.ConnectMonitor(context.WithValue(ctx, logTestOwnerKey{}, owner)) }()
	candidate := nextSubscriptionPeer(t, ctx, peers)
	select {
	case <-candidate.controlItems:
	case <-ctx.Done():
		t.Fatal("candidate did not subscribe")
	}
	push := func() {
		old.send(t, ctx, message.Message{Type: ceph.MonMapMessage, Version: 1, Front: clienttest.EpochMonMap(2, 0)})
		old.send(t, ctx, message.Message{Type: ceph.MgrMapMessage, Version: 1, Front: clienttest.MgrMap(2, 100, 6801)})
	}
	push()
	// A subsequent pipe write fences dispatch of both earlier messages.
	old.send(t, ctx, configTestMessage("unused", "barrier"))
	if s := c.Snapshot(); s.Monitor.MapEpoch != 1 || s.Manager.MapEpoch != 1 {
		t.Fatal("old source was current during admission")
	}
	close(gate)
	if err := <-result; !errors.Is(err, ceph.ErrRelease) {
		t.Fatal(err)
	}
	registration()
	push()
	if m, err := c.WaitMonMap(ctx, 1); err != nil || m.MapEpoch != 2 {
		t.Fatal(m, err)
	}
	if m, err := c.WaitMgrMap(ctx, 1); err != nil || m.MapEpoch != 2 || m.GlobalID != 100 {
		t.Fatal(m, err)
	}
	command("192.0.2.1:6801")
}
