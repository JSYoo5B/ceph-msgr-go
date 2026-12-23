package mgrservice

import (
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
)

func TestRegisteredServiceWritesDuringMonitorRecovery(t *testing.T) {
	peer := &serviceMGR{ack: true}
	c, ctx := dialClient(t, peer)
	svc, err := Open(ctx, c, Options{Service: "svc", Daemon: "d1", DisableBeacon: true})
	if err != nil {
		t.Fatal(err)
	}
	core := client.Of(c)
	core.Mu.Lock()
	core.MonReady = false
	core.Mu.Unlock()
	defer func() { core.Mu.Lock(); core.MonReady = true; core.Signal(); core.Mu.Unlock() }()
	if err := svc.UpdateMetadata(ctx, map[string]string{"zone": "b"}); err != nil {
		t.Fatal(err)
	}
	if err := svc.Report(ctx, Report{Status: map[string]string{"state": "busy"}}); err != nil {
		t.Fatal(err)
	}
	// The peer acknowledges close after consuming the two earlier writes.
	if err := svc.Close(ctx); err != nil {
		t.Fatal(err)
	}
	for _, typ := range []uint16{ceph.MgrUpdateMessage, ceph.MgrReportMessage, ceph.MgrCloseMessage} {
		if n := len(peer.messages(typ)); n != 1 {
			t.Fatalf("type %d received %d times", typ, n)
		}
	}
}
