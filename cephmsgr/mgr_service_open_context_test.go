package cephmsgr

import (
	"context"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/msgr"
)

// OpenMgrService's context governs setup and the wait for the configure push
// only. Once the open has returned, ending that context must neither fail the
// handle nor stop its beacon loop, reports, metadata updates or the
// acknowledged close.
func TestMgrServiceOpenContextEndingAfterSuccessKeepsTheHandle(t *testing.T) {
	for _, ending := range []string{"cancel", "deadline"} {
		t.Run(ending, func(t *testing.T) {
			mgr := &serviceMGR{ack: true, period: 1}
			c, ctx := dialService(t, mgr)
			open, cancel := context.WithCancel(ctx)
			if ending == "deadline" {
				cancel()
				open, cancel = context.WithTimeout(ctx, time.Second)
			}
			defer cancel()
			svc, err := c.OpenMgrService(open, MgrServiceOptions{Service: "svc", Daemon: "d1"})
			if err != nil {
				t.Fatal(err)
			}
			if ending == "cancel" {
				cancel()
			}
			<-open.Done()
			// The beacon loop keeps running at the configured period after
			// the open context ended.
			after := len(mgr.messages(msgr.MgrReportMessage))
			clienttest.WaitFor(t, ctx, "two beacons after the open context ended", func() bool {
				return len(mgr.messages(msgr.MgrReportMessage)) >= after+2
			})
			select {
			case <-svc.Done():
				t.Fatal("the handle ended with its open context", svc.Err())
			default:
			}
			if err := svc.Err(); err != nil {
				t.Fatal("the handle recorded a failure", err)
			}
			if err := svc.UpdateMetadata(ctx, map[string]string{"k": "v"}); err != nil {
				t.Fatal("update after the open context ended", err)
			}
			if err := svc.Report(ctx, map[string]string{"state": "up"}, nil); err != nil {
				t.Fatal("report after the open context ended", err)
			}
			clienttest.WaitFor(t, ctx, "the update to reach the MGR", func() bool { return len(mgr.messages(msgr.MgrUpdateMessage)) == 1 })
			if err := svc.Close(ctx); err != nil {
				t.Fatal("close after the open context ended", err)
			}
			if n, connects := len(mgr.messages(msgr.MgrOpenMessage)), mgr.connects; n != 1 || connects != 1 {
				t.Fatalf("%d opens over %d MGR connections", n, connects)
			}
		})
	}
}
