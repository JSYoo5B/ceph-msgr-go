package mgrservice

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
)

// Open's context governs setup and the wait for the configure push
// only. Once the open has returned, ending that context must neither fail the
// handle nor stop its beacon loop, reports, metadata updates or the
// acknowledged close.
func TestMgrServiceOpenContextEndingAfterSuccessKeepsTheHandle(t *testing.T) {
	for _, ending := range []string{"cancel", "deadline"} {
		t.Run(ending, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				peerMGR := &serviceMGR{ack: true, period: 1}
				c, ctx := dialClient(t, peerMGR)
				open, cancel := context.WithCancel(ctx)
				if ending == "deadline" {
					cancel()
					open, cancel = context.WithTimeout(ctx, time.Second)
				}
				defer cancel()
				svc, err := Open(open, c, Options{Service: "svc", Daemon: "d1"})
				if err != nil {
					t.Fatal(err)
				}
				if ending == "cancel" {
					cancel()
				}
				<-open.Done()
				// The beacon loop keeps running at the configured period after
				// the open context ended.
				after := len(peerMGR.messages(ceph.MgrReportMessage))
				clienttest.WaitFor(t, ctx, "two beacons after the open context ended", func() bool {
					return len(peerMGR.messages(ceph.MgrReportMessage)) >= after+2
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
				if err := svc.Report(ctx, Report{Status: map[string]string{"state": "up"}}); err != nil {
					t.Fatal("report after the open context ended", err)
				}
				clienttest.WaitFor(t, ctx, "the update to reach the MGR", func() bool { return len(peerMGR.messages(ceph.MgrUpdateMessage)) == 1 })
				if err := svc.Close(ctx); err != nil {
					t.Fatal("close after the open context ended", err)
				}
				if n, connects := len(peerMGR.messages(ceph.MgrOpenMessage)), peerMGR.connections(); n != 1 || connects != 1 {
					t.Fatalf("%d opens over %d MGR connections", n, connects)
				}
			})
		})
	}
}
