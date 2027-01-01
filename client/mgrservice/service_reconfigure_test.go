package mgrservice

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
)

func serviceAutomaticReports(peerMGR *serviceMGR) int {
	empty, _ := mgr.MgrReport("svc", "reconfigure", nil, nil)
	n := 0
	for _, report := range peerMGR.messages(ceph.MgrReportMessage) {
		if bytes.Equal(report.Front, empty.Front) {
			n++
		}
	}
	return n
}

// The peer processes requests and sends pushes on one goroutine. Triggering
// through a nonempty test report avoids concurrently writing its frame codec.
func sendServicePush(t *testing.T, ctx context.Context, peerMGR *serviceMGR, svc *Service, pushes ...message.Message) {
	t.Helper()
	status := map[string]string{"configure": fmt.Sprint(len(peerMGR.messages(ceph.MgrReportMessage)))}
	request, _ := mgr.MgrReport("svc", "reconfigure", status, nil)
	peerMGR.mu.Lock()
	if peerMGR.reconfigure == nil {
		peerMGR.reconfigure = make(map[string][]message.Message)
	}
	peerMGR.reconfigure[string(request.Front)] = pushes
	peerMGR.mu.Unlock()
	if err := svc.Report(ctx, Report{Status: status}); err != nil {
		t.Fatal("request synthetic configure push", err)
	}
}

func pushServiceConfigure(t *testing.T, ctx context.Context, peerMGR *serviceMGR, svc *Service, pushes ...message.Message) {
	t.Helper()
	sendServicePush(t, ctx, peerMGR, svc, pushes...)
	last, err := mgr.DecodeMgrConfigure(pushes[len(pushes)-1], 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	clienttest.WaitFor(t, ctx, "latest configure push", func() bool {
		cfg := svc.Configure()
		return cfg.StatsPeriod == time.Duration(last.StatsPeriod)*time.Second && cfg.StatsThreshold == last.StatsThreshold
	})
}

func TestMgrServiceReconfigurationControlsBeaconAndKeepsSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		peerMGR := &serviceMGR{ack: true, period: 1}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		c, err := control.Dial(ctx, serviceOptions(t, peerMGR))
		if err != nil {
			t.Fatal(err)
		}
		defer cleanuptest.Close(c)
		svc, err := Open(ctx, c, Options{Service: "svc", Daemon: "reconfigure"})
		if err != nil {
			t.Fatal(err)
		}
		// Exercise concurrent snapshots while receive and timer goroutines process
		// the changes; -race checks their shared state separately from byte parity.
		readDone := make(chan struct{})
		defer func() { <-readDone }()
		go func() {
			defer close(readDone)
			for {
				select {
				case <-svc.Done():
					return
				case <-time.After(time.Millisecond):
					_ = svc.Configure()
				}
			}
		}()
		defer func() { _ = svc.Close(ctx) }()
		clienttest.WaitFor(t, ctx, "initial automatic report", func() bool { return serviceAutomaticReports(peerMGR) > 0 })
		pushServiceConfigure(t, ctx, peerMGR, svc, serviceConfigure(0, 7))
		// A report can already have passed local admission when the push arrives.
		// Drain runnable work before advancing the virtual clock.
		synctest.Wait()
		before := serviceAutomaticReports(peerMGR)
		<-time.After(2 * time.Second)
		synctest.Wait()
		if got := serviceAutomaticReports(peerMGR); got != before {
			t.Fatal("zero period admitted another automatic report after settling", before, got)
		}
		pushServiceConfigure(t, ctx, peerMGR, svc, serviceConfigure(2, 7))
		pushServiceConfigure(t, ctx, peerMGR, svc, serviceConfigure(2, 9)) // threshold-only replacement
		clienttest.WaitFor(t, ctx, "resumed two-second report", func() bool { return serviceAutomaticReports(peerMGR) > before })
		pushServiceConfigure(t, ctx, peerMGR, svc, serviceConfigure(0, 10), serviceConfigure(3, 11), serviceConfigure(0, 12), serviceConfigure(1, 13))
		before = serviceAutomaticReports(peerMGR)
		clienttest.WaitFor(t, ctx, "latest rapid-push period report", func() bool { return serviceAutomaticReports(peerMGR) > before })
		if err := svc.Close(ctx); err != nil {
			t.Fatal("close reconfigured session", err)
		}
		before = serviceAutomaticReports(peerMGR)
		<-time.After(2 * time.Second)
		synctest.Wait()
		peerMGR.mu.Lock()
		dials := peerMGR.connects
		peerMGR.mu.Unlock()
		if serviceAutomaticReports(peerMGR) != before || dials != 1 || len(peerMGR.messages(ceph.MgrOpenMessage)) != 1 || len(peerMGR.messages(ceph.MgrCloseMessage)) != 1 {
			t.Fatal("reconfiguration reopened the session or reports survived Close", dials)
		}
	})
}

func TestMgrServiceReconfigurationCannotEnableDisabledBeacons(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		peerMGR := &serviceMGR{ack: true, period: 1}
		c, ctx := dialClient(t, peerMGR)
		svc, err := Open(ctx, c, Options{Service: "svc", Daemon: "reconfigure", DisableBeacon: true})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = svc.Close(ctx) }()
		pushServiceConfigure(t, ctx, peerMGR, svc, serviceConfigure(0, 6))
		pushServiceConfigure(t, ctx, peerMGR, svc, serviceConfigure(2, 6))
		pushServiceConfigure(t, ctx, peerMGR, svc, serviceConfigure(2, 8))
		pushServiceConfigure(t, ctx, peerMGR, svc, serviceConfigure(0, 9), serviceConfigure(1, 10))
		<-time.After(2 * time.Second)
		synctest.Wait()
		if got := serviceAutomaticReports(peerMGR); got != 0 {
			t.Fatal("configure enabled disabled automatic beacons", got)
		}
		if err := svc.Report(ctx, Report{Status: map[string]string{"explicit": "still-usable"}}); err != nil {
			t.Fatal("explicit report after reconfiguration", err)
		}
		want, _ := mgr.MgrReport("svc", "reconfigure", map[string]string{"explicit": "still-usable"}, nil)
		clienttest.WaitFor(t, ctx, "explicit report with automatic beacons disabled", func() bool {
			for _, got := range peerMGR.messages(ceph.MgrReportMessage) {
				if bytes.Equal(got.Front, want.Front) {
					return true
				}
			}
			return false
		})
	})
}

func TestMalformedServicePushEndsRegistration(t *testing.T) {
	for name, push := range map[string]message.Message{
		"configure": {Type: ceph.MgrConfigureMessage, Version: 4, CompatVersion: 1},
		"close":     {Type: ceph.MgrCloseMessage, Version: 1, CompatVersion: 1},
	} {
		t.Run(name, func(t *testing.T) {
			peer := &serviceMGR{ack: true}
			c, ctx := dialClient(t, peer)
			svc, err := Open(ctx, c, Options{Service: "svc", Daemon: "reconfigure", DisableBeacon: true})
			if err != nil {
				t.Fatal(err)
			}
			sendServicePush(t, ctx, peer, svc, push)
			select {
			case <-svc.Done():
				if !errors.Is(svc.Err(), message.ErrFrame) {
					t.Fatal(svc.Err())
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		})
	}
}
