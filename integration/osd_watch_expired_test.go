package integration_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// A watch (5-second timeout) whose connection is closed without UNWATCH stays
// registered as disconnected until the OSD's timer fires; the OSD then removes
// it with nowhere to send an event. A RECONNECT sent after that is refused with
// a known -107 (ENOTCONN) and creates no registration; the client does not fall
// back to a new WATCH.
//
//scenario:covers CLIENT to OSD
func TestCephOSDWatchExpiredReconnectIntegration(t *testing.T) {
	c, _, base, _ := profileFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	prepared := false
	t.Cleanup(func() {
		if !prepared {
			return
		}
		cleanup, stop := context.WithTimeout(context.Background(), 60*time.Second)
		defer stop()
		if result := nativeOmapWrite(t, cleanup, base, "cleanup", omapWriteInput{}); !result.Cleanup.Removed {
			t.Error("owned watch object was not removed", result.Cleanup)
		}
	})
	seeded := nativeOmapWrite(t, ctx, base, "prepare", omapWriteInput{Seed: &omapWriteSeed{Baseline: []byte("expired watch")}})
	prepared = true
	name := seeded.Objects[0]
	route := profilePlacement(t, ctx, name)
	target := osd.Target{ID: route.ID, Address: route.Address}
	old, err := osd.Open(ctx, c, target)
	if err != nil {
		t.Fatal(err)
	}
	const timeout = 5
	watch, _, err := old.WatchObject(ctx, profileRequest(route), osd.WatchOptions{TimeoutSeconds: timeout})
	if err != nil {
		t.Fatal("watch", err)
	}
	_ = old.Close()
	closed := time.Now()
	if listed, err := watchReconnectList(ctx, name); err != nil || len(listed.Entries) != 1 || listed.Entries[0].Cookie != watch.Cookie() {
		t.Fatal("a closed connection's watch should stay registered until its timeout", listed, err)
	}
	for deadline := closed.Add(30 * time.Second); ; {
		listed, err := watchReconnectList(ctx, name)
		if err == nil && len(listed.Entries) == 0 {
			break
		}
		if !pollAgain(deadline, time.Second) {
			t.Fatal("the disconnected watch was never removed", listed, err)
		}
	}
	expired := time.Since(closed)
	if expired < (timeout-1)*time.Second {
		t.Fatalf("the disconnected watch was removed after %s, before its %ds timeout", expired, timeout)
	}

	o, err := osd.Open(ctx, c, target)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(o)
	again, reply, err := o.ReconnectWatch(ctx, watch, profileRequest(route))
	var server *osd.Error
	var unknown *messenger.OutcomeUnknownError
	// A handle returned with an operation error only owns the receipt.
	if again != nil {
		defer cleanuptest.Close(again)
	}
	if !errors.As(err, &server) || errors.As(err, &unknown) || server.Code != -107 || reply.Code != -107 {
		t.Fatal("RECONNECT after the timeout must be a known -107 (ENOTCONN)", reply.Code, err)
	}
	if listed, err := watchReconnectList(ctx, name); err != nil || len(listed.Entries) != 0 {
		t.Fatal("the refused RECONNECT left a registration", listed, err)
	}
	t.Logf("disconnected watch removed %s after the close (timeout %ds); late RECONNECT code %d", expired.Round(100*time.Millisecond), timeout, reply.Code)
}
