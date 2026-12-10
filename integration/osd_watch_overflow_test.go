package integration_test

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/cephmsgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// TestCephOSDWatchOverflowIntegration bounds a Go watch's retained queue so
// that one notification from an independent native notifier (rados_notify2)
// fits and a second does not. Neither is acknowledged by receipt: each native
// notify ends with -110 (ETIMEDOUT) and names the Go cookie as missed. The
// overflow ends only the local stream: a canceled local wait consumes nothing,
// the first notification is still delivered, and then ErrOSDWatchOverflow is
// the stable terminal cause; the second notification is never delivered. The
// OSD still holds the registration (native watcher list), the shared session
// still serves an explicit Ping and a STAT, and only an explicit Unwatch
// removes it; a later native notify then completes with no watcher, and the
// overflow stays the stream's first cause.
//
// Not verified: overflow of a notifier's completion stream, the 64-event count
// bound (the byte budget is the one reached here), and overflow during or
// after a RECONNECT.
//
//scenario:covers CLIENT to OSD
//fixture:shareable watches an owned object; unwatches it, the native notifier finished and checked cleanup removes the object
func TestCephOSDWatchOverflowIntegration(t *testing.T) {
	c, _, base, _ := osdFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	t.Cleanup(cancel)
	owned := func(call context.Context, mode string, input omapWriteInput) omapWriteReceipt {
		return nativeOmapWrite(t, call, base, mode, input)
	}
	var o *cephmsgr.OSDConnection
	var watch *cephmsgr.OSDWatch
	var route osdFixtureOracle
	var name string
	prepared, watchMayExist, notifying := false, false, false
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 60*time.Second)
		defer stop()
		if notifying {
			if result, err := watchReconnectNotify(cleanup, "finish", name); err != nil || !result.Done {
				t.Error("finish owned native notifier", result, err)
			} else {
				notifying = false
			}
		}
		if watch != nil && watchMayExist {
			if _, err := watch.Unwatch(cleanup, route.Epoch); err != nil {
				t.Error("explicit overflow watch cleanup", err)
			} else {
				watchMayExist = false
			}
		}
		if prepared && !watchMayExist && !notifying {
			if result := owned(cleanup, "cleanup", omapWriteInput{}); !result.Cleanup.Removed {
				t.Error("owned watch object was not removed", result.Cleanup)
			}
		}
		if prepared && (watchMayExist || notifying) {
			t.Error("owned watch object retained because remote UNWATCH or native notifier completion was not confirmed")
		}
		// The connection closes only after the UNWATCH attempt, so an
		// assertion failure does not leave the cleanup a closed session.
		if o != nil {
			o.Close()
		}
	})
	seeded := owned(ctx, "prepare", omapWriteInput{Seed: &omapWriteSeed{Baseline: []byte("overflow")}})
	prepared = true
	if len(seeded.Objects) != 1 {
		t.Fatal("watch overflow fixture ownership differs", seeded)
	}
	name = seeded.Objects[0]
	route = nativeMutation(t, ctx, map[string]any{"compare": false, "placement": true, "object": name, "namespace": ""}).Placement
	opened, err := cephmsgr.OpenOSD(ctx, c, cephmsgr.OSDTarget{ID: route.ID, Address: route.Address})
	if err != nil {
		t.Fatal(err)
	}
	o = opened
	globalID := c.Snapshot().GlobalID

	// A notification's retained size is its front and data plus a fixed
	// estimate (OSDWatchOptions). The MWatchNotify front carries the payload
	// and under 64 bytes of fields, so one 1 KiB payload fits 2 KiB and two
	// do not.
	const payloadSize, budget = 1024, 2048
	watchMayExist = true // An uncertain initial registration is never replayed.
	watch, _, err = o.WatchObject(ctx, osdObjectRequest(route), cephmsgr.OSDWatchOptions{TimeoutSeconds: 30, MaxBufferedBytes: budget})
	if err != nil {
		t.Fatal("watch", err)
	}
	if listed, err := watchReconnectList(ctx, name); err != nil || len(listed.Entries) != 1 || listed.Entries[0].GlobalID != globalID || listed.Entries[0].Cookie != watch.Cookie() {
		t.Fatal("independent native watcher list lacks the Go registration", listed, err)
	}
	// A live local wait that ends by its own deadline sends nothing.
	idle, stop := context.WithTimeout(ctx, 300*time.Millisecond)
	if event, err := watch.Next(idle); !errors.Is(err, context.DeadlineExceeded) {
		stop()
		t.Fatal("idle watch wait", event, err)
	}
	stop()

	// notify runs one native notification to completion. No Go ACK is sent.
	// A notification with a watcher stays pending until it times out; one
	// without a watcher may already be complete when the start returns.
	notify := func(payload []byte, timeoutMillis int, watched bool) nativeReconnectNotify {
		t.Helper()
		input, err := json.Marshal(map[string]any{"payload_hex": hex.EncodeToString(payload), "timeout_ms": timeoutMillis})
		if err != nil {
			t.Fatal(err)
		}
		started, err := watchReconnectNotify(ctx, "start", name, testcluster.ControlInput{Name: "osd-watch-notify-input.json", Data: input})
		notifying = true
		if err != nil || watched && started.Done || started.GlobalID == globalID {
			t.Fatal("independent native notifier start", started, err)
		}
		finished, err := watchReconnectNotify(ctx, "finish", name)
		if err != nil || finished.Token != started.Token || !finished.Done {
			t.Fatal("native notifier did not finish", finished, err)
		}
		notifying = false
		return finished
	}
	unacknowledged := func(label string, r nativeReconnectNotify) {
		t.Helper()
		if r.ReturnCode != -110 || len(r.Replies) != 0 || len(r.Missed) != 1 || r.Missed[0].GlobalID != globalID || r.Missed[0].Cookie != watch.Cookie() {
			t.Fatal(label, "notification must time out with the Go watch missed, not acknowledged", r)
		}
	}
	first := bytes.Repeat([]byte{0, 0xff, 'o', 'n', 'e'}, payloadSize/5)
	second := bytes.Repeat([]byte{0, 0xfe, 't', 'w', 'o'}, payloadSize/5)
	firstNotify := notify(first, 3000, true)
	unacknowledged("first", firstNotify)
	secondNotify := notify(second, 3000, true)
	unacknowledged("second", secondNotify)

	// The local overflow did not remove the remote registration, and the
	// shared session still serves the registration and other requests.
	if listed, err := watchReconnectList(ctx, name); err != nil || len(listed.Entries) != 1 || listed.Entries[0].GlobalID != globalID || listed.Entries[0].Cookie != watch.Cookie() {
		t.Fatal("the OSD registration must survive a local queue overflow", listed, err)
	}
	ping, err := watch.Ping(ctx, route.Epoch)
	if err != nil {
		t.Fatal("explicit ping after the local overflow", err)
	}
	checkOSDMetadata(t, ping, route)
	stat, err := o.Request(ctx, osdObjectRequest(route, cephmsgr.OSDOperation{Code: cephmsgr.OSDStat}))
	if err != nil {
		t.Fatal("the shared OSD session failed with the watch stream", err)
	}
	checkOSDMetadata(t, stat, route)

	canceled, cancelWait := context.WithCancel(ctx)
	cancelWait()
	if event, err := watch.Next(canceled); !errors.Is(err, context.Canceled) {
		t.Fatal("a canceled local wait must consume nothing", event, err)
	}
	event, err := watch.Next(ctx)
	if err != nil || event.Opcode != cephmsgr.OSDWatchNotification || event.Cookie != watch.Cookie() || event.GlobalID != globalID || event.NotifierGlobalID != firstNotify.GlobalID || event.NotifyID == 0 || event.ReturnCode != 0 || !bytes.Equal(event.Payload, first) {
		t.Fatal("the notification accepted before the overflow was not delivered", event, err)
	}
	for i := 0; i < 2; i++ {
		if next, err := watch.Next(ctx); !errors.Is(err, cephmsgr.ErrOSDWatchOverflow) {
			t.Fatal("overflow must be the stable terminal cause after the accepted event", next, err)
		}
	}

	if _, err := watch.Unwatch(ctx, route.Epoch); err != nil {
		t.Fatal("explicit unwatch after the local overflow", err)
	}
	watchMayExist = false
	if listed, err := watchReconnectList(ctx, name); err != nil || len(listed.Entries) != 0 {
		t.Fatal("explicit unwatch left a registration", listed, err)
	}
	if next, err := watch.Next(ctx); !errors.Is(err, cephmsgr.ErrOSDWatchOverflow) {
		t.Fatal("unwatch replaced the first terminal cause", next, err)
	}
	after := notify([]byte{0, 'a', 'f', 't', 'e', 'r'}, 3000, false)
	if after.ReturnCode != 0 || len(after.Replies) != 0 || len(after.Missed) != 0 {
		t.Fatal("a notify after the explicit unwatch still reached a watcher", after)
	}
	t.Logf("notify %d delivered, the next dropped by the %d-byte local bound; both timed out with cookie %d missed; registration kept until the explicit unwatch", event.NotifyID, budget, watch.Cookie())
}
