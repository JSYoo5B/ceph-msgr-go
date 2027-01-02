package integration_test

import (
	"bytes"
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// A watch registration is part of the object's replicated state. After its
// primary is SIGKILLed, the caller explicitly RECONNECTs the registration to
// the replacement primary of a freshly queried placement: the cookie stays,
// the generation advances, the native watcher list still shows exactly one
// registration, and a notification from another client reaches the
// reconnected handle and completes with its ACK.
//
//ceph:cluster key_type=aes osd=1 osd_store=bluestore osd_replicas=3 run=^TestCephOSD(WatchFailover|WatchFailoverRedelivery|WatchIntervalChange)Integration$
//ceph:cluster key_type=aes osd=1 osd_store=bluestore osd_replicas=3 osd_profile=replicated-pg-v8 run=^TestCephOSD(WatchFailover|WatchFailoverRedelivery|WatchIntervalChange)Integration$
//scenario:covers CLIENT to OSD
func TestCephOSDWatchFailoverIntegration(t *testing.T) {
	if !nativeProfile().blueStore("3") {
		t.Skip("primary failover needs three BlueStore replicas")
	}
	c, _, base, _ := profileFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 240*time.Second)
	defer cancel()
	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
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
	seeded := nativeOmapWrite(t, ctx, base, "prepare", omapWriteInput{Seed: &omapWriteSeed{Baseline: []byte("watched across failover")}})
	prepared = true
	name := seeded.Objects[0]
	route := profilePlacement(t, ctx, name)
	if len(route.Acting) != 3 {
		t.Fatalf("expected a healthy three-replica placement: %+v", route)
	}
	globalID := c.Snapshot().GlobalID
	old, err := osd.Open(ctx, c, osd.Target{ID: route.ID, Address: route.Address})
	if err != nil {
		t.Fatal(err)
	}
	request := profileRequest(route)
	request.ClientIncarnation = 17
	watch, initial, err := old.WatchObject(ctx, request, osd.WatchOptions{TimeoutSeconds: 30, RegistrationGeneration: 3})
	if err != nil {
		t.Fatal("watch", err)
	}
	if listed, err := watchReconnectList(ctx, name); err != nil || len(listed.Entries) != 1 || listed.Entries[0].Cookie != watch.Cookie() {
		t.Fatal("native watcher list before the failover differs", listed, err)
	}

	victim := strconv.Itoa(int(route.ID))
	restarted := false
	defer func() {
		if restarted {
			return
		}
		restore, stop := context.WithTimeout(context.Background(), 150*time.Second)
		defer stop()
		if err := testcluster.ControlDaemon(restore, dir, "start", "osd", victim); err != nil {
			t.Error("restart killed OSD", err)
			return
		}
		waitOSDFixtureClean(t, restore, base)
		fresh := profilePlacement(t, restore, base.Name)
		publishReplicaOSDRouting(t, dir, adoptMutationPlacement(t, base, fresh))
	}()
	killOwnedOSD(t, ctx, dir, victim)
	_ = old.Close()
	var fresh osdFixtureOracle
	deadline := time.Now().Add(90 * time.Second)
	for {
		fresh = profilePlacement(t, ctx, name)
		if fresh.ID != route.ID && fresh.ID >= 0 && fresh.Epoch > route.Epoch {
			break
		}
		if !pollAgain(deadline, time.Second) {
			t.Fatal("no replacement primary was chosen")
		}
	}
	o, err := osd.Open(ctx, c, osd.Target{ID: fresh.ID, Address: fresh.Address})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(o)
	again := profileRequest(fresh)
	again.ClientIncarnation = request.ClientIncarnation
	current, reconnect, err := o.ReconnectWatch(ctx, watch, again)
	if err != nil {
		t.Fatal("RECONNECT to the replacement primary", reconnect, err)
	}
	if current.Cookie() != watch.Cookie() || reconnect.GlobalID != globalID || reconnect.Operations[0].Watch.Generation != initial.Operations[0].Watch.Generation+1 {
		t.Fatal("RECONNECT changed the cookie or did not advance the generation", reconnect)
	}
	if listed, err := watchReconnectList(ctx, name); err != nil || len(listed.Entries) != 1 || listed.Entries[0].GlobalID != globalID || listed.Entries[0].Cookie != watch.Cookie() {
		t.Fatal("native watcher list after the failover differs", listed, err)
	}

	options := integrationOptions(t)
	options.EnableOSD = true
	if isReplicatedPGFixtureProfile() {
		options.OSDProfile = replicatedPGFixtureOSDProfile(t)
	}
	notifier, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(notifier)
	n, err := osd.Open(ctx, notifier, osd.Target{ID: fresh.ID, Address: fresh.Address})
	if err != nil {
		t.Fatal(err)
	}
	payload, ack := []byte{0, 0xff, 'f', 'o'}, []byte{1, 0, 'a', 'c', 'k'}
	pending, _, err := n.NotifyObject(ctx, profileRequest(fresh), payload, osd.WatchOptions{TimeoutSeconds: 15})
	if err != nil {
		t.Fatal("notify through the replacement primary", err)
	}
	defer cleanuptest.Close(pending)
	event, err := current.Next(ctx)
	if err != nil || event.Opcode != cephosd.WatchEventNotify || !bytes.Equal(event.Payload, payload) || event.Cookie != watch.Cookie() || event.Source.ID != fresh.ID {
		t.Fatal("notification after the failover", event, err)
	}
	if _, err := current.Acknowledge(ctx, fresh.Epoch, event, ack); err != nil {
		t.Fatal("acknowledge", err)
	}
	done, err := pending.Next(ctx)
	if err != nil || done.ReturnCode != 0 || len(done.Replies) != 1 || !bytes.Equal(done.Replies[0].Data, ack) || len(done.Missed) != 0 {
		t.Fatal("notify completion after the failover", done, err)
	}
	if _, err := current.Unwatch(ctx, fresh.Epoch); err != nil {
		t.Fatal("unwatch", err)
	}
	t.Logf("watch cookie %d moved osd.%d -> osd.%d (epoch %d -> %d), generation %d -> %d, notify/ACK completed", watch.Cookie(), route.ID, fresh.ID, route.Epoch, fresh.Epoch, initial.Operations[0].Watch.Generation, reconnect.Operations[0].Watch.Generation)
}
