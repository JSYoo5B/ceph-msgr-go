package integration_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// WATCH is a WR opcode and NOTIFY an RD one (include/rados.h). An identity
// whose OSD capability is only "allow r" is refused WATCH with a known EPERM
// and no registration, while its NOTIFY reaches the admin client's watch and
// completes with that watcher's ACK.
//
//scenario:covers Messenger/CephX
func TestCephOSDWatchPermissionsIntegration(t *testing.T) {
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
	seeded := nativeOmapWrite(t, ctx, base, "prepare", omapWriteInput{Seed: &omapWriteSeed{Baseline: []byte("permissions")}})
	prepared = true
	name := seeded.Objects[0]
	route := profilePlacement(t, ctx, name)
	target := osd.Target{ID: route.ID, Address: route.Address}

	options := integrationOptions(t)
	encoded, err := os.ReadFile(filepath.Join(os.Getenv("CEPH_MSGR_CONTROL_DIR"), "readonly.key"))
	if err != nil {
		t.Fatal(err)
	}
	if options.Key, err = ceph.ParseKey(strings.TrimSpace(string(encoded))); err != nil {
		t.Fatal(err)
	}
	options.Identity = "client.readonly"
	options.EnableOSD = true
	if isReplicatedPGFixtureProfile() {
		options.OSDProfile = replicatedPGFixtureOSDProfile(t)
	}
	readonly, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(readonly)
	ro, err := osd.Open(ctx, readonly, target)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(ro)

	refused, reply, err := ro.WatchObject(ctx, profileRequest(route), osd.WatchOptions{TimeoutSeconds: 30})
	var server *osd.Error
	var unknown *messenger.OutcomeUnknownError
	if !errors.As(err, &server) || errors.As(err, &unknown) || server.Code != -1 || reply.Code != -1 {
		t.Fatal("a read-only WATCH must be a known EPERM", reply.Code, err)
	}
	if refused != nil {
		_ = refused.Close()
	}
	if listed, err := watchReconnectList(ctx, name); err != nil || len(listed.Entries) != 0 {
		t.Fatal("the refused WATCH left a registration", listed, err)
	}

	admin, err := osd.Open(ctx, c, target)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(admin)
	watch, _, err := admin.WatchObject(ctx, profileRequest(route), osd.WatchOptions{TimeoutSeconds: 30})
	if err != nil {
		t.Fatal("admin watch", err)
	}
	pending, _, err := ro.NotifyObject(ctx, profileRequest(route), []byte("ro"), osd.WatchOptions{TimeoutSeconds: 10})
	if err != nil {
		t.Fatal("a read-only NOTIFY must be accepted", err)
	}
	defer cleanuptest.Close(pending)
	event, err := watch.Next(ctx)
	if err != nil || event.Opcode != cephosd.WatchEventNotify || string(event.Payload) != "ro" || event.NotifierGlobalID != readonly.Snapshot().GlobalID {
		t.Fatal("read-only notification", event, err)
	}
	if _, err := watch.Acknowledge(ctx, route.Epoch, event, []byte("ok")); err != nil {
		t.Fatal("acknowledge", err)
	}
	done, err := pending.Next(ctx)
	if err != nil || done.ReturnCode != 0 || len(done.Replies) != 1 || string(done.Replies[0].Data) != "ok" {
		t.Fatal("read-only notify completion", done, err)
	}
	if _, err := watch.Unwatch(ctx, route.Epoch); err != nil {
		t.Fatal("unwatch", err)
	}
}
