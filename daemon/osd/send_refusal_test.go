package osd

import (
	"errors"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/mds"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemoncore"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// A one-byte encoder limit also exercises fixed-size messages whose
// contents cannot otherwise be invalid. No send may reach the writer.
func TestRoleSendRefusals(t *testing.T) {
	ctx := daemontest.Bounded(t)
	manager, listener := testManagerWithLimit(t, 4096)
	mg, err := manager.Monitor(ctx)
	if err != nil {
		t.Fatal(err)
	}
	f := daemontest.NewFakeMon(t)
	f.Entity, f.Name, f.Services, f.ServerFeatures = ceph.EntityTypeMDS, "a", cephx.MDSDaemonServices, policy.MDSMonFeatures
	opts := f.Options()
	d, err := mds.Dial(ctx, mds.Options{Monitors: opts.Monitors, Identity: "mds.a", Key: opts.Key, Addresses: testOSDPublic[:1], DialContext: opts.DialContext, MaxFrameSize: 4096})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	md, err := d.Monitor(ctx)
	if err != nil {
		t.Fatal(err)
	}
	o := dialOSDWithLimit(t, newFakeOSDMon(t, "3", "3"), "3", 4096)
	os, err := o.Monitor(ctx)
	if err != nil {
		t.Fatal(err)
	}
	toMgr, err := o.DialManager(ctx, presence.ManagerDial{GlobalID: manager.Identity().GlobalID, Addresses: listener.State().Advertised})
	if err != nil {
		t.Fatal(err)
	}
	small := &MonitorSession{monitor: &daemoncore.MonitorSession[ControlMessage]{FrameLimit: 1}}
	hb := &HeartbeatSession{peer: &osdPeer{limit: 1}}
	peer := smallPublicSession()
	bad := []cephmon.SubscribeItem{{}}
	limit := messenger.ErrLimitExceeded
	for _, tc := range []struct {
		name  string
		cause error
		send  func() error
	}{
		{"OSD/Subscribe", ceph.ErrDaemonClientContent, func() error { return os.Subscribe(ctx, bad) }},
		{"OSD/SendLog", ceph.ErrDaemonClientContent, func() error { return os.SendLog(ctx, nil) }},
		{"OSD/SendCommand", ceph.ErrDaemonClientContent, func() error { return os.SendCommand(ctx, 1, nil, nil) }},
		{"OSD/QueryMapVersion", ceph.ErrDaemonClientContent, func() error { return os.QueryMapVersion(ctx, 1, "invalid") }},
		{"MDS/Subscribe", ceph.ErrDaemonClientContent, func() error { return md.Subscribe(ctx, bad) }},
		{"MDS/SendLog", ceph.ErrDaemonClientContent, func() error { return md.SendLog(ctx, nil) }},
		{"MDS/SendCommand", ceph.ErrDaemonClientContent, func() error { return md.SendCommand(ctx, 1, nil, nil) }},
		{"MDS/QueryMapVersion", ceph.ErrDaemonClientContent, func() error { return md.QueryMapVersion(ctx, 1, "invalid") }},
		{"MGR/Subscribe", ceph.ErrDaemonClientContent, func() error { return mg.Subscribe(ctx, bad) }},
		{"MGR/SendLog", ceph.ErrDaemonClientContent, func() error { return mg.SendLog(ctx, nil) }},
		{"MGR/SendCommand", ceph.ErrDaemonClientContent, func() error { return mg.SendCommand(ctx, 1, nil, nil) }},
		{"MGR/QueryMapVersion", ceph.ErrDaemonClientContent, func() error { return mg.QueryMapVersion(ctx, 1, "invalid") }},
		{"OSD/SendBoot", cephosd.ErrOSDControlContent, func() error { return small.SendBoot(ctx, cephosd.OSDBoot{}) }},
		{"OSD/SendAlive", cephosd.ErrOSDControlContent, func() error { return small.SendAlive(ctx, cephosd.OSDAlive{}) }},
		{"OSD/SendFailure", cephosd.ErrOSDControlContent, func() error { return small.SendFailure(ctx, cephosd.OSDFailure{}) }},
		{"OSD/SendMarkMeDown", cephosd.ErrOSDControlContent, func() error { return small.SendMarkMeDown(ctx, cephosd.OSDMarkMeDown{}) }},
		{"OSD/SendMarkMeDead", cephosd.ErrOSDControlContent, func() error { return small.SendMarkMeDead(ctx, cephosd.OSDMarkMeDead{}) }},
		{"OSD/SendFull", cephosd.ErrOSDControlContent, func() error { return small.SendFull(ctx, cephosd.OSDFull{}) }},
		{"OSD/SendBeacon", cephosd.ErrOSDControlContent, func() error { return small.SendBeacon(ctx, cephosd.OSDBeacon{}) }},
		{"OSD/SendPGTemp", cephosd.ErrOSDControlContent, func() error { return small.SendPGTemp(ctx, cephosd.OSDPGTemp{}) }},
		{"OSD/SendPGCreated", cephosd.ErrOSDControlContent, func() error { return small.SendPGCreated(ctx, cephosd.OSDPGCreated{}) }},
		{"OSD/SendPGReadyToMerge", cephosd.ErrOSDControlContent, func() error { return small.SendPGReadyToMerge(ctx, cephosd.OSDPGReadyToMerge{}) }},
		{"OSD/GetPurgedSnaps", cephosd.ErrOSDControlContent, func() error { return small.GetPurgedSnaps(ctx, cephosd.MonGetPurgedSnaps{}) }},
		{"OSD/SendPing", cephosd.ErrOSDControlContent, func() error { return hb.SendPing(ctx, cephosd.OSDPing{}) }},
		{"OSD/SendWatchNotify", limit, func() error {
			return peer.SendWatchNotify(ctx, cephosd.WatchNotifyEvent{Missed: make([]cephosd.NotifyIdentity, 4096)})
		}},
		{"OSD/SendBackoff", cephosd.ErrOperation, func() error { return peer.SendBackoff(ctx, ClientBackoff{}) }},
		{"OSD/SendOSDMap", message.ErrFrame, func() error { return peer.SendOSDMap(ctx, MapShare{FullMaps: make([]cephmaps.OSDBlob, 4096)}) }},
		{"OSD/SendPGStats", cephosd.ErrOSDControlContent, func() error { return toMgr.SendPGStats(ctx, cephmgr.PGStatsData{}) }},
		{"Manager/SendOpen", limit, func() error { return toMgr.SendOpen(ctx, presence.ManagerOpen{Config: make([]byte, 4096)}) }},
		{"Manager/SendReport", ceph.ErrDaemonClientContent, func() error { return toMgr.SendReport(ctx, cephmgr.MgrDaemonReport{Packed: []byte{1}}) }},
		{"MDS/SendBeacon", mds.ErrBeaconIdentity, func() error { return md.SendBeacon(ctx, cephmds.Beacon{}) }},
		{"MDS/SendLoadTargets", cephmds.ErrDaemonControlContent, func() error { return md.SendLoadTargets(ctx, cephmds.LoadTargets{Targets: []int32{1, 1}}) }},
		{"MDS/SendRemoveSnaps", limit, func() error {
			return md.SendRemoveSnaps(ctx, cephmds.RemoveSnaps{Snaps: map[int32][]uint64{1: make([]uint64, 1024)}})
		}},
		{"MGR/SendBeacon", limit, func() error {
			return mg.SendBeacon(ctx, mgr.Beacon{Metadata: map[string]string{"a": strings.Repeat("x", 4096)}})
		}},
		{"MGR/SendReport", cephmgr.ErrMgrReportContent, func() error { return mg.SendReport(ctx, mgr.MonReport{}) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.send()
			if !errors.Is(err, tc.cause) || !errors.Is(err, messenger.ErrNotSent) || strings.Count(err.Error(), messenger.ErrNotSent.Error()) != 1 {
				t.Fatalf("want one not-sent marker and %v, got %v", tc.cause, err)
			}
		})
	}
}
