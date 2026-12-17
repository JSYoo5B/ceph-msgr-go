package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// mgrPeerMDSReceipt is the public receipt of the fixture control
// mgr-peer-mds (integration/fixture/mgr_peer_mds.go).
type mgrPeerMDSReceipt struct {
	Label      string `json:"label"`
	Capability string `json:"capability"`
	Admitted   bool   `json:"admitted"`
	Action     string `json:"action"`
	Filesystem string `json:"filesystem"`
	FSCID      int64  `json:"fscid"`
	MDS        []struct {
		Name  string `json:"name"`
		GID   uint64 `json:"gid"`
		Rank  int    `json:"rank"`
		State string `json:"state"`
	} `json:"mds"`
	Inject *struct {
		Value  uint64 `json:"value"`
		Code   int    `json:"code"`
		Output string `json:"output"`
	} `json:"inject"`
	Cleanup struct {
		Attempted         bool     `json:"attempted"`
		FilesystemsLeft   []string `json:"filesystems_left"`
		PoolsLeft         []string `json:"pools_left"`
		PoolDeletionAfter string   `json:"pool_deletion_after"`
		Containers        int      `json:"containers"`
		Confirmed         bool     `json:"confirmed"`
	} `json:"cleanup"`
	Error string `json:"error"`
}

// mgrPeerMDS requests one action of the control and returns its receipt.
func mgrPeerMDS(ctx context.Context, controlDir, label string, args ...string) (mgrPeerMDSReceipt, error) {
	var receipt mgrPeerMDSReceipt
	if err := testcluster.RequestControl(ctx, controlDir, "mgr-peer-mds", "mgr-peer-mds-completed", append([]string{label}, args...)...); err != nil {
		return receipt, err
	}
	data, err := os.ReadFile(filepath.Join(controlDir, "mgr-peer-mds.json"))
	if err != nil {
		return receipt, err
	}
	if err := json.Unmarshal(data, &receipt); err != nil || receipt.Label != label || receipt.Action != args[0] {
		return receipt, fmt.Errorf("MGR peer MDS receipt %s: %v %s", label, err, data)
	}
	return receipt, nil
}

// nativeFSMapMDS is one MDS of a native `fs dump` FSMap.
type nativeFSMapMDS struct {
	GID   uint64 `json:"gid"`
	Name  string `json:"name"`
	State string `json:"state"`
	Addrs struct {
		Addrvec []nativeMgrAddress `json:"addrvec"`
	} `json:"addrs"`
}

// fsMapMDS finds the MDS name of the filesystem fscid in a native `fs dump
// --format json`, with its GID, state and address vector.
func fsMapMDS(raw []byte, fscid int64, name string) (uint64, nativeFSMapMDS, error) {
	var dump struct {
		Epoch       uint64 `json:"epoch"`
		Filesystems []struct {
			ID     int64 `json:"id"`
			MDSMap struct {
				Info map[string]nativeFSMapMDS `json:"info"`
			} `json:"mdsmap"`
		} `json:"filesystems"`
	}
	if err := json.Unmarshal(raw, &dump); err != nil {
		return 0, nativeFSMapMDS{}, err
	}
	var found []nativeFSMapMDS
	for _, fs := range dump.Filesystems {
		if fs.ID != fscid {
			continue
		}
		for key, info := range fs.MDSMap.Info {
			if info.Name == name && key == "gid_"+strconv.FormatUint(info.GID, 10) {
				found = append(found, info)
			}
		}
	}
	if len(found) != 1 {
		return dump.Epoch, nativeFSMapMDS{}, fmt.Errorf("FSMap epoch %d has %d entries of mds.%s in filesystem %d", dump.Epoch, len(found), name, fscid)
	}
	return dump.Epoch, found[0], nil
}

// mdsPairSpec is a stock MDS's MGR client: an MDS messenger's default
// policy is lossy_client, and no MGR-specific policy is set (pinned
// src/ceph_mds.cc), so its CLIENT_IDENT is lossy without a cookie.
func mdsPairSpec(name string) pairSpec { return pairSpec{Who: "mds." + name, ClientFlags: "1"} }

// TestCephMgrMDSPeerResetIntegration determines whether a stock MDS receives
// SESSION_RESET while its MgrClient reconnects to stock MGRs, on the
// disposable one-OSD, two-MGR fixture with one owned filesystem (#141).
//
// Source prediction (pinned): the stock MGR gives MDS peers
// Policy::stateless_server (src/mgr/DaemonServer.cc), so its SERVER_IDENT to
// an MDS is lossy and carries no cookie; an MDS messenger's default policy
// is lossy_client (src/ceph_mds.cc sets policies only for MON, MDS and
// client peers), so its MGR client sends a lossy CLIENT_IDENT without a
// cookie, like the OSD's. A connector sends SESSION_RECONNECT only with a
// nonzero server cookie and accepts SESSION_RESET only in answer to it
// (src/msg/async/ProtocolV2.cc), so every reconnection is predicted to be a
// fresh lossy CLIENT_IDENT/SERVER_IDENT exchange. The test does not assume
// it: it requires the fresh exchange and the absence of resume events from
// the logs.
//
// Fixture: the control mgr-peer-mds creates an owned filesystem with one
// active stock MDS through the provider's cephfs.Start, and removes it again
// at the end with an independent check (filesystem and pools gone from the
// native listings, mon_allow_pool_delete false, the MDS container gone from
// the Docker engine). The MDS's own debug_ms 5 container log and the stock
// MGRs' logs are read by mgr-handshake-log, as in
// TestCephMgrPeerResetIntegration, for the MDS's msgr2 endpoint from the
// native FSMap and the active MGR's from the native MgrMap.
//
// Three faults, each bracketed by native `mgr dump` samples (epoch, active
// name, GID, address vector), and the MDS's FSMap GID and address read
// before and after every cell:
//
//   - transport cut, unchanged listener: the MDS's ms_inject_socket_failures,
//     set and cleared through its admin socket, shuts one of its sockets; the
//     cell requires the injection marker on a connection to the active MGR,
//     logged after the injection was requested and followed by a fault of
//     that connection, and an unchanged MgrMap
//   - active-GID change: `mgr fail` of the active MGR promotes the standby
//   - restarted listener: with the standby stopped and failed out, the
//     active MGR container restarts and MON promotes its new process
//
// For each, freshPair requires on the MDS's log, within one session of one
// connection lifetime of its latest process, CLIENT_IDENT (lossy, cookie 0),
// SERVER_IDENT from the expected GID (lossy, cookie 0), READY lossy and write
// attempts of MMgrOpen and MMgrReport, and on the MGR's log the same session
// by both global sequences and the receipt of that MMgrOpen and MMgrReport
// by sequence. Neither log may show any resume event (resumeKinds) for the
// pair across the run; one among events of connections whose peer the log
// never named makes the verdict inconclusive.
//
// Observer positive control (CRC rows), before the MDS starts: the native
// OSD reset specimen of TestCephMgrPeerResetIntegration (resetSpecimen), in
// which osd.0 decodes SESSION_RESET full=1 from a Go MGR acceptor and the
// same observer reports it. It runs first so that no MDS ever connects to
// the Go acceptor: MDS peers of the Go acceptor are not covered here. The
// healthy MDS pair of every cell is the observer's positive control for the
// MDS log itself. No native reset specimen on an MDS log exists: a stock MDS
// decoding SESSION_RESET would need a stateful MGR peer, which no stock MGR
// is. The secure row runs the MDS cells only.
//
// Pinned sources: ceph/ceph/blob/v20.2.4/src/ceph_mds.cc,
// ceph/ceph/blob/v20.2.4/src/mgr/DaemonServer.cc,
// ceph/ceph/blob/v20.2.4/src/mgr/MgrClient.cc,
// ceph/ceph/blob/v20.2.4/src/msg/async/ProtocolV2.cc and
// ceph/ceph/blob/v20.2.4/src/msg/async/AsyncConnection.cc.
//
//spec:reference MGR acceptor
//scenario:row mgr-peer-reset.aes.ip4.crc.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-mgrmdspeerreset key=aes service=aes mode=crc family=4 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 capabilities=mgr-daemon-control,mgr-peer-mds
//scenario:row mgr-peer-reset.aes256k.ip4.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-mgrmdspeerreset key=aes256k service=aes256k family=4 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 capabilities=mgr-daemon-control,mgr-peer-mds
//scenario:row mgr-peer-reset.aes.ip6.crc.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-mgrmdspeerreset key=aes service=aes mode=crc family=6 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 capabilities=mgr-daemon-control,mgr-peer-mds
//scenario:covers Messenger/CephX
//scenario:covers Daemon-to-daemon
//fixture:isolated adds and removes an owned MDS filesystem; fails over, stops and restarts the stock MGRs
func TestCephMgrMDSPeerResetIntegration(t *testing.T) {
	controlDir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if controlDir == "" || os.Getenv("CEPH_MSGR_TEST_MGR_COUNT") != "2" || os.Getenv("CEPH_MSGR_TEST_OSD") != "1" {
		t.Skip("requires the disposable one-OSD two-MGR fixture")
	}
	requireUsableFixture(t, controlDir)
	ctx, cancel := context.WithTimeout(context.Background(), 24*time.Minute)
	defer cancel()
	if _, admitted := mgrDaemonDump(t, ctx, controlDir, "mds-reset-admission"); !admitted {
		t.Skip("failing over the stock MGRs requires this test alone with fixture capability mgr-daemon-control")
	}
	answer, err := mgrPeerMDS(ctx, controlDir, "mds-admission", "admission")
	if err != nil {
		t.Fatal("MDS admission", err)
	}
	if !answer.Admitted {
		t.Skip("an owned MDS requires this test alone with fixture capability mgr-peer-mds")
	}
	base := integrationOptions(t)
	admin, err := control.Dial(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(admin)

	set := func(who, option, value string) {
		adminCommand(t, ctx, admin, map[string]any{"prefix": "config set", "who": who, "name": option, "value": value})
	}
	remove := func(ctx context.Context, who, option string) {
		adminCommand(t, ctx, admin, map[string]any{"prefix": "config rm", "who": who, "name": option})
	}
	set("mgr", "debug_ms", "5/5")
	set("osd.0", "debug_ms", "5/5")
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), time.Minute)
		defer stop()
		remove(cleanup, "mgr", "debug_ms")
		remove(cleanup, "osd.0", "debug_ms")
	}()
	time.Sleep(3 * time.Second)

	// The observer's positive control runs before any MDS exists.
	if base.ConnectionMode == messenger.CRCMode {
		resetSpecimen(t, ctx, controlDir, admin, base)
	} else {
		t.Log("reset specimen: not run in secure mode; statefulIdentListener rewrites CRC frames, and the secure specimen is daemon/mgr's TestCephMgrSecureResetSpecimenIntegration")
	}

	started, err := mgrPeerMDS(ctx, controlDir, "mds-start", "start")
	finished := false
	defer func() {
		if finished {
			return
		}
		cleanup, stop := context.WithTimeout(context.Background(), 4*time.Minute)
		defer stop()
		receipt, err := mgrPeerMDS(cleanup, controlDir, "mds-finish-deferred", "finish")
		if err != nil || receipt.Error != "" || !receipt.Cleanup.Confirmed {
			t.Errorf("owned filesystem cleanup: %v %+v", err, receipt)
		}
	}()
	if err != nil || started.Error != "" || len(started.MDS) != 1 || started.FSCID == 0 {
		t.Fatalf("owned filesystem with one MDS: %v %+v", err, started)
	}
	mdsName, mdsGID := started.MDS[0].Name, started.MDS[0].GID
	who := "mds." + mdsName
	t.Logf("owned filesystem %s (fscid %d) with %s GID %d %s", started.Filesystem, started.FSCID, who, mdsGID, started.MDS[0].State)
	set(who, "debug_ms", "5/5")
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), time.Minute)
		defer stop()
		// The control refuses an injection after finish; the injection was
		// already cleared then (the transport cut clears it itself).
		if !finished {
			if receipt, err := mgrPeerMDS(cleanup, controlDir, "mds-inject-cleanup", "inject", "0"); err != nil || receipt.Error != "" {
				t.Error("clear the MDS socket failure injection:", err, receipt.Error)
			}
		}
		remove(cleanup, who, "debug_ms")
	}()
	time.Sleep(3 * time.Second)

	fsMap := func(label string) (uint64, nativeFSMapMDS) {
		t.Helper()
		epoch, info, err := fsMapMDS(adminCommand(t, ctx, admin, map[string]any{"prefix": "fs dump", "format": "json"}), started.FSCID, mdsName)
		if err != nil {
			t.Fatal(label, err)
		}
		if info.GID != mdsGID || info.State != "up:active" {
			t.Fatalf("%s: %s is GID %d %s at FSMap epoch %d, not the started GID %d up:active", label, who, info.GID, info.State, epoch, mdsGID)
		}
		return epoch, info
	}
	_, info := fsMap("mds-endpoint")
	mdsEndpoint := v2Endpoint(t, info.Addrs.Addrvec)
	t.Logf("%s public msgr2 endpoint %s", who, mdsEndpoint)
	spec := mdsPairSpec(mdsName)
	inject := func(label string, period int) {
		t.Helper()
		receipt, err := mgrPeerMDS(ctx, controlDir, label, "inject", strconv.Itoa(period))
		if err != nil || receipt.Error != "" || receipt.Inject == nil || receipt.Inject.Code != 0 || receipt.Inject.Value != uint64(period) {
			t.Fatalf("%s socket failure injection %s: %v %+v", who, label, err, receipt)
		}
	}

	pairEndpoints := []string{}
	mgrNames := []string{}
	cell := func(label string, fault func(before nativeMgrDump) (nativeMgrDump, time.Time)) {
		t.Helper()
		before := waitMgrDump(t, ctx, controlDir, label+"-before", func(d nativeMgrDump) bool { return d.Available && d.ActiveGID != 0 })
		fsBefore, _ := fsMap(label + "-fsmap-before")
		after, since := fault(before)
		endpoint := v2Endpoint(t, after.ActiveAddrs.Addrvec)
		if !slices.Contains(pairEndpoints, endpoint) {
			pairEndpoints = append(pairEndpoints, endpoint)
		}
		if !slices.Contains(mgrNames, after.ActiveName) {
			mgrNames = append(mgrNames, after.ActiveName)
		}
		t.Logf("%s: MgrMap epoch %d active %s/%d at %s -> epoch %d active %s/%d at %s", label,
			before.Epoch, before.ActiveName, before.ActiveGID, v2Endpoint(t, before.ActiveAddrs.Addrvec), after.Epoch, after.ActiveName, after.ActiveGID, endpoint)
		deadline := time.Now().Add(3 * time.Minute)
		var pair pairSession
		for attempt := 1; ; attempt++ {
			mdsLog := mgrHandshakeLog(t, ctx, controlDir, fmt.Sprintf("%s-mds-%d", label, attempt), "mds", mdsName, endpoint)
			mgrLog := mgrHandshakeLog(t, ctx, controlDir, fmt.Sprintf("%s-mgr-%d", label, attempt), "mgr", after.ActiveName, mdsEndpoint)
			var err error
			if pair, err = freshPair(mdsLog, mgrLog, since, after.ActiveGID, spec); err == nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: no fresh %s session with %s/%d after the fault: %v; %s %v; mgr.%s %v", label, who, endpoint, after.ActiveGID, err, who, mdsLog.Events, after.ActiveName, mgrLog.Events)
			}
			time.Sleep(3 * time.Second)
		}
		for _, e := range pair.OSDEvents {
			t.Logf("%s %s %v", label, who, e)
		}
		for _, e := range pair.MGREvents {
			if e.Kind != "message_received" || e.Message == "mgropen" || e.Message == "mgrreport" {
				t.Logf("%s mgr.%s %v", label, after.ActiveName, e)
			}
		}
		fsAfter, _ := fsMap(label + "-fsmap-after")
		t.Logf("%s: %s connection %s and mgr.%s connection %s completed a fresh lossy exchange (both cookies 0) and the MGR received the MDS's MMgrOpen and MMgrReport; %s stayed GID %d at %s (FSMap epoch %d -> %d)", label, who, pair.OSDConn, after.ActiveName, pair.MGRConn, who, mdsGID, mdsEndpoint, fsBefore, fsAfter)
	}

	// 1. Transport cut with an unchanged listener.
	cell("mds-transport-cut", func(before nativeMgrDump) (nativeMgrDump, time.Time) {
		endpoint := v2Endpoint(t, before.ActiveAddrs.Addrvec)
		activated := time.Now().Truncate(time.Millisecond)
		inject("mds-transport-cut-on", 10)
		var cut time.Time
		for deadline := time.Now().Add(3 * time.Minute); ; {
			log := mgrHandshakeLog(t, ctx, controlDir, "mds-transport-cut-inject", "mds", mdsName, endpoint)
			if at, conn, ok := injectedCut(log, activated); ok {
				cut = at
				t.Logf("mds-transport-cut: socket failure injected on %s connection %s to %s at %s, then a fault on that connection", who, conn, endpoint, at.UTC().Format(time.RFC3339Nano))
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("mds-transport-cut: no injected socket failure followed by a fault on the", who, "connection to", endpoint, log.Events)
			}
			time.Sleep(2 * time.Second)
		}
		inject("mds-transport-cut-off", 0)
		after, _ := mgrDaemonDump(t, ctx, controlDir, "mds-transport-cut-after")
		if after.ActiveGID != before.ActiveGID || !sameAddrvec(after.ActiveAddrs.Addrvec, before.ActiveAddrs.Addrvec) {
			t.Fatalf("mds-transport-cut changed the MgrMap: %+v -> %+v", before, after)
		}
		return after, cut
	})

	stopped := map[string]bool{}
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 2*time.Minute)
		defer stop()
		for name, down := range stopped {
			if down {
				if err := testcluster.ControlDaemon(cleanup, controlDir, "start", "mgr", name); err != nil {
					t.Error("restart stock MGR", name, err)
				}
			}
		}
	}()

	// 2. Active-GID change: the standby takes over.
	cell("mds-active-change", func(before nativeMgrDump) (nativeMgrDump, time.Time) {
		if len(before.Standbys) == 0 {
			before = waitMgrDump(t, ctx, controlDir, "mds-active-change-standby", func(d nativeMgrDump) bool { return d.Available && len(d.Standbys) > 0 })
		}
		since := time.Now().Truncate(time.Millisecond)
		adminCommand(t, ctx, admin, map[string]any{"prefix": "mgr fail", "who": before.ActiveName})
		return waitMgrDump(t, ctx, controlDir, "mds-active-change-after", func(d nativeMgrDump) bool {
			return d.Available && d.ActiveGID != before.ActiveGID && d.ActiveName != before.ActiveName
		}), since
	})

	// 3. Restarted listener: the active MGR container restarts while the
	// other MGR is stopped and failed out.
	cell("mds-listener-restart", func(before nativeMgrDump) (nativeMgrDump, time.Time) {
		other := waitMgrDump(t, ctx, controlDir, "mds-listener-restart-standby", func(d nativeMgrDump) bool {
			return d.Available && d.ActiveGID == before.ActiveGID && len(d.Standbys) > 0
		}).Standbys[0].Name
		if err := testcluster.ControlDaemon(ctx, controlDir, "stop", "mgr", other); err != nil {
			t.Fatal("stop standby MGR", other, err)
		}
		stopped[other] = true
		adminCommand(t, ctx, admin, map[string]any{"prefix": "mgr fail", "who": other})
		waitMgrDump(t, ctx, controlDir, "mds-listener-restart-alone", func(d nativeMgrDump) bool { return len(d.Standbys) == 0 })
		if err := testcluster.ControlDaemon(ctx, controlDir, "stop", "mgr", before.ActiveName); err != nil {
			t.Fatal("stop active MGR", before.ActiveName, err)
		}
		stopped[before.ActiveName] = true
		since := time.Now().Truncate(time.Millisecond)
		if err := testcluster.ControlDaemon(ctx, controlDir, "start", "mgr", before.ActiveName); err != nil {
			t.Fatal("start active MGR", before.ActiveName, err)
		}
		stopped[before.ActiveName] = false
		after := waitMgrDump(t, ctx, controlDir, "mds-listener-restart-after", func(d nativeMgrDump) bool {
			return d.Available && d.ActiveName == before.ActiveName && d.ActiveGID != before.ActiveGID
		})
		if err := testcluster.ControlDaemon(ctx, controlDir, "start", "mgr", other); err != nil {
			t.Fatal("restart standby MGR", other, err)
		}
		stopped[other] = false
		return after, since
	})

	// No resume event anywhere in either log of the MDS pair, and none on a
	// connection whose peer the log never named.
	mdsLog := mgrHandshakeLog(t, ctx, controlDir, "stock-mds-all", "mds", mdsName, pairEndpoints...)
	unnamed := mdsLog.absent(t, "stock MDS pair", resumeKinds...)
	for _, name := range mgrNames {
		mgrLog := mgrHandshakeLog(t, ctx, controlDir, "stock-mgr-mds-all-"+name, "mgr", name, mdsEndpoint)
		n := mgrLog.absent(t, "stock MDS pair", resumeKinds...)
		t.Logf("mgr.%s: %d processes, %d identification exchanges with %s, no resume event; %d events on connections that never named a peer, none of a resume kind", name, len(mgrLog.Processes), len(mgrLog.kinds("client_ident_received")), who, n)
	}
	t.Logf("stock MDS pair: %s (%d processes in its log) attempted %d CLIENT_IDENTs to MGR endpoints %v and logged no SESSION_RECONNECT, SESSION_RESET or retry; %d unattributed %s events, none of a resume kind", who, len(mdsLog.Processes), len(mdsLog.kinds("client_ident_sent")), pairEndpoints, unnamed, who)

	finished = true
	cleanup, stop := context.WithTimeout(context.Background(), 4*time.Minute)
	defer stop()
	receipt, err := mgrPeerMDS(cleanup, controlDir, "mds-finish", "finish")
	if err != nil || receipt.Error != "" || !receipt.Cleanup.Confirmed {
		t.Fatalf("owned filesystem cleanup: %v %+v", err, receipt)
	}
	t.Logf("owned filesystem removed: filesystems left %v, pools left %v, mon_allow_pool_delete %s, %d MDS container(s) confirmed gone", receipt.Cleanup.FilesystemsLeft, receipt.Cleanup.PoolsLeft, receipt.Cleanup.PoolDeletionAfter, receipt.Cleanup.Containers)
}

// TestFSMapMDSReadsOneDaemonOfTheFilesystem: the MDS is taken from its
// filesystem's info by name and GID key; another filesystem's daemon of the
// same name, a missing daemon and a key that does not match the GID are not.
func TestFSMapMDSReadsOneDaemonOfTheFilesystem(t *testing.T) {
	dump := func(fscid int64, key string, gid uint64, name string) string {
		return fmt.Sprintf(`{"id":%d,"mdsmap":{"info":{%q:{"gid":%d,"name":%q,"state":"up:active","addrs":{"addrvec":[{"type":"v2","addr":"10.0.0.5:6800","nonce":77},{"type":"v1","addr":"10.0.0.5:6801","nonce":77}]}}}}}`, fscid, key, gid, name)
	}
	raw := `{"epoch":9,"filesystems":[` + dump(1, "gid_100", 100, "x") + `,` + dump(2, "gid_4321", 4321, "a") + `]}`
	epoch, info, err := fsMapMDS([]byte(raw), 2, "a")
	if err != nil || epoch != 9 || info.GID != 4321 || info.State != "up:active" || len(info.Addrs.Addrvec) != 2 || info.Addrs.Addrvec[0] != (nativeMgrAddress{Type: "v2", Addr: "10.0.0.5:6800", Nonce: 77}) {
		t.Fatal("MDS of filesystem 2:", epoch, info, err)
	}
	for name, c := range map[string]struct {
		raw   string
		fscid int64
		mds   string
	}{
		"other filesystem": {raw, 1, "a"},
		"missing daemon":   {raw, 2, "b"},
		"key mismatch":     {`{"epoch":9,"filesystems":[` + dump(2, "gid_1", 4321, "a") + `]}`, 2, "a"},
		"malformed":        {`{"filesystems":`, 2, "a"},
	} {
		if _, _, err := fsMapMDS([]byte(c.raw), c.fscid, c.mds); err == nil {
			t.Error(name, "accepted")
		}
	}
}

// TestFreshPairAcceptsTheMDSIdentification: the MDS's MGR client is lossy
// without a cookie, like the OSD's; a CLIENT_IDENT that is not lossy or
// carries a cookie is not the predicted MDS identification, and the error
// names the MDS.
func TestFreshPairAcceptsTheMDSIdentification(t *testing.T) {
	since := time.Date(2026, 11, 20, 0, 0, 0, 0, time.UTC)
	mds, mgr := pairLogs(nil, nil, true)
	mds.Daemon = "mds.a"
	if _, err := freshPair(mds, mgr, since, 4167, mdsPairSpec("a")); err != nil {
		t.Error("lossy MDS session rejected:", err)
	}
	for name, change := range map[string]func(*handshakeLog, *handshakeLog){
		"cookie":       func(c, m *handshakeLog) { c.Events[0].Cookie, m.Events[0].Cookie = "k1", "k1" },
		"not lossy":    func(c, m *handshakeLog) { c.Events[0].Flags, m.Events[0].Flags = "0", "0" },
		"no MMgrOpen":  func(c, _ *handshakeLog) { c.Events = slices.Delete(c.Events, 3, 4) },
		"other gid":    func(c, _ *handshakeLog) { c.Events[1].GID = "1" },
		"stateful ack": func(c, _ *handshakeLog) { c.Events[2].Lossy = "0" },
	} {
		mds, mgr := pairLogs(nil, nil, true)
		change(&mds, &mgr)
		_, err := freshPair(mds, mgr, since, 4167, mdsPairSpec("a"))
		if err == nil {
			t.Error(name, "accepted as the MDS's fresh session")
		} else if !strings.Contains(err.Error(), "mds.a") {
			t.Error(name, "error does not name the MDS:", err)
		}
	}
}
