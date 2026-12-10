package integration_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/cephmsgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

const cephFSMirrorTestSelector = "^TestCephCephFSMirrorPathRecoveryIntegration$"

// cephFSMirrorCheckpoint names the two checkpoints of the fixture's
// mirrored directory and the window over which the cut daemon is sampled.
const (
	cephFSMirrorFirst     = "c1"
	cephFSMirrorSecond    = "c2"
	cephFSMirrorDirectory = "/msgr-mirror"
	cephFSMirrorWindow    = 45.0
	cephFSMirrorMinSample = 4
)

type cephFSMirrorSnap struct {
	ID   uint64 `json:"id"`
	Name string `json:"name"`
}

type cephFSMirrorFile struct {
	Name   string `json:"name"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

type cephFSMirrorListing struct {
	Present  bool               `json:"present"`
	ID       uint64             `json:"id"`
	Metadata map[string]string  `json:"metadata"`
	Files    []cephFSMirrorFile `json:"files"`
}

type cephFSMirrorStatus struct {
	At           float64           `json:"seconds"`
	Error        string            `json:"error"`
	Ready        bool              `json:"ready"`
	MappingState string            `json:"mapping_state"`
	InstanceID   string            `json:"instance_id"`
	Daemon       string            `json:"daemon"`
	PeerID       string            `json:"peer_id"`
	State        string            `json:"state"`
	Failure      string            `json:"failure_reason"`
	Current      *cephFSMirrorSnap `json:"current_syncing_snap"`
	LastSynced   *cephFSMirrorSnap `json:"last_synced_snap"`
	SnapsSynced  uint64            `json:"snaps_synced"`
}

// String prints the status with its snapshots, for failure messages.
func (s cephFSMirrorStatus) String() string {
	raw, err := json.Marshal(s)
	if err != nil {
		return err.Error()
	}
	return string(raw)
}

type cephFSMirrorReceipt struct {
	Schema       int    `json:"schema_version"`
	Selector     string `json:"selector"`
	Phase        string `json:"phase"`
	Error        string `json:"error"`
	CephImage    string `json:"ceph_image"`
	NetemImage   string `json:"netem_image"`
	NetemImageID string `json:"netem_image_id"`
	Directory    string `json:"directory"`
	Source       struct {
		FSID         string `json:"fsid"`
		Network      string `json:"network"`
		OSD          int    `json:"osd"`
		Filesystem   string `json:"filesystem"`
		FilesystemID int64  `json:"filesystem_id"`
	} `json:"source"`
	Destination struct {
		FSID         string `json:"fsid"`
		Network      string `json:"network"`
		Monitors     int    `json:"monitors"`
		OSDs         int    `json:"osds"`
		Filesystem   string `json:"filesystem"`
		FilesystemID int64  `json:"filesystem_id"`
	} `json:"destination"`
	Mirror struct {
		Daemons       int    `json:"daemons"`
		Daemon        string `json:"daemon"`
		SourceEntity  string `json:"source_client_entity"`
		PeerID        string `json:"peer_id"`
		InstanceID    string `json:"instance_id"`
		DaemonAddress string `json:"daemon_source_address"`
	} `json:"mirror"`
	Initial struct {
		Checkpoint  cephFSMirrorSnap      `json:"checkpoint"`
		SyncSeconds float64               `json:"sync_seconds"`
		Status      cephFSMirrorStatus    `json:"status"`
		Source      cephFSMirrorListing   `json:"source_snapshot"`
		Destination cephFSMirrorListing   `json:"destination_snapshot"`
		Sessions    []rbdMirrorSession    `json:"source_osd_sessions"`
		MonSessions []rbdMirrorMonSession `json:"source_mon_sessions"`
	} `json:"initial"`
	Cut struct {
		Peer             string               `json:"peer"`
		HelperContainers int                  `json:"helper_containers"`
		Applied          bool                 `json:"applied"`
		Loss             float64              `json:"loss"`
		Drops            uint64               `json:"drops"`
		Checkpoint       cephFSMirrorSnap     `json:"checkpoint"`
		WindowSeconds    float64              `json:"window_seconds"`
		SampleSeconds    float64              `json:"sample_seconds"`
		Samples          []cephFSMirrorStatus `json:"samples"`
		Source           cephFSMirrorListing  `json:"source_snapshot"`
		Destination      cephFSMirrorListing  `json:"destination_snapshot"`
		Sessions         []rbdMirrorSession   `json:"source_osd_sessions"`
		Blocklist        []string             `json:"daemon_blocklist"`
	} `json:"cut"`
	Restore struct {
		DropsBeforeRestore uint64              `json:"drops_before_restore"`
		Restored           bool                `json:"restored"`
		StatusAfter        string              `json:"lease_status_after_restore"`
		HelperContainers   int                 `json:"helper_containers_after_restore"`
		CatchUpSeconds     float64             `json:"catch_up_seconds"`
		Status             cephFSMirrorStatus  `json:"status"`
		Source             cephFSMirrorListing `json:"source_snapshot"`
		Destination        cephFSMirrorListing `json:"destination_snapshot"`
		EarlierDestination cephFSMirrorListing `json:"earlier_destination_snapshot"`
		Sessions           []rbdMirrorSession  `json:"source_osd_sessions"`
		Blocklist          []string            `json:"daemon_blocklist"`
	} `json:"restore"`
	Cleanup struct {
		Attempted        bool     `json:"attempted"`
		PeerRemoved      bool     `json:"peer_removed"`
		PeersAfter       []string `json:"peers_after"`
		Containers       int      `json:"containers"`
		Confirmed        bool     `json:"confirmed"`
		Network          bool     `json:"destination_network_removed"`
		SourceFilesystem bool     `json:"source_filesystem_removed"`
	} `json:"cleanup"`
}

// cephFSMirrorFiles restates the fixture's native writes: payload.bin is
// rbdMirrorPayload's 4 MiB with seed 17, and at the second checkpoint its
// 1 MiB at 2 MiB is rewritten with seed 99; checkpoint.txt names the
// checkpoint. The digests are derived here, not read from the fixture.
func cephFSMirrorFiles(checkpoint string) []cephFSMirrorFile {
	payload := rbdMirrorPayload(4<<20, 17)
	if checkpoint == cephFSMirrorSecond {
		copy(payload[2<<20:], rbdMirrorPayload(1<<20, 99))
	}
	marker := []byte(checkpoint + "\n")
	return []cephFSMirrorFile{
		{Name: "checkpoint.txt", Size: int64(len(marker)), SHA256: fmt.Sprintf("%x", sha256.Sum256(marker))},
		{Name: "payload.bin", Size: int64(len(payload)), SHA256: fmt.Sprintf("%x", sha256.Sum256(payload))},
	}
}

// cephFSMirrorSnapshotHolds requires a present native snapshot listing with
// exactly the files of checkpoint; on the destination, primaryID is the
// source snapshot ID the daemon recorded as the snapshot's primary_snap_id
// metadata (tools/cephfs_mirror/PeerReplayer.cc at v20.2.4).
func cephFSMirrorSnapshotHolds(side string, listing cephFSMirrorListing, checkpoint string, primaryID uint64) error {
	if !listing.Present || listing.ID == 0 || !slices.Equal(listing.Files, cephFSMirrorFiles(checkpoint)) {
		return fmt.Errorf("%s snapshot %s does not hold the %s files: %+v", side, checkpoint, checkpoint, listing)
	}
	if primaryID != 0 && listing.Metadata["primary_snap_id"] != strconv.FormatUint(primaryID, 10) {
		return fmt.Errorf("%s snapshot %s names primary snapshot %q, want %d", side, checkpoint, listing.Metadata["primary_snap_id"], primaryID)
	}
	return nil
}

// cephFSMirrorWitness returns the source OSD sessions from the daemon's
// address whose nonzero GlobalID a source MON session of the daemon's source
// CephX entity carries: the address alone does not attribute a session.
func cephFSMirrorWitness(osd []rbdMirrorSession, mons []rbdMirrorMonSession, address, entity string) []rbdMirrorSession {
	if address == "" || entity == "" {
		return nil
	}
	ids := map[uint64]bool{}
	for _, session := range mons {
		if session.Entity == entity && session.GlobalID != 0 {
			ids[session.GlobalID] = true
		}
	}
	var witness []rbdMirrorSession
	fromAddress, _ := rbdMirrorSessionFor(osd, address, 0)
	for _, session := range fromAddress {
		if ids[session.GlobalID] {
			witness = append(witness, session)
		}
	}
	return witness
}

// judgeCephFSMirrorStart: two independent clusters and filesystems, one
// daemon whose OSD session to the source is attributed through the source
// MONs, and the first checkpoint synced without a fault, its bytes the
// derived c1 files on both sides, faster than the cut window.
func judgeCephFSMirrorStart(r cephFSMirrorReceipt, sourceFSID string, osd int) error {
	if r.Schema != 1 || r.Selector != cephFSMirrorTestSelector || r.CephImage == "" || r.NetemImage == "" || r.Directory != cephFSMirrorDirectory {
		return fmt.Errorf("receipt provenance: %+v", r)
	}
	if r.Source.FSID != sourceFSID || r.Source.OSD != osd || r.Source.Network == "" || r.Source.FilesystemID <= 0 || r.Destination.FSID == "" || r.Destination.FSID == r.Source.FSID ||
		r.Destination.Network == r.Source.Network || r.Destination.Monitors != 1 || r.Destination.OSDs != 1 || r.Destination.FilesystemID <= 0 || r.Source.Filesystem == r.Destination.Filesystem {
		return fmt.Errorf("source and destination identities: source %+v destination %+v", r.Source, r.Destination)
	}
	if r.Mirror.Daemons != 1 || r.Mirror.Daemon == "" || r.Mirror.SourceEntity == "" || r.Mirror.PeerID == "" || r.Mirror.InstanceID == "" || r.Mirror.DaemonAddress == "" {
		return fmt.Errorf("mirror identities: %+v", r.Mirror)
	}
	first, status := r.Initial.Checkpoint, r.Initial.Status
	if first.ID == 0 || first.Name != cephFSMirrorFirst || status.Error != "" || !status.Ready || status.LastSynced == nil || *status.LastSynced != first ||
		status.SnapsSynced == 0 || status.PeerID != r.Mirror.PeerID || status.Daemon != r.Mirror.Daemon {
		return fmt.Errorf("first checkpoint %+v not synced: %+v", first, status)
	}
	if r.Initial.SyncSeconds <= 0 || r.Initial.SyncSeconds >= cephFSMirrorWindow {
		return fmt.Errorf("the unfaulted checkpoint synced in %.1fs, not within the %.0fs cut window", r.Initial.SyncSeconds, cephFSMirrorWindow)
	}
	if r.Initial.Source.ID != first.ID {
		return fmt.Errorf("source snapshot %s has ID %d, the checkpoint %d", first.Name, r.Initial.Source.ID, first.ID)
	}
	if err := errors.Join(cephFSMirrorSnapshotHolds("source", r.Initial.Source, cephFSMirrorFirst, 0),
		cephFSMirrorSnapshotHolds("destination", r.Initial.Destination, cephFSMirrorFirst, first.ID)); err != nil {
		return err
	}
	if len(cephFSMirrorWitness(r.Initial.Sessions, r.Initial.MonSessions, r.Mirror.DaemonAddress, r.Mirror.SourceEntity)) == 0 {
		return fmt.Errorf("no source OSD session from %s has the GlobalID of a %s MON session: OSD %+v MON %+v", r.Mirror.DaemonAddress, r.Mirror.SourceEntity, r.Initial.Sessions, r.Initial.MonSessions)
	}
	return nil
}

// judgeCephFSMirrorCut: the lease dropped packets on the source OSD's path
// to the daemon and nowhere else. During the window the daemon took up the
// second checkpoint and kept it unsynced, then the source MGR's mirroring
// module, whose notifies the daemon could no longer acknowledge, dropped the
// daemon's instance (the directory stalled, with no owner) and blocklisted
// its address (pybind/mgr/mirroring/fs/notify.py and snapshot_mirror.py at
// v20.2.4). No sample reports the second checkpoint synced and the
// destination has no snapshot of it, while the source holds the derived c2
// files; the daemon and the Go session (goID) still hold their source OSD
// sessions.
func judgeCephFSMirrorCut(r cephFSMirrorReceipt, goID uint64) error {
	cut := r.Cut
	if !cut.Applied || cut.Loss != 100 || cut.Drops == 0 || cut.HelperContainers == 0 || cut.Peer != r.Mirror.DaemonAddress || r.NetemImageID == "" {
		return fmt.Errorf("directed fault: %+v", cut)
	}
	second := cut.Checkpoint
	if second.ID == 0 || second.Name != cephFSMirrorSecond || second.ID == r.Initial.Checkpoint.ID || cut.Source.ID != second.ID {
		return fmt.Errorf("second checkpoint: %+v, source listing ID %d", second, cut.Source.ID)
	}
	if err := cephFSMirrorSnapshotHolds("source", cut.Source, cephFSMirrorSecond, 0); err != nil {
		return err
	}
	if cut.Destination.Present {
		return fmt.Errorf("destination has snapshot %s during the cut: %+v", second.Name, cut.Destination)
	}
	if cut.WindowSeconds != cephFSMirrorWindow || cut.SampleSeconds < cephFSMirrorWindow {
		return fmt.Errorf("cut sampled for %.1fs of a %.0fs window", cut.SampleSeconds, cut.WindowSeconds)
	}
	read, last, syncing := 0, cephFSMirrorStatus{}, false
	for _, sample := range cut.Samples {
		if sample.Error != "" {
			continue
		}
		read++
		last = sample
		if sample.PeerID != r.Mirror.PeerID || sample.LastSynced != nil && *sample.LastSynced == second {
			return fmt.Errorf("the cut daemon reports the second checkpoint synced or another peer: %+v", sample)
		}
		if !sample.Ready {
			continue
		}
		if sample.LastSynced == nil || *sample.LastSynced != r.Initial.Checkpoint || sample.InstanceID != r.Initial.Status.InstanceID || sample.SnapsSynced != r.Initial.Status.SnapsSynced {
			return fmt.Errorf("the cut daemon reports another synced state: %+v, before %+v", sample, r.Initial.Status)
		}
		if sample.State == "syncing" && sample.Current != nil && *sample.Current == second {
			syncing = true
		}
	}
	if read < cephFSMirrorMinSample || last.At < cephFSMirrorWindow {
		return fmt.Errorf("%d readable samples up to %.1fs during the cut: %+v", read, last.At, cut.Samples)
	}
	if !syncing {
		return fmt.Errorf("no sample shows the daemon syncing %+v during the cut: %+v", second, cut.Samples)
	}
	if last.Ready || last.MappingState != "stalled" || last.Daemon != "" || len(cut.Blocklist) == 0 {
		return fmt.Errorf("the source MGR did not drop the cut daemon's instance: last sample %+v, blocklist %v", last, cut.Blocklist)
	}
	fromDaemon, _ := rbdMirrorSessionFor(cut.Sessions, cut.Peer, 0)
	_, goSessions := rbdMirrorSessionFor(cut.Sessions, "", goID)
	if len(fromDaemon) == 0 || goID == 0 || len(goSessions) == 0 {
		return fmt.Errorf("source OSD sessions during the cut: daemon %+v Go %d in %+v", fromDaemon, goID, cut.Sessions)
	}
	for _, session := range goSessions {
		if session.Address == cut.Peer || session.State != "READY" || !session.Connected {
			return fmt.Errorf("Go session to the source OSD during the cut: %+v, peer %s", session, cut.Peer)
		}
	}
	return nil
}

// judgeCephFSMirrorRestore: the lease was restored once with its helper
// gone, a new instance of the daemon then reports exactly the second
// checkpoint synced, and
// the destination's snapshot of it holds the derived c2 files, names the
// source snapshot as its primary and differs from the first checkpoint's,
// which the destination still holds.
func judgeCephFSMirrorRestore(r cephFSMirrorReceipt) error {
	restore := r.Restore
	if restore.DropsBeforeRestore < r.Cut.Drops || !restore.Restored || restore.StatusAfter == "" || restore.HelperContainers != 0 {
		return fmt.Errorf("fault restoration: %+v", restore)
	}
	second, status := r.Cut.Checkpoint, restore.Status
	if status.Error != "" || !status.Ready || status.LastSynced == nil || *status.LastSynced != second || status.PeerID != r.Mirror.PeerID {
		return fmt.Errorf("second checkpoint %+v not synced after the restore: %+v", second, status)
	}
	// The MGR blocklisted the cut instance, and cephfs-mirror restarts a
	// blocklisted filesystem mirror after
	// cephfs_mirror_restart_mirror_on_blocklist_interval (30 s;
	// tools/cephfs_mirror/Mirror.cc at v20.2.4), so a new instance of the
	// same daemon reports the checkpoint. Its counters start again, and a
	// new replayer takes its last synced snapshot from the destination's
	// snapshots (PeerReplayer.cc), so its snaps_synced is not judged: the
	// destination's own snapshot below is the evidence of the copy.
	if status.InstanceID == "" || status.InstanceID == r.Initial.Status.InstanceID || status.Daemon != r.Mirror.Daemon {
		return fmt.Errorf("the second checkpoint was not synced by a new instance of the daemon: %+v, before %+v", status, r.Initial.Status)
	}
	if restore.Source.ID != second.ID {
		return fmt.Errorf("source snapshot %s has ID %d after the restore, the checkpoint %d", second.Name, restore.Source.ID, second.ID)
	}
	if slices.Equal(cephFSMirrorFiles(cephFSMirrorFirst), cephFSMirrorFiles(cephFSMirrorSecond)) {
		return errors.New("the two checkpoints are indistinguishable")
	}
	if slices.Equal(restore.Destination.Files, restore.EarlierDestination.Files) {
		return fmt.Errorf("destination snapshots %s and %s hold the same files", cephFSMirrorFirst, cephFSMirrorSecond)
	}
	if err := errors.Join(cephFSMirrorSnapshotHolds("source", restore.Source, cephFSMirrorSecond, 0),
		cephFSMirrorSnapshotHolds("destination", restore.Destination, cephFSMirrorSecond, second.ID),
		cephFSMirrorSnapshotHolds("destination", restore.EarlierDestination, cephFSMirrorFirst, r.Initial.Checkpoint.ID)); err != nil {
		return err
	}
	if fromDaemon, _ := rbdMirrorSessionFor(restore.Sessions, r.Cut.Peer, 0); len(fromDaemon) == 0 {
		return fmt.Errorf("no source OSD session from the daemon after the restore: %+v", restore.Sessions)
	}
	return nil
}

// judgeCephFSMirrorCleanup: the peer, the daemon, the destination cluster and
// network and the source filesystem with its pools are gone, confirmed
// through the Docker engine and the source cluster's listings.
func judgeCephFSMirrorCleanup(r cephFSMirrorReceipt) error {
	c := r.Cleanup
	if !c.Attempted || !c.PeerRemoved || len(c.PeersAfter) != 0 || c.Containers == 0 || !c.Network || !c.SourceFilesystem || !c.Confirmed {
		return fmt.Errorf("CephFS mirror cleanup: %+v", c)
	}
	return nil
}

// TestCephCephFSMirrorPathRecoveryIntegration is the local CephFS
// snapshot-mirror checkpoint (issue #14, task T3), the counterpart of
// TestCephRBDMirrorPathRecoveryIntegration. The fixture's single-BlueStore
// cluster is the source: the fixture creates an owned filesystem on it,
// starts an owned destination cluster with its own filesystem, and one
// native cephfs-mirror daemon through the fixture provider's released
// cephfs/mirror recipe, mirroring one directory. A first checkpoint syncs
// without a fault. One directed fault then drops only the packets that the
// source OSD sends to the daemon's source-network address; while it holds,
// the source changes natively through the same OSD and a second checkpoint
// is taken, the daemon takes it up but does not report it synced and the
// destination has no snapshot of it, and this Go client's own session to the
// same OSD still reads the native oracle object. Because the same OSD carries
// the source MGR's one-second notifies, which the daemon can no longer
// acknowledge, the MGR's mirroring module drops the daemon's instance after
// 30 seconds, leaves the directory stalled and blocklists the instance's
// address. After the one restore a new instance of the same daemon reports
// exactly the second checkpoint synced and the destination's snapshot holds
// its bytes and names the source snapshot as its primary.
//
// The product implements no mirroring and no CephFS client of the mirror's
// kind: the mirror is a stock native daemon, its status and the snapshot
// bytes are native observations (the daemon's peer status through the
// provider, libcephfs listings on both clusters), and the Go session is
// only the control that attributes the fault to one peer path. Attribution
// relies on native session state, netem counters and mirror status; the
// encrypted daemon-to-OSD frames are not captured. Only this one profile,
// outbound loss from the source OSD once, is exercised: the MDS and MON
// paths of the daemon, the destination path, IPv6, CRC mode and several
// daemons are not.
//
//scenario:row cephfs-mirror.aes256k.ip4.container.osd-store-bluestore.osd-replicas-1.osd-profile-legacy-v6.t-cephfsmirrorpathrecovery key=aes256k service=aes256k family=4 stress= runtime=container osd=1 osd_store=bluestore osd_replicas=1 osd_profile=legacy-v6 capabilities=cephfs-mirror
//scenario:covers Service-induced paths
//fixture:isolated creates and removes an owned source filesystem and mirror peer; starts mirror and destination containers
func TestCephCephFSMirrorPathRecoveryIntegration(t *testing.T) {
	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if os.Getenv("CEPH_MSGR_TEST_OSD") != "1" || os.Getenv("CEPH_MSGR_TEST_OSD_REPLICAS") != "1" || dir == "" {
		t.Skip("requires the single-OSD fixture")
	}
	// Below the suite's 30 min -test.timeout with the 5 min cleanup.
	ctx, cancel := context.WithTimeout(context.Background(), 24*time.Minute)
	defer cancel()
	admission, stop := context.WithTimeout(ctx, time.Minute)
	err := testcluster.RequestControl(admission, dir, "cephfs-mirror", "cephfs-mirror-completed", "admission")
	stop()
	if err != nil {
		t.Fatal("CephFS mirror admission:", err)
	}
	var answer struct {
		Capability string `json:"capability"`
		Admitted   bool   `json:"admitted"`
	}
	raw, err := os.ReadFile(filepath.Join(dir, "cephfs-mirror-admission.json"))
	if err != nil || json.Unmarshal(raw, &answer) != nil || answer.Capability != "cephfs-mirror" {
		t.Fatal("CephFS mirror admission receipt:", err, string(raw))
	}
	if !answer.Admitted {
		t.Skip("requires capability cephfs-mirror")
	}
	c, _, oracle, data := osdFixture(t)

	var r cephFSMirrorReceipt
	read := func() {
		t.Helper()
		raw, err := os.ReadFile(filepath.Join(dir, "cephfs-mirror-receipt.json"))
		if err != nil || len(raw) > 1<<20 {
			t.Fatal("bounded CephFS mirror receipt", err)
		}
		r = cephFSMirrorReceipt{}
		if err := json.Unmarshal(raw, &r); err != nil {
			t.Fatal("decode CephFS mirror receipt", err)
		}
	}
	step := func(action string, budget time.Duration) {
		t.Helper()
		call, stop := context.WithTimeout(ctx, budget)
		err := testcluster.RequestControl(call, dir, "cephfs-mirror", "cephfs-mirror-completed", action)
		stop()
		if err != nil {
			t.Fatal("CephFS mirror", action, err)
		}
		read()
		if r.Error != "" || r.Phase != action {
			t.Fatalf("CephFS mirror %s: phase %q error %q", action, r.Phase, r.Error)
		}
	}
	summary := map[string]any{"selector": cephFSMirrorTestSelector}
	started := false
	t.Cleanup(func() {
		if started && !r.Cleanup.Attempted {
			// A fresh bound: cancellation of the test's context does not
			// skip the owned cleanup.
			cleanup, stop := context.WithTimeout(context.Background(), 6*time.Minute)
			err := testcluster.RequestControl(cleanup, dir, "cephfs-mirror", "cephfs-mirror-completed", "finish")
			stop()
			if err != nil {
				t.Error("CephFS mirror cleanup", err)
			}
		}
		raw, err := json.MarshalIndent(summary, "", "  ")
		if err == nil {
			err = testcluster.WritePublicEvidence(filepath.Join(dir, "cephfs-mirror-results.json"), append(raw, '\n'))
		}
		if err != nil {
			t.Error("CephFS mirror results", err)
		}
	})

	started = true
	step("start", 13*time.Minute)
	if err := judgeCephFSMirrorStart(r, c.Snapshot().FSID.String(), int(oracle.ID)); err != nil {
		t.Fatal(err)
	}
	summary["initial_sync_seconds"] = r.Initial.SyncSeconds

	// The Go session to the same source OSD exists before the fault.
	o, err := cephmsgr.OpenOSD(ctx, c, cephmsgr.OSDTarget{ID: oracle.ID, Address: oracle.Address})
	if err != nil {
		t.Fatal("source OSD session", err)
	}
	readOracle := func(label string) cephmsgr.OSDReply {
		t.Helper()
		call, stop := context.WithTimeout(ctx, 20*time.Second)
		defer stop()
		reply, err := o.Request(call, osdObjectRequest(oracle, cephmsgr.OSDOperation{Code: cephmsgr.OSDStat}, cephmsgr.OSDOperation{Code: cephmsgr.OSDRead, Length: oracle.Size}))
		if err != nil {
			t.Fatal(label, "Go read", err)
		}
		checkOSDMetadata(t, reply, oracle)
		if len(reply.Operations) != 2 || reply.Operations[1].Result != 0 || !bytes.Equal(reply.Operations[1].Data, data) {
			t.Fatal(label, "Go read differs from the native oracle bytes", reply.Operations)
		}
		return reply
	}
	baseline := readOracle("before the fault")
	goID := baseline.Submission.GlobalID
	summary["go_global_id_nonzero"] = goID != 0

	step("cut", 4*time.Minute)
	if err := judgeCephFSMirrorCut(r, goID); err != nil {
		t.Fatal(err)
	}
	// The same OSD keeps serving this Go session while it drops every
	// packet it sends to the daemon.
	during := readOracle("during the fault")
	if during.Submission.GlobalID != goID || during.Transaction <= baseline.Transaction {
		t.Fatal("Go read during the fault used another session", during.Submission, baseline.Submission)
	}

	step("restore", 8*time.Minute)
	if err := judgeCephFSMirrorRestore(r); err != nil {
		t.Fatal(err)
	}

	step("finish", 6*time.Minute)
	if err := judgeCephFSMirrorCleanup(r); err != nil {
		t.Fatal(err)
	}
	summary["phase"], summary["netem_image_id"], summary["drops"] = r.Phase, r.NetemImageID, r.Restore.DropsBeforeRestore
	summary["cut_samples"], summary["catch_up_seconds"], summary["owned_containers_removed"] = len(r.Cut.Samples), r.Restore.CatchUpSeconds, r.Cleanup.Containers
	summary["cut_blocklisted"], summary["restored_instance_changed"], summary["restored_snaps_synced"] = len(r.Cut.Blocklist) != 0, r.Restore.Status.InstanceID != r.Initial.Status.InstanceID, r.Restore.Status.SnapsSynced
	t.Logf("CEPHFS_MIRROR_PATH_RECOVERY source=%s destination=%s osd.%d dropped %d packets to cephfs-mirror %s at %s; for %d samples over %.0fs the daemon did not report %s/%d synced past %s/%d, its instance %s was dropped and blocklisted (%v) while this Go session read osd.%d; %.0fs after the restore its instance %s reported %s/%d synced and the destination snapshot holds the source bytes; %d owned containers, the destination network and the source filesystem removed",
		r.Source.FSID, r.Destination.FSID, r.Source.OSD, r.Restore.DropsBeforeRestore, r.Mirror.Daemon, r.Cut.Peer, len(r.Cut.Samples), r.Cut.SampleSeconds,
		r.Cut.Checkpoint.Name, r.Cut.Checkpoint.ID, r.Initial.Checkpoint.Name, r.Initial.Checkpoint.ID, r.Initial.Status.InstanceID, r.Cut.Blocklist, oracle.ID,
		r.Restore.CatchUpSeconds, r.Restore.Status.InstanceID, r.Cut.Checkpoint.Name, r.Cut.Checkpoint.ID, r.Cleanup.Containers)
}

// cephFSMirrorAcceptedReceipt is a receipt every judgement accepts: Go's
// session has GlobalID 7, the daemon 41 from 172.18.0.9.
func cephFSMirrorAcceptedReceipt() cephFSMirrorReceipt {
	var r cephFSMirrorReceipt
	r.Schema, r.Selector, r.Phase, r.CephImage, r.NetemImage, r.NetemImageID, r.Directory = 1, cephFSMirrorTestSelector, "finish", "ceph", "netem", "sha256:1", cephFSMirrorDirectory
	r.Source.FSID, r.Source.Network, r.Source.OSD, r.Source.Filesystem, r.Source.FilesystemID = "src", "net-a", 0, "msgr-mirror-src", 2
	r.Destination.FSID, r.Destination.Network, r.Destination.Monitors, r.Destination.OSDs, r.Destination.Filesystem, r.Destination.FilesystemID = "dst", "net-b", 1, 1, "msgr-mirror-dst", 1
	r.Mirror.Daemons, r.Mirror.Daemon, r.Mirror.SourceEntity, r.Mirror.PeerID, r.Mirror.InstanceID, r.Mirror.DaemonAddress = 1, "a", "client.tc-cephfs-mirror-x", "peer", "41", "172.18.0.9"
	first, second := cephFSMirrorSnap{ID: 3, Name: cephFSMirrorFirst}, cephFSMirrorSnap{ID: 4, Name: cephFSMirrorSecond}
	daemon := rbdMirrorSession{PeerType: "client", GlobalID: 41, Address: "172.18.0.9", State: "READY", Connected: true}
	goSession := rbdMirrorSession{PeerType: "client", GlobalID: 7, Address: "172.18.0.4", State: "READY", Connected: true}
	status := func(last cephFSMirrorSnap, synced uint64, at float64) cephFSMirrorStatus {
		return cephFSMirrorStatus{At: at, Ready: true, MappingState: "mapped", InstanceID: "41", Daemon: "a", PeerID: "peer", State: "idle", LastSynced: &last, SnapsSynced: synced}
	}
	listing := func(id uint64, checkpoint string, primary uint64) cephFSMirrorListing {
		l := cephFSMirrorListing{Present: true, ID: id, Files: cephFSMirrorFiles(checkpoint)}
		if primary != 0 {
			l.Metadata = map[string]string{"primary_snap_id": strconv.FormatUint(primary, 10)}
		}
		return l
	}
	r.Initial.Checkpoint, r.Initial.SyncSeconds, r.Initial.Status = first, 12, status(first, 1, 12)
	r.Initial.Source, r.Initial.Destination = listing(3, cephFSMirrorFirst, 0), listing(2, cephFSMirrorFirst, 3)
	r.Initial.Sessions = []rbdMirrorSession{goSession, daemon}
	r.Initial.MonSessions = []rbdMirrorMonSession{{Entity: "client.tc-cephfs-mirror-x", GlobalID: 41}}
	r.Cut.Peer, r.Cut.HelperContainers, r.Cut.Applied, r.Cut.Loss, r.Cut.Drops = "172.18.0.9", 1, true, 100, 20
	r.Cut.Checkpoint, r.Cut.WindowSeconds, r.Cut.SampleSeconds = second, cephFSMirrorWindow, 45.2
	for _, at := range []float64{0, 5, 10, 15, 20, 25, 30, 35, 40, 45.1} {
		sample := status(first, 1, at)
		sample.State, sample.Current = "syncing", &second
		if at > 30 {
			sample = cephFSMirrorStatus{At: at, MappingState: "stalled", PeerID: "peer"}
		}
		r.Cut.Samples = append(r.Cut.Samples, sample)
	}
	r.Cut.Blocklist = []string{"172.18.0.9:0/1234"}
	r.Cut.Source, r.Cut.Destination, r.Cut.Sessions = listing(4, cephFSMirrorSecond, 0), cephFSMirrorListing{}, []rbdMirrorSession{goSession, daemon}
	r.Restore.DropsBeforeRestore, r.Restore.Restored, r.Restore.StatusAfter, r.Restore.CatchUpSeconds = 25, true, "lease restored", 30
	r.Restore.Status = status(second, 0, 30)
	r.Restore.Status.InstanceID = "52"
	r.Restore.Source, r.Restore.Destination, r.Restore.EarlierDestination = listing(4, cephFSMirrorSecond, 0), listing(5, cephFSMirrorSecond, 4), listing(2, cephFSMirrorFirst, 3)
	r.Restore.Sessions = []rbdMirrorSession{goSession, daemon}
	r.Cleanup.Attempted, r.Cleanup.PeerRemoved, r.Cleanup.PeersAfter, r.Cleanup.Containers, r.Cleanup.Confirmed, r.Cleanup.Network, r.Cleanup.SourceFilesystem = true, true, []string{}, 6, true, true, true
	return r
}

func judgeCephFSMirror(r cephFSMirrorReceipt) error {
	return errors.Join(judgeCephFSMirrorStart(r, "src", 0), judgeCephFSMirrorCut(r, 7), judgeCephFSMirrorRestore(r), judgeCephFSMirrorCleanup(r))
}

// TestCephFSMirrorJudgementRefusesFalsePasses is the negative control of the
// checkpoint's judgement: an unfaulted cut, a cut that the daemon did not
// notice for long enough, a snapshot that was never synced or bytes that do
// not prove the sync each fail it.
func TestCephFSMirrorJudgementRefusesFalsePasses(t *testing.T) {
	if err := judgeCephFSMirror(cephFSMirrorAcceptedReceipt()); err != nil {
		t.Fatal("accepted receipt refused:", err)
	}
	stale := cephFSMirrorSnap{ID: 3, Name: cephFSMirrorFirst}
	newer := cephFSMirrorSnap{ID: 4, Name: cephFSMirrorSecond}
	for name, change := range map[string]func(*cephFSMirrorReceipt){
		// The fault: no drop, no lease, no helper, another peer.
		"fault not applied":       func(r *cephFSMirrorReceipt) { r.Cut.Applied = false },
		"no packet dropped":       func(r *cephFSMirrorReceipt) { r.Cut.Drops = 0 },
		"partial loss":            func(r *cephFSMirrorReceipt) { r.Cut.Loss = 50 },
		"no helper":               func(r *cephFSMirrorReceipt) { r.Cut.HelperContainers = 0 },
		"other peer":              func(r *cephFSMirrorReceipt) { r.Cut.Peer = "172.18.0.4" },
		"unfaulted sync too slow": func(r *cephFSMirrorReceipt) { r.Initial.SyncSeconds = 50 },
		"short window":            func(r *cephFSMirrorReceipt) { r.Cut.SampleSeconds = 20 },
		"too few readable samples": func(r *cephFSMirrorReceipt) {
			for i := range r.Cut.Samples[:8] {
				r.Cut.Samples[i].Error = "query failed"
			}
		},
		"no sample at the window's end": func(r *cephFSMirrorReceipt) { r.Cut.Samples = r.Cut.Samples[:len(r.Cut.Samples)-1] },
		// The cut must not show the second checkpoint synced.
		"synced during the cut": func(r *cephFSMirrorReceipt) { r.Cut.Samples[5].LastSynced = &newer },
		"synced while stalled":  func(r *cephFSMirrorReceipt) { r.Cut.Samples[8].LastSynced = &newer },
		"never syncing c2": func(r *cephFSMirrorReceipt) {
			for i := range r.Cut.Samples[:7] {
				r.Cut.Samples[i].State, r.Cut.Samples[i].Current = "idle", nil
			}
		},
		"not stalled at the end":          func(r *cephFSMirrorReceipt) { r.Cut.Samples[9] = r.Cut.Samples[5]; r.Cut.Samples[9].At = 45.1 },
		"not blocklisted":                 func(r *cephFSMirrorReceipt) { r.Cut.Blocklist = nil },
		"counted during the cut":          func(r *cephFSMirrorReceipt) { r.Cut.Samples[5].SnapsSynced = 2 },
		"destination snapshot in the cut": func(r *cephFSMirrorReceipt) { r.Cut.Destination = r.Restore.Destination },
		"source unchanged in the cut": func(r *cephFSMirrorReceipt) {
			r.Cut.Source.Files = cephFSMirrorFiles(cephFSMirrorFirst)
		},
		"no daemon session during the cut": func(r *cephFSMirrorReceipt) { r.Cut.Sessions = r.Cut.Sessions[:1] },
		"no Go session during the cut":     func(r *cephFSMirrorReceipt) { r.Cut.Sessions = r.Cut.Sessions[1:] },
		// Attribution of the daemon's source OSD session.
		"no MON witness": func(r *cephFSMirrorReceipt) { r.Initial.MonSessions[0].Entity = "client.admin" },
		// The restore and the synced checkpoint.
		"not restored":         func(r *cephFSMirrorReceipt) { r.Restore.Restored = false },
		"helper after restore": func(r *cephFSMirrorReceipt) { r.Restore.HelperContainers = 1 },
		"not synced after the restore": func(r *cephFSMirrorReceipt) {
			r.Restore.Status.LastSynced = &stale
		},
		"blocklisted instance": func(r *cephFSMirrorReceipt) { r.Restore.Status.InstanceID = "41" },
		// Bytes without a sync: the destination's c2 is c1's bytes, names
		// no primary snapshot or another one, or is absent.
		"destination holds c1 bytes": func(r *cephFSMirrorReceipt) {
			r.Restore.Destination.Files = cephFSMirrorFiles(cephFSMirrorFirst)
		},
		"destination without primary": func(r *cephFSMirrorReceipt) { r.Restore.Destination.Metadata = nil },
		"destination other primary": func(r *cephFSMirrorReceipt) {
			r.Restore.Destination.Metadata = map[string]string{"primary_snap_id": "3"}
		},
		"destination absent": func(r *cephFSMirrorReceipt) { r.Restore.Destination = cephFSMirrorListing{} },
		"earlier snapshot changed": func(r *cephFSMirrorReceipt) {
			r.Restore.EarlierDestination.Files = cephFSMirrorFiles(cephFSMirrorSecond)
		},
		"initial destination unsynced": func(r *cephFSMirrorReceipt) {
			r.Initial.Destination = cephFSMirrorListing{}
		},
		"initial payload changed": func(r *cephFSMirrorReceipt) {
			r.Initial.Destination.Files[1].SHA256 = r.Initial.Destination.Files[0].SHA256
		},
		// Cleanup.
		"peer kept":              func(r *cephFSMirrorReceipt) { r.Cleanup.PeersAfter = []string{"peer"} },
		"network kept":           func(r *cephFSMirrorReceipt) { r.Cleanup.Network = false },
		"source filesystem kept": func(r *cephFSMirrorReceipt) { r.Cleanup.SourceFilesystem = false },
		"cleanup unconfirmed":    func(r *cephFSMirrorReceipt) { r.Cleanup.Confirmed = false },
	} {
		r := cephFSMirrorAcceptedReceipt()
		change(&r)
		if err := judgeCephFSMirror(r); err == nil {
			t.Error("judgement accepted:", name)
		}
	}
}
