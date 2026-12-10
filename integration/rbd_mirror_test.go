package integration_test

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/cephmsgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// rbdMirrorPayload restates the fixture's deterministic image content, so
// that the test checks the native export digests against bytes it derives
// itself.
func rbdMirrorPayload(size, seed int) []byte {
	data := make([]byte, size)
	for i := range data {
		data[i] = byte((i*37+seed)%251 + 1)
	}
	return data
}

type rbdMirrorProgress struct {
	State             string `json:"state"`
	Remote            int64  `json:"remote_snapshot_timestamp"`
	Local             int64  `json:"local_snapshot_timestamp"`
	LastSnapshotBytes int64  `json:"last_snapshot_bytes"`
}

type rbdMirrorSession struct {
	PeerType  string `json:"peer_type"`
	GlobalID  uint64 `json:"global_id"`
	Address   string `json:"address"`
	State     string `json:"state"`
	Connected bool   `json:"connected"`
}

// rbdMirrorSnap mirrors the fixture's snapshot listing entry.
type rbdMirrorSnap struct {
	ID            uint64 `json:"id"`
	Name          string `json:"name"`
	Namespace     string `json:"namespace"`
	GroupPool     string `json:"group_pool"`
	Group         string `json:"group"`
	GroupSnapshot string `json:"group_snapshot"`
}

type rbdMirrorMonSession struct {
	Entity   string `json:"entity_name"`
	GlobalID uint64 `json:"global_id"`
}

type rbdMirrorReceipt struct {
	Schema       int    `json:"schema_version"`
	Selector     string `json:"selector"`
	Phase        string `json:"phase"`
	Error        string `json:"error"`
	CephImage    string `json:"ceph_image"`
	NetemImage   string `json:"netem_image"`
	NetemImageID string `json:"netem_image_id"`
	Mode         string `json:"mirror_mode"`
	Source       struct {
		FSID    string `json:"fsid"`
		Network string `json:"network"`
		OSD     int    `json:"osd"`
	} `json:"source"`
	Destination struct {
		FSID     string `json:"fsid"`
		Network  string `json:"network"`
		Monitors int    `json:"monitors"`
		OSDs     int    `json:"osds"`
	} `json:"destination"`
	Mirror struct {
		GlobalID           string `json:"global_image_id"`
		SourceImageID      string `json:"source_image_id"`
		DestinationImageID string `json:"destination_image_id"`
		Daemon             string `json:"daemon"`
		DaemonClient       string `json:"daemon_client"`
		SourcePeerClient   string `json:"source_peer_client"`
		InstanceID         string `json:"instance_id"`
		DaemonAddress      string `json:"daemon_source_address"`
	} `json:"mirror"`
	Initial struct {
		Bytes             int                   `json:"bytes"`
		SourceSHA256      string                `json:"source_sha256"`
		DestinationSHA256 string                `json:"destination_sha256"`
		Progress          rbdMirrorProgress     `json:"progress"`
		Sessions          []rbdMirrorSession    `json:"source_osd_sessions"`
		MonSessions       []rbdMirrorMonSession `json:"source_mon_sessions"`
	} `json:"initial"`
	Cut struct {
		Peer              string             `json:"peer"`
		HelperContainers  int                `json:"helper_containers"`
		Applied           bool               `json:"applied"`
		Loss              float64            `json:"loss"`
		Drops             uint64             `json:"drops"`
		PatchOffset       int                `json:"patch_offset"`
		PatchBytes        int                `json:"patch_bytes"`
		Samples           int                `json:"samples"`
		SampleSeconds     float64            `json:"sample_seconds"`
		Progress          rbdMirrorProgress  `json:"progress"`
		SourceSHA256      string             `json:"source_sha256"`
		DestinationSHA256 string             `json:"destination_sha256"`
		Sessions          []rbdMirrorSession `json:"source_osd_sessions"`
	} `json:"cut"`
	Restore struct {
		DropsBeforeRestore uint64             `json:"drops_before_restore"`
		Restored           bool               `json:"restored"`
		StatusAfter        string             `json:"lease_status_after_restore"`
		HelperContainers   int                `json:"helper_containers_after_restore"`
		CatchUpSeconds     float64            `json:"catch_up_seconds"`
		DestinationSHA256  string             `json:"destination_sha256"`
		Progress           rbdMirrorProgress  `json:"progress"`
		Sessions           []rbdMirrorSession `json:"source_osd_sessions"`
	} `json:"restore"`
	GroupSnapshot struct {
		Group                string            `json:"group"`
		Snapshot             string            `json:"snapshot"`
		Progress             rbdMirrorProgress `json:"progress"`
		SourceSHA256         string            `json:"source_sha256"`
		DestinationSHA256    string            `json:"destination_sha256"`
		SourceSnapshots      []rbdMirrorSnap   `json:"source_snapshots"`
		DestinationSnapshots []rbdMirrorSnap   `json:"destination_snapshots"`
	} `json:"group_snapshot"`
	JournalGroupSnapshot struct {
		Image                string          `json:"image"`
		Group                string          `json:"group"`
		Snapshot             string          `json:"snapshot"`
		SourceImageID        string          `json:"source_image_id"`
		Features             []string        `json:"features"`
		State                string          `json:"state"`
		Description          string          `json:"description"`
		EntriesBehind        *int64          `json:"entries_behind_primary"`
		Polls                int             `json:"polls"`
		ReplaySeconds        float64         `json:"replay_seconds"`
		DestinationImageID   string          `json:"destination_image_id"`
		DestinationSHA256    string          `json:"destination_object_sha256"`
		SourceSnapshots      []rbdMirrorSnap `json:"source_snapshots"`
		DestinationSnapshots []rbdMirrorSnap `json:"destination_snapshots"`
		DestinationGroups    []string        `json:"destination_groups"`
		DestinationStderr    []string        `json:"destination_snapshot_stderr"`
	} `json:"journal_group_snapshot"`
	// JournalFault and Migration are the journal-mode phases' receipts
	// (rbd_mirror_journal_test.go).
	JournalFault rbdMirrorJournalFault `json:"journal_fault"`
	Migration    rbdMirrorMigration    `json:"migration"`
	Cleanup      struct {
		Attempted  bool `json:"attempted"`
		Containers int  `json:"containers"`
		Confirmed  bool `json:"confirmed"`
		Network    bool `json:"destination_network_removed"`
	} `json:"cleanup"`
}

const rbdMirrorTestSelector = "^TestCephRBDMirrorPathRecoveryIntegration$"

// rbdMirrorSourcePeer is the CephX user that "rbd mirror pool peer bootstrap
// create" makes on the source and that the daemon uses to reach it
// (src/librbd/api/Mirror.cc at v20.2.4). The daemon's own client name is a
// destination-side identity.
const rbdMirrorSourcePeer = "client.rbd-mirror-peer"

// rbdMirrorSessionFor returns the source OSD sessions from address, and
// those with globalID.
func rbdMirrorSessionFor(sessions []rbdMirrorSession, address string, globalID uint64) (fromAddress, withID []rbdMirrorSession) {
	for _, session := range sessions {
		if session.PeerType != "client" {
			continue
		}
		if address != "" && session.Address == address {
			fromAddress = append(fromAddress, session)
		}
		if globalID != 0 && session.GlobalID == globalID {
			withID = append(withID, session)
		}
	}
	return fromAddress, withID
}

// rbdMirrorPeerWitness returns the source OSD sessions from the daemon's
// address whose nonzero GlobalID a source MON session of the source peer
// identity carries: the address alone, or a MON session of another entity
// from that address, does not attribute a session to the daemon.
func rbdMirrorPeerWitness(osd []rbdMirrorSession, mons []rbdMirrorMonSession, address string) []rbdMirrorSession {
	if address == "" {
		return nil
	}
	peerIDs := map[uint64]bool{}
	for _, session := range mons {
		if session.Entity == rbdMirrorSourcePeer && session.GlobalID != 0 {
			peerIDs[session.GlobalID] = true
		}
	}
	var witness []rbdMirrorSession
	fromAddress, _ := rbdMirrorSessionFor(osd, address, 0)
	for _, session := range fromAddress {
		if session.GlobalID != 0 && peerIDs[session.GlobalID] {
			witness = append(witness, session)
		}
	}
	return witness
}

// TestCephRBDMirrorPathRecoveryIntegration is the local RBD snapshot-mirror
// checkpoint. The fixture's single-BlueStore cluster is the mirror source; the
// fixture starts an owned destination cluster and one native rbd-mirror
// daemon. One directed fault drops only the packets that the source OSD sends
// to the daemon's source-network address. While it holds, the daemon cannot
// copy a new mirror snapshot, and this Go client's own session to the same OSD
// still reads the native oracle object. After the restore the distinguishable
// patch arrives at the destination. The product implements no mirroring: the
// Go session is the control that attributes the fault to one peer path.
// Attribution relies on native session state, netem counters and mirror
// status; the encrypted daemon-to-OSD frames are not captured. Only this one
// profile, outbound loss from the source OSD, is exercised, once on the
// snapshot-mode image and once on the journal-mode one (below): pool scope,
// IPv6, CRC mode and faults on the MON or destination paths are not.
//
// After the restore the fixture's group-snapshot phase puts the mirrored
// primary image into a group in the mirrored pool, snapshots the group and
// takes one more mirror snapshot, which the destination then has in sync with
// the source's bytes. At ceph/ceph/blob/v20.2.4/src/ librbd/api/Group.cc adds
// a mirrored image to a group and snapshots it without a mirroring check, and
// the snapshot-based replayer copies user snapshots only
// (tools/rbd_mirror/image_replayer/snapshot/Replayer.cc); Tentacle has no
// group mirroring. Through its session to the source OSD the Go client sends
// rbd.get_snapcontext and rbd.snapshot_get for every snapshot to the source
// image's header: it finds one group-namespace snapshot naming the group's
// pool, the group's ID and the group snapshot's ID, which librbd's member
// snapshot name encodes, besides the mirror snapshots, each as the native
// source listing names it. The native destination listing has no
// group-namespace snapshot: the group snapshot of a mirrored primary image is
// not replicated.
//
// The journal-group-snapshot phase then creates a second image, jpath
// (layering, exclusive-lock, journaling), enables its mirroring in journal
// mode, writes four 4 KiB blocks, puts it into a group of its own and
// snapshots that group, and the fixture polls until the destination lists
// a snapshot of the source's member name with no entry behind the
// primary; Go reads the source's data object, whose bytes native librados
// finds in the destination's. At ceph/ceph/blob/v20.2.4/src/ the group
// snapshot creates the member snapshot through
// Operations::execute_snap_create (librbd/api/Group.cc), whose request
// appends a SnapCreateEvent with the group namespace to the image's
// journal (librbd/operation/SnapshotCreateRequest.cc,
// librbd/journal/Types.cc), and the journal replayer replays it as it is
// (librbd/journal/Replay.cc; tools/rbd_mirror/image_replayer/journal/
// EventPreprocessor.cc rewrites rename events only). So the journal path,
// unlike the snapshot path, does carry the member snapshot: Go reads the
// source image's one snapshot record, a group namespace naming the source
// pool, the group's ID and the group snapshot's ID, and reads and decodes
// the source journal's data objects, whose one SnapCreateEvent carries that
// name and that namespace and is followed by its OpFinishEvent with result
// 0. The destination lists one snapshot of that name in the group namespace
// whose group it cannot name (librbd/api/Snapshot.cc GetGroupVisitor), and
// has no group: Tentacle has no group mirroring.
//
// The journal-cut and journal-restore phases then fault the journal path of
// jpath (rbdMirrorJournalFaultClaims): the same directed loss while native
// librbd journals a distinguishable 8 KiB patch and a flush under the
// primary's own tag. The daemon's peer client stays at its commit position
// and the destination's data object stays as it was; Go decodes the
// patch's entries after that position, and replaying them onto its earlier
// read of the source object gives its later one. After the restore the destination
// holds those bytes, replaying no entry behind, and both journal clients,
// as Go reads them and native status lists them, are at the newest entry Go
// decoded.
//
// The migration-prepare, migration-execute and migration-commit phases
// migrate a third journal-mirrored image, jmig, to jmig2 in the mirrored
// pool while the daemon runs (rbdMirrorMigrationClaims): v20.2.4 admits the
// prepare, which disables jmig's mirroring, so the daemon moves its
// replica to the trash; the commit enables jmig2's mirroring under a new
// global ID, which the daemon replays to the destination. Go reads the
// directory, both migration records, the mirror records and the data
// objects at every reachable phase, against native `rbd status`, `rbd
// info` and the destination's listings and data object. Not covered: an
// abort of a mirrored migration, a snapshot-mode image (refused, see
// TestCephRBDMigrationSourcesIntegration) and a fault during the
// migration.
//
//scenario:row rbd.aes256k.ip4.container.osd-store-bluestore.osd-replicas-1.osd-profile-legacy-v6.t-rbdmirrorpathrecovery key=aes256k service=aes256k family=4 stress= runtime=container osd=1 osd_store=bluestore osd_replicas=1 osd_profile=legacy-v6 capabilities=rbd-mirror
//scenario:covers Service-induced paths
//fixture:isolated creates pool msgr-mirror with mirroring and a peer user, kept after finish; starts mirror containers
func TestCephRBDMirrorPathRecoveryIntegration(t *testing.T) {
	if os.Getenv("CEPH_MSGR_NATIVE_RBD_MIRROR") != "1" {
		t.Skip("requires the fixture-selected exclusive RBD mirror marker")
	}
	c, _, oracle, data := osdFixture(t)
	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	// Below the suite's 30 min -test.timeout with the 3 min cleanup.
	ctx, cancel := context.WithTimeout(context.Background(), 26*time.Minute)
	defer cancel()
	var r rbdMirrorReceipt
	read := func() {
		t.Helper()
		raw, err := os.ReadFile(filepath.Join(dir, "rbd-mirror-receipt.json"))
		if err != nil || len(raw) > 1<<20 {
			t.Fatal("bounded RBD mirror receipt", err)
		}
		r = rbdMirrorReceipt{}
		if err := json.Unmarshal(raw, &r); err != nil {
			t.Fatal("decode RBD mirror receipt", err)
		}
	}
	step := func(action string, budget time.Duration) {
		t.Helper()
		call, stop := context.WithTimeout(ctx, budget)
		err := testcluster.RequestControl(call, dir, "rbd-mirror", "rbd-mirror-done", action)
		stop()
		if err != nil {
			t.Fatal("RBD mirror", action, err)
		}
		read()
		if r.Error != "" || r.Phase != action {
			t.Fatalf("RBD mirror %s: phase %q error %q", action, r.Phase, r.Error)
		}
	}
	summary := map[string]any{"selector": rbdMirrorTestSelector}
	started := false
	t.Cleanup(func() {
		if started && !r.Cleanup.Attempted {
			// A fresh bound: cancellation of the subject wait does not skip
			// the owned destination and daemon cleanup.
			cleanup, stop := context.WithTimeout(context.Background(), 3*time.Minute)
			err := testcluster.RequestControl(cleanup, dir, "rbd-mirror", "rbd-mirror-done", "finish")
			stop()
			if err != nil {
				t.Error("RBD mirror cleanup", err)
			}
		}
		raw, err := json.MarshalIndent(summary, "", "  ")
		if err == nil {
			err = testcluster.WritePublicEvidence(filepath.Join(dir, "rbd-mirror-results.json"), append(raw, '\n'))
		}
		if err != nil {
			t.Error("RBD mirror results", err)
		}
	})

	before := rbdMirrorPayload(4<<20, 17)
	patch := rbdMirrorPayload(1<<20, 99)
	after := append([]byte{}, before...)
	copy(after[2<<20:], patch)
	beforeDigest, afterDigest := fmt.Sprintf("%x", sha256.Sum256(before)), fmt.Sprintf("%x", sha256.Sum256(after))

	started = true
	step("start", 12*time.Minute)
	if r.Schema != 1 || r.Selector != rbdMirrorTestSelector || r.Mode != "snapshot" || r.CephImage == "" || r.NetemImage == "" {
		t.Fatalf("RBD mirror receipt provenance: %+v", r)
	}
	if r.Source.FSID != c.Snapshot().FSID.String() || r.Destination.FSID == "" || r.Destination.FSID == r.Source.FSID ||
		r.Source.Network == "" || r.Destination.Network == r.Source.Network || r.Destination.Monitors != 1 || r.Destination.OSDs != 1 || r.Source.OSD != int(oracle.ID) {
		t.Fatalf("source and destination identities: source %+v destination %+v, Go FSID %s osd.%d", r.Source, r.Destination, c.Snapshot().FSID, oracle.ID)
	}
	if r.Mirror.GlobalID == "" || r.Mirror.SourceImageID == "" || r.Mirror.DestinationImageID == "" || r.Mirror.Daemon == "" || r.Mirror.InstanceID == "" || r.Mirror.DaemonAddress == "" {
		t.Fatalf("mirror identities: %+v", r.Mirror)
	}
	if r.Initial.Bytes != len(before) || r.Initial.SourceSHA256 != beforeDigest || r.Initial.DestinationSHA256 != beforeDigest ||
		r.Initial.Progress.Remote == 0 || r.Initial.Progress.Local != r.Initial.Progress.Remote {
		t.Fatalf("initial data at the destination: %+v", r.Initial)
	}
	if r.Mirror.SourcePeerClient != rbdMirrorSourcePeer || r.Mirror.DaemonClient == "" || r.Mirror.DaemonClient == rbdMirrorSourcePeer {
		t.Fatalf("mirror CephX identities: source peer %q, daemon %q", r.Mirror.SourcePeerClient, r.Mirror.DaemonClient)
	}
	if witness := rbdMirrorPeerWitness(r.Initial.Sessions, r.Initial.MonSessions, r.Mirror.DaemonAddress); len(witness) == 0 {
		t.Fatalf("no source OSD session from %s has the GlobalID of a %s MON session: OSD %+v MON %+v", r.Mirror.DaemonAddress, rbdMirrorSourcePeer, r.Initial.Sessions, r.Initial.MonSessions)
	}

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
	if !r.Cut.Applied || r.Cut.Loss != 100 || r.Cut.Drops == 0 || r.Cut.HelperContainers == 0 || r.Cut.Peer != r.Mirror.DaemonAddress || r.Cut.PatchOffset != 2<<20 || r.Cut.PatchBytes != len(patch) {
		t.Fatalf("directed fault: %+v", r.Cut)
	}
	if r.Cut.Samples < 4 || r.Cut.SampleSeconds < 30 || r.Cut.Progress.State != "up+replaying" || r.Cut.Progress.Remote != r.Initial.Progress.Remote || r.Cut.Progress.Local != r.Initial.Progress.Local {
		t.Fatalf("mirror progress during the cut: %+v, before %+v", r.Cut, r.Initial.Progress)
	}
	if r.Cut.SourceSHA256 != afterDigest || r.Cut.DestinationSHA256 != beforeDigest {
		t.Fatalf("bytes during the cut: source %s destination %s", r.Cut.SourceSHA256, r.Cut.DestinationSHA256)
	}
	fromDaemon, _ := rbdMirrorSessionFor(r.Cut.Sessions, r.Cut.Peer, 0)
	_, goSessions := rbdMirrorSessionFor(r.Cut.Sessions, "", goID)
	if len(fromDaemon) == 0 || len(goSessions) == 0 {
		t.Fatalf("source OSD sessions during the cut: daemon %+v Go %d in %+v", fromDaemon, goID, r.Cut.Sessions)
	}
	for _, session := range goSessions {
		if session.Address == r.Cut.Peer || session.State != "READY" || !session.Connected {
			t.Fatalf("Go session to the source OSD during the cut: %+v, peer %s", session, r.Cut.Peer)
		}
	}
	// The same OSD keeps serving this Go session while it drops every
	// packet it sends to the daemon.
	during := readOracle("during the fault")
	if during.Submission.GlobalID != goID || during.Transaction <= baseline.Transaction {
		t.Fatal("Go read during the fault used another session", during.Submission, baseline.Submission)
	}

	step("restore", 7*time.Minute)
	if r.Restore.DropsBeforeRestore < r.Cut.Drops || !r.Restore.Restored || r.Restore.StatusAfter == "" || r.Restore.HelperContainers != 0 {
		t.Fatalf("fault restoration: %+v", r.Restore)
	}
	if r.Restore.DestinationSHA256 != afterDigest || r.Restore.Progress.Remote <= r.Initial.Progress.Remote ||
		r.Restore.Progress.Local != r.Restore.Progress.Remote || r.Restore.Progress.LastSnapshotBytes != int64(len(patch)) {
		t.Fatalf("catch-up after the restore: %+v, before %+v", r.Restore, r.Initial.Progress)
	}
	if fromDaemon, _ := rbdMirrorSessionFor(r.Restore.Sessions, r.Cut.Peer, 0); len(fromDaemon) == 0 {
		t.Fatalf("no source OSD session from the daemon after the restore: %+v", r.Restore.Sessions)
	}

	step("group-snapshot", 4*time.Minute)
	g := r.GroupSnapshot
	if g.Group != "msgr-mirror-group" || g.Snapshot != "msgr-mirror-gsnap" || g.Progress.Remote <= r.Restore.Progress.Remote || g.Progress.Local != g.Progress.Remote ||
		g.SourceSHA256 != afterDigest || g.DestinationSHA256 != afterDigest {
		t.Fatalf("mirror snapshot after the group snapshot: %+v, restored at %+v", g, r.Restore.Progress)
	}
	groupSnaps := 0
	for _, s := range g.SourceSnapshots {
		if s.Namespace == "group" {
			groupSnaps++
			if s.GroupPool != "msgr-mirror" || s.Group != g.Group || s.GroupSnapshot != g.Snapshot {
				t.Fatalf("source group-namespace snapshot names another group: %+v", s)
			}
		} else if s.Namespace != "mirror" {
			t.Fatalf("source snapshot of an unplanned namespace: %+v", s)
		}
	}
	for _, s := range g.DestinationSnapshots {
		if s.Namespace != "mirror" {
			t.Fatalf("destination snapshot other than a mirror snapshot: %+v", s)
		}
	}
	if groupSnaps != 1 || len(g.DestinationSnapshots) == 0 {
		t.Fatalf("snapshot listings: source %+v, destination %+v", g.SourceSnapshots, g.DestinationSnapshots)
	}
	// The Go client reads the source image's snapshots through its session
	// to the source OSD.
	sourceSnaps := rbdMirrorGoSnapshots(t, ctx, c, o, r.Mirror.SourceImageID)
	if len(sourceSnaps) != len(g.SourceSnapshots) {
		t.Fatalf("Go reads %d source snapshots, the native listing %d", len(sourceSnaps), len(g.SourceSnapshots))
	}
	for i, s := range g.SourceSnapshots {
		goSnap := sourceSnaps[i]
		wantType := map[string]uint32{"group": rbdSnapshotNamespaceTypeGroup, "mirror": rbdSnapshotNamespaceTypeMirror}[s.Namespace]
		if goSnap.ID != s.ID || goSnap.Name != s.Name || goSnap.NamespaceType != wantType {
			t.Fatalf("Go snapshot_get %d differs from the native source listing: Go %+v, native %+v", i, goSnap, s)
		}
		if s.Namespace == "group" && (goSnap.GroupID == "" || goSnap.GroupSnapshotID == "" || goSnap.Name != rbdGroupImageSnapName(goSnap.GroupPool, goSnap.GroupID, goSnap.GroupSnapshotID)) {
			t.Fatalf("Go group-namespace snapshot does not name its group and group snapshot: %+v", goSnap)
		}
	}
	summary["group_snapshot_source_snapshots"], summary["group_snapshot_destination_snapshots"] = len(g.SourceSnapshots), len(g.DestinationSnapshots)

	step("journal-group-snapshot", 9*time.Minute)
	rbdMirrorJournalGroupClaims(t, ctx, c, o, r, summary)

	// The journal path's fault and recovery, from Go's read of jpath's
	// data object before it.
	journalBefore := rbdMirrorGoObject(t, ctx, c, o, fmt.Sprintf("rbd_data.%s.%016x", r.JournalGroupSnapshot.SourceImageID, 0))
	step("journal-cut", 4*time.Minute)
	rbdMirrorJournalFaultClaims(t, ctx, c, o, r, journalBefore, true, summary)
	step("journal-restore", 7*time.Minute)
	rbdMirrorJournalFaultClaims(t, ctx, c, o, r, journalBefore, false, summary)

	// A journal-mode migration while the daemon runs.
	step("migration-prepare", 10*time.Minute)
	rbdMirrorMigrationClaims(t, ctx, c, o, r, "prepare", summary)
	step("migration-execute", 4*time.Minute)
	rbdMirrorMigrationClaims(t, ctx, c, o, r, "execute", summary)
	step("migration-commit", 6*time.Minute)
	rbdMirrorMigrationClaims(t, ctx, c, o, r, "commit", summary)

	step("finish", 4*time.Minute)
	if !r.Cleanup.Attempted || !r.Cleanup.Confirmed || !r.Cleanup.Network || r.Cleanup.Containers == 0 {
		t.Fatalf("RBD mirror cleanup: %+v", r.Cleanup)
	}
	summary["phase"], summary["netem_image_id"], summary["drops"] = r.Phase, r.NetemImageID, r.Restore.DropsBeforeRestore
	summary["cut_samples"], summary["catch_up_seconds"], summary["owned_containers_removed"] = r.Cut.Samples, r.Restore.CatchUpSeconds, r.Cleanup.Containers
	t.Logf("RBD_MIRROR_PATH_RECOVERY source=%s destination=%s osd.%d dropped %d packets to rbd-mirror %s at %s; for %d samples over %.0fs the daemon stayed %s at snapshot %d while the source changed and this Go session read osd.%d; %.0fs after the restore snapshot %d arrived with %d bytes; %d owned containers and the destination network removed",
		r.Source.FSID, r.Destination.FSID, r.Source.OSD, r.Restore.DropsBeforeRestore, r.Mirror.Daemon, r.Cut.Peer, r.Cut.Samples, r.Cut.SampleSeconds, r.Cut.Progress.State, r.Initial.Progress.Remote,
		oracle.ID, r.Restore.CatchUpSeconds, r.Restore.Progress.Remote, r.Restore.Progress.LastSnapshotBytes, r.Cleanup.Containers)
}

// rbdMirrorJournalGroupClaims judges the journal-group-snapshot phase. The
// native listings: the source image, journaling, holds exactly one snapshot,
// of the group namespace naming the phase's group and group snapshot; the
// destination image, with no entry behind the primary, holds exactly one
// snapshot of the same name and of the group namespace whose group the
// destination cannot name; the destination pool has no group. The Go reads
// through the session to the source OSD: the source image's data object,
// whose bytes are the destination's as native librados reads them; its one
// snapshot record, a group namespace naming the source pool, the group's ID
// and the group snapshot's ID that the member name encodes; and the source
// journal's entries, in which the one group-namespace SnapCreateEvent
// carries that name and that namespace and is followed by its OpFinishEvent
// (its operation tid in its tag) with result 0. Besides it the journal holds
// the phase's four 4 KiB AioWrite events, each within the data object, and,
// possibly, the rbd-mirror daemon's own creation and removal of a
// user-namespace sync point snapshot with their OpFinishEvents
// (tools/rbd_mirror/image_sync/SyncPointCreateRequest.cc and
// SyncPointPruneRequest.cc).
func rbdMirrorJournalGroupClaims(t *testing.T, ctx context.Context, c *control.Client, o *cephmsgr.OSDConnection, r rbdMirrorReceipt, summary map[string]any) {
	t.Helper()
	g := r.JournalGroupSnapshot
	if g.Image != "jpath" || g.Group != "msgr-mirror-jgroup" || g.Snapshot != "msgr-mirror-jgsnap" || g.SourceImageID == "" || !slices.Contains(g.Features, "journaling") ||
		len(g.DestinationSHA256) != 64 || g.DestinationImageID == "" || g.State != "up+replaying" || g.EntriesBehind == nil || *g.EntriesBehind != 0 {
		t.Fatalf("journal-mirrored image at the destination: %+v", g)
	}
	if len(g.SourceSnapshots) != 1 || g.SourceSnapshots[0].Namespace != "group" || g.SourceSnapshots[0].GroupPool != "msgr-mirror" || g.SourceSnapshots[0].Group != g.Group ||
		g.SourceSnapshots[0].GroupSnapshot != g.Snapshot {
		t.Fatalf("source snapshots of the journal-mirrored image: %+v", g.SourceSnapshots)
	}
	member := g.SourceSnapshots[0]
	// The destination's member snapshot: the replayed event's name and
	// namespace type, its group unknown to that cluster.
	if len(g.DestinationSnapshots) != 1 || g.DestinationSnapshots[0].Name != member.Name || g.DestinationSnapshots[0].Namespace != "group" ||
		g.DestinationSnapshots[0].GroupPool != "" || g.DestinationSnapshots[0].Group != "" || g.DestinationSnapshots[0].GroupSnapshot != "" || g.DestinationGroups == nil ||
		len(g.DestinationGroups) != 0 {
		t.Fatalf("destination snapshots or groups of the journal-mirrored image: %+v, groups %v", g.DestinationSnapshots, g.DestinationGroups)
	}
	goSnaps := rbdMirrorGoSnapshots(t, ctx, c, o, g.SourceImageID)
	pool, err := recoveryObjectPlacement(ctx, c, "msgr-mirror", "rbd_header."+g.SourceImageID)
	if err != nil {
		t.Fatal("source image header placement", err)
	}
	if len(goSnaps) != 1 {
		t.Fatalf("Go reads %d snapshots of the journal-mirrored source image", len(goSnaps))
	}
	s := goSnaps[0]
	if s.ID != member.ID || s.Name != member.Name || s.NamespaceType != rbdSnapshotNamespaceTypeGroup || s.GroupPool != pool.PoolID || s.GroupID == "" || s.GroupSnapshotID == "" ||
		s.Name != rbdGroupImageSnapName(s.GroupPool, s.GroupID, s.GroupSnapshotID) {
		t.Fatalf("Go snapshot_get of the journal-mirrored source image differs from the native listing or its member name: Go %+v, native %+v", s, member)
	}
	// The source image's one data object, as Go reads it, holds the bytes of
	// the destination's data object as native librados reads it there, and
	// the extent of every write of the journal (checked below).
	data := rbdMirrorGoObject(t, ctx, c, o, fmt.Sprintf("rbd_data.%s.%016x", g.SourceImageID, 0))
	if sum := fmt.Sprintf("%x", sha256.Sum256(data)); sum != g.DestinationSHA256 || len(data) < 4096 {
		t.Fatalf("the destination's data object %s is not the source object Go read (%s, %d bytes)", g.DestinationSHA256, sum, len(data))
	}
	entries := rbdMirrorGoJournal(t, ctx, c, o, pool.PoolID, g.SourceImageID)
	var group []rbdMirrorJournalEvent
	// Operation tids count per journal tag, one tag per lock owner, so an
	// OpFinishEvent belongs to the operation of its tid in its tag.
	type operation struct{ tag, tid uint64 }
	finished := map[operation][]rbdMirrorJournalEvent{}
	syncPoints := map[uint32]int{}
	writes := 0
	for i, e := range entries {
		ev, err := decodeRBDMirrorJournalEvent(e.Payload)
		if err != nil {
			t.Fatalf("source journal entry %d (tag %d entry %d): %v", i, e.Tag, e.EntryID, err)
		}
		ev.Index, ev.Tag = i, e.Tag
		switch ev.Type {
		case rbdJournalEventSnapCreate, rbdJournalEventSnapRemove:
			if ev.Type == rbdJournalEventSnapCreate && ev.NamespaceType == rbdSnapshotNamespaceTypeGroup {
				group = append(group, ev)
			} else if ev.NamespaceType != 0 || !strings.HasPrefix(ev.SnapName, ".rbd-mirror.") {
				t.Fatalf("source journal entry %d is a snapshot operation other than the member's or a sync point's: %+v", i, ev)
			} else {
				syncPoints[ev.Type]++
			}
		case rbdJournalEventOpFinish:
			finished[operation{ev.Tag, ev.OpTID}] = append(finished[operation{ev.Tag, ev.OpTID}], ev)
		case rbdJournalEventWrite:
			// rbd bench's 4 KiB writes, each within the object Go read.
			if ev.Length != 4096 || ev.Offset+ev.Length > uint64(len(data)) {
				t.Fatalf("source journal write %d is not a 4 KiB write within the %d-byte data object: %+v", writes, len(data), ev)
			}
			writes++
		case rbdJournalEventFlush:
		default:
			t.Fatalf("source journal entry %d is an unplanned event: %+v", i, ev)
		}
	}
	if len(group) != 1 || writes != 4 || syncPoints[rbdJournalEventSnapCreate] > 1 || syncPoints[rbdJournalEventSnapRemove] > syncPoints[rbdJournalEventSnapCreate] {
		t.Fatalf("source journal holds %d group snapshot creations, %d writes and sync point operations %v, want 1, 4 and at most one sync point", len(group), writes, syncPoints)
	}
	sc := group[0]
	of := finished[operation{sc.Tag, sc.OpTID}]
	if sc.SnapName != s.Name || sc.NamespaceType != rbdSnapshotNamespaceTypeGroup || sc.GroupPool != s.GroupPool || sc.GroupID != s.GroupID || sc.GroupSnapshotID != s.GroupSnapshotID ||
		sc.OpTID == 0 || len(of) != 1 || of[0].Result != 0 || of[0].Index <= sc.Index {
		t.Fatalf("source journal's snapshot creation does not carry the member snapshot's name and group namespace, finished once with 0: %+v, %+v, snapshot %+v", sc, of, s)
	}
	summary["journal_group_entries"], summary["journal_group_replay_seconds"], summary["journal_group_destination_stderr"] = len(entries), g.ReplaySeconds, len(g.DestinationStderr)
	t.Logf("RBD_MIRROR_JOURNAL_GROUP_SNAPSHOT image=%s member=%s group_pool=%d group=%s group_snap=%s op_tid=%d journal_entries=%d destination_snapshot=%d destination_stderr=%q",
		g.SourceImageID, s.Name, s.GroupPool, s.GroupID, s.GroupSnapshotID, sc.OpTID, len(entries), g.DestinationSnapshots[0].ID, g.DestinationStderr)
}

// librbd::journal::EventType values the journal-group-snapshot phase
// decodes besides the writes and flushes (librbd/journal/Types.h).
const (
	rbdJournalEventOpFinish   = 3
	rbdJournalEventSnapCreate = 4
	rbdJournalEventSnapRemove = 5
)

// rbdMirrorJournalEvent is one librbd EventEntry of a mirrored image's
// journal: a SnapCreateEvent or SnapRemoveEvent (its operation, name and
// namespace), an OpFinishEvent (its operation and result), or a write,
// discard or flush as decodeRBDJournalEvent decodes them. Index is the
// entry's position in the journal's order and Tag its entry's tag.
type rbdMirrorJournalEvent struct {
	Index                    int
	Tag                      uint64
	Type                     uint32
	OpTID                    uint64
	SnapName                 string
	NamespaceType            uint32
	GroupPool                int64
	GroupID, GroupSnapshotID string
	Result                   int32
	Offset, Length           uint64
}

// decodeRBDMirrorJournalEvent decodes EventEntry (ENCODE_START(5, 1)): a
// SnapCreateEvent or SnapRemoveEvent (both SnapEventBase) is OpEventBase's
// u64 op tid, the snapshot name and the
// SnapshotNamespace envelope (its u32 type, and for a group the s64 pool
// and two strings); an OpFinishEvent is the op tid, the op tid again and
// the s32 result; both are followed by the metadata envelope with the
// timestamp (librbd/journal/Types.cc, cls/rbd/cls_rbd_types.cc; LGPL-2.1
// references, no code copied). Other events go to decodeRBDJournalEvent.
func decodeRBDMirrorJournalEvent(data []byte) (rbdMirrorJournalEvent, error) {
	d := &rbdDecoder{data: data}
	v, body := d.header(1)
	e := rbdMirrorJournalEvent{Type: body.u32()}
	switch e.Type {
	case rbdJournalEventSnapCreate, rbdJournalEventSnapRemove:
		e.OpTID, e.SnapName = body.u64(), body.str()
		var ns rbdSnapshotNamespace
		ns, body.err = decodeRBDSnapshotNamespace(body)
		e.NamespaceType, e.GroupPool, e.GroupID, e.GroupSnapshotID = ns.Type, ns.GroupPool, ns.GroupID, ns.GroupSnapshotID
	case rbdJournalEventOpFinish:
		op, again := body.u64(), body.u64()
		e.OpTID, e.Result = op, int32(body.u32())
		if body.err == nil && op != again {
			body.err = fmt.Errorf("OpFinishEvent op tids differ: %d, %d", op, again)
		}
	default:
		w, err := decodeRBDJournalEvent(data)
		return rbdMirrorJournalEvent{Type: w.Type, Offset: w.Offset, Length: w.Length}, err
	}
	if body.err == nil && len(body.data) != 0 {
		body.err = fmt.Errorf("%d trailing event bytes", len(body.data))
	}
	d.adopt(body)
	if v < 5 && d.err == nil {
		return e, fmt.Errorf("EventEntry version %d predates its metadata", v)
	}
	_, m := d.header(1)
	_, _ = m.u32(), m.u32()
	d.adopt(m)
	return e, d.done()
}

// rbdMirrorGoObject reads one object of the mirrored pool whole through the
// Go session to the source OSD, its stat's size and its bytes agreeing.
func rbdMirrorGoObject(t *testing.T, ctx context.Context, c *control.Client, o *cephmsgr.OSDConnection, name string) []byte {
	t.Helper()
	p, err := recoveryObjectPlacement(ctx, c, "msgr-mirror", name)
	if err != nil {
		t.Fatal("source object placement", err)
	}
	call, stop := context.WithTimeout(ctx, 20*time.Second)
	defer stop()
	reply, err := o.Request(call, cephmsgr.OSDRequest{MapEpoch: p.Epoch, Object: cephmsgr.OSDObject{Pool: p.PoolID, Name: name, Hash: p.Hash},
		Operations: []cephmsgr.OSDOperation{{Code: cephmsgr.OSDStat}, {Code: cephmsgr.OSDRead, Length: 4 << 20}}})
	if err != nil || len(reply.Operations) != 2 || len(reply.Operations[0].Data) != 16 || binary.LittleEndian.Uint64(reply.Operations[0].Data) != uint64(len(reply.Operations[1].Data)) {
		t.Fatal("Go read of source object", name, err)
	}
	return reply.Operations[1].Data
}

// rbdMirrorGoJournal reads the source image's journal data objects through
// the Go session to the source OSD, the first set's four objects and any
// later one up to the first that does not exist, and decodes their entries
// in tag and entry order.
func rbdMirrorGoJournal(t *testing.T, ctx context.Context, c *control.Client, o *cephmsgr.OSDConnection, poolID int64, imageID string) []rbdJournalEntry {
	t.Helper()
	var entries []rbdJournalEntry
	for n := uint64(0); n < 8; n++ {
		name := fmt.Sprintf("journal_data.%d.%s.%d", poolID, imageID, n)
		p, err := recoveryObjectPlacement(ctx, c, "msgr-mirror", name)
		if err != nil {
			t.Fatal("source journal object placement", err)
		}
		call, stop := context.WithTimeout(ctx, 20*time.Second)
		reply, err := o.Request(call, cephmsgr.OSDRequest{MapEpoch: p.Epoch, Object: cephmsgr.OSDObject{Pool: p.PoolID, Name: name, Hash: p.Hash},
			Operations: []cephmsgr.OSDOperation{{Code: cephmsgr.OSDStat}, {Code: cephmsgr.OSDRead, Length: 1 << 20}}})
		stop()
		var server *cephmsgr.OSDError
		if errors.As(err, &server) && server.Code == -2 {
			// An object of the first set may stay absent; one beyond the
			// default splay width of 4 ends the journal.
			if n >= 4 {
				break
			}
			continue
		}
		if err != nil || len(reply.Operations) != 2 || len(reply.Operations[0].Data) != 16 || binary.LittleEndian.Uint64(reply.Operations[0].Data) != uint64(len(reply.Operations[1].Data)) {
			t.Fatal("Go read of source journal object", n, err)
		}
		decoded, err := decodeRBDJournalObject(n, reply.Operations[1].Data)
		if err != nil {
			t.Fatal("source journal object", n, err)
		}
		entries = append(entries, decoded...)
	}
	if len(entries) == 0 {
		t.Fatal("the source journal holds no entry")
	}
	slices.SortFunc(entries, func(a, b rbdJournalEntry) int {
		if a.Tag != b.Tag {
			return cmp.Compare(a.Tag, b.Tag)
		}
		return cmp.Compare(a.EntryID, b.EntryID)
	})
	return entries
}

// rbdSnapshotNamespace is one cls::rbd::SnapshotNamespace as decoded here:
// its type, and a group namespace's pool, group and group snapshot.
type rbdSnapshotNamespace struct {
	Type                     uint32
	GroupPool                int64
	GroupID, GroupSnapshotID string
}

// decodeRBDSnapshotNamespace decodes the SnapshotNamespace envelope at d
// (ENCODE_START(1, 1), the u32 type) and the fields of each type
// cls/rbd/cls_rbd_types.cc encodes: none for a user namespace; the s64
// pool and two strings for a group; the original name and u32 type for a
// trash namespace; and for a mirror namespace the u8 state, the bool
// complete, the set of peer UUIDs, the primary's mirror UUID, the u64
// primary snapshot ID, the u64 last copied object number and the
// snapshot sequence map. Every branch must consume its envelope exactly;
// an unknown type, a short envelope or trailing bytes are errors, and so is
// any earlier error of d. It returns d's error state.
func decodeRBDSnapshotNamespace(d *rbdDecoder) (rbdSnapshotNamespace, error) {
	var n rbdSnapshotNamespace
	_, ns := d.header(1)
	n.Type = ns.u32()
	switch n.Type {
	case rbdSnapshotNamespaceTypeUser:
	case rbdSnapshotNamespaceTypeGroup:
		n.GroupPool, n.GroupID, n.GroupSnapshotID = int64(ns.u64()), ns.str(), ns.str()
	case rbdSnapshotNamespaceTypeTrash:
		_, _ = ns.str(), ns.u32()
	case rbdSnapshotNamespaceTypeMirror:
		_, _ = ns.u8(), ns.u8()
		for i, peers := uint32(0), ns.u32(); i < peers && ns.err == nil; i++ {
			if i >= 16 {
				ns.err = errors.New("mirror snapshot namespace lists too many peers")
				break
			}
			_ = ns.str()
		}
		_, _, _ = ns.str(), ns.u64(), ns.u64()
		for i, seqs := uint32(0), ns.u32(); i < seqs && ns.err == nil; i++ {
			if i >= 64 {
				ns.err = errors.New("mirror snapshot namespace maps too many snapshots")
				break
			}
			_, _ = ns.u64(), ns.u64()
		}
	default:
		if ns.err == nil {
			ns.err = fmt.Errorf("unknown snapshot namespace type %d", n.Type)
		}
	}
	d.adopt(ns)
	return n, d.err
}

// cls::rbd::SnapshotNamespaceType values besides the group's and the
// mirror's.
const (
	rbdSnapshotNamespaceTypeUser  = 0
	rbdSnapshotNamespaceTypeTrash = 2
)

// rbdMirrorGoSnapshot is one snapshot_get answer: the namespace type, and
// for a group namespace its group pool, group ID and group snapshot ID.
type rbdMirrorGoSnapshot struct {
	ID                       uint64
	Name                     string
	NamespaceType            uint32
	GroupPool                int64
	GroupID, GroupSnapshotID string
}

// rbdSnapshotNamespaceTypeMirror is cls::rbd::SNAPSHOT_NAMESPACE_TYPE_MIRROR.
const rbdSnapshotNamespaceTypeMirror = 3

// decodeRBDMirrorGoSnapshot decodes snapshot_get's cls::rbd::SnapshotInfo:
// its namespace of any type decodeRBDSnapshotNamespace knows, fully
// consumed, of which a group namespace's fields are kept.
func decodeRBDMirrorGoSnapshot(data []byte) (rbdMirrorGoSnapshot, error) {
	var s rbdMirrorGoSnapshot
	d := &rbdDecoder{data: data}
	_, body := d.header(1)
	s.ID = body.u64()
	ns, _ := decodeRBDSnapshotNamespace(body)
	s.NamespaceType, s.GroupPool, s.GroupID, s.GroupSnapshotID = ns.Type, ns.GroupPool, ns.GroupID, ns.GroupSnapshotID
	s.Name = body.str()
	_, _, _, _ = body.u64(), body.u32(), body.u32(), body.u32()
	return s, errors.Join(body.done(), d.done())
}

// rbdMirrorGoSnapshots reads the source image's snapshot context and each
// snapshot's record through the Go session to the source OSD.
func rbdMirrorGoSnapshots(t *testing.T, ctx context.Context, c *control.Client, o *cephmsgr.OSDConnection, imageID string) []rbdMirrorGoSnapshot {
	t.Helper()
	header := "rbd_header." + imageID
	p, err := recoveryObjectPlacement(ctx, c, "msgr-mirror", header)
	if err != nil {
		t.Fatal("source image header placement", err)
	}
	read := func(method string, input []byte) []byte {
		t.Helper()
		call, stop := context.WithTimeout(ctx, 20*time.Second)
		defer stop()
		reply, err := o.Request(call, cephmsgr.OSDRequest{MapEpoch: p.Epoch, Object: cephmsgr.OSDObject{Pool: p.PoolID, Name: header, Hash: p.Hash},
			Operations: []cephmsgr.OSDOperation{{Code: cephmsgr.OSDCall, Data: input, Class: cephmsgr.OSDClassInput{Class: "rbd", Method: method, Mode: cephmsgr.OSDCallRead, MaxOutputBytes: 8192}}}})
		if err != nil || len(reply.Operations) != 1 || reply.Operations[0].Result != 0 {
			t.Fatal("Go source", method, err)
		}
		return reply.Operations[0].Data
	}
	snapc, err := decodeRBDSnapContext(read("get_snapcontext", nil))
	if err != nil {
		t.Fatal("source snapshot context", err)
	}
	ids := slices.Clone(snapc.Snapshots)
	slices.Sort(ids)
	var snaps []rbdMirrorGoSnapshot
	for _, id := range ids {
		s, err := decodeRBDMirrorGoSnapshot(read("snapshot_get", binary.LittleEndian.AppendUint64(nil, id)))
		if err != nil || s.ID != id {
			t.Fatal("source snapshot record", id, err)
		}
		snaps = append(snaps, s)
	}
	return snaps
}

func TestRBDMirrorPeerWitnessRequiresSourceIdentity(t *testing.T) {
	const daemon = "172.18.0.9"
	osd := []rbdMirrorSession{
		{PeerType: "client", GlobalID: 4410, Address: daemon, State: "READY", Connected: true},
		{PeerType: "client", GlobalID: 4207, Address: "172.18.0.4", State: "READY", Connected: true},
	}
	peer := []rbdMirrorMonSession{{Entity: rbdMirrorSourcePeer, GlobalID: 4410}}
	if witness := rbdMirrorPeerWitness(osd, peer, daemon); len(witness) != 1 || witness[0].GlobalID != 4410 {
		t.Fatal("source peer session not attributed", witness)
	}
	for name, tc := range map[string]struct {
		osd     []rbdMirrorSession
		mons    []rbdMirrorMonSession
		address string
	}{
		// The correct address and GlobalID under another CephX identity.
		"other entity":       {osd, []rbdMirrorMonSession{{Entity: "client.admin", GlobalID: 4410}}, daemon},
		"destination entity": {osd, []rbdMirrorMonSession{{Entity: "client.rbd-mirror.a", GlobalID: 4410}}, daemon},
		"zero GlobalID":      {[]rbdMirrorSession{{PeerType: "client", Address: daemon}}, []rbdMirrorMonSession{{Entity: rbdMirrorSourcePeer}}, daemon},
		"other GlobalID":     {osd, []rbdMirrorMonSession{{Entity: rbdMirrorSourcePeer, GlobalID: 4207}}, daemon},
		"other address":      {osd, peer, "172.18.0.5"},
		"no address":         {osd, peer, ""},
		"no MON session":     {osd, nil, daemon},
		"not a client":       {[]rbdMirrorSession{{PeerType: "osd", GlobalID: 4410, Address: daemon}}, peer, daemon},
	} {
		if witness := rbdMirrorPeerWitness(tc.osd, tc.mons, tc.address); len(witness) != 0 {
			t.Fatal(name, "attributed a session to the source peer", witness)
		}
	}
}

// A broad native suite must skip this checkpoint before reading any fixture
// input. The empty private directory deliberately cannot satisfy osdFixture.
func TestRBDMirrorRequiresExclusiveMarker(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("CEPH_MSGR_NATIVE_RBD_MIRROR", "")
	t.Setenv("CEPH_MSGR_TEST_OSD", "1")
	t.Setenv("CEPH_MSGR_CONTROL_DIR", dir)
	if !t.Run("unselected", TestCephRBDMirrorPathRecoveryIntegration) {
		t.Fatal("unselected checkpoint accessed the fixture")
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 0 {
		t.Fatal("unselected checkpoint published a fixture control", err)
	}
}

// TestRBDMirrorJournalEventDecoding checks the SnapCreateEvent and
// OpFinishEvent decoder against hand-built encodings, and that a truncated
// or inconsistent event is refused.
func TestRBDMirrorJournalEventDecoding(t *testing.T) {
	envelope := func(v uint8, body []byte) []byte {
		return append(binary.LittleEndian.AppendUint32([]byte{v, 1}, uint32(len(body))), body...)
	}
	meta := envelope(1, binary.LittleEndian.AppendUint32(binary.LittleEndian.AppendUint32(nil, 1700000000), 5))
	group := binary.LittleEndian.AppendUint32(nil, rbdSnapshotNamespaceTypeGroup)
	group = append(binary.LittleEndian.AppendUint64(group, 2), append(rbdGroupString(nil, "ab"), rbdGroupString(nil, "cd")...)...)
	snapCreate := func(ns []byte) []byte {
		body := binary.LittleEndian.AppendUint32(nil, rbdJournalEventSnapCreate)
		body = append(binary.LittleEndian.AppendUint64(body, 7), rbdGroupString(nil, ".group.2_ab_cd")...)
		return append(envelope(5, append(body, envelope(1, ns)...)), meta...)
	}
	opFinish := func(first, second uint64, result int32) []byte {
		body := binary.LittleEndian.AppendUint32(nil, rbdJournalEventOpFinish)
		body = binary.LittleEndian.AppendUint64(binary.LittleEndian.AppendUint64(body, first), second)
		return append(envelope(5, binary.LittleEndian.AppendUint32(body, uint32(result))), meta...)
	}
	e, err := decodeRBDMirrorJournalEvent(snapCreate(group))
	if err != nil || e.Type != rbdJournalEventSnapCreate || e.OpTID != 7 || e.SnapName != ".group.2_ab_cd" || e.NamespaceType != rbdSnapshotNamespaceTypeGroup || e.GroupPool != 2 ||
		e.GroupID != "ab" || e.GroupSnapshotID != "cd" {
		t.Fatal("SnapCreateEvent", e, err)
	}
	if e, err := decodeRBDMirrorJournalEvent(snapCreate(binary.LittleEndian.AppendUint32(nil, 0))); err != nil || e.NamespaceType != 0 || e.GroupID != "" {
		t.Fatal("user-namespace SnapCreateEvent", e, err)
	}
	remove := snapCreate(binary.LittleEndian.AppendUint32(nil, 0))
	binary.LittleEndian.PutUint32(remove[6:], rbdJournalEventSnapRemove)
	if e, err := decodeRBDMirrorJournalEvent(remove); err != nil || e.Type != rbdJournalEventSnapRemove || e.OpTID != 7 || e.SnapName != ".group.2_ab_cd" || e.NamespaceType != 0 {
		t.Fatal("SnapRemoveEvent", e, err)
	}
	if e, err := decodeRBDMirrorJournalEvent(opFinish(7, 7, -16)); err != nil || e.Type != rbdJournalEventOpFinish || e.OpTID != 7 || e.Result != -16 {
		t.Fatal("OpFinishEvent", e, err)
	}
	write := rbdJournalWriteEvent(4096, []byte("abcd"), cephmsgr.OSDTime{Seconds: 1})
	if e, err := decodeRBDMirrorJournalEvent(write); err != nil || e.Type != rbdJournalEventWrite || e.Offset != 4096 || e.Length != 4 {
		t.Fatal("AioWriteEvent", e, err)
	}
	full := snapCreate(group)
	for name, bad := range map[string][]byte{
		"truncated snapshot creation": full[:len(full)-len(meta)-3],
		"no metadata":                 full[:len(full)-len(meta)],
		"op tids differ":              opFinish(7, 8, 0),
		"trailing namespace bytes":    snapCreate(append(slices.Clone(group), 0)),
		"unknown event":               append(envelope(5, binary.LittleEndian.AppendUint32(nil, 99)), meta...),
		// The user namespace is checked as strictly as the group's.
		"empty namespace envelope":  snapCreate(nil),
		"truncated user namespace":  snapCreate([]byte{0, 0}),
		"trailing user namespace":   snapCreate(append(binary.LittleEndian.AppendUint32(nil, 0), 0x63)),
		"truncated group namespace": snapCreate(group[:len(group)-1]),
		"unknown namespace":         snapCreate(binary.LittleEndian.AppendUint32(nil, 9)),
	} {
		if e, err := decodeRBDMirrorJournalEvent(bad); err == nil {
			t.Fatal(name, "accepted", e)
		}
	}
}

// TestRBDSnapshotNamespaceDecoding checks every namespace form the
// decoder knows against hand-built encodings, through snapshot_get's
// SnapshotInfo, and refuses short and trailing forms of each.
func TestRBDSnapshotNamespaceDecoding(t *testing.T) {
	envelope := func(body []byte) []byte {
		return append(binary.LittleEndian.AppendUint32([]byte{1, 1}, uint32(len(body))), body...)
	}
	info := func(ns []byte) []byte {
		body := append(binary.LittleEndian.AppendUint64(nil, 4), envelope(ns)...)
		body = append(body, rbdGroupString(nil, "snap")...)
		body = binary.LittleEndian.AppendUint64(body, 1<<20)
		body = binary.LittleEndian.AppendUint32(binary.LittleEndian.AppendUint32(body, 1700000000), 5)
		body = binary.LittleEndian.AppendUint32(body, 0)
		return append(binary.LittleEndian.AppendUint32([]byte{1, 1}, uint32(len(body))), body...)
	}
	typed := func(kind uint32, fields ...[]byte) []byte {
		b := binary.LittleEndian.AppendUint32(nil, kind)
		for _, f := range fields {
			b = append(b, f...)
		}
		return b
	}
	u32 := func(v uint32) []byte { return binary.LittleEndian.AppendUint32(nil, v) }
	u64 := func(v uint64) []byte { return binary.LittleEndian.AppendUint64(nil, v) }
	str := func(v string) []byte { return rbdGroupString(nil, v) }
	mirror := typed(rbdSnapshotNamespaceTypeMirror, []byte{0, 1}, u32(1), str("peer-uuid"), str(""), u64(0), u64(0), u32(1), u64(3), u64(5))
	forms := map[string]struct {
		ns   []byte
		kind uint32
	}{
		"user":   {typed(rbdSnapshotNamespaceTypeUser), rbdSnapshotNamespaceTypeUser},
		"group":  {typed(rbdSnapshotNamespaceTypeGroup, u64(2), str("ab"), str("cd")), rbdSnapshotNamespaceTypeGroup},
		"trash":  {typed(rbdSnapshotNamespaceTypeTrash, str("old"), u32(0)), rbdSnapshotNamespaceTypeTrash},
		"mirror": {mirror, rbdSnapshotNamespaceTypeMirror},
	}
	for name, f := range forms {
		s, err := decodeRBDMirrorGoSnapshot(info(f.ns))
		if err != nil || s.ID != 4 || s.Name != "snap" || s.NamespaceType != f.kind || f.kind == rbdSnapshotNamespaceTypeGroup && (s.GroupPool != 2 || s.GroupID != "ab" ||
			s.GroupSnapshotID != "cd") {
			t.Fatal(name, "namespace decoded as", s, err)
		}
		if _, err := decodeRBDMirrorGoSnapshot(info(append(slices.Clone(f.ns), 0))); err == nil {
			t.Fatal(name, "namespace with a trailing byte accepted")
		}
		if len(f.ns) > 4 {
			if _, err := decodeRBDMirrorGoSnapshot(info(f.ns[:len(f.ns)-1])); err == nil {
				t.Fatal(name, "truncated namespace accepted")
			}
		}
	}
	for name, ns := range map[string][]byte{"empty": nil, "short type": {0, 0}, "unknown type": typed(9)} {
		if _, err := decodeRBDMirrorGoSnapshot(info(ns)); err == nil {
			t.Fatal(name, "namespace accepted")
		}
	}
}
