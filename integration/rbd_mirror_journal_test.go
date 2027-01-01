package integration_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
)

// The journal-mode phases of the RBD mirror checkpoint
// (TestCephRBDMirrorPathRecoveryIntegration): a fault of the journal path
// and its recovery, and a migration while the daemon runs. Their receipts
// match the fixture's output. Journal encoding stays in the test consumer.

// rbdMirrorJournalPosition mirrors one object position of `rbd journal
// status`.
type rbdMirrorJournalPosition struct {
	Object uint64 `json:"object_number"`
	Tag    uint64 `json:"tag_tid"`
	Entry  uint64 `json:"entry_tid"`
}

type rbdMirrorJournalClient struct {
	ID        string                     `json:"id"`
	State     string                     `json:"state"`
	Positions []rbdMirrorJournalPosition `json:"positions"`
}

type rbdMirrorJournalStatus struct {
	MinimumSet uint64                   `json:"minimum_set"`
	ActiveSet  uint64                   `json:"active_set"`
	Clients    []rbdMirrorJournalClient `json:"clients"`
}

type rbdMirrorJournalFault struct {
	Image                   string                 `json:"image"`
	SourceImageID           string                 `json:"source_image_id"`
	DestinationImageID      string                 `json:"destination_image_id"`
	Before                  rbdMirrorJournalStatus `json:"before"`
	SettlePolls             int                    `json:"settle_polls"`
	BeforeSourceSHA256      string                 `json:"before_source_sha256"`
	BeforeDestinationSHA256 string                 `json:"before_destination_sha256"`
	Peer                    string                 `json:"peer"`
	HelperContainers        int                    `json:"helper_containers"`
	PatchOffset             int                    `json:"patch_offset"`
	PatchBytes              int                    `json:"patch_bytes"`
	Samples                 []struct {
		DestinationSHA256 string `json:"destination_object_sha256"`
		State             string `json:"state"`
	} `json:"samples"`
	SampleSeconds          float64                `json:"sample_seconds"`
	During                 rbdMirrorJournalStatus `json:"during"`
	SourceSHA256           string                 `json:"source_sha256"`
	Applied                bool                   `json:"applied"`
	Loss                   float64                `json:"loss"`
	Drops                  uint64                 `json:"drops"`
	DropsBeforeRestore     uint64                 `json:"drops_before_restore"`
	AppliedBeforeRestore   bool                   `json:"applied_before_restore"`
	Restored               bool                   `json:"restored"`
	StatusAfter            string                 `json:"lease_status_after_restore"`
	HelperContainersAfter  int                    `json:"helper_containers_after_restore"`
	CatchUpSeconds         float64                `json:"catch_up_seconds"`
	DestinationSHA256      string                 `json:"destination_sha256"`
	After                  rbdMirrorJournalStatus `json:"after"`
	AfterPolls             int                    `json:"after_polls"`
	State                  string                 `json:"state"`
	Description            string                 `json:"description"`
	EntriesBehind          *int64                 `json:"entries_behind_primary"`
	AfterDestinationSample string                 `json:"after_destination_object_sha256"`
}

type rbdMirrorImageInfo struct {
	ID       string   `json:"id"`
	Features []string `json:"features"`
	Mirror   *struct {
		Mode     string `json:"mode"`
		State    string `json:"state"`
		GlobalID string `json:"global_id"`
		Primary  bool   `json:"primary"`
	} `json:"mirroring"`
}

type rbdMirrorMigrationStatus struct {
	SourceImageName string `json:"source_image_name"`
	SourceImageID   string `json:"source_image_id"`
	DestImageName   string `json:"dest_image_name"`
	DestImageID     string `json:"dest_image_id"`
	State           string `json:"state"`
}

type rbdMirrorMigration struct {
	Source                   string                    `json:"source"`
	Target                   string                    `json:"target"`
	Created                  rbdMirrorImageInfo        `json:"created"`
	Replica                  rbdMirrorImageInfo        `json:"replica"`
	ReplicaSHA256            string                    `json:"replica_sha256"`
	SourceSHA256             string                    `json:"source_sha256"`
	Prepared                 *rbdMirrorMigrationStatus `json:"prepared"`
	Executed                 *rbdMirrorMigrationStatus `json:"executed"`
	Committed                *rbdMirrorMigrationStatus `json:"committed"`
	DestinationListed        []string                  `json:"destination_listed"`
	RemovalPolls             int                       `json:"removal_polls"`
	RemovalSeconds           float64                   `json:"removal_seconds"`
	TargetInfo               rbdMirrorImageInfo        `json:"target_info"`
	TargetReplica            rbdMirrorImageInfo        `json:"target_replica"`
	TargetSHA256             string                    `json:"target_sha256"`
	TargetReplicaSHA256      string                    `json:"target_replica_sha256"`
	State                    string                    `json:"state"`
	Description              string                    `json:"description"`
	EntriesBehind            *int64                    `json:"entries_behind_primary"`
	CommitPolls              int                       `json:"commit_polls"`
	CommitSeconds            float64                   `json:"commit_seconds"`
	DestinationListedCommit  []string                  `json:"destination_listed_after_commit"`
	SourceListedAfterCommit  []string                  `json:"source_listed_after_commit"`
	SourceListedAfterPrepare []string                  `json:"source_listed_after_prepare"`
}

// Mirror tests use the source session and a bounded wait for each
// request. Keep the same placement for a sequence of header reads.
func rbdMirrorSource(t *testing.T, ctx context.Context, c *control.Client, o *osd.Connection, object string) func(...osd.Operation) (osd.Reply, error) {
	t.Helper()
	p, err := recoveryObjectPlacement(ctx, c, "msgr-mirror", object)
	if err != nil {
		t.Fatal("source object placement", object, err)
	}
	route := rbdRoute{Epoch: p.Epoch, Pool: p.PoolID, Object: object, Hash: p.Hash}
	return func(ops ...osd.Operation) (osd.Reply, error) {
		call, stop := context.WithTimeout(ctx, 20*time.Second)
		defer stop()
		return o.Request(call, rbdRequest(route, ops...))
	}
}

// rbdMirrorGoCall sends one read-mode class call through the Go session to
// the source OSD and returns its output, or nil with the server's code.
func rbdMirrorGoCall(t *testing.T, ctx context.Context, c *control.Client, o *osd.Connection, object, class, method string, input []byte) ([]byte, int32) {
	t.Helper()
	send := rbdMirrorSource(t, ctx, c, o, object)
	reply, err := send(rbdClassOp(class, method, osd.CallRead, input, 65536))
	var server *osd.Error
	if errors.As(err, &server) {
		return nil, server.Code
	}
	if err != nil || len(reply.Operations) != 1 || reply.Operations[0].Result != 0 {
		t.Fatal("Go source", class, method, object, err)
	}
	return reply.Operations[0].Data, 0
}

// rbdMirrorGoClients reads the source journal's registered clients.
func rbdMirrorGoClients(t *testing.T, ctx context.Context, c *control.Client, o *osd.Connection, imageID string) []rbdJournalClient {
	t.Helper()
	out, code := rbdMirrorGoCall(t, ctx, c, o, "journal."+imageID, "journal", "client_list", rbdJournalClientListInput())
	clients, err := decodeRBDJournalClients(out)
	if code != 0 || err != nil {
		t.Fatal("Go journal client_list", code, err)
	}
	return clients
}

// rbdMirrorClientsMatch says whether the clients Go decoded are exactly the
// native journal status's: the same IDs, states and object positions.
func rbdMirrorClientsMatch(goClients []rbdJournalClient, native rbdMirrorJournalStatus) error {
	if len(goClients) != len(native.Clients) {
		return fmt.Errorf("Go reads %d journal clients, native %d", len(goClients), len(native.Clients))
	}
	for _, g := range goClients {
		at := slices.IndexFunc(native.Clients, func(n rbdMirrorJournalClient) bool { return n.ID == g.ID })
		if at < 0 {
			return fmt.Errorf("journal client %q is not in the native status", g.ID)
		}
		n := native.Clients[at]
		state := map[uint8]string{0: "connected", 1: "disconnected"}[g.State]
		if state != n.State || len(g.Positions) != len(n.Positions) {
			return fmt.Errorf("journal client %q: Go state %d with %d positions, native %q with %d", g.ID, g.State, len(g.Positions), n.State, len(n.Positions))
		}
		for i, p := range g.Positions {
			if q := n.Positions[i]; p.Object != q.Object || p.Tag != q.Tag || p.Entry != q.Entry {
				return fmt.Errorf("journal client %q position %d: Go %+v, native %+v", g.ID, i, p, q)
			}
		}
	}
	return nil
}

// rbdMirrorPeer returns the one client other than the image client.
func rbdMirrorPeer(clients []rbdJournalClient) (image, peer *rbdJournalClient) {
	for i := range clients {
		switch {
		case clients[i].ID == "" && image == nil:
			image = &clients[i]
		case clients[i].ID != "" && peer == nil:
			peer = &clients[i]
		default:
			return nil, nil
		}
	}
	return image, peer
}

// rbdJournalAfter orders journal positions by tag, then entry.
func rbdJournalAfter(tag, entry uint64, than rbdJournalPosition) bool {
	return tag > than.Tag || tag == than.Tag && entry > than.Entry
}

// rbdMirrorPatchEntries returns the entries after a commit front, which
// must all be under one tag: the AioWrite events, whose data replayed in
// order onto before must give after, and at most one trailing AioFlush. It
// returns the tag and the newest entry.
func rbdMirrorPatchEntries(entries []rbdJournalEntry, front rbdJournalPosition, before, after []byte) (uint64, rbdJournalEntry, error) {
	var tail []rbdJournalEntry
	for _, e := range entries {
		if rbdJournalAfter(e.Tag, e.EntryID, front) {
			tail = append(tail, e)
		}
	}
	if len(tail) == 0 {
		return 0, rbdJournalEntry{}, errors.New("no journal entry after the commit front")
	}
	tag := tail[0].Tag
	replayed := slices.Clone(before)
	writes := 0
	for i, e := range tail {
		if e.Tag != tag {
			return 0, rbdJournalEntry{}, fmt.Errorf("journal entries after the commit front are under tags %d and %d", tag, e.Tag)
		}
		if i > 0 && e.EntryID != tail[i-1].EntryID+1 {
			return 0, rbdJournalEntry{}, fmt.Errorf("journal entries %d and %d of tag %d are not consecutive", tail[i-1].EntryID, e.EntryID, tag)
		}
		ev, err := decodeRBDJournalEvent(e.Payload)
		if err != nil {
			return 0, rbdJournalEntry{}, fmt.Errorf("journal entry %d of tag %d: %w", e.EntryID, tag, err)
		}
		switch {
		case ev.Type == rbdJournalEventWrite && writes == i:
			if ev.Offset+ev.Length > uint64(len(replayed)) {
				return 0, rbdJournalEntry{}, fmt.Errorf("journal write %d of tag %d ends past the %d-byte object", e.EntryID, tag, len(replayed))
			}
			copy(replayed[ev.Offset:], ev.Data)
			writes++
		case ev.Type == rbdJournalEventFlush && i == len(tail)-1 && writes > 0:
		default:
			return 0, rbdJournalEntry{}, fmt.Errorf("journal entry %d of tag %d is event %d, not a write or one closing flush", e.EntryID, tag, ev.Type)
		}
	}
	if !bytes.Equal(replayed, after) {
		return 0, rbdJournalEntry{}, errors.New("the journal's writes replayed onto the earlier object do not give the later one")
	}
	return tag, tail[len(tail)-1], nil
}

// rbdMirrorJournalFaultClaims judges the journal-cut and journal-restore
// phases (after each, in turn, through cut). before is the source's data
// object as Go read it before the cut.
//
// Before the fault the fixture let the journal settle: its image client and
// exactly one peer, the daemon's, at the same newest commit position. During
// the cut Go reads the journal's clients as native `rbd journal status`
// lists them: the peer still at that position while the image client moved
// on; and the source journal's entries after that position, all under one
// tag whose TagData names no mirror UUID (the primary's own tag) with the
// predecessor the earlier commit front, are the patch's AioWrite events
// (and at most a closing AioFlush), which replayed onto Go's earlier read
// of the source's data object give Go's later read, the native source
// digest. The destination's data object stays as it was in every sample,
// and the source OSD's netem counters show the drops. After the restore
// the destination's data object is that source digest, the journal has
// settled again at the newest entry Go decoded (both clients, read by Go
// as native status lists them), and the destination replays no entry
// behind. The restore's lease refusal and absent helpers are its receipt.
func rbdMirrorJournalFaultClaims(t *testing.T, ctx context.Context, c *control.Client, o *osd.Connection, r rbdMirrorReceipt, before []byte, cut bool,
	summary map[string]any) {
	t.Helper()
	f := r.JournalFault
	g := r.JournalGroupSnapshot
	digest := func(data []byte) string { return fmt.Sprintf("%x", sha256.Sum256(data)) }
	if f.Image != "jpath" || f.SourceImageID != g.SourceImageID || f.DestinationImageID != g.DestinationImageID || f.Peer != r.Mirror.DaemonAddress ||
		f.BeforeSourceSHA256 != digest(before) || f.BeforeDestinationSHA256 != f.BeforeSourceSHA256 || f.SettlePolls < 1 {
		t.Fatalf("journal fault scope or bytes before it: %+v", f)
	}
	if len(f.Before.Clients) != 2 || f.Before.Clients[0].ID != "" && f.Before.Clients[1].ID != "" {
		t.Fatalf("journal before the fault does not list the image client and one peer: %+v", f.Before)
	}
	var beforeImage, beforePeer rbdMirrorJournalClient
	for _, cl := range f.Before.Clients {
		if cl.ID == "" {
			beforeImage = cl
		} else {
			beforePeer = cl
		}
	}
	if len(beforeImage.Positions) == 0 || len(beforePeer.Positions) == 0 || beforePeer.Positions[0] != beforeImage.Positions[0] || beforePeer.ID == "" {
		t.Fatalf("journal had not settled before the fault: %+v", f.Before)
	}
	front := rbdJournalPosition{Object: beforeImage.Positions[0].Object, Tag: beforeImage.Positions[0].Tag, Entry: beforeImage.Positions[0].Entry}
	pool, err := recoveryObjectPlacement(ctx, c, "msgr-mirror", "rbd_header."+f.SourceImageID)
	if err != nil {
		t.Fatal(err)
	}
	if cut {
		if !f.Applied || f.Loss != 100 || f.Drops == 0 || f.HelperContainers == 0 || f.PatchOffset != 512<<10 || f.PatchBytes != 8<<10 || len(f.Samples) < 4 || f.SampleSeconds < 20 {
			t.Fatalf("journal fault: %+v", f)
		}
		for i, s := range f.Samples {
			if s.DestinationSHA256 != f.BeforeDestinationSHA256 {
				t.Fatalf("the destination's data object changed in sample %d of the journal fault: %+v", i, s)
			}
		}
		// Go's read of the journal's clients is native status's during
		// the cut: the peer where it was, the image client past it.
		clients := rbdMirrorGoClients(t, ctx, c, o, f.SourceImageID)
		if err := rbdMirrorClientsMatch(clients, f.During); err != nil {
			t.Fatal("during the journal fault:", err)
		}
		image, peer := rbdMirrorPeer(clients)
		if image == nil || peer == nil || peer.ID != beforePeer.ID || len(peer.Positions) != len(beforePeer.Positions) || len(image.Positions) == 0 ||
			!rbdJournalAfter(image.Positions[0].Tag, image.Positions[0].Entry, front) {
			t.Fatalf("during the journal fault the peer moved or the image client did not: %+v, before %+v", clients, f.Before)
		}
		for i, p := range peer.Positions {
			if q := beforePeer.Positions[i]; p.Object != q.Object || p.Tag != q.Tag || p.Entry != q.Entry {
				t.Fatalf("the peer's commit position moved during the journal fault: %+v, before %+v", peer.Positions, beforePeer.Positions)
			}
		}
		// The source's patch, as journal entries under the primary's tag.
		during := rbdMirrorGoObject(t, ctx, c, o, fmt.Sprintf("rbd_data.%s.%016x", f.SourceImageID, 0))
		want := slices.Clone(before)
		if len(want) < f.PatchOffset+f.PatchBytes {
			want = append(want, make([]byte, f.PatchOffset+f.PatchBytes-len(want))...)
		}
		copy(want[f.PatchOffset:], rbdMirrorPayload(f.PatchBytes, 55))
		if !bytes.Equal(during, want) || digest(during) != f.SourceSHA256 || f.SourceSHA256 == f.BeforeSourceSHA256 {
			t.Fatal("the source's data object during the journal fault is not the earlier one with the patch, as native read it")
		}
		entries := rbdMirrorGoJournal(t, ctx, c, o, pool.PoolID, f.SourceImageID)
		padded := slices.Clone(before)
		if len(padded) < len(during) {
			padded = append(padded, make([]byte, len(during)-len(padded))...)
		}
		tag, newest, err := rbdMirrorPatchEntries(entries, front, padded, during)
		if err != nil {
			t.Fatal("the source journal's entries after the earlier commit front:", err)
		}
		if image.Positions[0].Tag != tag || image.Positions[0].Entry != newest.EntryID || image.Positions[0].Object != newest.Object {
			t.Fatalf("the image client's commit position %+v is not the newest patch entry %d of tag %d in object %d", image.Positions[0], newest.EntryID, tag, newest.Object)
		}
		out, code := rbdMirrorGoCall(t, ctx, c, o, "journal."+f.SourceImageID, "journal", "get_tag", binary.LittleEndian.AppendUint64(nil, tag))
		tags, err := decodeRBDJournalTags(append(binary.LittleEndian.AppendUint32(nil, 1), out...))
		if code != 0 || err != nil || len(tags) != 1 || tags[0].TID != tag {
			t.Fatal("Go journal get_tag", tag, code, err)
		}
		td, err := decodeRBDJournalTagData(tags[0].Data)
		if err != nil || td.MirrorUUID != "" {
			t.Fatalf("the patch's tag %d is not the primary's own: %+v %v", tag, td, err)
		}
		if tag != front.Tag && (!td.CommitValid || td.PredecessorTag != front.Tag || td.PredecessorEnt != front.Entry) {
			t.Fatalf("the patch's new tag %d does not follow the earlier commit front %+v: %+v", tag, front, td)
		}
		summary["journal_fault_tag"], summary["journal_fault_newest_entry"] = tag, newest.EntryID
		return
	}
	// The restore.
	if !f.AppliedBeforeRestore || f.DropsBeforeRestore < f.Drops || !f.Restored || f.StatusAfter == "" || f.HelperContainersAfter != 0 {
		t.Fatalf("journal fault restoration: %+v", f)
	}
	if f.DestinationSHA256 != f.SourceSHA256 || f.AfterDestinationSample != f.SourceSHA256 || f.State != "up+replaying" || f.EntriesBehind == nil || *f.EntriesBehind != 0 {
		t.Fatalf("the destination did not replay the patch after the restore: %+v", f)
	}
	clients := rbdMirrorGoClients(t, ctx, c, o, f.SourceImageID)
	if err := rbdMirrorClientsMatch(clients, f.After); err != nil {
		t.Fatal("after the journal restore:", err)
	}
	image, peer := rbdMirrorPeer(clients)
	entries := rbdMirrorGoJournal(t, ctx, c, o, pool.PoolID, f.SourceImageID)
	newest := entries[len(entries)-1]
	if image == nil || peer == nil || peer.ID != beforePeer.ID || len(peer.Positions) == 0 || len(image.Positions) == 0 || peer.Positions[0] != image.Positions[0] ||
		peer.Positions[0] != (rbdJournalPosition{Object: newest.Object, Tag: newest.Tag, Entry: newest.EntryID}) {
		t.Fatalf("after the restore the peer's commit position is not the newest entry (tag %d entry %d object %d): %+v", newest.Tag, newest.EntryID, newest.Object, clients)
	}
	after := rbdMirrorGoObject(t, ctx, c, o, fmt.Sprintf("rbd_data.%s.%016x", f.SourceImageID, 0))
	if digest(after) != f.DestinationSHA256 {
		t.Fatal("the destination's data object after the restore is not the source's as Go reads it")
	}
	summary["journal_fault_drops"], summary["journal_fault_catch_up_seconds"] = f.DropsBeforeRestore, f.CatchUpSeconds
	t.Logf("RBD_MIRROR_JOURNAL_FAULT image=%s peer=%s front_before=%+v newest=tag %d entry %d object %d drops=%d samples=%d catch_up=%.1fs",
		f.SourceImageID, beforePeer.ID, front, newest.Tag, newest.EntryID, newest.Object, f.DropsBeforeRestore, len(f.Samples), f.CatchUpSeconds)
}

// rbdMirrorMigrationClaims judges one journal-mode migration phase with the
// daemon running (step "prepare", "execute" or "commit"), through Go reads
// of the source cluster compared with the native records:
//
//   - prepare: jmig was journal-mirrored, ENABLED and primary, its replica
//     at the destination non-primary under the same global ID with the
//     same data object. After the prepare Go finds jmig out of its
//     directory with a source MigrationSpec naming jmig2 and recording
//     journal-mode mirroring, jmig2 in its directory with the destination
//     MigrationSpec, PREPARED, as native `rbd status` lists the pair, and
//     neither image with a mirror record (librbd/api/Migration.cc
//     disable_mirroring). The daemon, finding the primary gone and its
//     replica linked to it (tools/rbd_mirror/image_replayer/
//     BootstrapRequest.cc, -ENOLINK), moved the replica to the trash
//     (tools/rbd_mirror/ImageReplayer.cc): the destination no longer lists
//     jmig.
//   - execute: jmig2's record is EXECUTED as native status lists it, and
//     its data object, as Go reads it, is jmig's.
//   - commit: jmig's header is gone, jmig2 has no MigrationSpec (its
//     migration_get answers -EINVAL once the MIGRATING feature is cleared)
//     and its mirror record, as Go reads it, is ENABLED in journal mode
//     under a new global ID, the one native librbd reports with jmig2
//     primary; the
//     daemon replays jmig2 to the destination under that ID, non-primary,
//     with no entry behind and the data object Go reads at the source.
func rbdMirrorMigrationClaims(t *testing.T, ctx context.Context, c *control.Client, o *osd.Connection, r rbdMirrorReceipt, step string, summary map[string]any) {
	t.Helper()
	m := r.Migration
	src := m.Created.ID
	dirID := func(name string) (string, int32) {
		out, code := rbdMirrorGoCall(t, ctx, c, o, "rbd_directory", "rbd", "dir_get_id", rbdGroupString(nil, name))
		if code != 0 {
			return "", code
		}
		d := &rbdDecoder{data: out}
		id := d.str()
		if err := d.done(); err != nil {
			t.Fatal("dir_get_id output", err)
		}
		return id, 0
	}
	spec := func(id string) (*rbdMigrationSpec, int32) {
		out, code := rbdMirrorGoCall(t, ctx, c, o, "rbd_header."+id, "rbd", "migration_get", nil)
		if code != 0 {
			return nil, code
		}
		s, err := decodeRBDMigrationSpec(out)
		if err != nil {
			t.Fatal("migration_get output", err)
		}
		return &s, 0
	}
	mirror := func(id string) (*rbdMirrorImage, int32) {
		out, code := rbdMirrorGoCall(t, ctx, c, o, "rbd_mirroring", "rbd", "mirror_image_get", rbdGroupString(nil, id))
		if code != 0 {
			return nil, code
		}
		mi, err := decodeRBDMirrorImage(out)
		if err != nil {
			t.Fatal("mirror_image_get output", err)
		}
		return &mi, 0
	}
	object := func(id string) string {
		return fmt.Sprintf("%x", sha256.Sum256(rbdMirrorGoObject(t, ctx, c, o, fmt.Sprintf("rbd_data.%s.%016x", id, 0))))
	}
	pool, err := recoveryObjectPlacement(ctx, c, "msgr-mirror", "rbd_directory")
	if err != nil {
		t.Fatal(err)
	}
	cr, rp := m.Created.Mirror, m.Replica.Mirror
	if m.Source != "jmig" || m.Target != "jmig2" || src == "" || !slices.Contains(m.Created.Features, "journaling") || cr == nil || cr.Mode != "journal" ||
		cr.State != "enabled" || !cr.Primary || cr.GlobalID == "" || rp == nil || rp.GlobalID != cr.GlobalID || rp.Primary || m.ReplicaSHA256 != m.SourceSHA256 {
		t.Fatalf("journal-mirrored migration source and its replica: %+v", m)
	}
	target, code := dirID("jmig2")
	switch step {
	case "prepare":
		if object(src) != m.SourceSHA256 {
			t.Fatal("jmig's data object as Go reads it is not the native digest")
		}
		if _, code := dirID("jmig"); code != -2 || target == "" || target == src {
			t.Fatalf("after the prepare jmig is in its directory or jmig2 is not (%d, %q)", code, target)
		}
		s, code1 := spec(src)
		d, code2 := spec(target)
		_, code3 := mirror(src)
		_, code4 := mirror(target)
		p := m.Prepared
		if code1 != 0 || code2 != 0 || s.HeaderType != rbdMigrationHeaderSource || s.ImageName != "jmig2" || s.ImageID != target || s.PoolID != pool.PoolID || !s.Mirroring ||
			s.MirrorImageMode != rbdMirrorImageModeJournal || s.State != rbdMigrationStatePrepared || d.HeaderType != rbdMigrationHeaderDestination || d.ImageName != "jmig" ||
			d.ImageID != src || !d.Mirroring || d.MirrorImageMode != rbdMirrorImageModeJournal || d.State != rbdMigrationStatePrepared || code3 != -2 || code4 != -2 || p == nil ||
			p.SourceImageID != src || p.DestImageID != target || p.SourceImageName != "jmig" || p.DestImageName != "jmig2" || p.State != "prepared" {
			t.Fatalf("after the prepare the migration records or mirror records differ: jmig %+v (%d), jmig2 %+v (%d), mirror codes %d %d, native %+v", s, code1, d, code2, code3,
				code4, p)
		}
		if m.RemovalPolls < 1 || slices.Contains(m.DestinationListed, "jmig") || slices.Contains(m.SourceListedAfterPrepare, "jmig") ||
			!slices.Contains(m.SourceListedAfterPrepare, "jmig2") {
			t.Fatalf("after the prepare the destination still lists jmig, or the source listing differs: %+v", m)
		}
		summary["migration_replica_removal_seconds"] = m.RemovalSeconds
	case "execute":
		d, code1 := spec(target)
		x := m.Executed
		if code != 0 || code1 != 0 || d.HeaderType != rbdMigrationHeaderDestination || d.ImageID != src || d.State != rbdMigrationStateExecuted || x == nil ||
			x.DestImageID != target || x.SourceImageID != src || x.State != "executed" || object(target) != m.SourceSHA256 {
			t.Fatalf("after the execute jmig2 is not the EXECUTED destination of jmig with its data: %+v (%d), native %+v", d, code1, x)
		}
	case "commit":
		ti, tr := m.TargetInfo.Mirror, m.TargetReplica.Mirror
		_, code1 := spec(target)
		_, code2 := rbdMirrorGoCall(t, ctx, c, o, "rbd_header."+src, "rbd", "get_features", binary.LittleEndian.AppendUint64(nil, rbdNoSnap))
		mi, code3 := mirror(target)
		// Without the MIGRATING feature migration_get answers -EINVAL
		// (cls/rbd/cls_rbd.cc read_migration).
		if code != 0 || m.TargetInfo.ID != target || code1 != -22 || code2 != -2 || code3 != 0 || mi.State != rbdMirrorImageStateEnabled || mi.Mode != rbdMirrorImageModeJournal ||
			mi.GlobalID == "" || mi.GlobalID == cr.GlobalID || ti == nil || ti.GlobalID != mi.GlobalID || !ti.Primary || ti.Mode != "journal" || ti.State != "enabled" ||
			m.Committed != nil {
			t.Fatalf("after the commit jmig2 is not mirrored in journal mode under a new global ID: %+v (%d), migration %d, jmig header %d, native %+v", mi, code3, code1, code2, ti)
		}
		if tr == nil || tr.GlobalID != mi.GlobalID || tr.Primary || m.State != "up+replaying" || m.EntriesBehind == nil || *m.EntriesBehind != 0 ||
			m.TargetSHA256 != m.SourceSHA256 || m.TargetReplicaSHA256 != m.TargetSHA256 || object(target) != m.TargetSHA256 || !slices.Contains(m.DestinationListedCommit, "jmig2") ||
			slices.Contains(m.DestinationListedCommit, "jmig") || slices.Contains(m.SourceListedAfterCommit, "jmig") {
			t.Fatalf("after the commit the destination does not replay jmig2 under its new global ID with its data: %+v", m)
		}
		summary["migration_commit_replay_seconds"] = m.CommitSeconds
		t.Logf("RBD_MIRROR_MIGRATION source=%s target=%s global_ids=%s->%s replica_removed_after=%.1fs replayed_after=%.1fs", src, target, cr.GlobalID, mi.GlobalID,
			m.RemovalSeconds, m.CommitSeconds)
	default:
		t.Fatal("unknown migration step", step)
	}
}

// TestRBDMirrorJournalPatchEntries refuses journal tails that do not replay
// the patch: a foreign tag, a gap, an event out of place and a write that
// does not give the later bytes.
func TestRBDMirrorJournalPatchEntries(t *testing.T) {
	before := make([]byte, 64)
	after := slices.Clone(before)
	copy(after[16:], []byte("patchpatch"))
	entry := func(tag, id uint64, payload []byte) rbdJournalEntry {
		return rbdJournalEntry{Object: id % 4, Tag: tag, EntryID: id, Payload: payload}
	}
	write := func(offset uint64, data []byte) []byte {
		return rbdJournalWriteEvent(offset, data, osd.Time{Seconds: 1})
	}
	flush := rbdJournalFlushEventForTest()
	old := entry(3, 4, write(0, []byte("old")))
	good := []rbdJournalEntry{old, entry(4, 0, write(16, []byte("patch"))), entry(4, 1, write(21, []byte("patch"))), entry(4, 2, flush)}
	front := rbdJournalPosition{Object: 0, Tag: 3, Entry: 4}
	tag, newest, err := rbdMirrorPatchEntries(good, front, before, after)
	if err != nil || tag != 4 || newest.EntryID != 2 {
		t.Fatal("the patch's entries refused", tag, newest, err)
	}
	for name, entries := range map[string][]rbdJournalEntry{
		"nothing after the front": {old},
		"two tags":                {old, entry(4, 0, write(16, []byte("patch"))), entry(5, 0, write(21, []byte("patch")))},
		"a gap":                   {old, entry(4, 0, write(16, []byte("patch"))), entry(4, 2, write(21, []byte("patch")))},
		"a flush first":           {old, entry(4, 0, flush), entry(4, 1, write(16, []byte("patchpatch")))},
		"a write after the flush": {old, entry(4, 0, write(16, []byte("patch"))), entry(4, 1, flush), entry(4, 2, write(21, []byte("patch")))},
		"other bytes":             {old, entry(4, 0, write(16, []byte("patch"))), entry(4, 1, write(21, []byte("pitch")))},
		"half the patch":          {old, entry(4, 0, write(16, []byte("patch")))},
		"past the object":         {old, entry(4, 0, write(60, []byte("patchpatch")))},
		"undecodable":             {old, entry(4, 0, []byte{1, 2, 3})},
	} {
		if _, _, err := rbdMirrorPatchEntries(entries, front, before, after); err == nil {
			t.Errorf("%s: admitted", name)
		}
	}
	// A tail under the front's own tag continues it.
	same := []rbdJournalEntry{old, entry(3, 5, write(16, []byte("patchpatch")))}
	if tag, _, err := rbdMirrorPatchEntries(same, front, before, after); err != nil || tag != 3 {
		t.Fatal("a tail under the front's tag refused", err)
	}
}

// TestRBDMirrorClientsMatch refuses Go journal clients that differ from the
// native status in number, ID, state or any position.
func TestRBDMirrorClientsMatch(t *testing.T) {
	goClients := []rbdJournalClient{{ID: "", Positions: []rbdJournalPosition{{1, 3, 9}, {0, 3, 8}}}, {ID: "peer", Positions: []rbdJournalPosition{{1, 3, 9}}}}
	native := func() rbdMirrorJournalStatus {
		return rbdMirrorJournalStatus{Clients: []rbdMirrorJournalClient{
			{ID: "peer", State: "connected", Positions: []rbdMirrorJournalPosition{{1, 3, 9}}},
			{ID: "", State: "connected", Positions: []rbdMirrorJournalPosition{{1, 3, 9}, {0, 3, 8}}}}}
	}
	if err := rbdMirrorClientsMatch(goClients, native()); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*rbdMirrorJournalStatus){
		"a client missing":  func(s *rbdMirrorJournalStatus) { s.Clients = s.Clients[:1] },
		"another ID":        func(s *rbdMirrorJournalStatus) { s.Clients[0].ID = "other" },
		"disconnected":      func(s *rbdMirrorJournalStatus) { s.Clients[0].State = "disconnected" },
		"an older position": func(s *rbdMirrorJournalStatus) { s.Clients[0].Positions[0].Entry = 8 },
		"another object":    func(s *rbdMirrorJournalStatus) { s.Clients[1].Positions[1].Object = 2 },
		"a position too many": func(s *rbdMirrorJournalStatus) {
			s.Clients[0].Positions = append(s.Clients[0].Positions, rbdMirrorJournalPosition{0, 3, 8})
		},
	} {
		s := native()
		change(&s)
		if err := rbdMirrorClientsMatch(goClients, s); err == nil {
			t.Errorf("%s: admitted", name)
		}
	}
	if image, peer := rbdMirrorPeer(goClients); image == nil || peer == nil || peer.ID != "peer" {
		t.Fatal("the image client and its peer not found")
	}
	if image, peer := rbdMirrorPeer(append(slices.Clone(goClients), rbdJournalClient{ID: "second"})); image != nil || peer != nil {
		t.Fatal("two peers admitted")
	}
}

// rbdJournalFlushEventForTest is EventEntry{AioFlushEvent} with its
// metadata, as rbdJournalWriteEvent builds a write.
func rbdJournalFlushEventForTest() []byte {
	b := binary.LittleEndian.AppendUint32([]byte{5, 1}, 4)
	b = binary.LittleEndian.AppendUint32(b, rbdJournalEventFlush)
	return append(b, rbdEnvelope(make([]byte, 8))...)
}
