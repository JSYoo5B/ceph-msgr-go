package integration_test

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/cephmsgr"
)

// The multi-PG cells hold appends of the one Go lock owner in two PGs at
// once. The journal's data objects are in a pool of their own with two PGs,
// replicated (size 3) or erasure-coded (k=2, m=1, overwrites allowed), on
// the three BlueStore OSDs; the image and journal headers stay in the owned
// pool. The fixture's setup creates the journaling image until journal
// objects 0 and 1 hash to different PGs of that pool, A and B
// (integration/fixture/rbd_journal_multi.go); the test checks the setup's
// own hashes against the OSDMap's raw placement seeds. align-primary makes
// A led by the image header's primary H, so entry 0 travels on the
// connection that took the lock, and split-primary keeps B led apart from
// H, so entry 1 travels on a second connection to B's primary; each issues
// one `osd primary-temp` only where CRUSH did not already place the PG so.
// The member paused is the third OSD, a member of both PGs and the primary
// of neither, so both appends wait for it at once.
//
// The source at ceph/ceph/blob/v20.2.4/src/ gives the expected native
// behaviour: each PG orders, holds and completes its own writes, and each
// primary answers its own client op once every member of its PG committed
// (osd/PrimaryLogPG.cc eval_repop, osd/ReplicatedBackend.cc,
// osd/ECCommon.cc try_finish_rmw); a blocklist entry is checked at
// PrimaryLogPG::do_op admission against the request's source address and
// the PG's own map (osd/OSDMap.cc is_blocklisted), and each PG advances
// to a new map on its own (osd/PeeringState.cc advance_map).
//
// The subject never resends an append and never applies or commits an
// entry. Consumer choices kept explicit here: the two-PG pool, the
// alignment of A with H and the split of B, the paused member, and the
// two stats that probe the fence. Not covered: more than two PGs, a PG led
// by the paused member, and an owner whose OSD connections share one nonce.
//
// Everything journal-specific is the test-only consumer code of
// rbd_journal_test.go. The product is unchanged.

// TestCephRBDJournalMultiPGHoldIntegration holds entries 0 and 1 in two PGs
// of the replicated two-PG journal pool. After a watch ping the subject
// leases a pause of the third OSD and sends entry 0 to journal object 0 on
// the connection to A's primary (H, the lock's) and entry 1 to journal
// object 1 on its connection to B's primary. Each primary lists exactly its
// own op of the subject at "waiting for sub ops" with one replica commit;
// both PGs are active+clean in the interval the lock was taken in. The
// subject resumes the member within the lease and each caller receives one
// known answer 0 for the transaction its own primary listed; each PG is
// then in the same interval with every peer at its primary's new last
// update. A native observation shows journal objects 0 and 1 each as its
// earlier bytes followed by exactly its entry; the subject releases the lock
// and native librbd replays the two entries once each, in order.
//
//scenario:row rbd.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-3.osd-profile-legacy-v6.t-rbdjournalmultipghold key=aes service=aes mode=crc family=4 stress= runtime=host osd=1 osd_store=bluestore osd_replicas=3 osd_profile=legacy-v6 rbd=1 capabilities=rbd-journal-multi-pg-hold
//scenario:row rbd.aes256k.ip6.container.osd-store-bluestore.osd-replicas-3.osd-profile-legacy-v6.t-rbdjournalmultipghold key=aes256k service=aes256k family=6 stress= runtime=container osd=1 osd_store=bluestore osd_replicas=3 osd_profile=legacy-v6 rbd=1 capabilities=rbd-journal-multi-pg-hold
//scenario:covers RBD underlying I/O
//fixture:isolated adds a two-PG replicated journal pool with primary overrides and pauses one OSD under a lease
func TestCephRBDJournalMultiPGHoldIntegration(t *testing.T) {
	runRBDJournalLostAppend(t, rbdJournalVariantMultiPGHold)
}

// TestCephRBDJournalErasureMultiPGHoldIntegration is the multi-PG hold on
// the erasure-coded two-PG journal pool: each primary lists its op at
// "started" with its own shard's sub-write started and committed.
//
//scenario:row rbd.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-3.osd-profile-legacy-v6.t-rbdjournalerasuremultipghold key=aes service=aes mode=crc family=4 stress= runtime=host osd=1 osd_store=bluestore osd_replicas=3 osd_profile=legacy-v6 rbd=1 capabilities=rbd-journal-erasure-multi-pg-hold
//scenario:row rbd.aes256k.ip6.container.osd-store-bluestore.osd-replicas-3.osd-profile-legacy-v6.t-rbdjournalerasuremultipghold key=aes256k service=aes256k family=6 stress= runtime=container osd=1 osd_store=bluestore osd_replicas=3 osd_profile=legacy-v6 rbd=1 capabilities=rbd-journal-erasure-multi-pg-hold
//scenario:covers RBD underlying I/O
//fixture:isolated adds a two-PG erasure-coded journal pool with primary overrides and pauses one OSD under a lease
func TestCephRBDJournalErasureMultiPGHoldIntegration(t *testing.T) {
	runRBDJournalLostAppend(t, "erasure-"+rbdJournalVariantMultiPGHold)
}

// TestCephRBDJournalMultiPGFencedIntegration fences the subject while its
// entries 0 and 1 are held in PGs A and B. The fixture's fence blocklists
// the lock record's address and records, for A and for B, the epoch of the
// PG's own map once it had the fenced one. Both primaries still list their
// op unchanged and both callers are pending. On the lock's connection the
// subject then stats an object of PG A, which A's primary refuses at once
// with -108; on its connection to B's primary it stats an object of PG B,
// which B's primary admits and answers -2 (no such object): the entry made
// from the lock record names the lock connection's address, and the
// connection to B has its own nonce. After the resume each append gets one
// known answer 0 for the transaction its primary listed. A native
// observation shows both entries once each, the lock record still the
// subject's, its watch gone and its address blocklisted; native librbd then
// breaks the record and replays the two entries once each, in order.
//
//scenario:row rbd.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-3.osd-profile-legacy-v6.t-rbdjournalmultipgfenced key=aes service=aes mode=crc family=4 stress= runtime=host osd=1 osd_store=bluestore osd_replicas=3 osd_profile=legacy-v6 rbd=1 capabilities=rbd-journal-multi-pg-fenced
//scenario:row rbd.aes256k.ip6.container.osd-store-bluestore.osd-replicas-3.osd-profile-legacy-v6.t-rbdjournalmultipgfenced key=aes256k service=aes256k family=6 stress= runtime=container osd=1 osd_store=bluestore osd_replicas=3 osd_profile=legacy-v6 rbd=1 capabilities=rbd-journal-multi-pg-fenced
//scenario:covers RBD underlying I/O
//fixture:isolated adds a two-PG replicated journal pool with primary overrides, fences the Go lock owner, pauses one OSD
func TestCephRBDJournalMultiPGFencedIntegration(t *testing.T) {
	runRBDJournalLostAppend(t, rbdJournalVariantMultiPGFenced)
}

// TestCephRBDJournalErasureMultiPGFencedIntegration is the multi-PG fenced
// cell on the erasure-coded two-PG journal pool.
//
//scenario:row rbd.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-3.osd-profile-legacy-v6.t-rbdjournalerasuremultipgfenced key=aes service=aes mode=crc family=4 stress= runtime=host osd=1 osd_store=bluestore osd_replicas=3 osd_profile=legacy-v6 rbd=1 capabilities=rbd-journal-erasure-multi-pg-fenced
//scenario:row rbd.aes256k.ip6.container.osd-store-bluestore.osd-replicas-3.osd-profile-legacy-v6.t-rbdjournalerasuremultipgfenced key=aes256k service=aes256k family=6 stress= runtime=container osd=1 osd_store=bluestore osd_replicas=3 osd_profile=legacy-v6 rbd=1 capabilities=rbd-journal-erasure-multi-pg-fenced
//scenario:covers RBD underlying I/O
//fixture:isolated adds a two-PG erasure-coded journal pool with primary overrides, fences the Go lock owner, pauses one OSD
func TestCephRBDJournalErasureMultiPGFencedIntegration(t *testing.T) {
	runRBDJournalLostAppend(t, "erasure-"+rbdJournalVariantMultiPGFenced)
}

// The variants of runRBDJournalLostAppend this file adds.
const (
	rbdJournalVariantMultiPGHold   = "multi-pg-hold"
	rbdJournalVariantMultiPGFenced = "multi-pg-fenced"
)

// rbdJournalMultiPGMode says whether a held mode is one of this file's.
func rbdJournalMultiPGMode(mode string) bool {
	mode = rbdJournalHeldMode(mode)
	return mode == rbdJournalVariantMultiPGHold || mode == rbdJournalVariantMultiPGFenced
}

// The orders and stages of the two modes.
var (
	rbdJournalMultiPGHoldOrder = []string{"setup", "lock", "tag_create", "observe-locked", "ping", "align-primary", "split-primary", "observe-placed", "replica_paused",
		"appends_submitted", "observe-held", "replica_resumed", "outcomes_recorded", "observe-settled", "observe-answered", "unlock", "unwatch", "replay"}
	rbdJournalMultiPGHoldStages  = []string{"observe-held", "observe-answered", "replay"}
	rbdJournalMultiPGFencedOrder = []string{"setup", "lock", "tag_create", "observe-locked", "ping", "align-primary", "split-primary", "observe-placed", "replica_paused",
		"appends_submitted", "observe-held", "fence", "refusal_recorded", "second_probe_recorded", "replica_resumed", "outcomes_recorded", "observe-settled", "observe-fenced",
		"replay"}
)

// rbdJournalMultiPGPlan returns the stages and the order of a multi-PG mode.
func rbdJournalMultiPGPlan(mode string) (stages, order []string) {
	if rbdJournalHeldMode(mode) == rbdJournalVariantMultiPGFenced {
		return rbdJournalFencedPendingHoldStages, rbdJournalMultiPGFencedOrder
	}
	return rbdJournalMultiPGHoldStages, rbdJournalMultiPGHoldOrder
}

// nativeRBDJournalSplit mirrors the native setup's split record.
type nativeRBDJournalSplit struct {
	Attempts int      `json:"attempts"`
	Objects  []string `json:"objects"`
	Hashes   []uint32 `json:"hashes"`
	PGs      []int    `json:"pgs"`
}

// rbdJournalMultiPG is the multi-PG modes' own part of the held record.
type rbdJournalMultiPG struct {
	// Split is the native setup's record, Hashes the OSDMap's raw seeds of
	// journal objects 0 and 1 as the subject's routing read them.
	Split  *nativeRBDJournalSplit
	Hashes []uint32
	// Align and Split2 are align-primary's and split-primary's receipts.
	Align, Split2 *nativeRBDJournalAlign
	// SecondPrimary is PG B's primary and SecondActing its acting set, as
	// the subject's placement of journal object 1 named them.
	SecondPrimary int32
	SecondActing  []int32
	// Connections is each entry's connection, in dial order.
	Connections []int
	// The fenced mode only: the probe objects of PG A and PG B, and what
	// the subject was told about the stat of B's on B's connection.
	ProbeA, ProbeB string
	SecondProbe    *rbdLockOwnerLossAttempt
}

// rbdJournalMultiPGProbe finds an object name of the journal pool in pgid,
// by the OSDMap, for the fenced mode's stats.
func rbdJournalMultiPGProbe(t *testing.T, ctx context.Context, c *cephmsgr.Client, pool, token, pgid string) string {
	t.Helper()
	for i := 0; i < 64; i++ {
		name := fmt.Sprintf("ceph-msgr-probe-%s-%d", token[:8], i)
		p, err := recoveryObjectPlacement(ctx, c, pool, name)
		if err != nil {
			t.Fatal("probe placement", err)
		}
		if p.PGID == pgid {
			return name
		}
	}
	t.Fatal("no probe object name in PG", pgid)
	return ""
}

// rbdJournalMultiPGMembers sorts a set of OSDs.
func rbdJournalMultiPGMembers(osds []int32) []int32 {
	sorted := slices.Clone(osds)
	slices.Sort(sorted)
	return sorted
}

// rbdJournalMultiPGClaims checks a multi-PG record's own part up to the
// reached stage: the native setup's split against the OSDMap's placement,
// both alignments, PG B's reads with its primary's operation of entry 1,
// and in the fenced mode PG B's fenced map and the admitted stat of PG B.
// PG A, both outcomes and the journal are the pending-append claims'.
func rbdJournalMultiPGClaims(r *rbdJournalLostAppendRecord, reached int, acting []int32, pl *nativeRBDJournalHeldRead, listed []uint64, fail func(string, ...any)) {
	h, e, m, text := r.Held, r.Entry, r.Held.Multi, rbdJournalHeldText
	fenced := rbdJournalHeldMode(h.Mode) == rbdJournalVariantMultiPGFenced
	erasure := rbdJournalErasure(h.Mode)
	second := e.ObjectName[:len(e.ObjectName)-1] + "1"
	if e.Object != 0 || !slices.Equal(rbdJournalMultiPGMembers(m.SecondActing), rbdJournalMultiPGMembers(acting)) || m.SecondPrimary == h.Primary || h.HeaderPrimary != h.Primary {
		fail("placement: PG B is not on PG A's members led apart from PG A's primary, the header's: B %v osd.%d, A osd.%d, header osd.%d", m.SecondActing, m.SecondPrimary, h.Primary,
			h.HeaderPrimary)
		return
	}
	s := m.Split
	if s == nil || s.Attempts < 1 || !slices.Equal(s.Objects, []string{e.ObjectName, second}) || !slices.Equal(s.Hashes, m.Hashes) || len(s.PGs) != 2 || s.PGs[0] == s.PGs[1] ||
		s.PGs[0] != int(s.Hashes[0]%2) || s.PGs[1] != int(s.Hashes[1]%2) {
		fail("split: the native setup's hashes are not the OSDMap's seeds of journal objects 0 and 1 in two PGs: setup %s, OSDMap %v", text(s), m.Hashes)
	}
	// The alignments: A led by the header's primary, B apart from it, one
	// override each only where CRUSH did not place the PG so.
	align := func(name string, a *nativeRBDJournalAlign, object string, target int32, wantCommand func(before int32) bool) *nativeRBDJournalAlign {
		if a == nil || a.Header.ActingPrimary != h.HeaderPrimary || a.Header.Object != "rbd_header."+r.ImageID || a.Before.Object != object || a.After.PGID != a.Before.PGID ||
			!slices.Equal(a.After.Acting, a.Before.Acting) || a.After.ActingPrimary != target || a.Query == nil || a.Query.State != "active+clean" {
			fail("%s: not led by osd.%d with every member in its slot: %s", name, target, text(a))
			return nil
		}
		want := []string{}
		if wantCommand(a.Before.ActingPrimary) {
			want = append(want, fmt.Sprintf("osd primary-temp %s %d", a.Before.PGID, target))
		}
		if !slices.Equal(a.Commands, want) {
			fail("%s: commands %v, want %v", name, a.Commands, want)
		}
		return a
	}
	a := align("align-primary", m.Align, e.ObjectName, h.Primary, func(before int32) bool { return before != h.Primary })
	b := align("split-primary", m.Split2, second, m.SecondPrimary, func(before int32) bool { return before == h.HeaderPrimary })
	if a == nil || b == nil {
		return
	}
	if a.After.PGID != pl.PGID || b.After.PGID == pl.PGID {
		fail("split-primary: PG B %s is PG A %s", b.After.PGID, pl.PGID)
	}
	// PG B's reads, judged as PG A's are: the placement in the read's
	// epoch, the query's state, sets and history, every peer of B's acting
	// set other than its primary at the primary's last update, and on the
	// erasure-coded pool each shard at its acting index.
	shardAt := func(shard *int32, osd int32) bool {
		index := slices.Index(m.SecondActing, osd)
		return index >= 0 && shard != nil && *shard == int32(index)
	}
	read := func(name string, rd *nativeRBDJournalHeldRead) *nativeRBDJournalPGQuery {
		if rd == nil || len(rd.Objects) != 1 || rd.PGID != b.After.PGID || rd.Query == nil {
			fail("%s: PG B's read is missing: %s", name, text(rd))
			return nil
		}
		o, q := rd.Objects[0], rd.Query
		if o.Object != second || o.PGID != rd.PGID || !slices.Equal(o.Acting, m.SecondActing) || !slices.Equal(o.Up, m.SecondActing) || o.ActingPrimary != m.SecondPrimary ||
			o.Epoch == 0 || o.Epoch > rd.Epoch || !rd.Settled || len(rd.Down) != 0 {
			fail("%s: journal object 1 is not in PG B on %v led by osd.%d: %s", name, m.SecondActing, m.SecondPrimary, text(o))
		}
		if name != "observe-held" && (rd.OSD != -1 || len(rd.Ops) != 0) {
			fail("%s: PG B's read lists operations: %s", name, text(rd))
		}
		if problem := rbdJournalHeldQueryProblem(q, "active+clean", m.SecondActing); problem != "" {
			fail("%s: PG B's query %s: %s", name, problem, text(q))
			return nil
		}
		if erasure && !shardAt(q.Shard, m.SecondPrimary) || !erasure && q.Shard != nil {
			fail("%s: PG B's primary shard differs from its placement: %s", name, text(q))
		}
		peers := []int32{}
		for _, peer := range q.Peers {
			if erasure && !shardAt(peer.Shard, peer.Peer) || !erasure && peer.Shard != nil || peer.LastUpdate != q.LastUpdate {
				fail("%s: PG B's peer osd.%d is not at its shard or at the primary's last update %s: %s", name, peer.Peer, q.LastUpdate, text(peer))
			}
			peers = append(peers, peer.Peer)
		}
		if want := slices.DeleteFunc(rbdJournalMultiPGMembers(m.SecondActing), func(o int32) bool { return o == m.SecondPrimary }); !slices.Equal(rbdJournalMultiPGMembers(peers), want) {
			fail("%s: PG B's query lists peers %v, want %v", name, peers, want)
		}
		return q
	}
	placed, held := read("observe-placed", pl.Second), read("observe-held", h.Held.Second)
	if placed != nil && held != nil && held.SameIntervalSince != placed.SameIntervalSince {
		fail("observe-held: PG B's interval changed while the appends were held")
	}
	if hs := h.Held.Second; hs != nil && (hs.OSD != m.SecondPrimary || listed[1] == 0) {
		fail("observe-held: PG B's primary osd.%d did not list entry 1: %s", m.SecondPrimary, text(hs))
	}
	settledAt := 1
	if fenced {
		settledAt = 2
		f := h.Fenced
		if fc := f.Fence; fc != nil && reached >= 1 {
			if len(fc.Also) != 1 || fc.Also[0].PGID != b.After.PGID || fc.Also[0].Epoch < fc.Epoch || fc.Also[0].State != "active+clean" {
				fail("fence: PG B did not reach the fenced epoch %d: %s", fc.Epoch, text(fc.Also))
			}
		}
		// probe finds the one request of a probe label: its object, PG,
		// primary and transaction as the subject sent it.
		probe := func(label, object, pgid string, primary int32, tid uint64) {
			var found []rbdWriteRequestEvidence
			for _, q := range r.Requests {
				if q.Label == label {
					found = append(found, q)
				}
			}
			if len(found) != 1 || found[0].Route.Object != object || found[0].Route.PGID != pgid || found[0].Route.Primary != primary || found[0].Submission.Transaction != tid {
				fail("fence: the %s request is not one stat of %s in PG %s at osd.%d as transaction %d: %s", label, object, pgid, primary, tid, text(found))
			}
		}
		if reached >= 1 && f.Refusal != nil {
			probe("stat_fenced", m.ProbeA, pl.PGID, h.Primary, f.Refusal.Submission.Transaction)
		}
		if reached >= 2 && m.SecondProbe != nil {
			probe("stat_second", m.ProbeB, b.After.PGID, m.SecondPrimary, m.SecondProbe.Submission.Transaction)
		}
		if reached >= 2 {
			// Sent after refusal_recorded is judged.
			x := m.SecondProbe
			if m.ProbeA == "" || m.ProbeB == "" || m.ProbeA == m.ProbeB || x == nil || x.Label != "stat_second" || x.Invocations != 1 || x.Code != -2 || x.ErrorCode != -2 ||
				x.UnknownOutcome || x.Canceled || f.Refusal == nil || x.Submission.Transaction <= f.Refusal.Submission.Transaction || x.ReplyTransaction != x.Submission.Transaction ||
				f.Fence == nil || x.ReplyMapEpoch < f.Fence.Epoch {
				fail("fence: the stat of PG B on its primary's connection was not admitted (-2) at the fenced epoch or later: %s", text(x))
			}
		}
	} else if h.Fenced != nil || m.SecondProbe != nil || m.ProbeA != "" {
		fail("record: the multi-PG hold carries a fence")
	}
	if reached >= settledAt && h.Settled != nil {
		if q := read("observe-settled", h.Settled.Second); q != nil && placed != nil && (q.SameIntervalSince != placed.SameIntervalSince || q.SameUpSince != placed.SameUpSince ||
			q.SamePrimarySince != placed.SamePrimarySince || q.LastUpdate == placed.LastUpdate) {
			fail("observe-settled: PG B changed interval, or its last update did not move: %s, before %s", text(q), text(placed))
		}
	}
}
