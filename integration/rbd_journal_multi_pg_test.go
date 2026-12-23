package integration_test

import (
	"context"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// The multi-PG cells hold appends of the one Go lock owner in two PGs at
// once. The journal's data objects are in a pool of their own with two PGs,
// replicated (size 3) or erasure-coded (k=2, m=1, overwrites allowed), on
// the three BlueStore OSDs; the image and journal headers stay in the owned
// pool. The fixture's setup creates the journaling image until journal
// objects 0 and 1 hash to different PGs of that pool, A and B; the test checks
// the setup's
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
// The three-PG cells put the journal's data objects in a four-PG pool and
// create the image until journal objects 0, 1 and 2 hash to three different
// PGs, A, B and C. third-primary makes C led by the third OSD, the one that
// leads neither A nor B, which is the member paused: entry 2 travels on a
// third connection, dialled before the pause, to a primary that reads
// nothing until it is resumed. At ceph/ceph/blob/v20.2.4/src/ a stopped OSD
// process runs no messenger thread, so the request stays in its socket
// unread; once resumed it reads the request in the interval and at the
// OSDMap epoch the request names, and C's primary admits, applies and
// replicates it like any other client op (osd/OSD.cc ms_fast_dispatch,
// osd/PrimaryLogPG.cc do_op, eval_repop). The pause is bounded below
// osd_heartbeat_grace, so no map marks the member down meanwhile.
//
// The fenced cells rely on the Go client's identity: like librados, whose
// objecter shares one messenger and so one address across all its OSD
// sessions (librados/RadosClient.cc connect, msg/Messenger.cc
// create_client_messenger), the subject presents one address nonce on every
// OSD connection (control State.AddressNonce), and the lock record's
// address carries it. The entry of that address covers every connection of
// the subject: A's and B's primaries both refuse its stats with -108 once
// their PGs have the fenced map. A new Go client of the same identity, with
// a nonce of its own, stats the same two probe objects and both primaries
// admit it (-2, no such object): the fence names the owner's address, not
// its entity.
//
// The three-PG fenced cell fences the owner while all three appends are
// pending. The blocklist check runs once per op, at admission, against the
// request's source address and the PG's own map (osd/PrimaryLogPG.cc
// do_op). Entries 0 and 1 were admitted before the fence; entry 2, sent
// before it, reaches C's primary's do_op only after the resume, after the
// MONs committed the entry: an admission decision taken after the fence
// for an op issued before it. Entry 2 carries the fenced address too, so C's
// primary admits it only while C's PG still holds a map from before the
// fence: it then executes and answers at that earlier epoch (the reply
// carries the PG's epoch, osd/PrimaryLogPG.cc execute_ctx). Once C's PG has
// the fenced map it refuses entry 2 with -108, answered at the OSD's map
// epoch, the fenced one or later (osd/OSD.cc OSDService::reply_op_error).
// Which of the two happens depends on whether the resumed OSD consumes the
// new map before it reads the request; it is not chosen, each outcome is
// judged as itself, and the expected journal follows it.
//
// The lock-paused cell pauses H itself, PG A's primary and the image
// header's, whose session from the subject carries the lock's watch and
// entry 0: entry 0 stays unread in H's socket, and entry 1, applied at B's
// primary, waits for H as B's replica (osd/ReplicatedBackend.cc,
// PrimaryLogPG::eval_repop). The paused OSD is at once the primary of the
// lock connection's op and the replica that holds the other PG's op. The
// pause stays below osd_heartbeat_grace and the watch's 30 s timeout
// (osd/Watch.cc), so H is neither marked down nor loses the watch.
//
// The subject never resends an append and never applies or commits an
// entry. Consumer choices kept explicit here: the two- and four-PG pools,
// the alignment of A with H and the split of B and C, the paused member,
// the connection to it dialled before its pause, the two stats that probe
// the fence and the new client's two stats. Not covered: erasure-coded forms
// of the three-PG fence and of the lock-paused hold (the admission check and
// the messenger read do not depend on the backend), a fence while the lock's
// own primary is paused, and IP-wide or range blocklist entries.
//
// Journal encoding and interpretation stay in the test consumer.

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
// "started", either with its own shard's sub-write started and committed,
// or with no sub-write yet when it reads the partial stripe of its journal
// object from the paused shard first. A PG's primary after an override has
// no cached stripe, and the legacy EC backend of a pool without
// allow_ec_optimizations reads the extents a partial write needs, from the
// shards that hold them, before it writes (osd/ECCommonL.cc
// RMWPipeline::try_state_to_reads, ReadPipeline::get_min_avail_to_read_shards).
// PrimaryLogPG::issue_repop has by then projected the op's version onto
// the peers' infos (osd/PeeringState.cc pre_submit_op), so the PG query
// lists them one version past the primary. Both are holds by the paused
// member.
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
// which B's primary refuses at once with -108 too: both connections present
// the subject's one address nonce, which the lock record's address carries.
// A new Go client, authenticated before the pause, stats both objects and
// each primary admits it with -2 (no such object) at the fenced epoch or
// later. After the resume each append gets one known answer 0 for the
// transaction its primary listed. A native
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

// TestCephRBDJournalMultiPGThreeIntegration holds entries 0, 1 and 2 in
// three PGs of the replicated four-PG journal pool, PG C's led by the
// member that is paused. The subject dials C's primary, then leases a
// pause of it, and sends entry 0 to journal object 0 on the lock's
// connection to A's primary (H), entry 1 to journal object 1 on its
// connection to B's primary and entry 2 to journal object 2 on its
// connection to C's primary. A's and B's primaries each list exactly their
// own op of the subject at "waiting for sub ops" with one replica commit;
// C's placement is unchanged, its primary still up in the OSDMap and read
// for nothing but placement. The subject resumes the member within the
// lease, and each caller receives one known answer 0, entries 0 and 1 for
// the transaction their primary listed and entry 2, unlisted, only after
// the resume; each PG is then in the same interval with every peer at its
// primary's new last update. A native observation shows journal objects 0,
// 1 and 2 each as its earlier bytes followed by exactly its entry; the
// subject releases the lock and native librbd replays the three entries
// once each, in order.
//
//scenario:row rbd.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-3.osd-profile-legacy-v6.t-rbdjournalmultipgthree key=aes service=aes mode=crc family=4 stress= runtime=host osd=1 osd_store=bluestore osd_replicas=3 osd_profile=legacy-v6 rbd=1 capabilities=rbd-journal-multi-pg-three
//scenario:row rbd.aes256k.ip6.container.osd-store-bluestore.osd-replicas-3.osd-profile-legacy-v6.t-rbdjournalmultipgthree key=aes256k service=aes256k family=6 stress= runtime=container osd=1 osd_store=bluestore osd_replicas=3 osd_profile=legacy-v6 rbd=1 capabilities=rbd-journal-multi-pg-three
//scenario:covers RBD underlying I/O
//fixture:isolated adds a four-PG replicated journal pool with primary overrides and pauses one OSD, a PG primary, under a lease
func TestCephRBDJournalMultiPGThreeIntegration(t *testing.T) {
	runRBDJournalLostAppend(t, rbdJournalVariantMultiPGThree)
}

// TestCephRBDJournalErasureMultiPGThreeIntegration is the three-PG hold on
// the erasure-coded four-PG journal pool: A's and B's primaries list their
// op at "started", with their own shard's sub-write started and committed
// or with none yet while they read their partial stripe from the paused
// shard, as in the erasure-coded multi-PG hold.
//
//scenario:row rbd.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-3.osd-profile-legacy-v6.t-rbdjournalerasuremultipgthree key=aes service=aes mode=crc family=4 stress= runtime=host osd=1 osd_store=bluestore osd_replicas=3 osd_profile=legacy-v6 rbd=1 capabilities=rbd-journal-erasure-multi-pg-three
//scenario:row rbd.aes256k.ip6.container.osd-store-bluestore.osd-replicas-3.osd-profile-legacy-v6.t-rbdjournalerasuremultipgthree key=aes256k service=aes256k family=6 stress= runtime=container osd=1 osd_store=bluestore osd_replicas=3 osd_profile=legacy-v6 rbd=1 capabilities=rbd-journal-erasure-multi-pg-three
//scenario:covers RBD underlying I/O
//fixture:isolated adds a four-PG erasure-coded journal pool with primary overrides and pauses one OSD, a PG primary, under a lease
func TestCephRBDJournalErasureMultiPGThreeIntegration(t *testing.T) {
	runRBDJournalLostAppend(t, "erasure-"+rbdJournalVariantMultiPGThree)
}

// TestCephRBDJournalMultiPGThreeFencedIntegration fences the subject while
// its entries 0, 1 and 2 are pending in PGs A, B and C of the replicated
// four-PG journal pool, PG C's primary the paused member, as in the
// three-PG hold. The fixture's fence blocklists the lock record's address
// and records, for A and for B, the epoch of the PG's own map once it had
// the fenced one; it cannot query C, whose primary is paused. A's and B's
// primaries still list their op unchanged and every caller is pending. On
// the lock's connection the subject stats an object of PG A and on its
// connection to B's primary an object of PG B; each primary refuses its stat
// at once with -108, and a new Go client's stats of both objects are
// admitted with -2. After the resume entries 0 and 1 each get one known
// answer 0 for the transaction their primary listed. Entry 2, read by C's
// primary only after the fence, gets one known answer for a transaction no
// primary listed, recorded after the resume: 0 at an epoch before the fence
// when C's PG had not yet the fenced map, or -108 at the fenced epoch or
// later when it had. C's PG then queries at the fenced epoch or later. A
// native observation shows each executed entry once and nothing of a
// refused one, the lock record still the subject's, its watch gone and its
// address blocklisted; native librbd then breaks the record and replays the
// executed entries once each, in order.
//
//scenario:row rbd.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-3.osd-profile-legacy-v6.t-rbdjournalmultipgthreefenced key=aes service=aes mode=crc family=4 stress= runtime=host osd=1 osd_store=bluestore osd_replicas=3 osd_profile=legacy-v6 rbd=1 capabilities=rbd-journal-multi-pg-three-fenced
//scenario:row rbd.aes256k.ip6.container.osd-store-bluestore.osd-replicas-3.osd-profile-legacy-v6.t-rbdjournalmultipgthreefenced key=aes256k service=aes256k family=6 stress= runtime=container osd=1 osd_store=bluestore osd_replicas=3 osd_profile=legacy-v6 rbd=1 capabilities=rbd-journal-multi-pg-three-fenced
//scenario:covers RBD underlying I/O
//fixture:isolated adds a four-PG replicated journal pool with primary overrides, fences the Go lock owner, pauses one OSD, a PG primary
func TestCephRBDJournalMultiPGThreeFencedIntegration(t *testing.T) {
	runRBDJournalLostAppend(t, rbdJournalVariantMultiPGThreeFenced)
}

// TestCephRBDJournalMultiPGLockPausedIntegration holds entries 0 and 1 in
// PGs A and B of the replicated two-PG journal pool with the member paused
// being H, A's primary and the image header's, which serves the lock's
// connection. After a watch ping the subject leases a pause of H, sends
// entry 0 to journal object 0 on the lock's connection to H and entry 1 to
// journal object 1 on its connection to B's primary. B's primary lists
// exactly its own op of the subject at "waiting for sub ops" with one
// replica commit, the third OSD's; A's placement is unchanged, H still up
// in the OSDMap and read for nothing but placement. The subject resumes H
// within the lease and each caller receives one known answer 0, entry 1 for
// the transaction B's primary listed and entry 0, unlisted, only after the
// resume; each PG is then in the same interval with every peer at its
// primary's new last update. A native observation shows journal objects 0
// and 1 each as its earlier bytes followed by exactly its entry; the
// subject releases the lock and native librbd replays the two entries once
// each, in order.
//
//scenario:row rbd.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-3.osd-profile-legacy-v6.t-rbdjournalmultipglockpaused key=aes service=aes mode=crc family=4 stress= runtime=host osd=1 osd_store=bluestore osd_replicas=3 osd_profile=legacy-v6 rbd=1 capabilities=rbd-journal-multi-pg-lock-paused
//scenario:row rbd.aes256k.ip6.container.osd-store-bluestore.osd-replicas-3.osd-profile-legacy-v6.t-rbdjournalmultipglockpaused key=aes256k service=aes256k family=6 stress= runtime=container osd=1 osd_store=bluestore osd_replicas=3 osd_profile=legacy-v6 rbd=1 capabilities=rbd-journal-multi-pg-lock-paused
//scenario:covers RBD underlying I/O
//fixture:isolated adds a two-PG replicated journal pool with primary overrides and pauses the image header's primary under a lease
func TestCephRBDJournalMultiPGLockPausedIntegration(t *testing.T) {
	runRBDJournalLostAppend(t, rbdJournalVariantMultiPGLockPaused)
}

// The variants of runRBDJournalLostAppend this file adds.
const (
	rbdJournalVariantMultiPGHold        = "multi-pg-hold"
	rbdJournalVariantMultiPGFenced      = "multi-pg-fenced"
	rbdJournalVariantMultiPGThree       = "multi-pg-three"
	rbdJournalVariantMultiPGThreeFenced = "multi-pg-three-fenced"
	rbdJournalVariantMultiPGLockPaused  = "multi-pg-lock-paused"
)

// rbdJournalMultiPGMode says whether a held mode is one of this file's.
func rbdJournalMultiPGMode(mode string) bool {
	switch rbdJournalHeldMode(mode) {
	case rbdJournalVariantMultiPGHold, rbdJournalVariantMultiPGFenced, rbdJournalVariantMultiPGThree, rbdJournalVariantMultiPGThreeFenced, rbdJournalVariantMultiPGLockPaused:
		return true
	}
	return false
}

// rbdJournalMultiPGThreeMode says whether a held mode has PG C, and
// rbdJournalMultiPGFencedMode whether it fences the owner.
func rbdJournalMultiPGThreeMode(mode string) bool {
	mode = rbdJournalHeldMode(mode)
	return mode == rbdJournalVariantMultiPGThree || mode == rbdJournalVariantMultiPGThreeFenced
}

func rbdJournalMultiPGFencedMode(mode string) bool {
	mode = rbdJournalHeldMode(mode)
	return mode == rbdJournalVariantMultiPGFenced || mode == rbdJournalVariantMultiPGThreeFenced
}

// The orders and stages of the two modes.
var (
	rbdJournalMultiPGHoldOrder = []string{"setup", "lock", "tag_create", "observe-locked", "ping", "align-primary", "split-primary", "observe-placed", "replica_paused",
		"appends_submitted", "observe-held", "replica_resumed", "outcomes_recorded", "observe-settled", "observe-answered", "unlock", "unwatch", "replay"}
	rbdJournalMultiPGHoldStages  = []string{"observe-held", "observe-answered", "replay"}
	rbdJournalMultiPGFencedOrder = []string{"setup", "lock", "tag_create", "observe-locked", "ping", "align-primary", "split-primary", "observe-placed", "replica_paused",
		"appends_submitted", "observe-held", "fence", "refusal_recorded", "second_probe_recorded", "control_recorded", "replica_resumed", "outcomes_recorded", "observe-settled", "observe-fenced",
		"replay"}
	rbdJournalMultiPGThreeOrder = []string{"setup", "lock", "tag_create", "observe-locked", "ping", "align-primary", "split-primary", "third-primary", "observe-placed",
		"replica_paused", "appends_submitted", "observe-held", "replica_resumed", "outcomes_recorded", "observe-settled", "observe-answered", "unlock", "unwatch", "replay"}
	rbdJournalMultiPGThreeFencedOrder = []string{"setup", "lock", "tag_create", "observe-locked", "ping", "align-primary", "split-primary", "third-primary",
		"observe-placed", "replica_paused", "appends_submitted", "observe-held", "fence", "refusal_recorded", "second_probe_recorded", "control_recorded", "replica_resumed", "outcomes_recorded",
		"observe-settled", "observe-fenced", "replay"}
)

// rbdJournalMultiPGPlan returns the stages and the order of a multi-PG mode.
func rbdJournalMultiPGPlan(mode string) (stages, order []string) {
	switch rbdJournalHeldMode(mode) {
	case rbdJournalVariantMultiPGFenced:
		return rbdJournalFencedPendingHoldStages, rbdJournalMultiPGFencedOrder
	case rbdJournalVariantMultiPGThree:
		return rbdJournalMultiPGHoldStages, rbdJournalMultiPGThreeOrder
	case rbdJournalVariantMultiPGThreeFenced:
		return rbdJournalFencedPendingHoldStages, rbdJournalMultiPGThreeFencedOrder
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
	// journal objects 0 and 1, and 2 in the three-PG modes, as the subject's
	// routing read them.
	Split  *nativeRBDJournalSplit
	Hashes []uint32
	// Align, Split2 and Split3 are align-primary's, split-primary's and, in
	// the three-PG modes, third-primary's receipts.
	Align, Split2, Split3 *nativeRBDJournalAlign
	// SecondPrimary is PG B's primary and SecondActing its acting set, as
	// the subject's placement of journal object 1 named them; ThirdPrimary
	// and ThirdActing PG C's, of journal object 2, in the three-PG modes.
	SecondPrimary, ThirdPrimary int32
	SecondActing, ThirdActing   []int32
	// Connections is each entry's connection, in dial order.
	Connections []int
	// The fenced modes only: the probe objects of PG A and PG B, and what
	// the subject was told about the stat of B's on B's connection.
	ProbeA, ProbeB string
	SecondProbe    *rbdLockOwnerLossAttempt
}

// rbdJournalMultiPGProbe finds an object name of the journal pool in pgid,
// by the OSDMap, for the fenced mode's stats.
func rbdJournalMultiPGProbe(t *testing.T, ctx context.Context, c *control.Client, pool, token, pgid string) string {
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

// rbdJournalHeldReading says whether ops holds exactly one append of client
// to object, at "started" with no event past it: an erasure-coded primary
// that reads its partial stripe before any sub-write.
func rbdJournalHeldReading(ops []nativeRBDJournalHeldOp, client, object string) bool {
	found := 0
	reading := false
	for _, o := range ops {
		if o.Client == client && strings.Contains(o.Description, ":::"+object+":head [call journal.append") {
			found++
			reading = o.FlagPoint == "started" && rbdJournalHeldEvents(o.Events, rbdJournalHeldInPG)
		}
	}
	return found == 1 && reading
}

// rbdJournalEversion parses an eversion as a PG query prints it,
// "epoch'version".
func rbdJournalEversion(v string) (epoch uint32, version uint64, ok bool) {
	e, n, cut := strings.Cut(v, "'")
	parsedEpoch, err1 := strconv.ParseUint(e, 10, 32)
	parsedVersion, err2 := strconv.ParseUint(n, 10, 64)
	return uint32(parsedEpoch), parsedVersion, cut && err1 == nil && err2 == nil && strconv.FormatUint(parsedEpoch, 10) == e &&
		strconv.FormatUint(parsedVersion, 10) == n
}

// rbdJournalProjectedProblem judges every peer of a PG query whose primary
// holds the subject's one append of the PG for its stripe read: each must
// be at the version PrimaryLogPG gave that op and PeeringState::
// pre_submit_op projected onto the peers. That version is the PG's map
// epoch when it executed the op (get_next_version), which is no earlier
// than the epoch the append names and the PG's interval and no later than
// the query's epoch, and the primary's last update plus one, since the
// subject has no other op in the PG and the primary's own info has not
// reached it. It returns "" or the first problem.
func rbdJournalProjectedProblem(q *nativeRBDJournalPGQuery, named uint32) string {
	_, base, ok := rbdJournalEversion(q.LastUpdate)
	if !ok || len(q.Peers) == 0 {
		return fmt.Sprintf("the primary's last update %q or the peers are missing", q.LastUpdate)
	}
	for _, peer := range q.Peers {
		epoch, version, ok := rbdJournalEversion(peer.LastUpdate)
		switch {
		case !ok:
			return fmt.Sprintf("peer osd.%d's last update %q is malformed", peer.Peer, peer.LastUpdate)
		case version != base+1:
			return fmt.Sprintf("peer osd.%d is at %s, not the version after the primary's %s", peer.Peer, peer.LastUpdate, q.LastUpdate)
		case epoch < named || epoch < q.SameIntervalSince || epoch > q.Epoch:
			return fmt.Sprintf("peer osd.%d is at epoch %d, outside the append's epoch %d, the interval since %d and the query's epoch %d", peer.Peer, epoch, named,
				q.SameIntervalSince, q.Epoch)
		case peer.LastUpdate != q.Peers[0].LastUpdate:
			return fmt.Sprintf("peers are at %s and %s, not one projected version", q.Peers[0].LastUpdate, peer.LastUpdate)
		}
	}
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
// the alignments, PG B's reads with its primary's operation of entry 1, in
// the three-PG modes PG C's reads, its primary the paused member listing
// nothing, and in the fenced modes PG B's fenced map, the refused stat of PG
// B and the new client's admitted stats. PG A, every outcome and the journal
// are the pending-append claims'.
func rbdJournalMultiPGClaims(r *rbdJournalLostAppendRecord, reached int, acting []int32, pl *nativeRBDJournalHeldRead, listed []uint64, fail func(string, ...any)) {
	h, e, m, text := r.Held, r.Entry, r.Held.Multi, rbdJournalHeldText
	fenced, three := rbdJournalMultiPGFencedMode(h.Mode), rbdJournalMultiPGThreeMode(h.Mode)
	erasure := rbdJournalErasure(h.Mode)
	if e.ObjectName == "" {
		fail("placement: missing journal object name")
		return
	}
	prefix := e.ObjectName[:len(e.ObjectName)-1]
	second, third := prefix+"1", prefix+"2"
	if e.Object != 0 || !slices.Equal(rbdJournalMultiPGMembers(m.SecondActing), rbdJournalMultiPGMembers(acting)) || m.SecondPrimary == h.Primary || h.HeaderPrimary != h.Primary {
		fail("placement: PG B is not on PG A's members led apart from PG A's primary, the header's: B %v osd.%d, A osd.%d, header osd.%d", m.SecondActing, m.SecondPrimary, h.Primary,
			h.HeaderPrimary)
		return
	}
	if three != (m.Split3 != nil || m.ThirdActing != nil) {
		fail("record: PG C's part does not match the mode")
		return
	}
	if three && (!slices.Equal(rbdJournalMultiPGMembers(m.ThirdActing), rbdJournalMultiPGMembers(acting)) || m.ThirdPrimary == h.Primary || m.ThirdPrimary == m.SecondPrimary ||
		m.ThirdPrimary != h.Replica) {
		fail("placement: PG C is not on PG A's members led by the member paused, the primary of neither A nor B: C %v osd.%d, A osd.%d, B osd.%d, paused osd.%d", m.ThirdActing,
			m.ThirdPrimary, h.Primary, m.SecondPrimary, h.Replica)
		return
	}
	// The split: two objects in two PGs, or three in three of four.
	pgs, objects := 2, []string{e.ObjectName, second}
	if three {
		pgs, objects = 4, append(objects, third)
	}
	s := m.Split
	distinct := s != nil && len(s.PGs) == len(objects) && len(slices.Compact(slices.Sorted(slices.Values(s.PGs)))) == len(objects)
	if !distinct || s.Attempts < 1 || !slices.Equal(s.Objects, objects) || !slices.Equal(s.Hashes, m.Hashes) {
		fail("split: the native setup's hashes are not the OSDMap's seeds of journal objects %v in distinct PGs: setup %s, OSDMap %v", objects, text(s), m.Hashes)
	} else {
		for i := range objects {
			if s.PGs[i] != int(s.Hashes[i]%uint32(pgs)) {
				fail("split: journal object %d's PG %d is not its hash modulo %d", i, s.PGs[i], pgs)
			}
		}
	}
	// The alignments: A led by the header's primary, B apart from it, C by
	// the member that leads neither, one override each only where CRUSH did
	// not place the PG so.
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
	var c *nativeRBDJournalAlign
	if three {
		if c = align("third-primary", m.Split3, third, m.ThirdPrimary, func(before int32) bool { return before != m.ThirdPrimary }); c == nil {
			return
		}
		if c.After.PGID == pl.PGID || c.After.PGID == b.After.PGID {
			fail("third-primary: PG C %s is PG A %s or PG B %s", c.After.PGID, pl.PGID, b.After.PGID)
		}
	}
	// A PG's reads, judged as PG A's are: the placement in the read's epoch,
	// the query's state, sets and history, every peer of the acting set
	// other than the primary at the primary's last update, and on the
	// erasure-coded pool each shard at its acting index. A read without a
	// query is PG C's while its primary is paused: placement only.
	// A read whose primary holds its append for the stripe read names the
	// epoch that append named (projected); 0 judges its peers at the
	// primary's last update.
	read := func(pg, name string, rd *nativeRBDJournalHeldRead, object, pgid string, members []int32, primary int32, queried bool,
		projected uint32) *nativeRBDJournalPGQuery {
		if rd == nil || len(rd.Objects) != 1 || rd.PGID != pgid {
			fail("%s: PG %s's read is missing: %s", name, pg, text(rd))
			return nil
		}
		o := rd.Objects[0]
		if o.Object != object || o.PGID != rd.PGID || !slices.Equal(o.Acting, members) || !slices.Equal(o.Up, members) || o.ActingPrimary != primary || o.Epoch == 0 ||
			o.Epoch > rd.Epoch || !rd.Settled || len(rd.Down) != 0 {
			fail("%s: %s is not in PG %s on %v led by osd.%d with every OSD up: %s", name, object, pg, members, primary, text(o))
		}
		if !queried {
			if rd.Query != nil || rd.OSD != -1 || len(rd.Ops) != 0 {
				fail("%s: PG %s's paused primary was queried or its operations read: %s", name, pg, text(rd))
			}
			return nil
		}
		if name != "observe-held" && (rd.OSD != -1 || len(rd.Ops) != 0) {
			fail("%s: PG %s's read lists operations: %s", name, pg, text(rd))
		}
		q := rd.Query
		if q == nil {
			fail("%s: PG %s's query is missing", name, pg)
			return nil
		}
		if problem := rbdJournalHeldQueryProblem(q, "active+clean", members); problem != "" {
			fail("%s: PG %s's query %s: %s", name, pg, problem, text(q))
			return nil
		}
		shardAt := func(shard *int32, osd int32) bool {
			index := slices.Index(members, osd)
			return index >= 0 && shard != nil && *shard == int32(index)
		}
		if erasure && !shardAt(q.Shard, primary) || !erasure && q.Shard != nil {
			fail("%s: PG %s's primary shard differs from its placement: %s", name, pg, text(q))
		}
		// A primary that reads for its append has projected the append's
		// version onto its peers, not yet onto itself.
		if projected != 0 {
			if problem := rbdJournalProjectedProblem(q, projected); problem != "" {
				fail("%s: PG %s's primary reads for its append, but %s: %s", name, pg, problem, text(q))
			}
		}
		peers := []int32{}
		for _, peer := range q.Peers {
			if erasure && !shardAt(peer.Shard, peer.Peer) || !erasure && peer.Shard != nil || projected == 0 && peer.LastUpdate != q.LastUpdate {
				fail("%s: PG %s's peer osd.%d is not at its shard or at the primary's last update %s: %s", name, pg, peer.Peer, q.LastUpdate, text(peer))
			}
			peers = append(peers, peer.Peer)
		}
		if want := slices.DeleteFunc(rbdJournalMultiPGMembers(members), func(o int32) bool { return o == primary }); !slices.Equal(rbdJournalMultiPGMembers(peers), want) {
			fail("%s: PG %s's query lists peers %v, want %v", name, pg, peers, want)
		}
		return q
	}
	secondRead := func(name string, rd *nativeRBDJournalHeldRead) *nativeRBDJournalPGQuery {
		projected := uint32(0)
		if name == "observe-held" && erasure && rd != nil && len(h.Pending.Calls) > 1 && rbdJournalHeldReading(rd.Ops, fmt.Sprintf("client.%d", r.SubjectGlobalID), second) {
			projected = h.Pending.Calls[1].NamedEpoch
		}
		return read("B", name, rd, second, b.After.PGID, m.SecondActing, m.SecondPrimary, true, projected)
	}
	placed, held := secondRead("observe-placed", pl.Second), secondRead("observe-held", h.Held.Second)
	if placed != nil && held != nil && held.SameIntervalSince != placed.SameIntervalSince {
		fail("observe-held: PG B's interval changed while the appends were held")
	}
	if hs := h.Held.Second; hs != nil && (hs.OSD != m.SecondPrimary || listed[1] == 0) {
		fail("observe-held: PG B's primary osd.%d did not list entry 1: %s", m.SecondPrimary, text(hs))
	}
	var thirdPlaced *nativeRBDJournalPGQuery
	if three {
		thirdPlaced = read("C", "observe-placed", pl.Third, third, c.After.PGID, m.ThirdActing, m.ThirdPrimary, true, 0)
		// Held: C's primary is the paused member, still up in the OSDMap at
		// the epoch of the appends, and nothing of it is read but placement.
		if ht := h.Held.Third; ht != nil {
			read("C", "observe-held", ht, third, c.After.PGID, m.ThirdActing, m.ThirdPrimary, false, 0)
			if len(ht.Objects) != 1 || ht.Epoch != h.Held.Epoch || ht.Objects[0].Epoch > h.SentAtEpoch {
				fail("observe-held: PG C's placement is not the one of the appends' epoch %d: %s", h.SentAtEpoch, text(ht))
			}
		} else {
			fail("observe-held: PG C's read is missing")
		}
		if listed[2] != 0 {
			fail("observe-held: a primary listed entry 2, which its paused primary holds unread")
		}
	} else if pl.Third != nil || h.Held.Third != nil || h.Settled != nil && h.Settled.Third != nil {
		fail("record: a PG C read outside the three-PG modes")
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
			// Sent after refusal_recorded is judged: the connection to B's
			// primary presents the subject's one address nonce too, so B's
			// primary refuses it as A's refused the lock connection's.
			x := m.SecondProbe
			if m.ProbeA == "" || m.ProbeB == "" || m.ProbeA == m.ProbeB || x == nil || x.Label != "stat_second" || x.Invocations != 1 || x.Class != "refused" ||
				x.Code != rbdOSDBlocklisted || x.ErrorCode != rbdOSDBlocklisted || x.UnknownOutcome || x.Canceled || f.Refusal == nil ||
				x.Submission.Transaction <= f.Refusal.Submission.Transaction || x.ReplyTransaction != x.Submission.Transaction || f.Fence == nil || x.ReplyMapEpoch < f.Fence.Epoch {
				fail("fence: the stat of PG B on its primary's connection was not refused with %d at the fenced epoch or later: %s", rbdOSDBlocklisted, text(x))
			}
			// A new client's stats of both probe objects, which do not
			// exist, are admitted in both PGs.
			rbdJournalFenceControlClaims(r, []rbdRoute{rbdJournalRequestRoute(r, "stat_fenced"), rbdJournalRequestRoute(r, "stat_second")}, []int32{-2, -2}, fail)
		}
	} else if h.Fenced != nil || m.SecondProbe != nil || m.ProbeA != "" {
		fail("record: the multi-PG hold carries a fence")
	}
	if reached >= settledAt && h.Settled != nil {
		settled := func(pg string, moved bool, q, placed *nativeRBDJournalPGQuery) {
			if q != nil && placed != nil && (q.SameIntervalSince != placed.SameIntervalSince || q.SameUpSince != placed.SameUpSince || q.SamePrimarySince != placed.SamePrimarySince ||
				(q.LastUpdate != placed.LastUpdate) != moved) {
				fail("observe-settled: PG %s changed interval, or unexpected last update (want movement=%t): %s, before %s", pg, moved, text(q), text(placed))
			}
		}
		settled("B", true, secondRead("observe-settled", h.Settled.Second), placed)
		if three {
			q := read("C", "observe-settled", h.Settled.Third, third, c.After.PGID, m.ThirdActing, m.ThirdPrimary, true, 0)
			// A blocklisted append never updates PG C.
			moved := true
			if fenced && len(h.Pending.Calls) > 2 {
				o := h.Pending.Calls[2].Outcome
				moved = o == nil || o.ReplyCode != rbdOSDBlocklisted
			}
			settled("C", moved, q, thirdPlaced)
			// The fence could not wait for C's map while C's primary was
			// paused: once resumed, C's PG has the fenced map.
			if fenced && q != nil && (h.Fenced.Fence == nil || q.Epoch < h.Fenced.Fence.Epoch) {
				fail("observe-settled: PG C's map epoch %d is before the fenced epoch: %s", q.Epoch, text(h.Fenced.Fence))
			}
		}
	}
}
