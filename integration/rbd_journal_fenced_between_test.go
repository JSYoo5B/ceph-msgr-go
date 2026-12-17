package integration_test

import "testing"

// The fenced-between cells place the fence between two appends of the Go
// lock owner: entry 0 of its tag (journal object 0) is applied at the
// primary P and waits there for one paused member when the owner is fenced,
// and entry 1 (journal object 1) is sent only after P's PG has the map with
// the blocklist entry, on the same connection, the one that took the lock.
// The fence is the fenced hold's (the RBD journal fenced hold tests): the lock
// record's exact address goes into the OSDMap blocklist, as
// librbd/managed_lock/BreakRequest.cc send_blocklist does, and the fixture
// waits until P's PG has a map with the entry. Entry 1's append takes the
// place of the fenced hold's stat probe: it is the request that finds the
// fence in force.
//
// The source at ceph/ceph/blob/v20.2.4/src/ gives the expected native
// behaviour, as in the fenced hold: PrimaryLogPG::do_op refuses a request
// whose source address is blocklisted with -108 (EBLOCKLISTED) before the
// op reaches the PG's write path, so entry 1 is refused without being
// executed, while entry 0, admitted before the fence, completes in the
// write pipeline whatever the map says (osd/PrimaryLogPG.cc eval_repop,
// osd/ReplicatedBackend.cc, osd/ECCommon.cc). A refused request writes no
// PG log entry: nothing of entry 1 exists anywhere, and native librbd's
// replay applies entry 0 alone.
//
// The subject never resends either append, never applies or commits an
// entry, and does not release the lock after the fence: native librbd's
// acquisition breaks the record of the owner whose watch the fence dropped.
// Consumer choices kept explicit here: one held append and one sent after
// the fence, which member is paused, the primary override of the
// erasure-coded cell and leaving the lock removal to native librbd. Appends
// on a connection other than the one that took the lock, which the fence
// covers too since every connection presents the subject's one address
// nonce, are the fenced spread cell's (TestCephRBDJournalErasureFencedSpreadIntegration).
//
// Everything journal-specific is the test-only consumer code of
// the RBD journal tests. The product is unchanged.

// TestCephRBDJournalFencedBetweenIntegration fences the subject between two
// of its appends. After a watch ping the subject leases a pause of the last
// acting member of the PG and sends entry 0 to P on the connection that took
// the lock. P lists exactly that one client op of the subject at "waiting
// for sub ops" with its own op_commit and one "sub_op_commit_rec". The
// fixture's fence then blocklists the lock record's address, which the MON
// lists afterwards and not before, and waits until P's PG answers its query
// at an epoch at least the OSDMap epoch read after the entry; P still lists
// entry 0's op unchanged and its caller is still pending. On the same
// connection the subject then sends entry 1, its one `journal.append` to
// journal object 1, once: P refuses it at once with -108 at the fenced epoch
// or later, as a transaction it never listed, while entry 0 stays pending.
// The subject resumes the member within the lease and entry 0's caller
// receives one known answer 0 on disk for the transaction P listed. The PG
// is in the interval the lock was taken in with every peer at P's new last
// update. A native observation shows journal object 0 as its earlier bytes
// followed by exactly entry 0 and journal object 1 unchanged, the image and
// the image client's commit position unchanged, the lock record still the
// subject's, its watch gone and its address blocklisted. Native librbd then
// acquires the lock (breaking the fenced owner's record) and replays entry 0
// alone: the image is the setup with entry 0's extent, the image client's
// commit position names entry 0 and the next tag's predecessor is entry 0.
//
//scenario:row rbd.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-3.osd-profile-legacy-v6.t-rbdjournalfencedbetween key=aes service=aes mode=crc family=4 stress= runtime=host osd=1 osd_store=bluestore osd_replicas=3 osd_profile=legacy-v6 rbd=1 capabilities=rbd-journal-fenced-between
//scenario:row rbd.aes256k.ip6.container.osd-store-bluestore.osd-replicas-3.osd-profile-legacy-v6.t-rbdjournalfencedbetween key=aes256k service=aes256k family=6 stress= runtime=container osd=1 osd_store=bluestore osd_replicas=3 osd_profile=legacy-v6 rbd=1 capabilities=rbd-journal-fenced-between
//scenario:covers RBD underlying I/O
//fixture:isolated blocklists the Go lock owner between two appends while one waits for a paused replica OSD
func TestCephRBDJournalFencedBetweenIntegration(t *testing.T) {
	runRBDJournalLostAppend(t, rbdJournalVariantFencedBetween)
}

// TestCephRBDJournalErasureFencedBetweenIntegration is the fenced-between
// cell with the journal's data objects in the erasure-coded journal pool
// (k=2, m=1 over the three BlueStore OSDs, overwrites allowed, one PG). The
// fixture's align-primary first makes the journal PG's acting primary the
// image header's primary H when they differ, with one `osd primary-temp`
// that keeps every shard in its slot, as in
// TestCephRBDJournalErasureFencedHoldIntegration, so both appends travel on
// the connection to H that took the lock. The member paused is the last
// acting member other than H. P lists entry 0 at "started" with its own
// shard's sub-write started and committed; the fence, the -108 refusal of
// entry 1, the known answer 0 to entry 0 after the resume and the native
// postconditions are those of the replicated cell.
//
//scenario:row rbd.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-3.osd-profile-legacy-v6.t-rbdjournalerasurefencedbetween key=aes service=aes mode=crc family=4 stress= runtime=host osd=1 osd_store=bluestore osd_replicas=3 osd_profile=legacy-v6 rbd=1 capabilities=rbd-journal-erasure-fenced-between
//scenario:row rbd.aes256k.ip6.container.osd-store-bluestore.osd-replicas-3.osd-profile-legacy-v6.t-rbdjournalerasurefencedbetween key=aes256k service=aes256k family=6 stress= runtime=container osd=1 osd_store=bluestore osd_replicas=3 osd_profile=legacy-v6 rbd=1 capabilities=rbd-journal-erasure-fenced-between
//scenario:covers RBD underlying I/O
//fixture:isolated adds an erasure-coded journal pool with a primary override, fences the Go lock owner between two appends
func TestCephRBDJournalErasureFencedBetweenIntegration(t *testing.T) {
	runRBDJournalLostAppend(t, "erasure-"+rbdJournalVariantFencedBetween)
}

// rbdJournalVariantFencedBetween is the variant of runRBDJournalLostAppend
// this file adds.
const rbdJournalVariantFencedBetween = "fenced-between"

// The orders and stages of the fenced-between cells. refusal_recorded is
// entry 1's refusal.
var (
	rbdJournalFencedBetweenOrder = []string{"setup", "lock", "tag_create", "observe-locked", "ping", "observe-placed", "replica_paused", "appends_submitted", "observe-held",
		"fence", "refusal_recorded", "replica_resumed", "outcomes_recorded", "observe-settled", "observe-fenced", "replay"}
	rbdJournalErasureFencedBetweenOrder = []string{"setup", "lock", "tag_create", "observe-locked", "ping", "align-primary", "observe-placed", "replica_paused",
		"appends_submitted", "observe-held", "fence", "refusal_recorded", "replica_resumed", "outcomes_recorded", "observe-settled", "observe-fenced", "replay"}
)

// rbdJournalFencedBetweenPlan returns the stages and the order of a
// fenced-between variant.
func rbdJournalFencedBetweenPlan(variant string) (stages, order []string) {
	if rbdJournalErasure(variant) {
		return rbdJournalFencedPendingHoldStages, rbdJournalErasureFencedBetweenOrder
	}
	return rbdJournalFencedPendingHoldStages, rbdJournalFencedBetweenOrder
}

// rbdJournalFencedBetweenEntry is the entry the fenced-between cells send
// after the fence.
const rbdJournalFencedBetweenEntry = 1
