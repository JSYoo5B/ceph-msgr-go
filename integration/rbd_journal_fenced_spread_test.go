package integration_test

import "testing"

// The fenced spread cell puts the Go lock owner's requests on two
// connections, to two PGs: the lock, its watch and the image header's
// requests go to the header's primary H on the connection that took the
// lock, and the journal appends go to the erasure-coded journal PG's primary
// P, another OSD, on a second connection. The fixture's align-primary keeps P
// apart from H with one `osd primary-temp` when CRUSH gave the journal PG
// H's OSD (every shard keeps its slot); otherwise it changes nothing.
//
// The fence is the fenced hold's (rbd_journal_fenced_hold_test.go): the lock
// record's exact address, H's connection's, goes into the OSDMap blocklist
// and the fixture waits until P's PG has a map with the entry. The source at
// ceph/ceph/blob/v20.2.4/src/ gives the expected native behaviour:
// OSDMap::is_blocklisted matches the exact address, then the IP with port
// and nonce cleared, then ranges (osd/OSDMap.cc), and PrimaryLogPG::do_op
// checks the request's source address. The Go client presents one address
// nonce per OSD connection (cephmsgr/osd.go without EnableCephFS), so the
// entry covers only H's connection: a request there is refused with -108,
// while the connection to P keeps a different nonce, and P admits the
// owner's append sent there after the fence. librbd's own client presents
// one address on all its connections, so librbd's fence would cover both.
// This is the evidence the open per-connection nonce decision needs; no
// product behaviour changes here and no decision is made.
//
// The subject never resends an append and does not release the lock after
// the fence; native librbd's acquisition breaks the record of the owner whose
// watch the fence dropped. Consumer choices kept explicit here: the primary
// override that keeps P apart from H, which member is paused (the one that
// is neither), the stat that probes the fence on H's connection, and the one
// append sent after the fence on P's. Not covered: journal appends to
// several PGs of the journal pool at once, which needs a journal pool of
// more than one PG and held-request observations that follow two PGs, and an
// owner whose OSD connections share one nonce.
//
// Everything journal-specific is the test-only consumer code of
// rbd_journal_test.go. The product is unchanged.

// TestCephRBDJournalErasureFencedSpreadIntegration fences the subject while
// its append waits at the erasure-coded journal PG's primary P on a
// connection other than the lock's. After a watch ping the fixture's
// align-primary keeps P apart from the header's primary H. The subject leases
// a pause of the third OSD, a shard of the journal PG that is neither P nor
// H, and sends entry 0 to journal object 0 on its connection to P. P lists
// exactly that op at "started" with its own shard's sub-write started and
// committed. The fixture's fence then blocklists the lock record's address
// (the address of the connection to H), which the MON lists afterwards and
// not before, and waits until P's PG has the map; P still lists entry 0's op
// unchanged and its caller is still pending. On the connection to H the
// subject sends one stat of the image header, which H refuses at once with
// -108. On the connection to P it then sends entry 1, its one
// `journal.append` to journal object 1, once. The subject resumes the shard
// within the lease, and both callers receive one known answer 0 on disk:
// entry 0 for the transaction P listed, entry 1 for a later one. A native
// observation shows journal objects 0 and 1 each as its earlier bytes
// followed by exactly its entry, the image and the image client's commit
// position unchanged, the lock record still the subject's, its watch gone and
// its address blocklisted. Native librbd then acquires the lock (breaking the
// fenced owner's record) and replays both entries once each, in order:
// the append of a fenced owner on its other connection reaches the image.
//
//scenario:row rbd.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-3.osd-profile-legacy-v6.t-rbdjournalerasurefencedspread key=aes service=aes mode=crc family=4 stress= runtime=host osd=1 osd_store=bluestore osd_replicas=3 osd_profile=legacy-v6 rbd=1 capabilities=rbd-journal-erasure-fenced-spread
//scenario:row rbd.aes256k.ip6.container.osd-store-bluestore.osd-replicas-3.osd-profile-legacy-v6.t-rbdjournalerasurefencedspread key=aes256k service=aes256k family=6 stress= runtime=container osd=1 osd_store=bluestore osd_replicas=3 osd_profile=legacy-v6 rbd=1 capabilities=rbd-journal-erasure-fenced-spread
//scenario:covers RBD underlying I/O
//fixture:isolated adds an erasure-coded journal pool led apart from the header, fences the Go lock owner, pauses one shard
func TestCephRBDJournalErasureFencedSpreadIntegration(t *testing.T) {
	runRBDJournalLostAppend(t, "erasure-"+rbdJournalVariantFencedSpread)
}

// rbdJournalVariantFencedSpread is the variant of runRBDJournalLostAppend
// this file adds, always on the erasure-coded journal pool.
const rbdJournalVariantFencedSpread = "fenced-spread"

// rbdJournalFencedSpreadOrder is the fenced spread cell's order; its stages
// are the fenced pending holds'. append_after_fence is entry 1's submission.
var rbdJournalFencedSpreadOrder = []string{"setup", "lock", "tag_create", "observe-locked", "ping", "align-primary", "observe-placed", "replica_paused",
	"appends_submitted", "observe-held", "fence", "refusal_recorded", "append_after_fence", "replica_resumed", "outcomes_recorded", "observe-settled", "observe-fenced", "replay"}

// rbdJournalFencedSpreadEntry is the entry the fenced spread cell sends after
// the fence.
const rbdJournalFencedSpreadEntry = 1
