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
// The fence is the fenced hold's (the RBD journal fenced hold tests): the lock
// record's exact address, H's connection's, goes into the OSDMap blocklist
// and the fixture waits until P's PG has a map with the entry. The source at
// ceph/ceph/blob/v20.2.4/src/ gives the expected native behaviour:
// OSDMap::is_blocklisted matches the exact address, then the IP with port
// and nonce cleared, then ranges (osd/OSDMap.cc), and PrimaryLogPG::do_op
// checks the request's source address. Like librados, which gives the
// objecter one messenger and so one address for all its OSD sessions
// (librados/RadosClient.cc connect, msg/Messenger.cc
// create_client_messenger), the Go client presents one address nonce on
// every OSD connection (control State.AddressNonce). The entry of the lock
// record's address therefore covers both connections: the stat on H's is
// refused with -108, and so is the owner's append sent on P's after the
// fence, at once and with the member still paused. A new Go client of the
// same identity, authenticated before the pause and with a nonce of its own,
// then stats the image header at H and entry 1's journal object at P, and
// both OSDs admit it: the fence names the owner's address, not its entity.
//
// The subject never resends an append and does not release the lock after
// the fence; native librbd's acquisition breaks the record of the owner whose
// watch the fence dropped. Consumer choices kept explicit here: the primary
// override that keeps P apart from H, which member is paused (the one that
// is neither), the stat that probes the fence on H's connection, the one
// append sent after the fence on P's, and the new client's two stats. Not
// covered: journal appends to several PGs of the journal pool at once, which
// the multi-PG cells cover, and IP-wide or range blocklist entries.
//
// Everything journal-specific is the test-only consumer code of
// the RBD journal tests. The product is unchanged.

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
// `journal.append` to journal object 1, once, and P refuses it at once with
// -108 at the fenced epoch or later. The lock record's address carries the
// subject's one address nonce. A new Go client, with a nonce of its own,
// stats the image header at H and journal object 1 at P, each admitted and
// answered 0 at the fenced epoch or later. The subject resumes the shard
// within the lease, and entry 0's caller receives one known answer 0 for the
// transaction P listed. A native observation shows journal object 0 as its
// earlier bytes followed by exactly entry 0 and journal object 1 unchanged,
// the image and the image client's commit position unchanged, the lock
// record still the subject's, its watch gone and its address blocklisted.
// Native librbd then acquires the lock (breaking the fenced owner's record)
// and replays entry 0 alone: nothing the fenced owner sent after the fence
// reaches the image, on any of its connections.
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
// are the fenced pending holds'. append_after_fence is entry 1's submission
// and refusal, control_recorded the new client's stats.
var rbdJournalFencedSpreadOrder = []string{"setup", "lock", "tag_create", "observe-locked", "ping", "align-primary", "observe-placed", "replica_paused",
	"appends_submitted", "observe-held", "fence", "refusal_recorded", "append_after_fence", "control_recorded", "replica_resumed", "outcomes_recorded", "observe-settled", "observe-fenced", "replay"}

// rbdJournalFencedSpreadEntry is the entry the fenced spread cell sends after
// the fence.
const rbdJournalFencedSpreadEntry = 1
