package integration_test

import "testing"

// The erasure rollback cell forces the branch the erasure-coded pre-down
// restart (TestCephRBDJournalErasurePrimaryRestartBeforeDownIntegration)
// leaves to the cluster: peering rolls back an append that the primary and
// one shard committed and the last shard never received.
//
// The source at ceph/ceph/blob/v20.2.4/src/ names the conditions:
//
//   - In the pre-down restart the paused shard holds the primary's sub-write
//     unread in its socket and applies it once it is resumed while the
//     OSDMap still lists the primary up in the same interval
//     (osd/PG.cc can_discard_replica_op, which drops a sub-write only when
//     the sender is down in the shard's next map or the PG's interval
//     changed after the sub-write's epoch). Resumed earlier, the shard
//     applies it and every shard keeps the entry; resumed later, the shard
//     races the map against the sub-write. Neither is a condition a test
//     can force.
//   - A shard that is killed before the append never reads the sub-write:
//     the primary queues it on a connection that never reaches the dead
//     process, and the queue dies with the primary (msg/async/ProtocolV2.cc
//     out_queue of a lossless peer connection).
//     Flagged nodown (mon/OSDMonitor.cc can_mark_down), the dead shard
//     stays up in the OSDMap, so the primary keeps the append in its write
//     pipeline instead of completing it on the two live shards in a new
//     interval.
//   - An erasure-coded PG takes the oldest last update among the shards
//     with the newest last_epoch_started as authoritative
//     (osd/PeeringState.cc calculate_maxles_and_minlua and find_best_info,
//     "oldest for ec_pool"); every newer entry is divergent and is rolled
//     back from its rollback information before activation
//     (osd/PeeringState.cc proc_master_log, osd/PGLog.cc
//     rewind_divergent_log, osd/PGBackend.cc rollback_append). Started again,
//     the shard boots as a new instance with its store as it was before the
//     append (OSDMonitor::prepare_boot marks its old instance down first),
//     and it peers with the same last_epoch_started as the members that
//     committed the entry: no interval since the append went active. Its
//     last update is the oldest, so the entry is divergent on every other
//     member, the restarted primary's copy included.
//
// The order of the two starts does not decide this: the test starts the
// shard first, and a temporary control that started the primary first
// observed the same rollback.
//
// The subject never resends an append; native librbd's replay is the only
// consumer of what the journal holds. Consumer choices kept explicit here:
// the shard killed (the last acting member other than the primary, the
// coding shard of the k=2/m=1 PG), the nodown flags, the shard started
// before the primary and the restart cells' watch timeout. Not covered: a
// rollback of several entries and a rollback on a PG whose primary is
// marked down by its peers.
//
// Everything journal-specific is the test-only consumer code of
// the RBD journal tests. The product is unchanged.

// TestCephRBDJournalErasureRollbackIntegration is the erasure-coded
// pre-down restart with the paused shard replaced by a killed one. Before the
// appends the fixture's keep-up flags the journal PG's primary P and its last
// acting member other than P, the shard S, nodown, after which the OSDMap
// lists both up with the flag. The subject then has the fixture SIGKILL S
// (exit 137), and sends entry 0 to journal object 0 and entry 1, naming an
// OSDMap epoch eight above the one it read, to journal object 1, both on its
// connection to P. P lists exactly the two ops: entry 0 at "started" with its
// own shard's sub-write started and committed, waiting for S, and entry 1
// with no flag point and no event past dispatched; the PG is still
// active+clean in the interval the lock was taken in, with S up in the map.
// The subject has the fixture SIGKILL P: both calls end with the loss of the
// connection as unknown outcomes of one invocation each. For the next 10 s
// every OSDMap read lists P up at its old address with every OSD up and the
// journal object on its original acting set led by P.
//
// The subject then has the fixture start S, then P. Once the PG is
// active+clean on its original acting set led by P, in an interval that began
// once P was up again, at a new address, a native observation through P
// shows journal object 0 unchanged from the locked image: entry 0, which P
// and the surviving shard had committed, was rolled back. Journal object 1
// is unchanged, the image and the image client's commit position are
// unchanged and the lock record is still the subject's. The subject closes
// its connections, reattaches its watch on the header's primary, reads its
// lock there, releases it and unwatches; it never resends either append.
// Native librbd's replay then finds nothing of the subject's tag: the image
// and the image client's commit position are unchanged and the replay
// allocates its own tag.
//
//scenario:row rbd.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-3.osd-profile-legacy-v6.t-rbdjournalerasurerollback key=aes service=aes mode=crc family=4 stress= runtime=host osd=1 osd_store=bluestore osd_replicas=3 osd_profile=legacy-v6 rbd=1 capabilities=rbd-journal-erasure-rollback
//scenario:row rbd.aes256k.ip6.container.osd-store-bluestore.osd-replicas-3.osd-profile-legacy-v6.t-rbdjournalerasurerollback key=aes256k service=aes256k family=6 stress= runtime=container osd=1 osd_store=bluestore osd_replicas=3 osd_profile=legacy-v6 rbd=1 capabilities=rbd-journal-erasure-rollback
//scenario:covers RBD underlying I/O
//fixture:isolated adds an erasure-coded journal pool, flags two OSDs nodown, kills a shard and the primary and starts both
func TestCephRBDJournalErasureRollbackIntegration(t *testing.T) {
	runRBDJournalLostAppend(t, "erasure-"+rbdJournalVariantRollback)
}

// rbdJournalVariantRollback is the variant of runRBDJournalLostAppend this
// file adds, always on the erasure-coded journal pool.
const rbdJournalVariantRollback = "rollback"

// rbdJournalRollbackOrder is the rollback cell's order; its stages are the
// pre-down restart's.
var rbdJournalRollbackOrder = []string{"setup", "lock", "tag_create", "observe-locked", "ping", "observe-placed", "keep-up", "shard_killed", "appends_submitted",
	"observe-held", "primary_killed", "outcomes_recorded", "observe-primary-dead", "shard_started", "primary_started", "observe-primary-back", "observe-restarted",
	"blocked_connection_closed", "watch_reconnected", "unlock", "unwatch", "replay"}
