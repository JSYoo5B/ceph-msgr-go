package osd

import (
	"context"
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
)

// Opcode identifies the wire operation requested in an Operation.
type Opcode uint16

const (
	// Read selects ceph.OSDOpRead in a request vector.
	Read Opcode = Opcode(ceph.OSDOpRead)
	// Stat selects ceph.OSDOpStat in a request vector.
	Stat Opcode = Opcode(ceph.OSDOpStat)
	// Write selects ceph.OSDOpWrite in a request vector.
	Write Opcode = Opcode(ceph.OSDOpWrite)
	// WriteFull selects ceph.OSDOpWriteFull in a request vector.
	WriteFull Opcode = Opcode(ceph.OSDOpWriteFull)
	// WriteSame selects ceph.OSDOpWriteSame in a request vector.
	WriteSame Opcode = Opcode(ceph.OSDOpWriteSame)
	// CopyFrom selects ceph.OSDOpCopyFrom in a request vector.
	CopyFrom Opcode = Opcode(ceph.OSDOpCopyFrom)
	// CopyFrom2 selects ceph.OSDOpCopyFrom2 in a request vector.
	CopyFrom2 Opcode = Opcode(ceph.OSDOpCopyFrom2)
	// SetRedirect turns the targeted object into a manifest redirect to the
	// head of Redirect's target (librados set_redirect without
	// WITH_REFERENCE): its data is truncated, later reads are served from
	// the target, and its user version becomes TargetVersion. UnsetManifest
	// removes the manifest again. Both are standalone and flagless.
	SetRedirect Opcode = Opcode(ceph.OSDOpSetRedirect)
	// UnsetManifest selects ceph.OSDOpUnsetManifest in a request vector.
	UnsetManifest Opcode = Opcode(ceph.OSDOpUnsetManifest)
	// Isdirty reports the targeted head object's committed object_info dirty
	// flag as the result's Dirty bool (its per-op result is always 0); an
	// ordinary write sets that flag. Undirty clears it and commits (per-op
	// result always 0, no output). Both are inputless, standalone and flagless,
	// and reach the handler on a plain replicated pool without a cache-tier
	// overlay.
	Isdirty Opcode = Opcode(ceph.OSDOpIsdirty)
	// Undirty selects ceph.OSDOpUndirty in a request vector.
	Undirty Opcode = Opcode(ceph.OSDOpUndirty)
	// Append selects ceph.OSDOpAppend in a request vector.
	Append Opcode = Opcode(ceph.OSDOpAppend)
	// Truncate selects ceph.OSDOpTruncate in a request vector.
	Truncate Opcode = Opcode(ceph.OSDOpTruncate)
	// Zero selects ceph.OSDOpZero in a request vector.
	Zero Opcode = Opcode(ceph.OSDOpZero)
	// Create selects ceph.OSDOpCreate in a request vector.
	Create Opcode = Opcode(ceph.OSDOpCreate)
	// Delete selects ceph.OSDOpDelete in a request vector.
	Delete Opcode = Opcode(ceph.OSDOpDelete)
	// AssertVersion selects ceph.OSDOpAssertVersion in a request vector.
	AssertVersion Opcode = Opcode(ceph.OSDOpAssertVersion)
	// CompareExtent selects ceph.OSDOpCompareExtent in a request vector.
	CompareExtent Opcode = Opcode(ceph.OSDOpCompareExtent)
	// CacheFlush, CacheTryFlush and CacheEvict write back or evict
	// the targeted cache-tier head; CachePin and CacheUnpin set or clear
	// its pin flag. Each is inputless, standalone and flagless, requires
	// EnableOSDCachePools, and takes exactly the native request flags:
	// flush IgnoreCache and IgnoreOverlay; try-flush and evict also
	// SkipRWLocks; pin and unpin optionally IgnoreCache only. The caller
	// targets the tier pool itself. Results are the OSD's signed codes (for
	// example EBUSY for a dirty evict, EPERM for a pinned object), and a lost
	// reply after transmission remains an unknown outcome.
	CacheFlush Opcode = Opcode(ceph.OSDOpCacheFlush)
	// CacheTryFlush selects ceph.OSDOpCacheTryFlush in a request vector.
	CacheTryFlush Opcode = Opcode(ceph.OSDOpCacheTryFlush)
	// CacheEvict selects ceph.OSDOpCacheEvict in a request vector.
	CacheEvict Opcode = Opcode(ceph.OSDOpCacheEvict)
	// CachePin selects ceph.OSDOpCachePin in a request vector.
	CachePin Opcode = Opcode(ceph.OSDOpCachePin)
	// CacheUnpin selects ceph.OSDOpCacheUnpin in a request vector.
	CacheUnpin Opcode = Opcode(ceph.OSDOpCacheUnpin)
	// SetChunk records Chunk's source extent in the targeted object's
	// chunked manifest after the OSD has its own client take a cls_cas
	// reference on the chunk target (librados set_chunk, as `rados
	// set-chunk` sends it). It is standalone, requires exactly the
	// WithReference flag and Chunk, and takes no request flag, mtime,
	// snapshot context, resubmission or erasure-coded placement. Only
	// SourceOffset zero and a target other than the object itself are
	// admitted (see ChunkInput). The source keeps its bytes, user version
	// and mtime. Results are the OSD's signed codes (for example ENOENT for an
	// absent source or target, ERANGE beyond the source size, EOPNOTSUPP for
	// an overlapping chunk), and a lost reply after transmission remains an
	// unknown outcome that is never resent.
	SetChunk Opcode = Opcode(ceph.OSDOpSetChunk)
	// TierPromote, TierFlush and TierEvict act on the targeted
	// manifest object of a pool that is not a cache tier (librados
	// tier_promote, tier_flush and tier_evict). Each is inputless, standalone
	// and flagless and takes exactly the native request flags: promote is a
	// write with no IgnoreCache or IgnoreOverlay; flush and evict are reads
	// that require IgnoreCache and IgnoreOverlay and no mtime. None needs
	// EnableOSDCachePools, resubmission or erasure-coded placement.
	// TierPromote copies a redirect target, or every chunk target of a
	// chunked manifest, into the object (a plain object is a no-op);
	// TierEvict marks every chunk missing and zeroes its local range
	// (EINVAL for a plain object); TierFlush runs the dedup flush that the
	// pool's own dedup options configure for a dirty or plain non-empty object
	// (EINVAL without them) and reports a clean manifest or an empty object as
	// done. A successful dedup flush keeps the per-op Result -11 (EAGAIN) the
	// OSD stored before it blocked the object; its aggregate Code 0 is the
	// result. Results are the OSD's signed codes (ENOENT for an absent object;
	// on a pool in a cache-tier relation EOPNOTSUPP without the negotiated
	// cache-pool capability and EINVAL from a tier pool's handler with it), and
	// a lost reply after transmission remains an unknown outcome that is never
	// resent. Choosing objects, chunking and dedup pools stays
	// with the caller.
	TierPromote Opcode = Opcode(ceph.OSDOpTierPromote)
	// TierFlush selects ceph.OSDOpTierFlush in a request vector.
	TierFlush Opcode = Opcode(ceph.OSDOpTierFlush)
	// TierEvict selects ceph.OSDOpTierEvict in a request vector.
	TierEvict Opcode = Opcode(ceph.OSDOpTierEvict)
)

// Object contains wire locator metadata prepared by the routing layer.
// Hash is the raw object-placement hash, not an actual PG number. The client
// performs no hashing or CRUSH calculation. The v6 encoding has no shard
// field. For an erasure-coded pool, supply the target shard in Placement
// with a v8 or v9 request profile (Ceph v20.2.4 src/messages/MOSDOp.h).
type Object struct {
	Pool           int64
	Name           string
	Key, Namespace string
	Hash           uint32
}

// OperationFlags selects flags for one operation in a request vector.
type OperationFlags uint32

const (
	// ExclusiveCreate requires Create to fail if the object already exists.
	ExclusiveCreate OperationFlags = OperationFlags(1)
	// FailOK continues a compound vector after this operation's error. Its
	// negative per-op result is retained even if later mutations commit.
	FailOK OperationFlags = OperationFlags(2)
	// WithReference is CEPH_OSD_OP_FLAG_WITH_REFERENCE, a per-operation
	// flag that SetChunk requires and every other opcode refuses.
	WithReference OperationFlags = OperationFlags(0x80)
	// Fadvise* are cache hints (CEPH_OSD_OP_FLAG_FADVISE_*) that
	// READ, SPARSE_READ, CHECKSUM, CMPEXT, WRITE, WRITEFULL, WRITESAME and
	// APPEND pass to the OSD's object store; other opcodes refuse them before
	// submission. They change no result: the reply echoes them (the OSD may
	// add DONTNEED to a write) and only EXCL and FAILOK are compared.
	FadviseRandom OperationFlags = OperationFlags(0x4)
	// FadviseSequential hints at sequential access.
	FadviseSequential OperationFlags = OperationFlags(0x8)
	// FadviseWillNeed requests prefetching.
	FadviseWillNeed OperationFlags = OperationFlags(0x10)
	// FadviseDontNeed hints that cached data can be discarded.
	FadviseDontNeed OperationFlags = OperationFlags(0x20)
	// FadviseNoCache requests uncached access.
	FadviseNoCache OperationFlags = OperationFlags(0x40)
)

// Operation is one ordered operation on the request's object. Write,
// WriteFull, Append and CompareExtent require Length == len(Data).
// WriteFull/Append have Offset 0.
// WriteSame repeats nonempty Data over Length bytes at Offset: Length must
// be a multiple of len(Data), and may be zero. Its cumulative logical length
// is bounded independently of the frame data. Zero-length effects and writes
// against an object with a truncate sequence follow the server; its reply
// echoes the requested logical extent, not the nested WRITE's clipped extent.
// An offset-zero positive WriteSame refuses every subsequent offset-zero
// positive Read/CompareExtent in the vector because that clipped size is unknown.
// CopyFrom and CopyFrom2 copy the source selected by CopyFrom; the OSD
// fetches it itself. A copy may stand alone or lead only SetXattr/RemoveXattr
// operations. Other source/snapshot/truncate limits are in CopyFromInput.
// Truncate uses Offset as the new size. Create/Delete/Stat have zero extents.
// AssertVersion uses Version, with zero extents and no payload. Only Create
// accepts ExclusiveCreate. TruncateSize/TruncateSequence are the extent
// truncate fields CephFS data I/O sends on Read, Write and Truncate: a read
// past a newer truncation is clipped at TruncateSize, a write with an older
// sequence than the object's is trimmed at the object's size (the reply
// Length is then the bytes actually written), a write with a newer sequence
// truncates the object first, and a sequenced Truncate (Offset must equal
// TruncateSize) is a no-op unless its sequence is newer. A size requires a
// nonzero sequence. Even with zero fields the OSD trims a write that extends
// an object carrying a truncate sequence.
// Xattr is the active input union for GetXattr, GetXattrs,
// CompareXattr, SetXattr and RemoveXattr.
// Their extent and Version fields are zero. Data holds the SET/CMP bytes.
// Omap is the active input for the OMAP reads and mutations, with zero
// extent, Version, Data and Xattr. Its wire input length is derived locally.
// Class is the active input for Call, with zero extent, Version, Xattr
// and Omap; Data holds the method input. AllocHint is the active input for
// SetAllocHint, with every other field zero. Snapshot is the ROLLBACK
// target (1 through cephosd.MaxSnap) and ListSnapshots the ListSnapshots
// budget; both opcodes carry no other field and no flags. ListWatchers is the
// local output budget for head-only, standalone ListWatchers. MapExt selects
// a bounded standalone extent read at ReadSnapshot; Checksum selects a bounded
// read at ReadSnapshot using Offset/Length, or the entire object with zero
// Offset/Length and Checksum.WholeObject. Head
// checksum compounds admit only Read/Stat/AssertVersion/CompareExtent alongside
// bounded checksums, without FAILOK, CALL or writing operations.
// Caller must not mutate the vector, Data or Omap inputs until Request returns.
type Operation struct {
	Code           Opcode
	Flags          OperationFlags
	Offset, Length uint64
	Data           []byte
	Version        uint64
	Xattr          XattrInput
	Omap           cephosd.OmapInput
	Class          ClassInput
	AllocHint      AllocHint
	Snapshot       uint64
	Watch          cephosd.WatchInput
	SparseRead     SparseReadInput
	MapExt         MapExtInput
	Checksum       cephosd.ChecksumInput
	ListWatchers   ListWatchersInput
	ListSnapshots  ListSnapshotsInput
	CopyFrom       CopyFromInput
	Redirect       RedirectInput
	Chunk          ChunkInput

	TruncateSize     uint64
	TruncateSequence uint32
}

// CopyFromInput is the active input for CopyFrom and CopyFrom2. The
// source is the object SourceName in SourcePool/SourceKey/SourceNamespace at
// SourceSnapshot; the OSD computes the source PG and fetches it with its own
// connection, so the caller supplies no source placement. SourceSnapshot zero
// (or cephosd.NoSnap) is the head; 1 through cephosd.MaxSnap names a snap id
// the OSD resolves like a read at that id. An id above the source's snapset
// seq copies the head: cephosd.MaxSnap, an unallocated id, and a snapshot
// removed after the source's last write, whether its removal is pending trim
// or trimmed. An id at or below that seq that resolves to no readable clone
// fails with ENOENT: an id the covering clone does not list, a removed
// snapshot still pending trim, and one whose clone was trimmed. A source equal
// to the target fails with EINVAL at the head and is refused before
// submission at any other snapshot, where the pinned OSD would block the
// object waiting on itself. SourceVersion zero accepts any source version;
// otherwise the OSD refuses a lower requested version with ERANGE and a
// higher one (up to the largest value) with EOVERFLOW, checked against the
// object the snapshot selected. TruncateSequence selects COPY_FROM2's
// TRUNCATE_SEQ form: the destination gets TruncateSequence (nonzero) and
// TruncateSize instead of the source's values; it is refused on CopyFrom.
// SourceFadvise carries FADVISE hints for the source read. SourceCloneID,
// SourceIgnoreOverlay and SourceIgnoreCache select the copy's source-read
// flags on both opcodes (see their fields); the cache-tier flush and
// read-ordering copy flags are refused before submission.
// A reply with success reports server completion of the copy as ONDISK;
// a cancelled or failed local wait leaves the outcome unknown. A copy that
// fails after the OSD started it reports its aggregate code with per-op
// -EINPROGRESS, and the OSD drops a copy it had not yet read without a reply
// because a native client would resend it; this client leaves that to the
// caller. A copy may lead only SetXattr/RemoveXattr operations, which the OSD
// applies in the same transaction. The destination receives the source's
// user version, and the OSD does not copy a source's empty OMAP key. A source
// the OSD reads in several chunks fails the copy with ERANGE when its head is
// written between chunks and with ENOENT when its head or the copied snapshot
// is removed; a copy at a snapshot keeps reading the clone. An erasure-coded
// target fails a source with OMAP entries or an OMAP header with EOPNOTSUPP,
// unless it is an optimized pool of Umbrella, which stores OMAP.
// The target SnapContext loses the removed snapshots its PG still trims or
// lists as purged but keeps its sequence, so a context naming only such
// snapshots makes no clone. A snapshot whose removal record the MON has pruned is no
// longer dropped: a context naming it can make a clone that lists the removed
// snapshot. That clone is readable at its id right after the copy; whether a
// later purged-snapshot scrub requeues and trims it is not verified.
type CopyFromInput struct {
	SourcePool                 int64
	SourceName                 string
	SourceKey, SourceNamespace string
	SourceSnapshot             uint64
	SourceVersion              uint64
	TruncateSequence           uint32
	TruncateSize               uint64
	// SourceFadvise is the FADVISE hint mask for the OSD's read of the
	// source (librados copy_from src_fadvise_flags); the reply echoes it.
	SourceFadvise OperationFlags
	// SourceCloneID (MAP_SNAP_CLONE) makes the OSD take SourceSnapshot as a
	// clone id instead of resolving it to the clone that covers it. An id
	// above the source's snapset seq still copies the head; at or below it the
	// id must be one of the source's clones exactly, or the copy fails with
	// ENOENT. The clone's snapshot list and the pool's snapshot removals are
	// not checked, so a clone whose snapshots are removed but not yet trimmed
	// is copied. It needs a SourceSnapshot other than the head.
	SourceCloneID bool
	// SourceIgnoreOverlay (IGNORE_OVERLAY) makes the OSD read SourcePool
	// itself even when the pool has an overlay tier, so dirty data held in a
	// writeback tier is not seen. SourceIgnoreCache (IGNORE_CACHE) makes a
	// source in a cache pool read without promotion: a cache miss fails with
	// ENOENT. Both change nothing for a pool without an overlay or cache mode,
	// and both require control.Options.EnableOSDCachePools.
	SourceIgnoreOverlay, SourceIgnoreCache bool
}

// RedirectInput is the active input for SetRedirect: the target head
// named by pool, name, key and namespace (the OSD computes its PG; the target
// must differ from the redirected object), and the user version the
// redirected object reports afterwards.
type RedirectInput struct {
	TargetPool                 int64
	TargetName                 string
	TargetKey, TargetNamespace string
	TargetVersion              uint64
}

// ChunkInput is the active input for SetChunk: the source extent of the
// targeted object and the chunk target named by pool, name, key and namespace
// (the OSD computes its PG) at TargetOffset. The target must exist; the OSD
// takes a reference on it before recording the chunk.
//
// SourceOffset must be zero and SourceLength positive. The pinned OSD records
// a failed reference increment under both the chunk offset and offset zero,
// so a failure at a non-zero source offset leaves the request unanswered and
// the source object blocked on the OSD (source-derived, not observed); such
// requests are refused before transmission. A target equal to the targeted
// object is refused because the OSD's own reference request would wait on the
// object it has blocked.
type ChunkInput struct {
	SourceOffset, SourceLength uint64
	TargetPool                 int64
	TargetName                 string
	TargetKey, TargetNamespace string
	TargetOffset               uint64
}

// Time is Tentacle's raw utime_t. Zero preserves the server's zero-mtime
// semantics; the client does not substitute its own clock. Nanoseconds < 1e9.
type Time struct{ Seconds, Nanoseconds uint32 }

// Request is one ordered, atomic object vector sent to a caller-selected
// OSD in a replicated or erasure-coded pool. Mutation replies request only
// ONDISK completion, without a separate preliminary ACK. There is no automatic
// epoch refresh, redirect, placement calculation, retry or mutation replay.
//
// ReadSnapshot selects the clone a read-only vector observes: zero (or
// cephosd.NoSnap) is the head, and 1 through cephosd.MaxSnap name a snap id.
// The reply does not echo it. SnapContext and OrderSnapshots apply only to
// vectors that write, which always target the head. OrderSnapshots sets
// CEPH_OSD_FLAG_ORDERSNAP so an older SnapContext is refused with
// OldSnapContext instead of writing without a clone.
type Request struct {
	ClientIncarnation uint32
	ModificationTime  Time
	MapEpoch          uint32
	Object            Object
	// Placement is mandatory for replicated PG profiles and absent for
	// OSDProfileObjectHash. The caller owns map application and target choice.
	Placement      *Placement
	Operations     []Operation
	ReadSnapshot   uint64
	SnapContext    SnapContext
	OrderSnapshots bool
	// EnforceSnapContext sends CEPH_OSD_FLAG_ENFORCE_SNAPC on a writing
	// vector: the server uses the supplied SnapContext even in pool-snapshot
	// mode. An empty context is permitted. The caller owns its selection and
	// must preserve it and this flag on an explicit resubmission.
	EnforceSnapContext bool
	// FullTry makes a writing vector fail with the server's signed Linux code
	// (-122 EDQUOT for a quota, -28 ENOSPC otherwise) when its pool is full
	// instead of being discarded unanswered; FullForce writes despite a full pool. At most one,
	// writing vectors only.
	FullTry, FullForce bool
	// BalanceReads and LocalizeReads let a non-primary replica serve a
	// read-only vector made of Read, Stat, GetXattr(s), the OMAP reads,
	// MapExt, Checksum or SparseRead. The connection may then target any
	// replica; the caller owns that choice and the PG's Primary field still
	// names the primary. Replicas may answer -EAGAIN (unreadable object or
	// unstable write), which is a known refusal the caller handles; the
	// client never redirects or repeats it. A replica advances its committed
	// point only with the next write in the same PG, so an object written
	// last in its PG can be bounced until another write lands there. A vector
	// the OSD will not serve on a non-primary is dropped unanswered. Both are
	// refused before submission for an erasure-coded placement
	// (cephosd.ErrOperation, see Placement).
	BalanceReads, LocalizeReads bool
	// IgnoreRedirect (CEPH_OSD_FLAG_IGNORE_REDIRECT) makes the OSD serve a
	// manifest redirect object itself rather than its target.
	// OrderReadsWrites (CEPH_OSD_FLAG_RWORDERED, librados
	// ORDER_READS_WRITES) orders a read with the object's writes.
	IgnoreRedirect, OrderReadsWrites bool
	// SkipRWLocks (CEPH_OSD_FLAG_SKIPRWLOCKS, librados SKIPRWLOCKS) lets a read
	// proceed without the OSD's object lock; a writing vector refuses it.
	SkipRWLocks bool
	// IgnoreCache sends CEPH_OSD_FLAG_IGNORE_CACHE to the caller-selected
	// pool/primary, with EnableOSDCachePools selected before control.Dial. Initially
	// only standalone head STAT/READ/WRITEFULL/DELETE on replicated placement
	// are admitted, without request replay, snapshot, replica-read, ordering,
	// redirect, lock-bypass, per-op flags or extent-truncate combinations.
	// The cache-tier operations and TierFlush/TierEvict carry it under
	// their own contracts; the tier operations need no EnableOSDCachePools.
	// Cache promotion/proxy is bypassed; dirty tracking remains. This neither
	// selects the base pool nor guarantees absence of snapshot whiteouts.
	IgnoreCache bool
	// IgnoreOverlay sends CEPH_OSD_FLAG_IGNORE_OVERLAY. Native clients read it
	// when they choose a target; here the caller supplies the target, so it
	// is sent only with CacheFlush, CacheTryFlush, CacheEvict,
	// TierFlush and TierEvict, which native callers submit with it.
	// Every other request refuses it.
	IgnoreOverlay bool
	// Resubmit explicitly repeats an earlier request of this client under its
	// original identity (transaction ID and incarnation) so the OSD can answer
	// from its PG log instead of executing it again: pass the Submission an
	// earlier Request returned, including after an unknown outcome, with the
	// same ClientIncarnation, and a RetryAttempt of 1 or more that you raise
	// per resubmission. The caller must resend the same operations; the
	// client cannot check that. The submission must carry this client's
	// GlobalID, its transaction must not still be pending on the connection,
	// and watch/notify requests cannot be resubmitted; these are refused
	// before submission. The OSD answers a write whose reqid is still in its
	// PG log with the original result and versions (PrimaryLogPG::do_op). The entry replicates with the write and follows a PG split or
	// merge, so a replacement primary or child PG reached by your new
	// placement answers from its own copy. A trimmed entry still answers
	// while it is one of the PG log's bounded duplicate records
	// (osd_pg_log_dups_tracked); once it is dropped from those too the write
	// runs again, so this is never an exactly-once guarantee; reads need no
	// deduplication. A late reply to an earlier
	// attempt differs only by its echoed attempt and fails the session as an
	// unknown outcome, so resubmit on a fresh connection after the original's
	// ended. Nothing resubmits automatically.
	Resubmit     *Submission
	RetryAttempt int32
}

// PG describes the pool and placement seed reported by the OSD.
type PG struct {
	Pool uint64
	// Seed is the actual PG for replicated-PG requests and ListPG; object-hash
	// profile replies instead echo the raw object-placement hash.
	Seed uint32
}

// Version pairs an OSDMap epoch with a version counter in the reply.
type Version struct {
	Epoch   uint32
	Version uint64
}

// OperationResult preserves each operation's wire metadata and raw output.
// Connection.Request populates decoded values only after reply validation.
// The daemon/mds ObjectSession.Request path can return unvalidated decoded
// values on an uncertain outcome. In that case use only Data for diagnostics.
// Read and CompareExtent may report a shorter Length at EOF. A duplicate reply
// or an operation the OSD proxied to another object keeps the requested
// lengths, so PayloadLength is the size of Data in every case. A Read, Call or
// GetXattrs that failed can carry raw Data. A failed vector may also retain
// prefetched or partially assembled Read data even with per-operation Result
// zero. Check the aggregate code before using those bytes.
// CompareExtent compares bytes beyond EOF with zero without returning a payload.
// Stat's bytes describe size and mtime; this layer does not convert them into a
// filesystem-style object API. The caller can interpret the wire data.
// Xattr keeps attribute lengths/comparison fields separate from extents.
// For OMAP operations, Length echoes the encoded input byte length (zero for
// GetOmapHeader and ClearOmap). Data retains the raw collection framing,
// including the page's more suffix, or the raw header; comparisons and
// mutations return none.
type OperationResult struct {
	// WriteSamePatternLength preserves the WRITESAME data_length union field.
	WriteSamePatternLength       uint64
	Code                         Opcode
	Flags                        OperationFlags
	Offset, Length, TruncateSize uint64
	TruncateSequence             uint32
	PayloadLength                uint32
	Result                       int32
	Data                         []byte
	Xattr                        cephosd.XattrResult
	Class                        cephosd.ClassResult
	AllocHint                    AllocHint
	// CopyFromVersion and CopyFromSnapshot echo the COPY_FROM source version
	// and source snapid (cephosd.NoSnap for the head).
	CopyFromVersion, CopyFromSnapshot uint64
	// Snapshot echoes the ROLLBACK target. Snapshots is decoded from Data
	// for a successful ListSnapshots, which also keeps the raw bytes.
	Snapshot  uint64
	Snapshots SnapshotList
	// Watchers is decoded on a successful ListWatchers; Data keeps raw bytes.
	Watchers []cephosd.Watcher
	// Extents decodes successful MAPEXT output; Data preserves the raw map.
	Extents    []cephosd.Extent
	SparseRead cephosd.SparseReadResult
	Watch      cephosd.WatchInput
	// Checksum retains the union on all replies; successful output adds Values.
	Checksum ChecksumResult
	// Dirty decodes the ISDIRTY output bool on a successful read; Data keeps
	// the raw byte. It is meaningful only when Code is Isdirty.
	Dirty bool
}

// Redirect preserves the server's redirect target and instructions.
// The caller decides whether and how to follow them.
type Redirect struct {
	Pool               int64
	Key, Namespace     string
	Hash               int64
	Object             string
	LegacyInstructions []byte
}

// Submission is local request metadata, retained when an admitted request
// ends with an error. It is not a server reply or proof of execution.
type Submission struct {
	Transaction, GlobalID       uint64
	ClientIncarnation, MapEpoch uint32
	// Attempt is the signed retry count submitted on the wire.
	Attempt   int32
	Placement *Placement
}

// Reply preserves the server's completion metadata and operation outputs.
// Flags are raw Ceph OSD flags, independent of Messenger ACKs. A read-only
// success does not establish any write durability guarantee. A mutation
// success, SET_CHUNK and successful cache operations require the server ONDISK
// flag. Cache no-op completion does not prove a state change; durability is
// storage/profile dependent (MemStore contents do not survive OSD restart).
//
// Each reply owns its bytes independently of subsequent traffic and Close.
// Operation Data views alias RawData, with capacity limited to that operation.
// Retaining even a short view may keep the full compound payload alive.
// Redirect instructions can likewise retain RawFront. Copy a small field
// before discarding a large reply if it must outlive the other results.
type Reply struct {
	Submission                   Submission
	Transaction, GlobalID        uint64
	Object                       string
	PG                           PG
	Flags                        uint64
	Code                         int32
	MapEpoch                     uint32
	RetryAttempt                 int32
	LegacyVersion, ReplayVersion Version
	UserVersion                  uint64
	Operations                   []OperationResult
	Redirect                     Redirect
	Trace                        [3]uint64
	RawFront, RawData            []byte
}

// Error carries the signed result code of an unsuccessful OSD request.
type Error struct{ Code int32 }

// Blocklisted is EBLOCKLISTED (108, ESHUTDOWN on Linux),
// the pinned OSD's answer to a request whose source address the PG's OSDMap
// blocklists (PrimaryLogPG::do_op checks it at admission). Such a reply is a
// known refusal: Request returns it with an Error and the raw reply, and
// the request was not executed. The client never changes its address
// (control.Client) to get around the fence; every later request of the
// same client, on any OSD connection, is refused the same way while the
// entry holds. A request sent before the fence that loses its connection
// still ends with a messenger.OutcomeUnknownError.
const Blocklisted int32 = -108

func (e *Error) Error() string { return fmt.Sprintf("ceph: OSD result code %d", e.Code) }

// Request transmits one explicitly targeted ordered object vector. ctx
// governs the full local wait, including MaxInFlight admission. Cancellation
// after transmission starts preserves messenger.OutcomeUnknownError. Replies expose the
// wire pg_t, epoch and versions for the caller's routing layer; no retry occurs.
//
// Keep all input slices and maps, including nested values, unchanged until
// Request returns. They may then be reused even after cancellation or Close.
// The writer can still be active, so it receives its own encoded message.
// Explicit resubmission requires supplying the original contents again.
func (o *Connection) Request(ctx context.Context, request Request) (Reply, error) {
	return o.request(ctx, request, nil)
}
