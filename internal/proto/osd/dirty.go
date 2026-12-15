package osd

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
)

// ISDIRTY and UNDIRTY operate on the committed object_info dirty flag, which an
// ordinary WRITE/WRITEFULL/TRUNCATE/OMAP mutation sets and the cache-tier flush
// path clears. They are implemented independently in Go.
// Wire format and semantics were determined from Ceph v20.2.4, commit
// 7f793731f1b39eb4f465e960113d2363c311b964 (LGPL-2.1):
// include/rados.h (the opcode values),
// osdc/Objecter.h (the inputless builders cache_evict/undirty and is_dirty) and
// osd/PrimaryLogPG.cc do_osd_ops. Both reach the handler on a plain replicated
// pool; neither requires a cache-tier overlay.
//
// Both ops carry no input: the packed extent union and payload are zero, like
// UNSET_MANIFEST. ISDIRTY's per-op result is always 0 and it reports the dirty
// state as one encoded bool (1 byte) in its reply output, not through the
// result code (PrimaryLogPG.cc:6283-6292). UNDIRTY's per-op result is always 0
// with no output; it sets ctx->undirty so make_writeable clears FLAG_DIRTY on
// commit (PrimaryLogPG.cc:6294-6305, 8650-8662). Any ordinary WRITE sets that
// flag, so a WRITE then ISDIRTY reports dirty and a following UNDIRTY clears it.
// Each is accepted only as a standalone, flagless operation. UNDIRTY writes, so
// it targets the head. ISDIRTY, like every read vector, may name a read snap; it
// then reports the flags of the object the OSD resolves, and make_writeable
// gives a clone the head's flags from before the cloning write
// (PrimaryLogPG.cc:8745, osd_types.cc copy_user_bits). That snapshot form is
// sent as requested but has no daemon evidence. Compounds stay refused: no
// native client composes either opcode (librados is_dirty/undirty users and
// ceph_test_rados, test/osd/RadosModel.h, send each alone), and ISDIRTY reads
// the vector's staged new_obs while make_writeable sets FLAG_DIRTY only after
// the vector ran. The cache-tier agent paths that also emit them are left to a
// later contract. The cache-tier
// opcodes (cache_op.go) return -EINVAL on a pool that is not a cache tier.
// SET_CHUNK (set_chunk.go) and the TIER_* operations (tier_op.go) are separate
// manifest contracts, although TIER_FLUSH and TIER_EVICT clear the dirty flag
// of the object they act on.

// validateDirtyOperation admits a standalone inputless ISDIRTY or UNDIRTY. It
// mirrors the UNSET_MANIFEST shape: no flags, no extent fields, no data and no
// union variant. ISDIRTY contributes READ, UNDIRTY WRITE.
func validateDirtyOperation(op Operation, total int) (uint64, error) {
	if total != 1 {
		return 0, cephosd.ErrOperation
	}
	if op.Flags != 0 || op.Offset != 0 || op.Length != 0 || len(op.Data) != 0 ||
		op.TruncateSize != 0 || op.TruncateSequence != 0 || op.Version != 0 || op.Snap != 0 ||
		op.Xattr != (XattrInput{}) || !omapInputEmpty(op.Omap) || op.Class != (ClassInput{}) ||
		op.AllocHint != (AllocHintInput{}) || op.CopyFrom != (CopyFromInput{}) {
		return 0, cephosd.ErrOperation
	}
	if op.Code == ceph.OSDOpIsdirty {
		return FlagRead, nil
	}
	return FlagWrite, nil
}
