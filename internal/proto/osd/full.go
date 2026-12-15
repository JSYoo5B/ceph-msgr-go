package osd

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
)

// requestFullFlags validates and returns the full-pool request flags.
// Implemented independently in Go. Wire format and semantics were
// determined from Ceph v20.2.4, commit
// 7f793731f1b39eb4f465e960113d2363c311b964: include/rados.h:479-480 and
// osd/PrimaryLogPG.cc:2138-2159,9014-9030 (LGPL-2.1; no code copied).
// Without either flag a write to a full pool is discarded or dropped by the
// OSD and never answered; the native client waits for the flag to clear, but
// this client has no such wait, so such a write ends with an unknown outcome
// when the caller's context ends. FULL_TRY makes the OSD reply -EDQUOT (quota)
// or -ENOSPC as a known refusal with no effect; FULL_FORCE proceeds despite
// the flag, as native deletes do. Only a writing vector may carry one; watch
// and notify vectors refuse both.
func requestFullFlags(r Request, flags uint64) (uint64, error) {
	if !r.FullTry && !r.FullForce {
		return 0, nil
	}
	if r.FullTry && r.FullForce || flags&FlagWrite == 0 || IsWatchOperation(r.Operations[0].Code) {
		return 0, ErrRequest
	}
	if r.FullTry {
		return FlagFullTry, nil
	}
	return FlagFullForce, nil
}

// requestReplicaFlags validates and returns the replica-read request flags.
// The OSD (osd/PrimaryLogPG.cc:2058-2073, 2335-2358, osd/PG.cc:1940-1954)
// serves a vector on a non-primary only when one flag is set and the vector
// may read and neither writes nor uses the cache; otherwise it treats the
// request as misdirected and drops it. A replica may answer -EAGAIN when the
// object is unreadable or has an unstable write, which stays a known server
// refusal. pg_committed_to advances on a replica only with the next write in
// the same PG (osd/PeeringState.cc), so an object written last in its PG can
// be bounced until another write lands there. The client never redirects or
// repeats a bounced read. Only vectors made of the plain reads below are
// admitted: watchers, PG listing, class calls, snapshot listing and writes
// are refused locally.
func requestReplicaFlags(r Request, flags uint64) (uint64, error) {
	if !r.BalanceReads && !r.LocalizeReads {
		return 0, nil
	}
	if flags&FlagWrite != 0 {
		return 0, ErrRequest
	}
	for _, op := range r.Operations {
		switch op.Code {
		case ceph.OSDOpRead, ceph.OSDOpStat, ceph.OSDOpGetXattr, ceph.OSDOpGetXattrs, ceph.OSDOpOmapGetKeys, ceph.OSDOpOmapGetValues, ceph.OSDOpOmapGetHeader, ceph.OSDOpOmapGetValuesByKeys, ceph.OSDOpMapExt, ceph.OSDOpChecksum, ceph.OSDOpSparseRead:
		default:
			return 0, cephosd.ErrOperation
		}
	}
	var out uint64
	if r.BalanceReads {
		out |= FlagBalanceReads
	}
	if r.LocalizeReads {
		out |= FlagLocalizeReads
	}
	return out, nil
}

// FlagRWOrdered and FlagIgnoreRedirect are rados.h CEPH_OSD_FLAG_RWORDERED and
// CEPH_OSD_FLAG_IGNORE_REDIRECT (osd/PrimaryLogPG.cc maybe_handle_manifest
// and the read/write ordering of do_op).
const (
	FlagRWOrdered      uint64 = 0x4000
	FlagSkipRWLocks    uint64 = 0x10000
	FlagIgnoreRedirect uint64 = 0x2000000
)

// requestOrderingFlags returns the redirect, ordering and lock flags.
// SKIPRWLOCKS (PrimaryLogPG do_op) is refused on a writing vector: without
// the object lock concurrent writes would not be serialized.
func requestOrderingFlags(r Request, flags uint64) (uint64, error) {
	var out uint64
	if r.SkipRWLocks {
		if flags&FlagWrite != 0 {
			return 0, ErrRequest
		}
		out |= FlagSkipRWLocks
	}
	if r.IgnoreRedirect {
		out |= FlagIgnoreRedirect
	}
	if r.OrderReadsWrites {
		out |= FlagRWOrdered
	}
	return out, nil
}
