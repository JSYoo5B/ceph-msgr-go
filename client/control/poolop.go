package control

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strings"

	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// PoolOpKind selects an MPoolOp operation (include/ceph_fs.h POOL_OP_*). Pool
// creation through this message and the removed AUID change are not offered: a
// raw MON command creates pools. Deletion is offered because the MON command
// names its pool, while PoolDelete addresses the numeric ID.
type PoolOpKind uint32

const (
	// PoolDelete deletes the pool with the ID in PoolOpRequest.Pool and all
	// its objects. A pool that took over the name of a deleted one has another
	// ID and is never affected. PoolOpRequest.Name must be empty: the MON
	// answers 0 and deletes nothing if any pool has the name in the message.
	//
	// Code 0 says that no pool has this ID in the OSD map of
	// PoolOpResult.Epoch. It does not say that this request deleted the pool,
	// because the MON gives the same answer for an ID that no pool has. That
	// epoch can precede the map in which the caller found a new pool, so
	// compare the two. In two unusual clusters the MON answers 0 although the
	// pool still exists: if some pool was renamed to an empty name, it deletes
	// nothing, and with the option mon_fake_pool_delete it only renames the
	// pool. The map of that epoch shows either case.
	PoolDelete PoolOpKind = PoolOpKind(0x02)
	// PoolSnapshotCreate and PoolSnapshotRemove name a pool snapshot; they
	// fail with EINVAL on a pool in self-managed snapshot mode.
	PoolSnapshotCreate PoolOpKind = PoolOpKind(0x11)
	// PoolSnapshotRemove removes a named pool snapshot.
	PoolSnapshotRemove PoolOpKind = PoolOpKind(0x12)
	// SelfManagedSnapshotCreate allocates the next self-managed snapshot id
	// and returns it in the reply data; SelfManagedSnapshotRemove deletes
	// the id in PoolOpRequest.Snapshot. Both fail with EINVAL on a pool in
	// pool-snapshot mode.
	SelfManagedSnapshotCreate PoolOpKind = PoolOpKind(0x21)
	// SelfManagedSnapshotRemove removes a self-managed snapshot by ID.
	SelfManagedSnapshotRemove PoolOpKind = PoolOpKind(0x22)
)

// MaxPoolSnapshotName bounds a pool snapshot name sent by PoolOp.
const MaxPoolSnapshotName = 1024

// PoolOpRequest is one MPoolOp. Pool is the numeric pool id; PoolOp never
// resolves or sends the name of a pool. Name is the pool
// snapshot name (required for PoolSnapshot* operations, empty otherwise) and
// Snapshot the id for SelfManagedSnapshotRemove (zero otherwise).
type PoolOpRequest struct {
	Pool     uint32
	Op       PoolOpKind
	Name     string
	Snapshot uint64
}

// PoolOpResult preserves the MON's reply: the signed server code, the OSD map
// epoch it carried and the raw reply data. SelfManagedSnapshotCreate returns
// the new snapshot id as eight little-endian bytes; SnapshotID decodes it.
type PoolOpResult struct {
	Code  int32
	Epoch uint32
	Data  []byte
}

// SnapshotID decodes the id a SelfManagedSnapshotCreate reply carries.
func (r PoolOpResult) SnapshotID() (uint64, error) {
	if len(r.Data) != 8 {
		return 0, errors.New("ceph: pool op reply carries no snapshot id")
	}
	return binary.LittleEndian.Uint64(r.Data), nil
}

// PoolOpError reports a negative server code; the result is returned too.
type PoolOpError struct{ Code int32 }

func (e *PoolOpError) Error() string { return fmt.Sprintf("ceph: pool op result code %d", e.Code) }

// PoolOp sends one MPoolOp to the admitted MON and waits for its reply (the
// route Objecter uses for pool deletion and for snapshot operations that have
// no CLI command, notably self-managed snapshot id allocation for RBD). The paxos
// version is zero, so the MON does not wait for a newer map first. ctx bounds
// only the local wait: after transmission a cancelled wait or lost session
// returns a messenger.OutcomeUnknownError, because the MON may have allocated the id,
// changed the snapshot or deleted the pool; the operation is never replayed.
// Allocating twice allocates two ids. The MON requires its pool-op capabilities for the
// identity (MON "osd" write, or the unmanaged-snapshot rule for self-managed
// operations) and answers EPERM otherwise.
//
// Local validation wraps ceph/osd.ErrRequest and identifies the invalid
// PoolOpRequest field. No command is sent in this case.
//
// Server answers per ceph/ceph/blob/v20.2.4/src/mon/OSDMonitor.cc
// (enforce_pool_op_caps, preprocess_pool_op, prepare_pool_op): the capability
// check precedes pool existence and snapshot mode; an absent pool is ENOENT;
// a pool is in either self-managed or pool-snapshot mode and the other family
// is EINVAL; re-creating an existing pool snapshot and removing an absent one
// answer 0; removing a self-managed id above the pool's sequence is ENOENT;
// pools attached to a filesystem refuse both families with EOPNOTSUPP.
// PoolDelete differs: an absent pool is 0, a pool that a filesystem or cache
// tier uses is EBUSY, and one with the nodelete flag, or any pool unless the
// MON option mon_allow_pool_delete is set, is EPERM. A negative code returns *PoolOpError together with the result. An allocated id
// is only usable as a write SnapContext once the OSDs hold the updated map;
// PoolOp does not wait for that. A MON that dies (rather than freezes) after
// forwarding a pool op is not verified natively.
func (c *Client) PoolOp(ctx context.Context, request PoolOpRequest) (PoolOpResult, error) {
	var result PoolOpResult
	switch request.Op {
	case PoolDelete, SelfManagedSnapshotCreate, SelfManagedSnapshotRemove:
		if request.Name != "" {
			return result, fmt.Errorf("%w: pool operation requires empty Name", cephosd.ErrRequest)
		}
	case PoolSnapshotCreate, PoolSnapshotRemove:
		if request.Name == "" || len(request.Name) > MaxPoolSnapshotName || strings.IndexByte(request.Name, 0) >= 0 {
			return result, fmt.Errorf("%w: pool snapshot Name must contain 1 to %d bytes without NUL", cephosd.ErrRequest, MaxPoolSnapshotName)
		}
	default:
		return result, fmt.Errorf("%w: unsupported pool Op %d", cephosd.ErrRequest, request.Op)
	}
	if request.Op == SelfManagedSnapshotRemove {
		if request.Snapshot == 0 || request.Snapshot > cephosd.MaxSnap {
			return result, fmt.Errorf("%w: Snapshot must be between 1 and %d", cephosd.ErrRequest, cephosd.MaxSnap)
		}
	} else if request.Snapshot != 0 {
		return result, fmt.Errorf("%w: pool operation requires zero Snapshot", cephosd.ErrRequest)
	}
	if request.Pool > math.MaxInt32 {
		return result, fmt.Errorf("%w: Pool exceeds %d", cephosd.ErrRequest, math.MaxInt32)
	}
	if err := c.core.AcquireCall(ctx, nil); err != nil {
		return result, err
	}
	defer c.core.ReleaseCall()
	c.core.Mu.Lock()
	fsid := c.core.FSID
	c.core.Mu.Unlock()
	msg := mon.PoolOp(fsid, request.Pool, uint32(request.Op), request.Snapshot, request.Name)
	s, reply, err := c.core.CallMonitor(ctx, msg)
	if err != nil {
		return result, err
	}
	decoded, err := mon.DecodePoolOpReply(reply, c.options.MaxFrameSize)
	if err != nil {
		cause := fmt.Errorf("%w: invalid pool op reply: %w", message.ErrFrame, err)
		s.Fail(cause)
		return result, &messenger.OutcomeUnknownError{Cause: cause}
	}
	result = PoolOpResult{Code: decoded.Code, Epoch: decoded.Epoch, Data: decoded.Data}
	if result.Code < 0 {
		return result, &PoolOpError{Code: result.Code}
	}
	return result, nil
}
