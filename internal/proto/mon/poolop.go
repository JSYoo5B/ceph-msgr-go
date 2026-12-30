package mon

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// MPoolOp and MPoolOpReply are implemented independently in Go.
// Wire format and semantics were determined from Ceph v20.2.4,
// commit 7f793731f1b39eb4f465e960113d2363c311b964: messages/MPoolOp.h,
// messages/MPoolOpReply.h, messages/PaxosServiceMessage.h, include/ceph_fs.h
// (POOL_OP_*) and mon/OSDMonitor.cc enforce_pool_op_caps/preprocess_pool_op/
// prepare_pool_op (LGPL-2.1; no code copied).
const (
	PoolOpDelete              uint32 = 0x02
	PoolOpCreateSnap          uint32 = 0x11
	PoolOpDeleteSnap          uint32 = 0x12
	PoolOpCreateUnmanagedSnap uint32 = 0x21
	PoolOpDeleteUnmanagedSnap uint32 = 0x22
)

// PoolOp encodes one MPoolOp (header v4/compat 2). The paxos version is zero
// and the deprecated session fields are -1/0, as for MMonCommand; the header
// TID is assigned by Session.Call. name is the pool snapshot name for the
// *Snap operations; snapid names the unmanaged snapshot to delete. Pool
// deletion needs an empty name, because the MON skips it if a pool has that name.
func PoolOp(fsid ceph.FSID, pool uint32, op uint32, snapid uint64, name string) message.Message {
	e := wire.Encoder{}
	codec.PaxosPrefix(&e, 0)
	e.Raw(fsid[:])
	e.U32(pool)
	e.U32(op)
	e.U64(0) // legacy auid
	e.U64(snapid)
	e.String(name)
	e.U8(0)  // pad for the v3->v4 encoding change
	e.U16(0) // crush_rule, meaningful only for pool creation
	return message.Message{Type: ceph.PoolOpMessage, Version: 4, CompatVersion: 2, Front: e.Data, Priority: 127}
}

// PoolOpReplyResult is a decoded MPoolOpReply.
type PoolOpReplyResult struct {
	Code  int32
	Epoch uint32
	Data  []byte
}

// DecodePoolOpReply decodes one reply and refuses trailing bytes.
func DecodePoolOpReply(m message.Message, limit uint32) (decoded PoolOpReplyResult, decodeErr error) {
	defer codec.WrapDecode("PoolOpReply", &decodeErr)
	limit = codec.Limit(limit)
	var r PoolOpReplyResult
	if m.Type != ceph.PoolOpReplyMessage || len(m.Middle) != 0 || len(m.Data) != 0 {
		return r, message.ErrFrame
	}
	if m.CompatVersion > 1 {
		return r, wire.ErrVersion
	}
	d := wire.NewDecoderLimit(m.Front, limit)
	d.U64()
	d.U16()
	d.U64()
	d.Raw(16) // fsid
	r.Code = int32(d.U32())
	r.Epoch = d.U32()
	if d.U8() != 0 {
		r.Data = append([]byte(nil), d.Bytes()...)
	}
	if err := d.Done(); err != nil {
		return PoolOpReplyResult{}, err
	}
	return r, nil
}
