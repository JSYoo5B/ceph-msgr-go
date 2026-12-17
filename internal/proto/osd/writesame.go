package osd

import (
	"errors"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Implemented independently in Go. Wire format and semantics were
// determined from Ceph v20.2.4, commit
// 7f793731f1b39eb4f465e960113d2363c311b964: include/rados.h:656-660,
// osdc/Objecter.h:182-188 and osd/PrimaryLogPG.cc:5051-5084,6895-6900.
// LGPL-2.1 sources; no native implementation is copied.
//
// The WRITESAME union is offset u64, logical length u64, pattern length u64
// and four zero bytes; the payload is the nonempty pattern. A positive length
// must be a multiple of the pattern length, and zero is admitted. The summed
// logical WRITE, WRITEFULL, APPEND and WRITESAME bytes are bounded by the
// frame limit independently of the frame input, so a tiny pattern cannot
// bypass the work bound. The OSD expands the pattern into a nested WRITE
// (PrimaryLogPG.cc:5051), which a newer truncate sequence can clip, so the
// reply Length does not establish the bytes written; truncate fields are not
// accepted for this union. SETXATTRS and RESETXATTRS stay unsupported: the
// pinned PrimaryLogPG has no handler for them and answers -EOPNOTSUPP.
func encodeWriteSameUnion(e *wire.Encoder, op Operation) {
	e.U64(op.Offset)
	e.U64(op.Length)
	e.U64(uint64(len(op.Data)))
	e.U32(0)
}

func decodeWriteSameUnion(d *wire.Decoder) (offset, length, patternLength uint64) {
	offset, length, patternLength = d.U64(), d.U64(), d.U64()
	if d.U32() != 0 {
		d.Fail(message.ErrFrame)
	}
	return
}

// validateWriteSameReply requires the original union and no output on either
// success or failure. The nested WRITE may be clipped by a newer truncate
// sequence; its modified extent is not copied into the WRITESAME reply.
func validateWriteSameReply(requested Operation, reply OperationResult) error {
	if requested.Code != ceph.OSDOpWriteSame {
		return cephosd.ErrOperation
	}
	if reply.Code != ceph.OSDOpWriteSame || reply.Offset != requested.Offset || reply.Length != requested.Length || reply.WriteSamePatternLength != uint64(len(requested.Data)) || reply.TruncateSize != 0 || reply.TruncateSequence != 0 || reply.PayloadLength != 0 || len(reply.Data) != 0 || reply.Xattr != (cephosd.XattrResult{}) || reply.Class != (cephosd.ClassResult{}) || reply.AllocHint != (AllocHintInput{}) || reply.Checksum != (ChecksumResult{}) || reply.Snap != 0 {
		return errors.New("OSD writesame reply differs from submitted pattern or logical extent")
	}
	return nil
}
