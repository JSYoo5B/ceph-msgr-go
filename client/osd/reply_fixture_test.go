package osd

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Field offsets in the stored v6 reply for "osd-codec". Keep the layout
// independent of the decoder so a decoder change cannot move a fault.
const (
	requestFlagsOffset    = 8
	replyObject           = 4
	replyPool             = replyObject + len("osd-codec") + 1
	replyHash             = replyPool + 8
	replyFlags            = replyHash + 8
	replyCode             = replyFlags + 8
	replyOpCount          = replyCode + 4 + 12 + 4 // result, replay version, map epoch
	replyFirstOp          = replyOpCount + 4
	replyOpHeaderBytes    = 2 + 4
	replyUnionBytes       = 28
	replyOpBytes          = replyOpHeaderBytes + replyUnionBytes + 4
	replyFirstUnion       = replyFirstOp + replyOpHeaderBytes
	replyFirstLength      = replyFirstUnion + 8
	replyFirstPayloadLen  = replyFirstUnion + replyUnionBytes
	replySecondOp         = replyFirstOp + replyOpBytes
	replySecondUnion      = replySecondOp + replyOpHeaderBytes
	replySecondLength     = replySecondUnion + 8
	replySecondPayloadLen = replySecondUnion + replyUnionBytes
	singleOpResult        = replySecondOp + 4
	twoOpRetry            = replySecondOp + replyOpBytes
	twoOpFirstResult      = twoOpRetry + 4
	twoOpSecondResult     = twoOpFirstResult + 4
	twoOpTail             = twoOpSecondResult + 4
)

func replyOpsOffset(name string) int {
	return replyFirstOp - len("osd-codec") + len(name)
}

func osdVectorSegment(t testing.TB, name, segment string) []byte {
	t.Helper()
	return prototest.HexFile(t, "../../internal/proto/osd/testdata/"+name+"."+segment+".hex")
}

func osdValidationFixture(t testing.TB, name string) message.Message {
	t.Helper()
	m := message.Message{Type: ceph.OSDOpReplyMessage, Version: 6, CompatVersion: 2, Front: osdVectorSegment(t, name, "front")}
	if name == "reply-v6-success" {
		m.Data = osdVectorSegment(t, name, "data")
	}
	return m
}

// Construct fault-injection replies within an independently checked native
// envelope. These synthetic unions/results are not native encoder proof or
// observed server behavior. Native fixture/interoperability tests are separate.
func syntheticOSDReply(t testing.TB, ops []Operation, outputs [][]byte, results []int32, aggregate int32, flags uint64) message.Message {
	t.Helper()
	base := osdValidationFixture(t, "reply-v6-success")
	e := wire.Encoder{Data: bytes.Clone(base.Front[:replyFirstOp])}
	binary.LittleEndian.PutUint64(e.Data[replyFlags:], flags)
	binary.LittleEndian.PutUint32(e.Data[replyCode:], uint32(aggregate))
	binary.LittleEndian.PutUint32(e.Data[replyOpCount:], uint32(len(ops)))
	var data []byte
	for i, op := range ops {
		e.U16(uint16(op.Code))
		e.U32(uint32(op.Flags))
		switch op.Code {
		case GetXattr, GetXattrs, CompareXattr, SetXattr, RemoveXattr:
			e.U32(uint32(len(op.Xattr.Name)))
			valueLength := len(op.Data)
			if op.Code == GetXattr {
				valueLength = len(outputs[i])
			}
			e.U32(uint32(valueLength))
			e.U8(uint8(op.Xattr.Comparison))
			mode := uint8(0)
			if op.Code == CompareXattr {
				mode = uint8(op.Xattr.Mode)
			}
			e.U8(mode)
			e.Raw(make([]byte, 18))
		default:
			e.U64(op.Offset)
			e.U64(op.Length)
			e.U64(op.TruncateSize)
			e.U32(op.TruncateSequence)
		}
		e.U32(uint32(len(outputs[i])))
		data = append(data, outputs[i]...)
	}
	e.U32(0)
	for _, result := range results {
		e.U32(uint32(result))
	}
	e.Raw(base.Front[twoOpTail:])
	return message.Message{Type: ceph.OSDOpReplyMessage, Version: 6, CompatVersion: 2, Front: e.Data, Data: data}
}
