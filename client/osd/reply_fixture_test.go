package osd

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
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

func writeEmptyRedirect(e *wire.Encoder) {
	locator := wire.Encoder{}
	locator.U64(^uint64(0))
	locator.U32(^uint32(0))
	locator.String("")
	locator.String("")
	locator.U64(^uint64(0))
	redirect := wire.Encoder{}
	redirect.Struct(6, 3, locator.Data)
	redirect.String("")
	redirect.Bytes(nil)
	e.Struct(1, 1, redirect.Data)
}

// Authenticated synthetic transcript, deliberately not a native byte oracle.
func readReplyMessage(input Request, profile control.OSDProfile, outputs [][]byte, results []int32, aggregate int32, redirect bool) message.Message {
	copyInput := input
	if copyInput.Placement == nil {
		copyInput.Placement = &Placement{PG: PG{Pool: uint64(input.Object.Pool), Seed: input.Object.Hash}}
	}
	m := replyV8ProfileMessage(copyInput, outputs, results, aggregate, cephosd.FlagAck|cephosd.FlagOnDisk, redirect)
	const checksumChunk, checksumAlgorithm = 16, 20
	first := replyOpsOffset(input.Object.Name)
	for i, op := range input.Operations {
		if op.Code == Checksum {
			at := first + i*replyOpBytes + replyOpHeaderBytes
			binary.LittleEndian.PutUint32(m.Front[at+checksumChunk:], op.Checksum.ChunkSize)
			m.Front[at+checksumAlgorithm] = byte(op.Checksum.Type)
		}
	}
	if !profile.ReplyV8() {
		// Replace the v8 absent-redirect flag before the three-word trace.
		const traceBytes = 3 * 8
		const presenceBytes = 1
		at := len(m.Front) - traceBytes - presenceBytes
		e := wire.Encoder{Data: m.Front[:at:at]}
		writeEmptyRedirect(&e)
		e.Raw(m.Front[at+presenceBytes:])
		m.Front = e.Data
		m.Version = 6
	}
	return m
}

func setReplyLength(m message.Message, object string, index int, length uint64) {
	const extentLengthOffset = 8
	union := replyOpsOffset(object) + index*replyOpBytes + replyOpHeaderBytes
	binary.LittleEndian.PutUint64(m.Front[union+extentLengthOffset:], length)
}

// exchangeRead drives the public request through the synthetic peer, including
// the submission receipt that must survive a failed completion.
func exchangeRead(t *testing.T, ctx context.Context, o *Connection, peer *osdTestPeer, input Request, m message.Message) (message.Message, Reply, error) {
	t.Helper()
	done := clienttest.Go(func() (Reply, error) { return o.Request(ctx, input) })
	sent := peer.next(t)
	m.Transaction = sent.Transaction
	if err := peer.writeMessage(m); err != nil {
		t.Fatal(err)
	}
	got := clienttest.Receive(t, done)
	sub := got.Value.Submission
	if sub.Transaction != sent.Transaction || sub.MapEpoch != input.MapEpoch || sub.ClientIncarnation != input.ClientIncarnation || !reflect.DeepEqual(sub.Placement, input.Placement) {
		t.Fatal("read submission identity lost", sub)
	}
	return sent, got.Value, got.Err
}

func requireCompoundRefusal(t *testing.T, ctx context.Context, o *Connection, peer *osdTestPeer, r Request, m message.Message, want string) {
	t.Helper()
	_, got, err := exchangeRead(t, ctx, o, peer, r, m)
	var unknown *messenger.OutcomeUnknownError
	if !errors.As(err, &unknown) || !errors.Is(err, message.ErrFrame) || !strings.Contains(err.Error(), want) {
		t.Fatalf("malformed compound: got %v, want uncertain frame error containing %q", err, want)
	}
	if !bytes.Equal(got.RawFront, m.Front) || !bytes.Equal(got.RawData, m.Data) {
		t.Fatal("malformed compound lost its raw reply")
	}
	for _, op := range got.Operations {
		if op.SparseRead.Extents != nil || op.SparseRead.Data != nil || op.Checksum.Values != nil {
			t.Fatal("malformed compound exposed unvalidated output", op)
		}
	}
	peer.requireNoRequest(t, o)
}
