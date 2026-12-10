package osd

import (
	"context"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"testing"

	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
)

func TestOSDMutationCompletionRequiresOnDisk(t *testing.T) {
	input := osdproto.Request{MapEpoch: 5, Locator: osdproto.Locator{Pool: 1}, Object: "object", Operations: []osdproto.Operation{{Code: ceph.OSDOpAppend, Length: 1, Data: []byte{1}}}}
	reply := osdproto.Reply{Object: "object", PG: osdproto.PG{Pool: 1}, Operations: []osdproto.OperationResult{{Code: ceph.OSDOpAppend, Length: 1}}}
	for _, flags := range []uint64{0, osdproto.FlagAck, osdproto.FlagOnNVRAM, osdproto.FlagAck | osdproto.FlagOnNVRAM} {
		reply.Flags = flags
		if err := osdproto.ValidateReply(input, reply, false); err == nil {
			t.Fatal("preliminary completion accepted", flags)
		}
	}
	reply.Flags = osdproto.FlagOnDisk | osdproto.FlagAck
	if err := osdproto.ValidateReply(input, reply, false); err != nil {
		t.Fatal(err)
	}
	reply.Flags, reply.Result = 0, -17
	if err := osdproto.ValidateReply(input, reply, false); err != nil {
		t.Fatal("known server refusal must not require durability", err)
	}
	input.Operations = []osdproto.Operation{{Code: ceph.OSDOpZero, Offset: 2, Length: 9}}
	reply.Result, reply.Flags = 0, osdproto.FlagOnDisk
	reply.Operations = []osdproto.OperationResult{{Code: ceph.OSDOpTruncate, Offset: 2, Length: 9}}
	if err := osdproto.ValidateReply(input, reply, false); err != nil {
		t.Fatal("native zero-to-truncate normalization", err)
	}
	reply.Operations[0].Code = ceph.OSDOpDelete
	if err := osdproto.ValidateReply(input, reply, false); err == nil {
		t.Fatal("unrelated opcode accepted")
	}
}

func TestOSDMutationUnknownOutcomeRetainsSubmission(t *testing.T) {
	c, peers, _ := osdTestClient(t)
	o, err := OpenOSD(context.Background(), c, OSDTarget{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer := <-peers
	ctx, cancel := context.WithCancel(context.Background())
	type result struct {
		reply OSDReply
		err   error
	}
	finished := make(chan result, 1)
	r := osdTestRequest()
	r.ClientIncarnation = 9
	r.Operations = []OSDOperation{{Code: OSDAppend, Length: 1, Data: []byte{255}}}
	go func() { reply, err := o.Request(ctx, r); finished <- result{reply, err} }()
	m := peer.next(t)
	cancel()
	got := <-finished
	var unknown *messenger.OutcomeUnknownError
	if !errors.As(got.err, &unknown) || !errors.Is(got.err, context.Canceled) || got.reply.Submission.Transaction != m.Transaction || got.reply.Submission.GlobalID != 42 || got.reply.Submission.ClientIncarnation != 9 || got.reply.Submission.MapEpoch != 5 || got.reply.Submission.Attempt != 0 || got.reply.Transaction != 0 || len(got.reply.RawFront) != 0 {
		t.Fatalf("submission identity/reply distinction lost: %+v %v", got.reply, got.err)
	}
	o.Close()
	select {
	case replay := <-peer.requests:
		t.Fatal("mutation replayed", replay.Transaction)
	default:
	}
}

func TestUnsafeOSDCompoundRejectedBeforeTransmission(t *testing.T) {
	c, peers, _ := osdTestClient(t)
	o, err := OpenOSD(context.Background(), c, OSDTarget{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer := <-peers
	r := osdTestRequest()
	for _, write := range []OSDOpcode{OSDWrite, OSDWriteFull, OSDAppend} {
		for _, read := range []OSDOpcode{OSDRead, OSDCompareExtent} {
			op := OSDOperation{Code: read, Length: 3}
			if read == OSDCompareExtent {
				op.Data = []byte{99, 0, 254}
			}
			r.Operations = []OSDOperation{{Code: write, Length: 3, Data: []byte{99, 0, 254}}, op}
			reply, err := o.Request(context.Background(), r)
			if !errors.Is(err, ErrUnsupportedOSDOperation) || reply.Submission.Transaction != 0 {
				t.Fatal("unsafe compound reached submission", write, read, reply, err)
			}
		}
	}
	// A newer truncate sequence can clip a 12-byte offset-zero WRITE to
	// six bytes; a six-byte prefix read then covers the whole staged object.
	// No remote state is needed to enforce this source-derived local refusal.
	for _, read := range []OSDOpcode{OSDRead, OSDCompareExtent} {
		for _, flags := range []OSDOperationFlags{0, OSDFailOK} {
			for _, truncateFirst := range []bool{false, true} {
				op := OSDOperation{Code: read, Length: 6}
				if read == OSDCompareExtent {
					op.Data = make([]byte, 6)
				}
				r.Operations = nil
				if truncateFirst {
					r.Operations = append(r.Operations, OSDOperation{Code: OSDTruncate, Offset: 6, TruncateSize: 6, TruncateSequence: 2})
				}
				r.Operations = append(r.Operations, OSDOperation{Code: OSDWrite, Flags: flags, Length: 12, Data: make([]byte, 12)}, op)
				reply, err := o.Request(context.Background(), r)
				var unknown *messenger.OutcomeUnknownError
				if !errors.Is(err, ErrUnsupportedOSDOperation) || errors.As(err, &unknown) || reply.Submission.Transaction != 0 || reply.Transaction != 0 || len(reply.RawFront) != 0 {
					t.Fatal("possible clipped prefix read reached submission", reply, err)
				}
			}
		}
	}
	select {
	case request := <-peer.requests:
		t.Fatal("unsafe native request was transmitted", request.Transaction)
	default:
	}
}

func TestOSDCompareExtentReplyMayShortenAtEOF(t *testing.T) {
	input := osdproto.Request{Locator: osdproto.Locator{Pool: 1}, Object: "object", Operations: []osdproto.Operation{{Code: ceph.OSDOpCompareExtent, Offset: 8, Length: 4, Data: []byte{128, 10, 0, 0}}}}
	reply := osdproto.Reply{Object: "object", PG: osdproto.PG{Pool: 1}, Operations: []osdproto.OperationResult{{Code: ceph.OSDOpCompareExtent, Offset: 8}}}
	for _, length := range []uint64{0, 2, 4} {
		reply.Operations[0].Length = length
		for _, code := range []int32{0, -4097} {
			reply.Result, reply.Operations[0].Result = code, code
			if err := osdproto.ValidateReply(input, reply, false); err != nil {
				t.Fatal("native EOF normalization rejected", length, code, err)
			}
		}
	}
	reply.Operations[0].Length = 5
	if err := osdproto.ValidateReply(input, reply, false); err == nil {
		t.Fatal("comparison extent exceeded requested bound")
	}
	reply.Operations[0].Length = 2
	reply.Operations[0].PayloadLength = 1
	reply.Operations[0].Data = []byte{1}
	if err := osdproto.ValidateReply(input, reply, false); err == nil {
		t.Fatal("comparison unexpectedly returned payload")
	}
}
