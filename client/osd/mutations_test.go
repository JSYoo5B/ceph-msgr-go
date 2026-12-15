package osd

import (
	"context"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"testing"

	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
)

func TestOSDMutationCompletionRequiresOnDisk(t *testing.T) {
	input := osdproto.Request{MapEpoch: 5, Locator: cephosd.Locator{Pool: 1}, Object: "object", Operations: []osdproto.Operation{{Code: ceph.OSDOpAppend, Length: 1, Data: []byte{1}}}}
	reply := osdproto.Reply{Object: "object", PG: osdproto.PG{Pool: 1}, Operations: []osdproto.OperationResult{{Code: ceph.OSDOpAppend, Length: 1}}}
	for _, flags := range []uint64{0, cephosd.FlagAck, cephosd.FlagOnNVRAM, cephosd.FlagAck | cephosd.FlagOnNVRAM} {
		reply.Flags = flags
		if err := osdproto.ValidateReply(input, reply, false); err == nil {
			t.Fatal("preliminary completion accepted", flags)
		}
	}
	reply.Flags = cephosd.FlagOnDisk | cephosd.FlagAck
	if err := osdproto.ValidateReply(input, reply, false); err != nil {
		t.Fatal(err)
	}
	reply.Flags, reply.Result = 0, -17
	if err := osdproto.ValidateReply(input, reply, false); err != nil {
		t.Fatal("known server refusal must not require durability", err)
	}
	input.Operations = []osdproto.Operation{{Code: ceph.OSDOpZero, Offset: 2, Length: 9}}
	reply.Result, reply.Flags = 0, cephosd.FlagOnDisk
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
	o, err := Open(context.Background(), c, Target{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer := <-peers
	ctx, cancel := context.WithCancel(context.Background())
	type result struct {
		reply Reply
		err   error
	}
	finished := make(chan result, 1)
	r := osdTestRequest()
	r.ClientIncarnation = 9
	r.Operations = []Operation{{Code: Append, Length: 1, Data: []byte{255}}}
	go func() { reply, err := o.Request(ctx, r); finished <- result{reply, err} }()
	m := peer.next(t)
	cancel()
	got := <-finished
	var unknown *messenger.OutcomeUnknownError
	if !errors.As(got.err, &unknown) || !errors.Is(got.err, context.Canceled) || got.reply.Submission.Transaction != m.Transaction || got.reply.Submission.GlobalID != 42 || got.reply.Submission.ClientIncarnation != 9 || got.reply.Submission.MapEpoch != 5 || got.reply.Submission.Attempt != 0 || got.reply.Transaction != 0 || len(got.reply.RawFront) != 0 {
		t.Fatalf("submission identity/reply distinction lost: %+v %v", got.reply, got.err)
	}
	_ = o.Close()
	select {
	case replay := <-peer.requests:
		t.Fatal("mutation replayed", replay.Transaction)
	default:
	}
}

func TestUnsafeOSDCompoundRejectedBeforeTransmission(t *testing.T) {
	c, peers, _ := osdTestClient(t)
	o, err := Open(context.Background(), c, Target{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer := <-peers
	r := osdTestRequest()
	for _, write := range []Opcode{Write, WriteFull, Append} {
		for _, read := range []Opcode{Read, CompareExtent} {
			op := Operation{Code: read, Length: 3}
			if read == CompareExtent {
				op.Data = []byte{99, 0, 254}
			}
			r.Operations = []Operation{{Code: write, Length: 3, Data: []byte{99, 0, 254}}, op}
			reply, err := o.Request(context.Background(), r)
			if !errors.Is(err, cephosd.ErrOperation) || reply.Submission.Transaction != 0 {
				t.Fatal("unsafe compound reached submission", write, read, reply, err)
			}
		}
	}
	// A newer truncate sequence can clip a 12-byte offset-zero WRITE to
	// six bytes; a six-byte prefix read then covers the whole staged object.
	// No remote state is needed to enforce this source-derived local refusal.
	for _, read := range []Opcode{Read, CompareExtent} {
		for _, flags := range []OperationFlags{0, FailOK} {
			for _, truncateFirst := range []bool{false, true} {
				op := Operation{Code: read, Length: 6}
				if read == CompareExtent {
					op.Data = make([]byte, 6)
				}
				r.Operations = nil
				if truncateFirst {
					r.Operations = append(r.Operations, Operation{Code: Truncate, Offset: 6, TruncateSize: 6, TruncateSequence: 2})
				}
				r.Operations = append(r.Operations, Operation{Code: Write, Flags: flags, Length: 12, Data: make([]byte, 12)}, op)
				reply, err := o.Request(context.Background(), r)
				var unknown *messenger.OutcomeUnknownError
				if !errors.Is(err, cephosd.ErrOperation) || errors.As(err, &unknown) || reply.Submission.Transaction != 0 || reply.Transaction != 0 || len(reply.RawFront) != 0 {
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
	input := osdproto.Request{Locator: cephosd.Locator{Pool: 1}, Object: "object", Operations: []osdproto.Operation{{Code: ceph.OSDOpCompareExtent, Offset: 8, Length: 4, Data: []byte{128, 10, 0, 0}}}}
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
