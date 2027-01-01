package osd

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"testing"
	"time"

	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"

	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
)

func writeSameSyntheticReply(t *testing.T, input Request, results []int32, aggregate int32, flags uint64, v8 bool) message.Message {
	t.Helper()
	outputs := make([][]byte, len(input.Operations))
	var m message.Message
	if v8 {
		m = replyV8ProfileMessage(input, outputs, results, aggregate, flags, false)
	} else {
		m = syntheticOSDReply(t, input.Operations, outputs, results, aggregate, flags)
	}
	// Fault-injection reply construction only: the third union u64 is pattern
	// length, independent of extent truncate fields and output payload length.
	start := replyOpsOffset(input.Object.Name)
	for i, op := range input.Operations {
		if op.Code == WriteSame {
			binary.LittleEndian.PutUint64(m.Front[start+replyOpBytes*i+replyOpHeaderBytes+16:], uint64(len(op.Data)))
		}
	}
	return m
}

func TestOSDWriteSamePublicRawReceiptAndCompletion(t *testing.T) {
	for _, tc := range []struct {
		name      string
		aggregate int32
		results   []int32
		flags     uint64
		failok    bool
		edit      func(*message.Message)
		invalid   bool
	}{
		{name: "committed", results: []int32{0}, flags: cephosd.FlagOnDisk},
		{name: "known refusal", aggregate: -27, results: []int32{-27}},
		{name: "FAILOK with following append", results: []int32{-27, 0}, flags: cephosd.FlagOnDisk, failok: true},
		{name: "ACK alone", results: []int32{0}, flags: cephosd.FlagAck, invalid: true},
		{name: "unmasked per-op error", results: []int32{-27}, flags: cephosd.FlagOnDisk, invalid: true},
		{name: "changed pattern echo", results: []int32{0}, flags: cephosd.FlagOnDisk, invalid: true, edit: func(m *message.Message) { binary.LittleEndian.PutUint64(m.Front[replyFirstUnion+16:], 2) }},
		{name: "changed logical extent", results: []int32{0}, flags: cephosd.FlagOnDisk, invalid: true, edit: func(m *message.Message) { binary.LittleEndian.PutUint64(m.Front[replyFirstLength:], 3) }},
		{name: "nonzero padding", results: []int32{0}, flags: cephosd.FlagOnDisk, invalid: true, edit: func(m *message.Message) { m.Front[replyFirstUnion+24] = 1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, peers, dials := osdTestClient(t)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
			if err != nil {
				t.Fatal(err)
			}
			peer := nextOSDPeer(t, peers)
			input := osdValidationRequest()
			input.ClientIncarnation = 19
			input.Operations = []Operation{{Code: WriteSame, Offset: 17, Length: 12, Data: []byte{0, 255, 'x'}}}
			if tc.failok {
				input.Operations[0].Flags = FailOK
				input.Operations = append(input.Operations, Operation{Code: Append, Length: 1, Data: []byte{9}})
			}
			type result struct {
				r Reply
				e error
			}
			done := make(chan result, 1)
			go func() { r, e := o.Request(ctx, input); done <- result{r, e} }()
			sent := peer.next(t)
			wantData := []byte{0, 255, 'x'}
			if tc.failok {
				wantData = append(wantData, 9)
			}
			if !bytes.Equal(sent.Data, wantData) || binary.LittleEndian.Uint32(sent.Front[requestFlagsOffset:]) != uint32(osdproto.FlagWrite|cephosd.FlagOnDisk|osdproto.FlagReturnVec) {
				t.Fatal("pattern was expanded or modes changed", sent.Data)
			}
			reply := writeSameSyntheticReply(t, input, tc.results, tc.aggregate, tc.flags, false)
			reply.Transaction = sent.Transaction
			if tc.edit != nil {
				tc.edit(&reply)
			}
			if err := peer.writeMessage(reply); err != nil {
				t.Fatal(err)
			}
			got := clienttest.Receive(t, done)
			var unknown *messenger.OutcomeUnknownError
			var server *Error
			if tc.invalid {
				if !errors.As(got.e, &unknown) {
					t.Fatal("contradictory receipt was accepted", got.e)
				}
				return
			}
			if tc.aggregate < 0 {
				if !errors.As(got.e, &server) || server.Code != tc.aggregate || errors.As(got.e, &unknown) {
					t.Fatal("known signed refusal lost", got.e)
				}
			} else if got.e != nil {
				t.Fatal(got.e)
			}
			op := got.r.Operations[0]
			if op.WriteSamePatternLength != 3 || op.TruncateSize != 0 || op.Length != 12 || op.Result != tc.results[0] || !bytes.Equal(got.r.RawFront, reply.Front) || !bytes.Equal(got.r.RawData, reply.Data) || got.r.Transaction != sent.Transaction || got.r.Submission.Transaction != sent.Transaction || got.r.Submission.ClientIncarnation != 19 {
				t.Fatal("raw pattern/extent/identity lost", got.r)
			}
			if o.session.Err() != nil || dials.Load() != 1 {
				t.Fatal("known refusal ended session")
			}
			peer.requireNoRequest(t, o)
		})
	}
}

func TestOSDWriteSamePublicV8AndUnknownOutcome(t *testing.T) {
	t.Run("v8", func(t *testing.T) {
		_, o, peer, ctx, _ := replyV8ProfileOpen(t)
		input := backoffTransportRequest()
		input.Placement.Primary = o.target.ID
		input.Operations = []Operation{{Code: WriteSame, Offset: 2, Length: 8, Data: []byte{0, 255}}}
		type result struct {
			r Reply
			e error
		}
		done := make(chan result, 1)
		go func() { r, e := o.Request(ctx, input); done <- result{r, e} }()
		sent := peer.next(t)
		reply := writeSameSyntheticReply(t, input, []int32{0}, 0, cephosd.FlagOnDisk, true)
		reply.Transaction = sent.Transaction
		if err := peer.writeMessage(reply); err != nil {
			t.Fatal(err)
		}
		got := clienttest.Receive(t, done)
		if got.e != nil || got.r.Operations[0].WriteSamePatternLength != 2 || got.r.Submission.Placement == nil || got.r.Submission.Placement.PG != input.Placement.PG || !bytes.Equal(got.r.RawFront, reply.Front) {
			t.Fatal("v8 pattern or actual PG identity", got.r, got.e)
		}
	})
	t.Run("sent cancellation", func(t *testing.T) {
		c, peers, _ := osdTestClient(t)
		o, err := Open(osdTestContext(t), c, Target{Address: "192.0.2.1:6804"})
		if err != nil {
			t.Fatal(err)
		}
		peer := nextOSDPeer(t, peers)
		input := osdValidationRequest()
		input.Operations = []Operation{{Code: WriteSame, Length: 8, Data: []byte{0, 255}}}
		ctx, cancel := context.WithCancel(osdTestContext(t))
		defer cancel()
		type result struct {
			r Reply
			e error
		}
		done := make(chan result, 1)
		go func() { r, e := o.Request(ctx, input); done <- result{r, e} }()
		sent := peer.next(t)
		cancel()
		got := clienttest.Receive(t, done)
		var unknown *messenger.OutcomeUnknownError
		if !errors.As(got.e, &unknown) || !errors.Is(got.e, context.Canceled) || got.r.Submission.Transaction != sent.Transaction || got.r.Transaction != 0 || len(got.r.RawFront) != 0 {
			t.Fatal("unknown outcome identity", got.r, got.e)
		}
		peer.requireNoRequest(t, o)
		_ = o.Close()
	})
}

func TestOSDWriteSameRefusedBeforeSubmission(t *testing.T) {
	c, peers, _ := osdTestClient(t)
	o, err := Open(osdTestContext(t), c, Target{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer := nextOSDPeer(t, peers)
	for _, tc := range []struct {
		ops  []Operation
		want error
	}{
		{[]Operation{{Code: WriteSame}}, cephosd.ErrRequest},
		{[]Operation{{Code: WriteSame, Length: 3, Data: []byte{1, 2}}}, cephosd.ErrRequest},
		{[]Operation{{Code: WriteSame, Length: 6, Data: []byte{1}}, {Code: Read, Length: 6}}, cephosd.ErrOperation},
		{[]Operation{{Code: WriteSame, Length: ^uint64(0), Data: []byte{1}}}, wire.ErrLimit},
	} {
		ops := tc.ops
		input := osdValidationRequest()
		input.Operations = ops
		before := refOf(c).osdConns().next.Load()
		reply, err := o.Request(osdTestContext(t), input)
		if !errors.Is(err, tc.want) || reply.Submission != (Submission{}) || before != refOf(c).osdConns().next.Load() {
			t.Fatal("invalid writesame allocated submission", reply, err)
		}
	}
	peer.requireNoRequest(t, o)
}
