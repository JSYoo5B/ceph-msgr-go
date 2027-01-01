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

	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
)

func copyFromRequest(code Opcode) Operation {
	return Operation{Code: code, CopyFrom: CopyFromInput{SourcePool: 3, SourceName: "src", SourceKey: "k", SourceNamespace: "ns", SourceVersion: 0x0102030405060708}}
}

// copyFromSyntheticReply is fault-injection construction only: the packed
// union is the request echo (snapid, source version, flags, fadvise, padding).
func copyFromSyntheticReply(t *testing.T, input Request, results []int32, aggregate int32, flags uint64, v8 bool) message.Message {
	t.Helper()
	outputs := make([][]byte, len(input.Operations))
	var m message.Message
	if v8 {
		m = replyV8ProfileMessage(input, outputs, results, aggregate, flags, false)
	} else {
		m = syntheticOSDReply(t, input.Operations, outputs, results, aggregate, flags)
	}
	start := replyOpsOffset(input.Object.Name)
	for i, op := range input.Operations {
		if op.Code == CopyFrom || op.Code == CopyFrom2 {
			u := m.Front[start+replyOpBytes*i+replyOpHeaderBytes:]
			snap := op.CopyFrom.SourceSnapshot
			if snap == 0 {
				snap = cephosd.NoSnap
			}
			binary.LittleEndian.PutUint64(u, snap)
			binary.LittleEndian.PutUint64(u[8:], op.CopyFrom.SourceVersion)
			clear(u[16:28])
			u[16] = copyFromWireInput(op).Flags
		}
	}
	return m
}

func TestOSDCopyFromPublicRawReceiptAndCompletion(t *testing.T) {
	for _, tc := range []struct {
		name      string
		code      Opcode
		truncate  bool
		aggregate int32
		flags     uint64
		badEcho   bool
		invalid   bool
	}{
		{name: "committed copy-from2", code: CopyFrom2, flags: cephosd.FlagOnDisk},
		{name: "committed copy-from", code: CopyFrom, flags: cephosd.FlagOnDisk},
		{name: "committed truncate sequence", code: CopyFrom2, truncate: true, flags: cephosd.FlagOnDisk},
		{name: "source missing", code: CopyFrom2, aggregate: -2},
		{name: "source version changed", code: CopyFrom2, aggregate: -34},
		{name: "ACK alone", code: CopyFrom2, flags: cephosd.FlagAck, invalid: true},
		{name: "changed source version echo", code: CopyFrom2, flags: cephosd.FlagOnDisk, invalid: true, badEcho: true},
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
			input.ClientIncarnation = 23
			input.Operations = []Operation{copyFromRequest(tc.code)}
			if tc.truncate {
				input.Operations[0].CopyFrom.TruncateSequence, input.Operations[0].CopyFrom.TruncateSize = 5, 9
			}
			type result struct {
				r Reply
				e error
			}
			done := make(chan result, 1)
			go func() { r, e := o.Request(ctx, input); done <- result{r, e} }()
			sent := peer.next(t)
			if binary.LittleEndian.Uint32(sent.Front[requestFlagsOffset:]) != uint32(osdproto.FlagWrite|cephosd.FlagOnDisk|osdproto.FlagReturnVec) || len(sent.Data) == 0 || !bytes.Contains(sent.Data, []byte("src")) {
				t.Fatal("copy source not carried as indata or modes changed", sent.Data)
			}
			reply := copyFromSyntheticReply(t, input, []int32{tc.aggregate}, tc.aggregate, tc.flags, false)
			reply.Transaction = sent.Transaction
			if tc.badEcho {
				start := replyOpsOffset(input.Object.Name)
				reply.Front[start+replyOpHeaderBytes+8] ^= 1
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
			if op.CopyFromVersion != input.Operations[0].CopyFrom.SourceVersion || op.Result != tc.aggregate || !bytes.Equal(got.r.RawFront, reply.Front) || got.r.Transaction != sent.Transaction || got.r.Submission.ClientIncarnation != 23 {
				t.Fatal("raw union/identity lost", got.r)
			}
			if o.session.Err() != nil || dials.Load() != 1 {
				t.Fatal("known refusal ended session")
			}
			peer.requireNoRequest(t, o)
		})
	}
}

func TestOSDCopyFromPublicV8AndUnknownOutcome(t *testing.T) {
	t.Run("v8", func(t *testing.T) {
		_, o, peer, ctx, _ := replyV8ProfileOpen(t)
		input := backoffTransportRequest()
		input.Placement.Primary = o.target.ID
		input.Operations = []Operation{copyFromRequest(CopyFrom2)}
		type result struct {
			r Reply
			e error
		}
		done := make(chan result, 1)
		go func() { r, e := o.Request(ctx, input); done <- result{r, e} }()
		sent := peer.next(t)
		reply := copyFromSyntheticReply(t, input, []int32{0}, 0, cephosd.FlagOnDisk, true)
		reply.Transaction = sent.Transaction
		if err := peer.writeMessage(reply); err != nil {
			t.Fatal(err)
		}
		got := clienttest.Receive(t, done)
		if got.e != nil || got.r.Submission.Placement == nil || got.r.Submission.Placement.PG != input.Placement.PG || !bytes.Equal(got.r.RawFront, reply.Front) {
			t.Fatal("v8 copy or actual PG identity", got.r, got.e)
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
		input.Operations = []Operation{copyFromRequest(CopyFrom2)}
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

func TestOSDCopyFromRefusedBeforeSubmission(t *testing.T) {
	c, peers, _ := osdTestClient(t)
	o, err := Open(osdTestContext(t), c, Target{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer := nextOSDPeer(t, peers)
	good := copyFromRequest(CopyFrom2)
	edit := func(f func(*Operation)) Operation { o := good; f(&o); return o }
	for _, tc := range []struct {
		ops  []Operation
		want error
	}{
		{[]Operation{{Code: CopyFrom2}}, cephosd.ErrRequest},
		{[]Operation{edit(func(o *Operation) { o.CopyFrom.SourceName = "" })}, cephosd.ErrRequest},
		{[]Operation{edit(func(o *Operation) { o.CopyFrom.SourcePool = -1 })}, cephosd.ErrRequest},
		{[]Operation{edit(func(o *Operation) { o.CopyFrom.TruncateSize = 4 })}, cephosd.ErrRequest},
		{[]Operation{edit(func(o *Operation) { o.Code = CopyFrom; o.CopyFrom.TruncateSequence = 2 })}, cephosd.ErrOperation},
		{[]Operation{edit(func(o *Operation) { o.Flags = FailOK })}, cephosd.ErrOperation},
		{[]Operation{good, {Code: Stat}}, cephosd.ErrOperation},
		{[]Operation{{Code: Stat, CopyFrom: good.CopyFrom}}, cephosd.ErrRequest},
	} {
		ops := tc.ops
		input := osdValidationRequest()
		input.Operations = ops
		before := refOf(c).osdConns().next.Load()
		reply, err := o.Request(osdTestContext(t), input)
		if !errors.Is(err, tc.want) || reply.Submission != (Submission{}) || before != refOf(c).osdConns().next.Load() {
			t.Fatal("invalid copy allocated submission", reply, err)
		}
	}
	peer.requireNoRequest(t, o)
}

// The target object as its own source is refused known-unsent at every snap id
// but the head, without consuming a TID; the head form is submitted with the
// next TID, because the OSD itself answers it with -EINVAL.
func TestOSDCopyFromSelfSourceRefusedBeforeSubmission(t *testing.T) {
	c, peers, _ := osdTestClient(t)
	o, err := Open(osdTestContext(t), c, Target{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer := nextOSDPeer(t, peers)
	target := osdValidationRequest().Object
	self := CopyFromInput{SourcePool: target.Pool, SourceName: target.Name, SourceKey: target.Key, SourceNamespace: target.Namespace}
	for _, code := range []Opcode{CopyFrom, CopyFrom2} {
		for _, snap := range []uint64{1, 42, cephosd.MaxSnap} {
			in := self
			in.SourceSnapshot = snap
			input := osdValidationRequest()
			input.Operations = []Operation{{Code: code, CopyFrom: in}}
			before := refOf(c).osdConns().next.Load()
			reply, err := o.Request(osdTestContext(t), input)
			if !errors.Is(err, osdproto.ErrRequest) || reply.Submission != (Submission{}) || before != refOf(c).osdConns().next.Load() {
				t.Fatal("self source at a snap allocated a submission", code, snap, reply, err)
			}
		}
	}
	peer.requireNoRequest(t, o)
	before := refOf(c).osdConns().next.Load()
	input := osdValidationRequest()
	input.Operations = []Operation{{Code: CopyFrom2, CopyFrom: self}}
	ctx, cancel := context.WithCancel(osdTestContext(t))
	defer cancel()
	done := make(chan error, 1)
	go func() { _, e := o.Request(ctx, input); done <- e }()
	sent := peer.next(t)
	cancel()
	if err := clienttest.Receive(t, done); !errors.As(err, new(*messenger.OutcomeUnknownError)) || !errors.Is(err, context.Canceled) {
		t.Fatal("started request", err)
	}
	if sent.Transaction != before+1 {
		t.Fatal("head self copy did not take the next TID", sent.Transaction, before)
	}
}
