package osd

import (
	"context"
	"encoding/binary"
	"errors"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"testing"
	"time"

	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
)

func TestOSDAllocHintAdmissionAndReplies(t *testing.T) {
	c, peers, dials := osdTestClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer := <-peers
	defer func() {
		select {
		case m := <-peer.requests:
			t.Fatal("invalid allocation hint was transmitted", m.Transaction)
		default:
		}
	}()
	hint := Operation{Code: SetAllocHint, Flags: FailOK, AllocHint: AllocHint{ExpectedObjectSize: 4 << 20, ExpectedWriteSize: 64 << 10, Flags: AllocHintSequentialWrite | AllocHintCompressible}}
	request := func(ops ...Operation) Request {
		r := osdValidationRequest()
		r.ModificationTime, r.Operations = Time{Seconds: 1}, ops
		return r
	}
	for _, tc := range []struct {
		name string
		op   Operation
		want error
	}{
		{"unknown hint flag", Operation{Code: SetAllocHint, AllocHint: AllocHint{Flags: 1 << 11}}, osdproto.ErrRequest},
		{"hint with data", Operation{Code: SetAllocHint, Data: []byte{1}}, osdproto.ErrRequest},
		{"hint on another opcode", Operation{Code: Stat, AllocHint: AllocHint{ExpectedObjectSize: 1}}, osdproto.ErrRequest},
		{"exclusive hint", Operation{Code: SetAllocHint, Flags: ExclusiveCreate}, cephosd.ErrOperation},
	} {
		before := refOf(c).osdConns().next.Load()
		reply, err := o.Request(ctx, request(tc.op))
		if !errors.Is(err, tc.want) || reply.Submission != (Submission{}) || refOf(c).osdConns().next.Load() != before {
			t.Fatalf("%s reached submission or lost cause: %v", tc.name, err)
		}
	}
	type response struct {
		reply Reply
		err   error
	}
	for _, tc := range []struct {
		name    string
		echo    AllocHint
		result  int32
		code    int32
		flags   uint64
		invalid bool
	}{
		{name: "hint commits", echo: hint.AllocHint, flags: uint64(cephosd.FlagOnDisk | cephosd.FlagAck)},
		{name: "FAILOK refusal retained", echo: hint.AllocHint, result: -95, flags: uint64(cephosd.FlagOnDisk | cephosd.FlagAck)},
		{name: "hint echo changed", echo: AllocHint{ExpectedObjectSize: 1}, flags: uint64(cephosd.FlagOnDisk), invalid: true},
		{name: "commit without ONDISK", echo: hint.AllocHint, flags: uint64(cephosd.FlagAck), invalid: true},
	} {
		c, peers, _ := osdTestClient(t)
		o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
		if err != nil {
			t.Fatal(err)
		}
		peer := <-peers
		done := make(chan response, 1)
		go func() { reply, err := o.Request(ctx, request(hint)); done <- response{reply, err} }()
		m := peer.next(t)
		if binary.LittleEndian.Uint32(m.Front[8:12]) != uint32(osdproto.FlagWrite|cephosd.FlagOnDisk|osdproto.FlagReturnVec) || len(m.Data) != 0 {
			t.Fatal(tc.name, "allocation hint request flags/data differ")
		}
		// The synthetic helper writes the union through Offset/Length; place the
		// alloc_hint fields there: expected sizes, then flags in the next u64.
		replyOp := hint
		replyOp.Offset, replyOp.Length = tc.echo.ExpectedObjectSize, tc.echo.ExpectedWriteSize
		reply := osdXattrSyntheticReply(t, []Operation{replyOp}, [][]byte{nil}, []int32{tc.result}, tc.code, tc.flags)
		binary.LittleEndian.PutUint32(reply.Front[62+6+16:], uint32(tc.echo.Flags))
		reply.Transaction = m.Transaction
		_ = osdMapsWrite(peer, reply)
		got := <-done
		var unknown *messenger.OutcomeUnknownError
		if tc.invalid {
			if !errors.As(got.err, &unknown) || !errors.Is(got.err, message.ErrFrame) {
				t.Fatal(tc.name, "contradictory allocation hint reply completed", got.err)
			}
			continue // the invalid reply retired this case's session
		}
		if got.err != nil || got.reply.Operations[0].AllocHint != hint.AllocHint || got.reply.Operations[0].Result != tc.result {
			t.Fatal(tc.name, "valid allocation hint reply changed", got.err, got.reply.Operations)
		}
	}
	if dials.Load() != 1 {
		t.Fatal("allocation hint validation reconnected")
	}
}
