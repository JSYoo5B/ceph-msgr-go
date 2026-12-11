package osd

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"strings"
	"testing"
	"time"

	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
)

func osdCallOp(mode CallMode, method string, input []byte, budget uint32) Operation {
	return Operation{Code: Call, Data: input, Class: ClassInput{Class: "hello", Method: method, Mode: mode, MaxOutputBytes: budget}}
}

// osdCallReplyOp places the packed cls union echo in the synthetic helper's
// extent fields: class_len, method_len, argc, indata_len and padding occupy
// the extent.offset bytes, and the OSD output length is extent.length.
func osdCallReplyOp(op Operation, outputLength uint64) Operation {
	op.Offset = uint64(len(op.Class.Class)) | uint64(len(op.Class.Method))<<8 | uint64(len(op.Data))<<24
	op.Length = outputLength
	return op
}

func TestOSDCallInvalidInputsNeverAllocateTIDOrSend(t *testing.T) {
	c, peers, dials := osdTestClient(t)
	o, err := Open(context.Background(), c, Target{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer := <-peers
	check := func(name string, want error, mtime bool, ops ...Operation) {
		t.Helper()
		input := osdValidationRequest()
		input.Operations = ops
		if mtime {
			input.ModificationTime = Time{Seconds: 1}
		}
		before := refOf(c).osdConns().next.Load()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		reply, err := o.Request(ctx, input)
		if !errors.Is(err, want) || reply.Submission != (Submission{}) || refOf(c).osdConns().next.Load() != before {
			t.Fatalf("%s reached submission or lost cause: %v", name, err)
		}
		select {
		case m := <-peer.requests:
			t.Fatalf("%s was transmitted as %d", name, m.Transaction)
		default:
		}
	}
	valid := osdCallOp(CallRead, "say_hello", nil, 64)
	for _, edit := range []func(*Operation){
		func(op *Operation) { op.Class.Class = "" },
		func(op *Operation) { op.Class.Method = strings.Repeat("m", 256) },
		func(op *Operation) { op.Class.Class = "he\x00llo" },
		func(op *Operation) { op.Class.Mode = 0 },
		func(op *Operation) { op.Class.MaxOutputBytes = 0 },
		func(op *Operation) { op.Length = 1 },
		func(op *Operation) { op.Xattr.Name = "x" },
		func(op *Operation) { op.Omap.Header = []byte{} },
	} {
		op := valid
		edit(&op)
		check("invalid CALL input", osdproto.ErrRequest, false, op)
	}
	failOK := valid
	failOK.Flags = FailOK | ExclusiveCreate
	check("FAILOK EXCL CALL", cephosd.ErrOperation, false, failOK)
	failOK.Flags = FailOK
	check("CALL after a FAILOK CALL", cephosd.ErrOperation, false, failOK, valid)
	check("read-mode CALL with mtime", osdproto.ErrRequest, true, valid)
	check("class variant on another opcode", osdproto.ErrRequest, false, Operation{Code: Stat, Class: ClassInput{Class: "hello"}})
	write := Operation{Code: Write, Length: 1, Data: []byte{1}}
	check("CALL after staged write", cephosd.ErrOperation, true, write, valid)
	check("read after CALL", cephosd.ErrOperation, false, valid, Operation{Code: Stat})
	check("CALL after FAILOK CREATE", cephosd.ErrOperation, true, Operation{Code: Create, Flags: FailOK}, valid)
	check("read after two CALLs", cephosd.ErrOperation, false, valid, valid, Operation{Code: Stat})
	writeCall := osdCallOp(CallWrite, "write_return_data", nil, 64)
	check("CALL after a write-mode CALL", cephosd.ErrOperation, true, writeCall, valid)
	big := valid
	big.Data = make([]byte, refOf(c).options.MaxFrameSize)
	check("oversized CALL input", messenger.ErrLimitExceeded, false, big)
	if o.session.Err() != nil || dials.Load() != 1 {
		t.Fatal("local CALL rejection failed/reconnected the session")
	}
}

func TestOSDCallSentRepliesPreserveResultsAndOutput(t *testing.T) {
	sayHello := osdCallOp(CallRead, "say_hello", []byte("Tester"), 64)
	writeReturn := osdCallOp(CallWrite, "write_return_data", nil, 64)
	ondisk := uint64(cephosd.FlagOnDisk | cephosd.FlagAck)
	for _, tc := range []struct {
		name         string
		op           Operation
		outputLength uint64
		output       []byte
		result, code int32
		flags        uint64
		invalid      bool
	}{
		{name: "read method output", op: sayHello, outputLength: 14, output: []byte("Hello, Tester!"), flags: ondisk},
		{name: "positive write method result and output", op: writeReturn, outputLength: 18, output: []byte("you might see this"), result: 42, code: 42, flags: ondisk},
		{name: "write output cleared by EOVERFLOW", op: writeReturn, outputLength: 520, result: -75, code: -75, flags: ondisk},
		{name: "pre-execution refusal", op: sayHello, code: -95, flags: ondisk},
		{name: "output above the local budget", op: osdCallOp(CallRead, "say_hello", []byte("Tester"), 13), outputLength: 14, output: []byte("Hello, Tester!"), flags: ondisk, invalid: true},
		{name: "output length differs from data", op: sayHello, outputLength: 15, output: []byte("Hello, Tester!"), flags: ondisk, invalid: true},
		{name: "positive write without ONDISK", op: writeReturn, outputLength: 18, output: []byte("you might see this"), result: 42, code: 42, flags: uint64(cephosd.FlagAck), invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, peers, _ := osdTestClient(t)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
			if err != nil {
				t.Fatal(err)
			}
			peer := <-peers
			input := osdValidationRequest()
			input.Operations = []Operation{tc.op}
			if tc.op.Class.Mode == CallWrite {
				input.ModificationTime = Time{Seconds: 1700000000}
			}
			type response struct {
				reply Reply
				err   error
			}
			done := make(chan response, 1)
			go func() { reply, err := o.Request(ctx, input); done <- response{reply, err} }()
			m := peer.next(t)
			mode := uint32(osdproto.FlagRead)
			if tc.op.Class.Mode == CallWrite {
				mode = uint32(osdproto.FlagWrite)
			}
			if binary.LittleEndian.Uint32(m.Front[8:12]) != mode|uint32(cephosd.FlagOnDisk|osdproto.FlagReturnVec) || !bytes.Equal(m.Data, append([]byte("hello"+tc.op.Class.Method), tc.op.Data...)) {
				t.Fatalf("CALL request flags/data differ: %q", m.Data)
			}
			reply := osdXattrSyntheticReply(t, []Operation{osdCallReplyOp(tc.op, tc.outputLength)}, [][]byte{tc.output}, []int32{tc.result}, tc.code, tc.flags)
			reply.Transaction = m.Transaction
			_ = osdMapsWrite(peer, reply)
			got := <-done
			var unknown *messenger.OutcomeUnknownError
			var server *Error
			switch {
			case tc.invalid:
				if !errors.As(got.err, &unknown) || !errors.Is(got.err, message.ErrFrame) {
					t.Fatal("contradictory CALL reply completed", got.err)
				}
			case tc.code < 0:
				if !errors.As(got.err, &server) || server.Code != tc.code {
					t.Fatal("known CALL refusal changed", got.err)
				}
			default:
				if got.err != nil {
					t.Fatal("valid CALL reply rejected", got.err)
				}
			}
			if !tc.invalid {
				op := got.reply.Operations[0]
				if got.reply.Code != tc.code || op.Result != tc.result || !bytes.Equal(op.Data, tc.output) || op.Class.OutputLength != tc.outputLength ||
					op.Class.ClassLength != 5 || op.Class.MethodLength != uint8(len(tc.op.Class.Method)) || op.Class.InputLength != uint32(len(tc.op.Data)) {
					t.Fatalf("CALL result, output or union echo changed: %+v", op)
				}
			}
			select {
			case replay := <-peer.requests:
				t.Fatal("CALL was resent", replay.Transaction)
			default:
			}
		})
	}
}

func TestOSDCallCompoundPreservesPerOpResults(t *testing.T) {
	guard := osdCallOp(CallRead, "say_hello", nil, 64)
	update := osdCallOp(CallWrite, "write_return_data", []byte{1, 2}, 64)
	create := Operation{Code: Create, Flags: ExclusiveCreate}
	ondisk := uint64(cephosd.FlagOnDisk | cephosd.FlagAck)
	for _, tc := range []struct {
		name    string
		ops     []Operation
		lengths []uint64
		outputs [][]byte
		results []int32
		code    int32
	}{
		{name: "both methods succeed", ops: []Operation{guard, update}, lengths: []uint64{0, 4}, outputs: [][]byte{nil, []byte("done")}, results: []int32{0, 0}},
		{name: "failed guard leaves the update unexecuted", ops: []Operation{guard, update}, lengths: []uint64{0, 0}, outputs: [][]byte{nil, nil}, results: []int32{-16, 0}, code: -16},
		{name: "exclusive create then method", ops: []Operation{create, update}, lengths: []uint64{0, 0}, outputs: [][]byte{nil, nil}, results: []int32{0, 0}},
		{name: "existing object refuses the create", ops: []Operation{create, update}, lengths: []uint64{0, 0}, outputs: [][]byte{nil, nil}, results: []int32{-17, 0}, code: -17},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, peers, _ := osdTestClient(t)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
			if err != nil {
				t.Fatal(err)
			}
			peer := <-peers
			input := osdValidationRequest()
			input.Operations = tc.ops
			input.ModificationTime = Time{Seconds: 1700000000}
			type response struct {
				reply Reply
				err   error
			}
			done := make(chan response, 1)
			go func() { reply, err := o.Request(ctx, input); done <- response{reply, err} }()
			m := peer.next(t)
			var want []byte
			flags := uint32(osdproto.FlagWrite | cephosd.FlagOnDisk | osdproto.FlagReturnVec)
			for _, op := range tc.ops {
				if op.Code == Call {
					want = append(append(want, op.Class.Class+op.Class.Method...), op.Data...)
					if op.Class.Mode == CallRead {
						flags |= uint32(osdproto.FlagRead)
					}
				}
			}
			if binary.LittleEndian.Uint32(m.Front[8:12]) != flags || !bytes.Equal(m.Data, want) {
				t.Fatalf("compound request flags/data differ: %q", m.Data)
			}
			echo := make([]Operation, len(tc.ops))
			for i, op := range tc.ops {
				echo[i] = op
				if op.Code == Call {
					echo[i] = osdCallReplyOp(op, tc.lengths[i])
				}
			}
			reply := osdXattrSyntheticReply(t, echo, tc.outputs, tc.results, tc.code, ondisk)
			reply.Transaction = m.Transaction
			_ = osdMapsWrite(peer, reply)
			got := <-done
			var server *Error
			if tc.code < 0 {
				if !errors.As(got.err, &server) || server.Code != tc.code {
					t.Fatal("compound refusal changed", got.err)
				}
			} else if got.err != nil {
				t.Fatal("valid compound reply rejected", got.err)
			}
			if got.reply.Code != tc.code || len(got.reply.Operations) != len(tc.ops) {
				t.Fatalf("compound reply changed: %+v", got.reply)
			}
			for i, op := range got.reply.Operations {
				if op.Result != tc.results[i] || !bytes.Equal(op.Data, tc.outputs[i]) {
					t.Fatalf("op %d result or output changed: %+v", i, op)
				}
			}
			select {
			case replay := <-peer.requests:
				t.Fatal("compound was resent", replay.Transaction)
			default:
			}
		})
	}
}
