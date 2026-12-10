package osd

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"strings"
	"testing"
	"time"

	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
)

func osdCallOp(mode OSDCallMode, method string, input []byte, budget uint32) OSDOperation {
	return OSDOperation{Code: OSDCall, Data: input, Class: OSDClassInput{Class: "hello", Method: method, Mode: mode, MaxOutputBytes: budget}}
}

// osdCallReplyOp places the packed cls union echo in the synthetic helper's
// extent fields: class_len, method_len, argc, indata_len and padding occupy
// the extent.offset bytes, and the OSD output length is extent.length.
func osdCallReplyOp(op OSDOperation, outputLength uint64) OSDOperation {
	op.Offset = uint64(len(op.Class.Class)) | uint64(len(op.Class.Method))<<8 | uint64(len(op.Data))<<24
	op.Length = outputLength
	return op
}

func TestOSDCallInvalidInputsNeverAllocateTIDOrSend(t *testing.T) {
	c, peers, dials := osdTestClient(t)
	o, err := OpenOSD(context.Background(), c, OSDTarget{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer := <-peers
	check := func(name string, want error, mtime bool, ops ...OSDOperation) {
		t.Helper()
		input := osdValidationRequest()
		input.Operations = ops
		if mtime {
			input.ModificationTime = OSDTime{Seconds: 1}
		}
		before := refOf(c).osdConns().next.Load()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		reply, err := o.Request(ctx, input)
		if !errors.Is(err, want) || reply.Submission != (OSDSubmission{}) || refOf(c).osdConns().next.Load() != before {
			t.Fatalf("%s reached submission or lost cause: %v", name, err)
		}
		select {
		case m := <-peer.requests:
			t.Fatalf("%s was transmitted as %d", name, m.Transaction)
		default:
		}
	}
	valid := osdCallOp(OSDCallRead, "say_hello", nil, 64)
	for _, edit := range []func(*OSDOperation){
		func(op *OSDOperation) { op.Class.Class = "" },
		func(op *OSDOperation) { op.Class.Method = strings.Repeat("m", 256) },
		func(op *OSDOperation) { op.Class.Class = "he\x00llo" },
		func(op *OSDOperation) { op.Class.Mode = 0 },
		func(op *OSDOperation) { op.Class.MaxOutputBytes = 0 },
		func(op *OSDOperation) { op.Length = 1 },
		func(op *OSDOperation) { op.Xattr.Name = "x" },
		func(op *OSDOperation) { op.Omap.Header = []byte{} },
	} {
		op := valid
		edit(&op)
		check("invalid CALL input", osdproto.ErrRequest, false, op)
	}
	failOK := valid
	failOK.Flags = OSDFailOK | OSDExclusiveCreate
	check("FAILOK EXCL CALL", ErrUnsupportedOSDOperation, false, failOK)
	failOK.Flags = OSDFailOK
	check("CALL after a FAILOK CALL", ErrUnsupportedOSDOperation, false, failOK, valid)
	check("read-mode CALL with mtime", osdproto.ErrRequest, true, valid)
	check("class variant on another opcode", osdproto.ErrRequest, false, OSDOperation{Code: OSDStat, Class: OSDClassInput{Class: "hello"}})
	write := OSDOperation{Code: OSDWrite, Length: 1, Data: []byte{1}}
	check("CALL after staged write", ErrUnsupportedOSDOperation, true, write, valid)
	check("read after CALL", ErrUnsupportedOSDOperation, false, valid, OSDOperation{Code: OSDStat})
	check("CALL after FAILOK CREATE", ErrUnsupportedOSDOperation, true, OSDOperation{Code: OSDCreate, Flags: OSDFailOK}, valid)
	check("read after two CALLs", ErrUnsupportedOSDOperation, false, valid, valid, OSDOperation{Code: OSDStat})
	writeCall := osdCallOp(OSDCallWrite, "write_return_data", nil, 64)
	check("CALL after a write-mode CALL", ErrUnsupportedOSDOperation, true, writeCall, valid)
	big := valid
	big.Data = make([]byte, refOf(c).options.MaxFrameSize)
	check("oversized CALL input", messenger.ErrLimitExceeded, false, big)
	if o.session.Err() != nil || dials.Load() != 1 {
		t.Fatal("local CALL rejection failed/reconnected the session")
	}
}

func TestOSDCallSentRepliesPreserveResultsAndOutput(t *testing.T) {
	sayHello := osdCallOp(OSDCallRead, "say_hello", []byte("Tester"), 64)
	writeReturn := osdCallOp(OSDCallWrite, "write_return_data", nil, 64)
	ondisk := uint64(osdproto.FlagOnDisk | osdproto.FlagAck)
	for _, tc := range []struct {
		name         string
		op           OSDOperation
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
		{name: "output above the local budget", op: osdCallOp(OSDCallRead, "say_hello", []byte("Tester"), 13), outputLength: 14, output: []byte("Hello, Tester!"), flags: ondisk, invalid: true},
		{name: "output length differs from data", op: sayHello, outputLength: 15, output: []byte("Hello, Tester!"), flags: ondisk, invalid: true},
		{name: "positive write without ONDISK", op: writeReturn, outputLength: 18, output: []byte("you might see this"), result: 42, code: 42, flags: uint64(osdproto.FlagAck), invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, peers, _ := osdTestClient(t)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			o, err := OpenOSD(ctx, c, OSDTarget{Address: "192.0.2.1:6804"})
			if err != nil {
				t.Fatal(err)
			}
			peer := <-peers
			input := osdValidationRequest()
			input.Operations = []OSDOperation{tc.op}
			if tc.op.Class.Mode == OSDCallWrite {
				input.ModificationTime = OSDTime{Seconds: 1700000000}
			}
			type response struct {
				reply OSDReply
				err   error
			}
			done := make(chan response, 1)
			go func() { reply, err := o.Request(ctx, input); done <- response{reply, err} }()
			m := peer.next(t)
			mode := uint32(osdproto.FlagRead)
			if tc.op.Class.Mode == OSDCallWrite {
				mode = uint32(osdproto.FlagWrite)
			}
			if binary.LittleEndian.Uint32(m.Front[8:12]) != mode|uint32(osdproto.FlagOnDisk|osdproto.FlagReturnVec) || !bytes.Equal(m.Data, append([]byte("hello"+tc.op.Class.Method), tc.op.Data...)) {
				t.Fatalf("CALL request flags/data differ: %q", m.Data)
			}
			reply := osdXattrSyntheticReply(t, []OSDOperation{osdCallReplyOp(tc.op, tc.outputLength)}, [][]byte{tc.output}, []int32{tc.result}, tc.code, tc.flags)
			reply.Transaction = m.Transaction
			_ = osdMapsWrite(peer, reply)
			got := <-done
			var unknown *messenger.OutcomeUnknownError
			var server *OSDError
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
	guard := osdCallOp(OSDCallRead, "say_hello", nil, 64)
	update := osdCallOp(OSDCallWrite, "write_return_data", []byte{1, 2}, 64)
	create := OSDOperation{Code: OSDCreate, Flags: OSDExclusiveCreate}
	ondisk := uint64(osdproto.FlagOnDisk | osdproto.FlagAck)
	for _, tc := range []struct {
		name    string
		ops     []OSDOperation
		lengths []uint64
		outputs [][]byte
		results []int32
		code    int32
	}{
		{name: "both methods succeed", ops: []OSDOperation{guard, update}, lengths: []uint64{0, 4}, outputs: [][]byte{nil, []byte("done")}, results: []int32{0, 0}},
		{name: "failed guard leaves the update unexecuted", ops: []OSDOperation{guard, update}, lengths: []uint64{0, 0}, outputs: [][]byte{nil, nil}, results: []int32{-16, 0}, code: -16},
		{name: "exclusive create then method", ops: []OSDOperation{create, update}, lengths: []uint64{0, 0}, outputs: [][]byte{nil, nil}, results: []int32{0, 0}},
		{name: "existing object refuses the create", ops: []OSDOperation{create, update}, lengths: []uint64{0, 0}, outputs: [][]byte{nil, nil}, results: []int32{-17, 0}, code: -17},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, peers, _ := osdTestClient(t)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			o, err := OpenOSD(ctx, c, OSDTarget{Address: "192.0.2.1:6804"})
			if err != nil {
				t.Fatal(err)
			}
			peer := <-peers
			input := osdValidationRequest()
			input.Operations = tc.ops
			input.ModificationTime = OSDTime{Seconds: 1700000000}
			type response struct {
				reply OSDReply
				err   error
			}
			done := make(chan response, 1)
			go func() { reply, err := o.Request(ctx, input); done <- response{reply, err} }()
			m := peer.next(t)
			var want []byte
			flags := uint32(osdproto.FlagWrite | osdproto.FlagOnDisk | osdproto.FlagReturnVec)
			for _, op := range tc.ops {
				if op.Code == OSDCall {
					want = append(append(want, op.Class.Class+op.Class.Method...), op.Data...)
					if op.Class.Mode == OSDCallRead {
						flags |= uint32(osdproto.FlagRead)
					}
				}
			}
			if binary.LittleEndian.Uint32(m.Front[8:12]) != flags || !bytes.Equal(m.Data, want) {
				t.Fatalf("compound request flags/data differ: %q", m.Data)
			}
			echo := make([]OSDOperation, len(tc.ops))
			for i, op := range tc.ops {
				echo[i] = op
				if op.Code == OSDCall {
					echo[i] = osdCallReplyOp(op, tc.lengths[i])
				}
			}
			reply := osdXattrSyntheticReply(t, echo, tc.outputs, tc.results, tc.code, ondisk)
			reply.Transaction = m.Transaction
			_ = osdMapsWrite(peer, reply)
			got := <-done
			var server *OSDError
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
