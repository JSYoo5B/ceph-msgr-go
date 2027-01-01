package osd

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func osdXattrOp(code Opcode) Operation {
	op := Operation{Code: code, Xattr: XattrInput{Name: "attr"}}
	switch code {
	case GetXattr:
		op.Xattr.MaxOutputBytes = 32
	case GetXattrs:
		op.Xattr.Name, op.Xattr.MaxOutputBytes = "", 64
	case CompareXattr:
		op.Xattr.Mode = XattrString
		op.Xattr.Comparison, op.Data = XattrGreater, []byte{0xff, 0, 10}
	case SetXattr:
		op.Data = []byte{0xff, 0, 10}
	}
	return op
}

func TestOSDXattrInvalidInputsNeverAllocateTIDOrSend(t *testing.T) {
	c, peers, dials := osdTestClient(t)
	o, err := Open(osdTestContext(t), c, Target{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer := nextOSDPeer(t, peers)
	budgetCause := func(budget uint32) error {
		if budget >= refOf(c).options.MaxFrameSize {
			return wire.ErrLimit
		}
		return cephosd.ErrRequest
	}
	check := func(want error, name string, ops []Operation) {
		t.Helper()
		input := osdValidationRequest()
		input.Operations = ops
		before := refOf(c).osdConns().next.Load()
		reply, err := o.Request(osdTestContext(t), input)

		if !errors.Is(err, want) || reply.Submission != (Submission{}) || refOf(c).osdConns().next.Load() != before {
			t.Fatalf("%s: invalid input reached submission: %+v %v", name, reply, err)
		}
		peer.requireNoRequest(t, o)
	}
	for _, code := range []Opcode{GetXattr, GetXattrs, CompareXattr, SetXattr, RemoveXattr} {
		base := osdXattrOp(code)
		if code != GetXattrs {
			for _, name := range []string{"", "\x00attr", "at\x00tr", "attr\x00"} {
				op := base
				op.Xattr.Name = name
				check(cephosd.ErrRequest, fmt.Sprintf("opcode %x name %q", code, name), []Operation{op})
			}
		}
		for _, flags := range []OperationFlags{ExclusiveCreate, 1 << 31} {
			op := base
			op.Flags = flags
			check(cephosd.ErrOperation, "unsupported flags", []Operation{op})
		}
		for _, field := range []string{"offset", "length", "version"} {
			op := base
			switch field {
			case "offset":
				op.Offset = 1
			case "length":
				op.Length = 1
			case "version":
				op.Version = 1
			}
			check(cephosd.ErrRequest, "conflicting "+field, []Operation{op})
		}
		if code != CompareXattr {
			op := base
			op.Xattr.Comparison = XattrEqual
			check(cephosd.ErrRequest, "comparison on non-CMP", []Operation{op})
		} else {
			for _, mode := range []XattrMode{0, 3, 255} {
				op := base
				op.Xattr.Mode = mode
				check(cephosd.ErrOperation, "missing or unsupported mode", []Operation{op})
			}
			for _, length := range []int{0, 1, 7, 9, 16} {
				op := base
				op.Xattr.Mode = XattrU64
				op.Data = make([]byte, length)
				check(cephosd.ErrRequest, "wrong numeric operand width", []Operation{op})
			}

			for _, comparison := range []XattrComparison{0, 7, 255} {
				op := base
				op.Xattr.Comparison = comparison
				check(cephosd.ErrOperation, "unknown comparison", []Operation{op})
			}
		}
		if code == GetXattr || code == GetXattrs {
			for _, budget := range []uint32{0, refOf(c).options.MaxFrameSize, ^uint32(0)} {
				op := base
				op.Xattr.MaxOutputBytes = budget
				check(budgetCause(budget), "missing or oversized output budget", []Operation{op})
			}
			op := base
			op.Data = []byte{1}
			check(cephosd.ErrRequest, "GET operand", []Operation{op})
		} else {
			op := base
			op.Xattr.MaxOutputBytes = 1
			check(cephosd.ErrRequest, "budget on mutation/comparison", []Operation{op})
		}
	}
	all := osdXattrOp(GetXattrs)
	all.Xattr.Name = "attr"
	check(cephosd.ErrRequest, "GETALL named", []Operation{all})
	rm := osdXattrOp(RemoveXattr)
	rm.Data = []byte{1}
	check(cephosd.ErrRequest, "RM operand", []Operation{rm})
	read := Operation{Code: Read, Length: 1, Xattr: XattrInput{Name: "attr"}}
	check(cephosd.ErrRequest, "xattr union on extent opcode", []Operation{read})
	get := osdXattrOp(GetXattr)
	get.Xattr.MaxOutputBytes = refOf(c).options.MaxFrameSize / 2
	check(wire.ErrLimit, "aggregate reply budget", []Operation{get, get})
	for _, mutation := range []Opcode{SetXattr, RemoveXattr} {
		for _, read := range []Opcode{GetXattr, GetXattrs, CompareXattr} {
			for _, flags := range []OperationFlags{0, FailOK} {
				op := osdXattrOp(mutation)
				op.Flags = flags
				check(cephosd.ErrOperation, "staged xattr read across intervening operation", []Operation{op, {Code: Stat}, osdXattrOp(read)})
			}
		}
	}
	for _, write := range []Opcode{WriteFull, Append, Write} {
		for _, read := range []Opcode{Read, CompareExtent} {
			last := Operation{Code: read, Length: 3}
			if read == CompareExtent {
				last.Data = []byte{1, 2, 3}
			}
			check(cephosd.ErrOperation, "full-write checksum guard across xattr", []Operation{
				{Code: write, Length: 3, Data: []byte{1, 2, 3}}, osdXattrOp(SetXattr), last,
			})
		}
	}
	if o.session.Err() != nil || dials.Load() != 1 {
		t.Fatal("local rejection damaged or reconnected the established session", o.session.Err(), dials.Load())
	}
}

// Construct fault-injection replies within an independently checked native
// envelope. These synthetic unions/results are not native encoder proof or
// observed server behavior. Native fixture/interoperability tests are separate.
func osdXattrSyntheticReply(t testing.TB, ops []Operation, outputs [][]byte, results []int32, aggregate int32, flags uint64) message.Message {
	t.Helper()
	base := osdValidationFixture(t, "reply-v6-success")
	e := wire.Encoder{Data: bytes.Clone(base.Front[:62])}
	binary.LittleEndian.PutUint64(e.Data[30:38], flags)
	binary.LittleEndian.PutUint32(e.Data[38:42], uint32(aggregate))
	binary.LittleEndian.PutUint32(e.Data[58:62], uint32(len(ops)))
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
	e.Raw(base.Front[150:])
	return message.Message{Type: ceph.OSDOpReplyMessage, Version: 6, CompatVersion: 2, Front: e.Data, Data: data}
}

func TestOSDXattrSentVectorPreservesResultsAndFailsMalformedReplies(t *testing.T) {
	mapBytes := []byte{1, 0, 0, 0, 4, 0, 0, 0, '_', 0xff, 'a', 'b', 3, 0, 0, 0, 0, 0xff, 10}
	for _, tc := range []struct {
		name      string
		ops       []Operation
		outputs   [][]byte
		results   []int32
		aggregate int32
		flags     uint64
		edit      func(*message.Message)
		invalid   bool
		wantLimit bool
	}{
		{name: "normalized binary GET", ops: []Operation{osdXattrOp(GetXattr)}, outputs: [][]byte{{0xff, 0, 10}}, results: []int32{0}},
		{name: "empty value remains distinct from removal", ops: []Operation{osdXattrOp(GetXattr)}, outputs: [][]byte{nil}, results: []int32{0}},
		{name: "opaque GETALL bytes", ops: []Operation{osdXattrOp(GetXattrs)}, outputs: [][]byte{mapBytes}, results: []int32{0}},
		{name: "positive comparison result", ops: []Operation{osdXattrOp(CompareXattr)}, outputs: [][]byte{nil}, results: []int32{1}, aggregate: 1},
		{name: "known negative compare refusal", ops: []Operation{osdXattrOp(CompareXattr), osdXattrOp(SetXattr)}, outputs: [][]byte{nil, nil}, results: []int32{-125, 0}, aggregate: -125},
		{name: "FAILOK retains negative comparison", ops: []Operation{func() Operation { op := osdXattrOp(CompareXattr); op.Flags = FailOK; return op }(), osdXattrOp(SetXattr)}, outputs: [][]byte{nil, nil}, results: []int32{-125, 0}, flags: cephosd.FlagOnDisk},
		{name: "mixed GET and SET output ownership", ops: []Operation{osdXattrOp(GetXattr), osdXattrOp(SetXattr)}, outputs: [][]byte{{0, 0xff}, nil}, results: []int32{0, 0}, flags: cephosd.FlagOnDisk},
		{name: "ordinary negative comparison in success", ops: []Operation{osdXattrOp(CompareXattr), osdXattrOp(SetXattr)}, outputs: [][]byte{nil, nil}, results: []int32{-125, 0}, flags: cephosd.FlagOnDisk, invalid: true},
		{name: "mixed SET ACK only", ops: []Operation{osdXattrOp(GetXattr), osdXattrOp(SetXattr)}, outputs: [][]byte{{0}, nil}, results: []int32{0, 0}, flags: cephosd.FlagAck, invalid: true},
		{name: "GET exceeds caller budget after sent mutation", ops: []Operation{osdXattrOp(GetXattr), osdXattrOp(SetXattr)}, outputs: [][]byte{make([]byte, 33), nil}, results: []int32{0, 0}, flags: cephosd.FlagOnDisk, invalid: true, wantLimit: true},
		{name: "GET normalized length mismatch", ops: []Operation{osdXattrOp(GetXattr), osdXattrOp(SetXattr)}, outputs: [][]byte{{1, 2}, nil}, results: []int32{0, 0}, flags: cephosd.FlagOnDisk, invalid: true, edit: func(m *message.Message) { binary.LittleEndian.PutUint32(m.Front[72:76], 1) }},
		{name: "changed echoed name length", ops: []Operation{osdXattrOp(SetXattr)}, outputs: [][]byte{nil}, results: []int32{0}, flags: cephosd.FlagOnDisk, invalid: true, edit: func(m *message.Message) { binary.LittleEndian.PutUint32(m.Front[68:72], 5) }},
		{name: "SET returns unexpected output", ops: []Operation{osdXattrOp(SetXattr)}, outputs: [][]byte{{1}}, results: []int32{0}, flags: cephosd.FlagOnDisk, invalid: true},
		{name: "nonzero packed reserved byte", ops: []Operation{osdXattrOp(SetXattr)}, outputs: [][]byte{nil}, results: []int32{0}, flags: cephosd.FlagOnDisk, invalid: true, edit: func(m *message.Message) { m.Front[78] = 1 }},
		{name: "different comparison mode", ops: []Operation{osdXattrOp(CompareXattr), osdXattrOp(SetXattr)}, outputs: [][]byte{nil, nil}, results: []int32{1, 0}, flags: cephosd.FlagOnDisk, invalid: true, edit: func(m *message.Message) { m.Front[77] = 2 }},
		{name: "truncated mixed reply data", ops: []Operation{osdXattrOp(GetXattr), osdXattrOp(SetXattr)}, outputs: [][]byte{{1, 2}, nil}, results: []int32{0, 0}, flags: cephosd.FlagOnDisk, invalid: true, edit: func(m *message.Message) { m.Data = m.Data[:1] }},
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
			input.ClientIncarnation, input.Operations = 9, tc.ops
			type response struct {
				reply Reply
				err   error
			}
			finished := make(chan response, 1)
			go func() { reply, err := o.Request(ctx, input); finished <- response{reply, err} }()
			request := peer.next(t)
			if request.Type != ceph.OSDOpMessage || request.Transaction == 0 {
				t.Fatal("xattr vector was not sent", request)
			}
			m := osdXattrSyntheticReply(t, tc.ops, tc.outputs, tc.results, tc.aggregate, tc.flags)
			if tc.edit != nil {
				tc.edit(&m)
			}
			m.Transaction = request.Transaction
			_ = osdMapsWrite(peer, m)
			var got response
			select {
			case got = <-finished:
			case <-ctx.Done():
				t.Fatal("xattr validation left request pending", ctx.Err())
			}
			want := Submission{Transaction: request.Transaction, GlobalID: 42, ClientIncarnation: 9, MapEpoch: 11}
			if got.reply.Submission != want || got.reply.Transaction != request.Transaction || !bytes.Equal(got.reply.RawFront, m.Front) || !bytes.Equal(got.reply.RawData, m.Data) {
				t.Fatal("local submission or raw partial reply lost", got.reply, got.err)
			}
			var unknown *messenger.OutcomeUnknownError
			var server *Error
			switch {
			case tc.invalid:
				if !errors.As(got.err, &unknown) || !errors.Is(got.err, message.ErrFrame) || errors.As(got.err, &server) {
					t.Fatal("bad reply completed sent mutation", got.err)
				}
				if tc.wantLimit && !errors.Is(got.err, wire.ErrLimit) {
					t.Fatal("received budget failure lost limit cause", got.err)
				}
				if _, err := o.NextMap(ctx); !errors.Is(err, message.ErrFrame) {
					t.Fatal("bad xattr reply did not fail OSD session", err)
				}
			case tc.aggregate < 0:
				if !errors.As(got.err, &server) || server.Code != tc.aggregate || errors.As(got.err, &unknown) {
					t.Fatal("known refusal became unknown", got.err)
				}
			default:
				if got.err != nil {
					t.Fatal("valid xattr result rejected", got.err)
				}
			}
			if !tc.invalid {
				if got.reply.Code != tc.aggregate || len(got.reply.Operations) != len(tc.ops) || o.session.Err() != nil {
					t.Fatal("valid vector results/session lost", got.reply, o.session.Err())
				}
				for i, result := range got.reply.Operations {
					if result.Code != tc.ops[i].Code || result.Result != tc.results[i] || !bytes.Equal(result.Data, tc.outputs[i]) || result.Offset != 0 || result.Length != 0 || result.Xattr.NameLength != uint32(len(tc.ops[i].Xattr.Name)) || result.Xattr.ComparisonOp != uint8(tc.ops[i].Xattr.Comparison) {
						t.Fatal("xattr union/output/result changed", result)
					}
					if result.Code == GetXattr && result.Xattr.ValueLength != uint32(len(tc.outputs[i])) {
						t.Fatal("GET normalized output length lost", result)
					}
				}
			}
			peer.requireNoRequest(t, o)
			if err := o.Close(); err != nil {
				t.Fatal(err)
			}
			select {
			case <-peer.done:
			case <-ctx.Done():
				t.Fatal("OSD cleanup stalled", ctx.Err())
			}
			if dials.Load() != 1 {
				t.Fatal("xattr validation automatically reconnected", dials.Load())
			}
		})
	}
}

// These payloads were independently produced by fresh native MOSDOpReply
// objects. Sending them through a synthetic peer checks the public conversion
// and validation path, not daemon execution or xattr interoperability.
func TestOSDXattrPublicResultsMatchFreshNativePayloads(t *testing.T) {
	name := "_raw\xff"
	value := []byte{0, 0xff, 'A', 10}
	get := Operation{Code: GetXattr, Xattr: XattrInput{Name: name, MaxOutputBytes: 4}}
	all := Operation{Code: GetXattrs, Xattr: XattrInput{MaxOutputBytes: 34}}
	cmp := Operation{Code: CompareXattr, Xattr: XattrInput{Name: name, Comparison: XattrEqual, Mode: XattrString}, Data: value}
	for _, tc := range []struct {
		fixture string
		ops     []Operation
		results []int32
		code    int32
	}{
		{fixture: "xattr-native-reply-v6-read-mixed", ops: []Operation{get, all, cmp}, results: []int32{0, 0, 1}},
		{fixture: "xattr-native-reply-v6-cmp-false", ops: []Operation{cmp}, results: []int32{-125}, code: -125},
		{fixture: "xattr-native-reply-v6-set-refused", ops: []Operation{{Code: SetXattr, Xattr: XattrInput{Name: name}, Data: value}}, results: []int32{-27}, code: -27},
		{fixture: "xattr-native-reply-v6-rm-refused", ops: []Operation{{Code: RemoveXattr, Xattr: XattrInput{Name: "_remove"}}}, results: []int32{-2}, code: -2},
	} {
		t.Run(tc.fixture, func(t *testing.T) {
			read := func(segment string) []byte {
				p, err := os.ReadFile("../../internal/proto/osd/testdata/" + tc.fixture + "." + segment + ".hex")
				if err != nil {
					t.Fatal(err)
				}
				p, err = hex.DecodeString(strings.TrimSpace(string(p)))
				if err != nil {
					t.Fatal(err)
				}
				return p
			}
			front, data := read("front"), read("data")
			c, peers, dials := osdTestClient(t)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
			if err != nil {
				t.Fatal(err)
			}
			peer := nextOSDPeer(t, peers)
			input := Request{ClientIncarnation: 1, MapEpoch: 11,
				Object: Object{Pool: 7, Name: "xattr-codec", Key: "route-key", Namespace: "tenant", Hash: 0x11223344}, Operations: tc.ops}
			type response struct {
				reply Reply
				err   error
			}
			finished := make(chan response, 1)
			go func() { reply, err := o.Request(ctx, input); finished <- response{reply, err} }()
			request := peer.next(t)
			m := message.Message{Type: ceph.OSDOpReplyMessage, Version: 6, CompatVersion: 2, Transaction: request.Transaction, Front: front, Data: data}
			_ = osdMapsWrite(peer, m)
			var got response
			select {
			case got = <-finished:
			case <-ctx.Done():
				t.Fatal("native payload left request pending", ctx.Err())
			}
			if tc.code < 0 {
				var server *Error
				if !errors.As(got.err, &server) || server.Code != tc.code {
					t.Fatal("native signed refusal lost", got.err)
				}
			} else if got.err != nil {
				t.Fatal(got.err)
			}
			want := Submission{Transaction: request.Transaction, GlobalID: 42, ClientIncarnation: 1, MapEpoch: 11}
			if got.reply.Submission != want || got.reply.Code != tc.code || got.reply.Object != "xattr-codec" || got.reply.PG != (PG{Pool: 7, Seed: 0x11223344}) || !bytes.Equal(got.reply.RawFront, front) || !bytes.Equal(got.reply.RawData, data) || len(got.reply.Operations) != len(tc.ops) {
				t.Fatal("native reply identity/raw bytes lost", got.reply)
			}
			for i, result := range got.reply.Operations {
				if result.Code != tc.ops[i].Code || result.Result != tc.results[i] || result.Xattr.NameLength != uint32(len(tc.ops[i].Xattr.Name)) || result.Offset != 0 || result.Length != 0 || result.TruncateSize != 0 || result.TruncateSequence != 0 {
					t.Fatal("native per-op code or xattr union changed", result)
				}
			}
			if tc.code == 0 {
				if got.reply.Flags&cephosd.FlagOnDisk != 0 || !bytes.Equal(got.reply.Operations[0].Data, value) || got.reply.Operations[0].Xattr.ValueLength != 4 || got.reply.Operations[2].Xattr.ComparisonOp != 1 || got.reply.Operations[2].Xattr.ComparisonMode != 1 {
					t.Fatal("native read-only/comparison result changed", got.reply)
				}
				wantMap := []byte{2, 0, 0, 0, 5, 0, 0, 0, '_', 'r', 'a', 'w', 0xff, 4, 0, 0, 0, 0, 0xff, 'A', 10, 5, 0, 0, 0, 'e', 'm', 'p', 't', 'y', 0, 0, 0, 0}
				if !bytes.Equal(got.reply.Operations[1].Data, wantMap) || got.reply.Operations[1].Xattr != (cephosd.XattrResult{}) {
					t.Fatal("native encoded map was rewritten", got.reply.Operations[1])
				}
			}
			if o.session.Err() != nil || dials.Load() != 1 {
				t.Fatal("valid native codec reply failed/reconnected session", o.session.Err(), dials.Load())
			}
		})
	}
}
