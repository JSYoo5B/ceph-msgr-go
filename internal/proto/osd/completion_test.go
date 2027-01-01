package osd

import (
	"errors"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
)

func TestReadOutputRequiresExecution(t *testing.T) {
	read := Operation{Code: ceph.OSDOpRead, Length: 4}
	out := OperationResult{Code: read.Code, Data: []byte("data"), PayloadLength: 4}
	in := Request{Operations: []Operation{{Code: ceph.OSDOpStat}, read}}
	reply := Reply{Result: -2, Operations: []OperationResult{{Code: ceph.OSDOpStat}, out}}
	if err := ValidateReply(in, reply, false); !errors.Is(err, errFailedOutput) {
		t.Fatalf("aggregate failure with no per-operation result: %v", err)
	}
	reply.Result, reply.Operations[1].Result = -5, -5
	if err := ValidateReply(in, reply, false); err != nil {
		t.Fatalf("failed digest with bounded raw bytes: %v", err)
	}
	in.Operations = []Operation{{Code: ceph.OSDOpAssertVersion, Version: 1}, read}
	reply.Result = -34
	for _, result := range []int32{0, -5} {
		out.Result = result
		reply.Operations = []OperationResult{{Code: ceph.OSDOpAssertVersion, Length: 1, Result: -34}, out}
		if err := ValidateReply(in, reply, false); !errors.Is(err, errFailedOutput) {
			t.Fatalf("READ after failed assertion with result %d: %v", result, err)
		}
	}
}

func TestWriteReplyOverflowKeepsOtherCallOutput(t *testing.T) {
	in := Request{Operations: []Operation{callOp(ClassRead, ""), callOp(ClassWrite, "")}}
	reply := Reply{Result: -75, Flags: FlagWrite | FlagRead | FlagReturnVec, Operations: []OperationResult{
		{Code: ceph.OSDOpCall, Result: -75, Class: cephosd.ClassResult{ClassLength: 5, MethodLength: 9, OutputLength: 68}},
		{Code: ceph.OSDOpCall, Result: 42, Class: cephosd.ClassResult{ClassLength: 5, MethodLength: 9, OutputLength: 2}, Data: []byte("ok"), PayloadLength: 2},
	}}
	if err := ValidateReply(in, reply, false); err != nil {
		t.Fatal("bounded sibling CALL output rejected", err)
	}
	if err := ValidateReply(in, reply, true); !errors.Is(err, errFailedOutput) {
		t.Fatal("redirect admitted sibling output", err)
	}
	reply.Flags &^= FlagReturnVec
	if err := ValidateReply(in, reply, false); !errors.Is(err, errFailedOutput) {
		t.Fatal("missing RETURNVEC admitted sibling output", err)
	}
	reply.Flags |= FlagReturnVec
	in.Operations[1].Class.Mode = ClassRead
	if err := ValidateReply(in, reply, false); !errors.Is(err, errFailedOutput) {
		t.Fatal("read-only vector admitted output after failure", err)
	}
	in.Operations[1].Class.Mode = ClassWrite
	reply.Operations[0].Class.OutputLength = 0
	if err := ValidateReply(in, reply, false); err != nil {
		t.Fatal("proxied overflow refused", err)
	}
	reply.Result, reply.Operations[0].Result = -5, -5
	if err := ValidateReply(in, reply, false); !errors.Is(err, errFailedOutput) {
		t.Fatal("method error without a cleared output admitted later bytes", err)
	}
}

func TestWriteReplyOverflowChecksRetainedOmapOutput(t *testing.T) {
	page := Operation{Code: ceph.OSDOpOmapGetValues, Omap: cephosd.OmapInput{MaxEntries: 128, MaxOutputBytes: 4096}}
	keys := Operation{Code: ceph.OSDOpOmapGetValuesByKeys, Omap: cephosd.OmapInput{Keys: []string{"a"}, MaxOutputBytes: 64}}
	clearOp := Operation{Code: ceph.OSDOpOmapClear}
	in := Request{Operations: []Operation{page, keys, clearOp}}
	reply := Reply{Result: -75, Flags: FlagWrite | FlagRead | FlagReturnVec, Operations: []OperationResult{
		syntheticOmapReply(t, page, nil), syntheticOmapReply(t, keys, make([]byte, 4)), syntheticOmapReply(t, clearOp, nil),
	}}
	reply.Operations[0].Result = -75
	if err := ValidateReply(in, reply, false); err != nil {
		t.Fatal("retained OMAP collection rejected", err)
	}
	reply.Operations[1].Data[0] = 1
	if err := ValidateReply(in, reply, false); err == nil {
		t.Fatal("accepted a truncated retained OMAP entry")
	}
	reply.Operations[1].Data[0] = 0
	in.Operations[0] = Operation{Code: ceph.OSDOpAssertVersion, Version: 7}
	reply.Operations[0] = OperationResult{Code: ceph.OSDOpAssertVersion, Length: 7, Result: -75}
	if err := ValidateReply(in, reply, false); !errors.Is(err, errFailedOutput) {
		t.Fatal("accepted output after an ordinary ASSERT_VER overflow", err)
	}
}

// A prefetched READ can survive another READ failure. STAT can overflow when the configured limit is below 16 bytes.
func TestWriteReplyOverflowKeepsLaterRead(t *testing.T) {
	for _, tc := range []struct {
		name    string
		request Operation
		cleared OperationResult
	}{
		{"read", Operation{Code: ceph.OSDOpRead, Length: 128}, OperationResult{Length: 128}},
		{"stat", Operation{Code: ceph.OSDOpStat}, OperationResult{}},
		{"getxattr", Operation{Code: ceph.OSDOpGetXattr, Xattr: XattrInput{Name: "k", MaxOutputBytes: 128}}, OperationResult{Xattr: cephosd.XattrResult{NameLength: 1, ValueLength: 100}}},
		{"getxattrs", Operation{Code: ceph.OSDOpGetXattrs, Xattr: XattrInput{MaxOutputBytes: 128}}, OperationResult{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := Request{Operations: []Operation{tc.request,
				{Code: ceph.OSDOpRead, Length: 1},
				{Code: ceph.OSDOpWrite, Length: 1, Data: []byte{2}},
			}}
			first := tc.cleared
			first.Code, first.Result = tc.request.Code, -75
			reply := Reply{Result: -75, Flags: FlagWrite | FlagRead | FlagReturnVec, Operations: []OperationResult{first,
				{Code: ceph.OSDOpRead, Length: 1, PayloadLength: 1, Data: []byte{1}},
				{Code: ceph.OSDOpWrite, Length: 1},
			}}
			if err := ValidateReply(in, reply, false); err != nil {
				t.Fatal("retained READ rejected after write reply overflow", err)
			}
			reply.Result, reply.Operations[0].Result = -5, -5
			reply.Operations[0].Xattr.ValueLength = 0
			want := errFailedOutput
			if first.Code == ceph.OSDOpRead {
				want = nil
			}
			if err := ValidateReply(in, reply, false); !errors.Is(err, want) {
				t.Fatalf("later READ: got %v, want %v", err, want)
			}
		})
	}
}

func TestCompletionOutputEvidence(t *testing.T) {
	cleared := OperationResult{Code: ceph.OSDOpStat, Result: overflowResult}
	if !clearedWriteOutput(cleared) {
		t.Fatal("missing overflow")
	}
	for _, op := range []OperationResult{{Code: cleared.Code, Result: -1}, {Code: cleared.Code, Result: overflowResult, PayloadLength: 1, Data: []byte{1}}} {
		if clearedWriteOutput(op) {
			t.Fatal("spurious overflow", op)
		}
	}
	input := Request{Operations: []Operation{{Code: ceph.OSDOpStat}}}
	reply := Reply{Operations: []OperationResult{{Code: ceph.OSDOpStat}}}
	if executedOperations(input, reply, false, FlagRead).prefix != 1 || executedOperations(input, reply, true, FlagRead).prefix != 0 {
		t.Fatal("redirect counted as executed")
	}
	for _, tc := range []struct {
		code   uint16
		size   uint32
		reason string
	}{
		{ceph.OSDOpStat, 16, "invalid size"},
		{ceph.OSDOpIsdirty, 1, "invalid dirty-flag"},
		{ceph.OSDOpDelete, 0, "unsupported output"},
	} {
		op := Operation{Code: tc.code}
		r := OperationResult{Code: tc.code, PayloadLength: tc.size, Data: make([]byte, tc.size)}
		check := func(success bool) error { return validateExtentReply(op, r, outputPolicy{success: success}) }
		if err := check(true); err != nil {
			t.Fatal(err)
		}
		if tc.size != 0 {
			empty := OperationResult{Code: tc.code}
			if err := validateExtentReply(op, empty, outputPolicy{success: true}); err == nil || !strings.Contains(err.Error(), tc.reason) {
				t.Fatal(tc.code, err)
			}
		}
		r.PayloadLength++
		if err := validateReplyIdentity(op, r); err == nil || !strings.Contains(err.Error(), "payload metadata") {
			t.Fatal(tc.code, err)
		}
		r.Data = append(r.Data, 0)
		if err := check(false); err == nil || !strings.Contains(err.Error(), tc.reason) {
			t.Fatal(tc.code, err)
		}
	}
}

func TestCopyGetCompletion(t *testing.T) {
	data := copyGetOutputs(t)["complete"]
	op := Operation{Code: OpCopyGet, CopyGet: cephosd.CopyGet{MaxBytes: 6}}
	r := OperationResult{Code: op.Code, Offset: 6, PayloadLength: uint32(len(data)), Data: data}
	check := func(r OperationResult) error { return validateReplyOutput(op, r, outputPolicy{success: true}) }
	if err := check(r); err != nil {
		t.Fatal(err)
	}
	for name, edit := range map[string]func(*OperationResult){
		"length":            func(v *OperationResult) { v.Length++ },
		"truncate size":     func(v *OperationResult) { v.TruncateSize++ },
		"truncate sequence": func(v *OperationResult) { v.TruncateSequence++ },
	} {
		bad := r
		edit(&bad)
		if err := check(bad); err == nil || !strings.Contains(err.Error(), "union differs") {
			t.Fatal(name, err)
		}
	}
	op.CopyGet.MaxBytes--
	r.Offset--
	if err := check(r); err == nil || !strings.Contains(err.Error(), "exceeds requested size") {
		t.Fatal(err)
	}
}
