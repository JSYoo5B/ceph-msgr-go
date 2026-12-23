package osd

import (
	"errors"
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
