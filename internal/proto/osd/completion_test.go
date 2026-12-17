package osd

import (
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

func TestReadOutputRequiresExecution(t *testing.T) {
	read := Operation{Code: ceph.OSDOpRead, Length: 4}
	out := OperationResult{Code: read.Code, Data: []byte("data"), PayloadLength: 4}
	in := Request{Operations: []Operation{read}}
	reply := Reply{Result: -2, Operations: []OperationResult{out}}
	if err := ValidateReply(in, reply, false); !errors.Is(err, errFailedOutput) {
		t.Fatalf("aggregate failure with no per-operation result: %v", err)
	}
	reply.Result, reply.Operations[0].Result = -5, -5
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
