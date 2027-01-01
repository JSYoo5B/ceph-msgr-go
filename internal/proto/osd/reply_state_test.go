package osd

import (
	"encoding/binary"
	"errors"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// The reply states below come from the pinned v20.2.4 PrimaryLogPG.cc:
// local execution, a full-pool refusal after execution, a write reply over
// osd_max_write_op_reply_len, and a proxied or duplicate reply whose operation
// unions still hold the request.
func TestReplyStates(t *testing.T) {
	stat := Operation{Code: ceph.OSDOpStat}
	read := Operation{Code: ceph.OSDOpRead, Length: 16}
	write := Operation{Code: ceph.OSDOpWrite, Length: 1, Data: []byte{1}}
	guard := Operation{Code: ceph.OSDOpAssertVersion, Version: 7}
	getxattr := Operation{Code: ceph.OSDOpGetXattr, Xattr: XattrInput{Name: "k", MaxOutputBytes: 8}}
	getxattrs := Operation{Code: ceph.OSDOpGetXattrs, Xattr: XattrInput{MaxOutputBytes: 8}}
	optional := getxattrs
	optional.Flags = OpFailOK
	sparse := Operation{Code: ceph.OSDOpSparseRead, Length: 16, SparseRead: SparseReadInput{MaxOutputBytes: 64}}
	checksum := checksumOperation()

	result := func(op Operation, code int32, length uint64, data []byte) OperationResult {
		r := OperationResult{Code: op.Code, Flags: op.Flags, Offset: op.Offset, Length: length, Result: code, Data: data, PayloadLength: uint32(len(data))}
		switch op.Code {
		case ceph.OSDOpGetXattr:
			r.Length, r.Xattr = 0, cephosd.XattrResult{NameLength: 1, ValueLength: uint32(length)}
		case ceph.OSDOpCall:
			r.Length, r.Class = 0, cephosd.ClassResult{ClassLength: 5, MethodLength: 9, InputLength: uint32(len(op.Data)), OutputLength: length}
		case ceph.OSDOpChecksum:
			r.Checksum = ChecksumResult{ChunkSize: op.Checksum.ChunkSize, Type: op.Checksum.Type}
		}
		return r
	}
	extent := func(data string) []byte {
		b := binary.LittleEndian.AppendUint32(nil, 1)
		b = binary.LittleEndian.AppendUint64(b, 0)
		b = binary.LittleEndian.AppendUint64(b, uint64(len(data)))
		b = binary.LittleEndian.AppendUint32(b, uint32(len(data)))
		return append(b, data...)
	}
	size, empty := make([]byte, 16), make([]byte, 4)
	type verdict struct {
		cause  error
		reason string
	}
	var accepted verdict
	refused := verdict{cause: errFailedOutput}
	limit := verdict{cause: wire.ErrLimit}
	xattrLength := verdict{reason: "xattr value length differs from output"}
	callLength := verdict{reason: "CALL output length differs from returned data"}
	readLength := verdict{reason: "read reply exceeds requested length or has inconsistent output"}
	sparseLength := verdict{reason: "sparse read returned length differs from data"}

	for _, tc := range []struct {
		name    string
		full    bool
		ops     []Operation
		results []OperationResult
		code    int32
		flags   uint64
		want    verdict
	}{
		{"quota refusal", true, []Operation{stat, read, write}, []OperationResult{result(stat, 0, 0, size), result(read, 0, 3, []byte("abc")), result(write, 0, 1, nil)}, -122, 0, accepted},
		{"space refusal", true, []Operation{stat, write}, []OperationResult{result(stat, 0, 0, size), result(write, 0, 1, nil)}, -28, 0, accepted},
		{"refusal without FULL_TRY", false, []Operation{stat, write}, []OperationResult{result(stat, 0, 0, size), result(write, 0, 1, nil)}, -122, 0, refused},
		{"other aggregate with FULL_TRY", true, []Operation{stat, write}, []OperationResult{result(stat, 0, 0, size), result(write, 0, 1, nil)}, -5, 0, refused},

		{"echoed GETXATTR", false, []Operation{getxattr}, []OperationResult{result(getxattr, 0, 0, []byte("v"))}, 0, 0, accepted},
		{"echoed CALL", false, []Operation{callOp(ClassRead, "")}, []OperationResult{result(callOp(ClassRead, ""), 0, 0, []byte("ok"))}, 0, 0, accepted},
		{"echoed READ", false, []Operation{read}, []OperationResult{result(read, 0, 16, []byte("abc"))}, 0, 0, accepted},
		{"echoed SPARSE_READ", false, []Operation{sparse}, []OperationResult{result(sparse, 0, 16, extent("abc"))}, 0, 0, accepted},
		{"echoed sparse compound", false, []Operation{sparse, read}, []OperationResult{result(sparse, 0, 16, extent("abc")), result(read, 0, 16, []byte("abc"))}, 0, 0, accepted},
		{"echoed CHECKSUM", false, []Operation{checksum}, []OperationResult{result(checksum, 0, 8, checksumValues(1))}, 0, 0, accepted},
		{"echoed checksum compound", false, []Operation{checksum, read}, []OperationResult{result(checksum, 0, 8, checksumValues(1)), result(read, 0, 16, []byte("abc"))}, 0, 0, accepted},
		{"wrong GETXATTR length", false, []Operation{getxattr}, []OperationResult{result(getxattr, 0, 2, []byte("v"))}, 0, 0, xattrLength},
		{"GETXATTR over budget", false, []Operation{getxattr}, []OperationResult{result(getxattr, 0, 0, make([]byte, 9))}, 0, 0, limit},
		{"wrong CALL length", false, []Operation{callOp(ClassRead, "")}, []OperationResult{result(callOp(ClassRead, ""), 0, 3, []byte("ok"))}, 0, 0, callLength},
		{"CALL over budget", false, []Operation{callOp(ClassRead, "")}, []OperationResult{result(callOp(ClassRead, ""), 0, 0, make([]byte, 65))}, 0, 0, limit},
		{"wrong READ length", false, []Operation{read}, []OperationResult{result(read, 0, 4, []byte("abc"))}, 0, 0, readLength},
		{"READ over request", false, []Operation{read}, []OperationResult{result(read, 0, 16, make([]byte, 17))}, 0, 0, readLength},
		{"wrong SPARSE_READ length", false, []Operation{sparse}, []OperationResult{result(sparse, 0, 4, extent("abc"))}, 0, 0, sparseLength},
		{"SPARSE_READ over request", false, []Operation{sparse}, []OperationResult{result(sparse, 0, 16, extent("0123456789abcdefg"))}, 0, 0, sparseLength},

		{"failed GETXATTRS", false, []Operation{getxattrs, write}, []OperationResult{result(getxattrs, -2, 0, empty), result(write, 0, 1, nil)}, -2, 0, accepted},
		{"failed optional GETXATTRS", false, []Operation{optional, write}, []OperationResult{result(optional, -2, 0, empty), result(write, 0, 1, nil)}, 0, cephosd.FlagOnDisk, accepted},
		{"failed GETXATTRS over budget", false, []Operation{getxattrs, write}, []OperationResult{result(getxattrs, -2, 0, make([]byte, 9)), result(write, 0, 1, nil)}, -2, 0, limit},
		{"failed GETXATTR output", false, []Operation{getxattr, write}, []OperationResult{result(getxattr, -61, 0, []byte("v")), result(write, 0, 1, nil)}, -61, 0, refused},
		{"GETXATTRS after a failed guard", false, []Operation{guard, getxattrs}, []OperationResult{result(guard, -34, 7, nil), result(getxattrs, 0, 0, empty)}, -34, 0, refused},

		{"overflowed GETXATTR over budget", false, []Operation{getxattr, write}, []OperationResult{result(getxattr, -75, 100, nil), result(write, 0, 1, nil)}, -75, FlagReturnVec, accepted},
		{"GETXATTR length without output", false, []Operation{getxattr, write}, []OperationResult{result(getxattr, 0, 5, nil), result(write, 0, 1, nil)}, 0, cephosd.FlagOnDisk, xattrLength},

		{"READ after a failed READ", false, []Operation{read, read}, []OperationResult{result(read, -5, 16, []byte("bad")), result(read, 0, 16, []byte("abc"))}, -5, 0, accepted},
		{"STAT after a failed READ", false, []Operation{read, stat}, []OperationResult{result(read, -5, 16, []byte("bad")), result(stat, 0, 0, size)}, -5, 0, refused},
		{"READ after a failed guard", false, []Operation{guard, read}, []OperationResult{result(guard, -34, 7, nil), result(read, 0, 16, []byte("abc"))}, -34, 0, refused},
		{"chunked READ failure", false, []Operation{read, read}, []OperationResult{result(read, 0, 16, make([]byte, 16)), result(read, 0, 16, make([]byte, 16))}, -2, 0, accepted},
		{"aggregate failure of a mixed vector", false, []Operation{stat, read}, []OperationResult{result(stat, 0, 0, nil), result(read, 0, 16, []byte("abc"))}, -2, 0, refused},
		{"failed READ over request", false, []Operation{read}, []OperationResult{result(read, -5, 16, make([]byte, 17))}, -5, 0, readLength},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateReply(Request{Operations: tc.ops, FullTry: tc.full}, Reply{Result: tc.code, Flags: tc.flags, Operations: tc.results}, false)
			if tc.want.reason != "" {
				if err == nil || !strings.Contains(err.Error(), tc.want.reason) {
					t.Fatalf("got %v, want %q", err, tc.want.reason)
				}
			} else if !errors.Is(err, tc.want.cause) {
				t.Fatalf("got %v, want %v", err, tc.want.cause)
			}
		})
	}
}

// Tentacle v20.2.4 PrimaryLogPG.cc:4287-4311 and MOSDOpReply.h clear the
// output of a committed update without resetting its operation unions.
func TestObjecterClearedWriteOutput(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		ops          []Operation
		results      []OperationResult
	}{
		{"call", "CALL output length differs", []Operation{callOp(ClassWrite, "")}, []OperationResult{
			{Code: ceph.OSDOpCall, Class: cephosd.ClassResult{ClassLength: 5, MethodLength: 9, OutputLength: 5}},
		}},
		{"short read before delete", "read reply exceeds requested length", []Operation{{Code: ceph.OSDOpRead, Length: 8}, {Code: ceph.OSDOpDelete}}, []OperationResult{
			{Code: ceph.OSDOpRead, Length: 5}, {Code: ceph.OSDOpDelete},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := Request{Objecter: true, Operations: tc.ops}
			reply := Reply{Flags: cephosd.FlagOnDisk, Operations: tc.results}
			if err := ValidateReply(req, reply, false); err != nil {
				t.Fatal(err)
			}
			req.Objecter = false
			if err := ValidateReply(req, reply, false); err == nil || !strings.Contains(err.Error(), tc.reason) {
				t.Fatal("accepted missing RETURNVEC output")
			}
			req.Objecter = true
			reply.Operations[0].Data = []byte{1}
			reply.Operations[0].PayloadLength = 1
			if err := ValidateReply(req, reply, false); err == nil || !strings.Contains(err.Error(), tc.reason) {
				t.Fatal("accepted mismatched nonempty output")
			}
			reply.Operations[0].Data = nil
			reply.Operations[0].PayloadLength = 0
			req.Operations, reply.Operations = req.Operations[:1], reply.Operations[:1]
			if req.Operations[0].Code == ceph.OSDOpCall {
				req.Operations[0].Class.Mode = ClassRead
			}
			if err := ValidateReply(req, reply, false); err == nil || !strings.Contains(err.Error(), tc.reason) {
				t.Fatal("accepted missing read-only output")
			}
		})
	}
}
