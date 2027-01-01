package osd

import (
	"bytes"
	"encoding/binary"
	"errors"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func checksumOperation() Operation {
	return Operation{Code: ceph.OSDOpChecksum, Offset: 2, Length: 8, Checksum: cephosd.ChecksumInput{ChunkSize: 4, Type: cephosd.ChecksumCRC32C, Seed: 0xffffffff}}
}

func TestChecksumBoundedAdmissionAndWire(t *testing.T) {
	op := checksumOperation()
	r := oracleRequest()
	r.Operations = []Operation{op}
	m, err := EncodeRequest(r, oracleFeatures, 1024)
	if err != nil {
		t.Fatal(err)
	}
	union := wireLiteral(t, "1f12 00000000 0200000000000000 0800000000000000 04000000 02 00000000000000 04000000")
	if !bytes.Contains(m.Front, union) || !bytes.Equal(m.Data, []byte{255, 255, 255, 255}) || binary.LittleEndian.Uint32(m.Front[nativeFlagsOffset(6):]) != uint32(FlagRead|cephosd.FlagOnDisk|FlagReturnVec) {
		t.Fatal("checksum encoding differs", m)
	}
	for _, edit := range []func(*Operation){
		func(op *Operation) { op.Checksum.Type = 3 }, func(op *Operation) { op.Checksum.Seed = 1 << 32 }, func(op *Operation) { op.Flags = OpFailOK },
		func(op *Operation) { op.Length = 0 }, func(op *Operation) { op.Length = 7 }, func(op *Operation) { op.Offset = ^uint64(0) },
		func(op *Operation) { op.Data = []byte{1} }, func(op *Operation) { op.Version = 1 }, func(op *Operation) { op.Class = ClassInput{Class: "x"} },
	} {
		bad := op
		edit(&bad)
		want := ErrRequest
		if bad.Flags != 0 || bad.Checksum.Type == 3 {
			want = cephosd.ErrOperation
		}
		if _, _, err := ValidateOperations([]Operation{bad}, 1024); !errors.Is(err, want) {
			t.Fatal("invalid checksum request admitted", bad, err)
		}
	}
	if _, _, err := ValidateOperations([]Operation{op, {Code: ceph.OSDOpStat}}, 1024); err != nil {
		t.Fatal("read-only checksum compound refused", err)
	}
	if _, _, err := ValidateOperations([]Operation{op, {Code: ceph.OSDOpStat, Flags: OpFailOK}}, 1024); !errors.Is(err, cephosd.ErrOperation) {
		t.Fatal("FAILOK checksum compound admitted", err)
	}
	bad := op
	bad.Length = 1028
	bad.Checksum.ChunkSize = 1
	if _, _, err := ValidateOperations([]Operation{bad}, 1024); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("unbounded checksum admitted", err)
	}
	// A small read can have a larger count-prefix/digest result than its data.
	bad = op
	bad.Offset = 0
	bad.Length = 8
	bad.Checksum.ChunkSize = 1
	if _, _, err := ValidateOperations([]Operation{bad}, 32); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("checksum output bound omitted", err)
	}
	for _, snap := range []Request{{ReadSnap: SnapDir}, {SnapSeq: 1, Snaps: []uint64{1}}, {OrderSnap: true}} {
		snap.ClientInc = r.ClientInc
		snap.MapEpoch = r.MapEpoch
		snap.Locator = r.Locator
		snap.Object = r.Object
		snap.Hash = r.Hash
		snap.Operations = r.Operations
		if _, err := EncodeRequest(snap, oracleFeatures, 1024); !errors.Is(err, ErrRequest) {
			t.Fatal("invalid snapshot checksum", err)
		}
	}
}

func checksumValues(values ...uint32) []byte {
	e := wire.Encoder{}
	e.U32(uint32(len(values)))
	for _, v := range values {
		e.U32(v)
	}
	return e.Data
}

func TestChecksumReplyCountAndEOF(t *testing.T) {
	op := checksumOperation()
	valid := OperationResult{Code: ceph.OSDOpChecksum, Offset: 2, Length: 8, Checksum: ChecksumResult{ChunkSize: 4, Type: 2}, PayloadLength: 12, Data: checksumValues(1, 2)}
	if err := validateChecksumReply(op, valid, outputPolicy{success: true}); err != nil {
		t.Fatal(err)
	}
	trimmed := valid
	trimmed.Length = 4
	trimmed.Data = checksumValues(9)
	trimmed.PayloadLength = 8
	if err := validateChecksumReply(op, trimmed, outputPolicy{success: true}); err != nil {
		t.Fatal("trimmed checksum refused", err)
	}
	trimmed.Length = op.Length
	if err := validateChecksumReply(op, trimmed, outputPolicy{success: true}); err != nil {
		t.Fatal("proxied checksum refused", err)
	}
	eof := valid
	eof.Data = nil
	eof.PayloadLength = 0
	if err := validateChecksumReply(op, eof, outputPolicy{success: true}); err != nil {
		t.Fatal("EOF checksum refused", err)
	}
	refused := eof
	refused.Length = 6
	refused.Result = -22
	if err := validateChecksumReply(op, refused, outputPolicy{success: false}); err != nil {
		t.Fatal("unaligned trimmed refusal rejected", err)
	}
	const extentMismatch = "differs from submitted extent or budget"
	for _, tc := range []struct {
		name, reason string
		edit         func(*OperationResult)
	}{
		{"type", extentMismatch, func(r *OperationResult) { r.Checksum.Type = 1 }},
		{"chunk", extentMismatch, func(r *OperationResult) { r.Checksum.ChunkSize = 8 }},
		{"too long", extentMismatch, func(r *OperationResult) { r.Length = 12 }},
		{"unaligned", "not chunk aligned", func(r *OperationResult) { r.Length = 7 }},
		{"zero length", "zero returned length", func(r *OperationResult) { r.Length = 0 }},
		{"too many bytes", extentMismatch, func(r *OperationResult) { r.Data = checksumValues(1, 2, 3); r.PayloadLength = 16 }},
		{"shorter extent", "value count differs", func(r *OperationResult) { r.Length = 4 }},
		{"zero count", "value count differs", func(r *OperationResult) { r.Data = checksumValues(); r.PayloadLength = 4 }},
		{"offset", extentMismatch, func(r *OperationResult) { r.Offset++ }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := valid
			tc.edit(&bad)
			if err := validateChecksumReply(op, bad, outputPolicy{success: true}); err == nil || !strings.Contains(err.Error(), tc.reason) {
				t.Fatalf("got %v, want %q", err, tc.reason)
			}
		})
	}
	badCount := valid
	badCount.Data = []byte{255, 255, 255, 255}
	badCount.PayloadLength = 4
	if err := validateChecksumReply(op, badCount, outputPolicy{success: true}); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("impossible checksum count", err)
	}
	checkMalformedChecksums(t, cephosd.ChecksumCRC32C, checksumValues(1))
	e := wire.Encoder{}
	encodeChecksumUnion(&e, op)
	d := wire.NewDecoderLimit(e.Data, 28)
	offset, length, result := decodeChecksumUnion(d)
	if err := d.Done(); err != nil || offset != 2 || length != 8 || result != (ChecksumResult{ChunkSize: 4, Type: 2}) {
		t.Fatal(result, err)
	}
	e.Data[27] = 1
	d = wire.NewDecoderLimit(e.Data, 28)
	decodeChecksumUnion(d)
	if d.Done() == nil {
		t.Fatal("nonzero checksum padding accepted")
	}
}

func TestChecksumMatchesFreshNativeEncoder(t *testing.T) {
	op := checksumOperation()
	r := Request{ClientInc: 1, MapEpoch: 11, Hash: 0x11223344, Object: "checksum-codec", Locator: cephosd.Locator{Pool: 7, Key: "route-key", Namespace: "tenant", Hash: -1}, Operations: []Operation{op}}
	m, err := EncodeRequest(r, oracleFeatures, wire.DefaultLimit)
	if err != nil {
		t.Fatal(err)
	}
	m.Sequence, m.Transaction, m.AckSequence = 1, 77, 3
	native := nativeV6Message(t, "checksum-native-request-v6-crc32c")
	if !bytes.Equal(m.Front, native.Front) || !bytes.Equal(m.Data, native.Data) || !bytes.Equal(m.Segments()[0], native.Segments()[0]) {
		t.Fatal("checksum request differs from independently constructed native request")
	}
	for _, name := range []string{"success", "trimmed", "eof", "unaligned"} {
		message := nativeV6Message(t, "checksum-native-reply-v6-"+name)
		reply, err := DecodeReply(message, wire.DefaultLimit)
		if err != nil {
			t.Fatal(err)
		}
		if err := validateChecksumReply(op, reply.Operations[0], outputPolicy{success: reply.Result >= 0}); err != nil {
			t.Fatal(name, err)
		}
		if name == "unaligned" && (reply.Result != -22 || reply.Operations[0].Length != 6) {
			t.Fatal("native trimmed refusal changed", reply)
		}
	}
}

func TestChecksumAlgorithmWidthsAndReplyBudgets(t *testing.T) {
	for _, tc := range []struct {
		name      string
		algorithm uint8
		seed      uint64
		width     uint64
	}{
		{"crc32c", cephosd.ChecksumCRC32C, 0xffffffff, 4},
		{"xxhash32", cephosd.ChecksumXXHash32, 0x89abcdef, 4},
		{"xxhash64", cephosd.ChecksumXXHash64, 0x0123456789abcdef, 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			op := checksumOperation()
			op.Checksum.Type, op.Checksum.Seed = tc.algorithm, tc.seed
			budget := uint32(4 + 2*tc.width)
			if _, bytes, err := ValidateOperations([]Operation{op}, budget); err != nil || bytes != tc.width {
				t.Fatal("wrong seed/reply width", bytes, err)
			}
			if _, _, err := ValidateOperations([]Operation{op}, budget-1); !errors.Is(err, wire.ErrLimit) {
				t.Fatal("reply budget failed to account for algorithm width", err)
			}
			for _, seed := range []uint64{0, 1 << 32, ^uint64(0)} {
				op.Checksum.Seed = seed
				_, _, err := ValidateOperations([]Operation{op}, 1024)
				if (tc.width == 4 && seed > 0xffffffff) != errors.Is(err, ErrRequest) {
					t.Fatal("seed width was truncated or rejected incorrectly", seed, err)
				}
			}
			op.Checksum.Seed = tc.seed
			r := nativeV8Request("checksum")
			r.Operations = []Operation{op}
			message, err := EncodeRequestV8(r, v8OracleFeatures, 1024)
			if err != nil || uint64(len(message.Data)) != tc.width {
				t.Fatal("v8 seed payload differs", message.Data, err)
			}
			encoded := uint64(binary.LittleEndian.Uint32(message.Data))
			if tc.width == 8 {
				encoded = binary.LittleEndian.Uint64(message.Data)
			}
			if encoded != tc.seed {
				t.Fatal("v8 seed truncated", encoded)
			}
			// The union payload-length tail is width-specific in both request encoders.
			e := wire.Encoder{}
			e.U16(ceph.OSDOpChecksum)
			e.U32(0)
			encodeChecksumUnion(&e, op)
			e.U32(uint32(tc.width))
			if !bytes.Contains(message.Front, e.Data) {
				t.Fatal("v8 op payload size differs")
			}
		})
	}
	if _, err := DecodeChecksum(3, nil); !errors.Is(err, cephosd.ErrOperation) {
		t.Fatal("unknown algorithm was accepted for empty output", err)
	}
}

func TestChecksumXXHashMatchesFreshNativeEncoder(t *testing.T) {
	for _, tc := range []struct {
		name      string
		algorithm uint8
		seed      uint64
	}{
		{"xxhash32", cephosd.ChecksumXXHash32, 0x89abcdef},
		{"xxhash64", cephosd.ChecksumXXHash64, 0x0123456789abcdef},
	} {
		t.Run(tc.name, func(t *testing.T) {
			op := checksumOperation()
			op.Checksum.Type, op.Checksum.Seed = tc.algorithm, tc.seed
			r := Request{ClientInc: 1, MapEpoch: 11, Hash: 0x11223344, Object: "checksum-codec", Locator: cephosd.Locator{Pool: 7, Key: "route-key", Namespace: "tenant", Hash: -1}, Operations: []Operation{op}}
			m, err := EncodeRequest(r, oracleFeatures, wire.DefaultLimit)
			if err != nil {
				t.Fatal(err)
			}
			m.Sequence, m.Transaction, m.AckSequence = 1, 77, 3
			native := nativeV6Message(t, "checksum-native-request-v6-"+tc.name)
			if !bytes.Equal(m.Front, native.Front) || !bytes.Equal(m.Data, native.Data) || !bytes.Equal(m.Segments()[0], native.Segments()[0]) {
				t.Fatal("checksum request differs from independently constructed native request")
			}
			for _, name := range []string{"success", "trimmed", "eof", "unaligned"} {
				message := nativeV6Message(t, "checksum-native-reply-v6-"+tc.name+"-"+name)
				reply, err := DecodeReply(message, wire.DefaultLimit)
				if err != nil {
					t.Fatal(name, err)
				}
				result := reply.Operations[0]
				if err := validateChecksumReply(op, result, outputPolicy{success: reply.Result >= 0}); err != nil {
					t.Fatal(name, err)
				}
				if name == "success" {
					values, err := DecodeChecksum(tc.algorithm, result.Data)
					if err != nil || len(values) != 2 {
						t.Fatal(values, err)
					}
					want := []uint64{0x11223344, 0xaabbccdd}
					if tc.algorithm == cephosd.ChecksumXXHash64 {
						want = []uint64{0x1122334455667788, 0xffeeddccbbaa0099}
					}
					for i := range want {
						if values[i] != want[i] {
							t.Fatal("digest truncated or changed endianness", values)
						}
					}
					checkMalformedChecksums(t, tc.algorithm, result.Data)
					bad := result
					bad.Checksum.Type = cephosd.ChecksumCRC32C
					if err := validateChecksumReply(op, bad, outputPolicy{success: true}); err == nil || !strings.Contains(err.Error(), "differs from submitted extent") {
						t.Fatal("different algorithm reply accepted")
					}
				}
				if name == "unaligned" && (reply.Result != -22 || result.Length != 6) {
					t.Fatal("native trimmed refusal changed", reply)
				}
			}
		})
	}
}

func TestChecksumReturnedLengthAndCharge(t *testing.T) {
	op := checksumOperation()
	base := OperationResult{Code: op.Code, Offset: op.Offset, Length: op.Length, Checksum: ChecksumResult{ChunkSize: op.Checksum.ChunkSize, Type: op.Checksum.Type}}
	check := func(r OperationResult) error { return validateChecksumReply(op, r, outputPolicy{success: true}) }
	if err := check(base); err != nil {
		t.Fatal(err)
	}
	short := base
	short.Length--
	if err := check(short); err == nil || !strings.Contains(err.Error(), "empty checksum changed") {
		t.Fatal(err)
	}
	trimmed := base
	trimmed.Length = 4
	trimmed.Data = checksumValues(1)
	trimmed.PayloadLength = uint32(len(trimmed.Data))
	if err := check(trimmed); err != nil {
		t.Fatal(err)
	}
	trimmed.Length++
	if err := check(trimmed); err == nil || !strings.Contains(err.Error(), "not chunk aligned") {
		t.Fatal(err)
	}
	bad := base
	bad.PayloadLength = 1
	if err := check(bad); err == nil || !strings.Contains(err.Error(), "budget") {
		t.Fatal(err)
	}
	bad.Data = checksumValues(1, 2, 3)
	bad.PayloadLength = uint32(len(bad.Data))
	if err := check(bad); err == nil || !strings.Contains(err.Error(), "budget") {
		t.Fatal(err)
	}
	op.Offset, op.Length, op.Checksum.ChunkSize = 0, 0, 0
	op.Checksum.WholeObject = true
	whole := OperationResult{Code: op.Code, Checksum: ChecksumResult{Type: op.Checksum.Type}, Data: checksumValues(1), PayloadLength: 8}
	if err := validateWholeObjectChecksum(op, whole); err != nil {
		t.Fatal(err)
	}
	whole.Data = checksumValues(1, 2)
	whole.PayloadLength = uint32(len(whole.Data))
	if err := validateWholeObjectChecksum(op, whole); err == nil || !strings.Contains(err.Error(), "value count differs") {
		t.Fatal(err)
	}
}

func checkMalformedChecksums(t *testing.T, algorithm uint8, valid []byte) {
	t.Helper()
	for n := 1; n < len(valid); n++ {
		// The count and each value must fit the input byte limit.
		if _, err := DecodeChecksum(algorithm, valid[:n]); !errors.Is(err, wire.ErrLimit) {
			t.Fatalf("checksum prefix %d: %v", n, err)
		}
	}
	if _, err := DecodeChecksum(algorithm, []byte{255, 255, 255, 255}); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("impossible count", err)
	}
	if _, err := DecodeChecksum(algorithm, append(bytes.Clone(valid), 0)); err == nil || !strings.Contains(err.Error(), "trailing bytes") {
		t.Fatal("trailing checksum data", err)
	}
}
