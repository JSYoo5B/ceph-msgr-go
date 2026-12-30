package osd

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func wholeChecksumOperation(algorithm uint8, seed uint64) Operation {
	return Operation{Code: ceph.OSDOpChecksum, Checksum: cephosd.ChecksumInput{Type: algorithm, Seed: seed, WholeObject: true}}
}

func TestWholeObjectChecksumAdmission(t *testing.T) {
	op := wholeChecksumOperation(cephosd.ChecksumCRC32C, 0xffffffff)
	if _, _, err := ValidateOperations([]Operation{op}, 8); err != nil {
		t.Fatal("whole-object checksum refused", err)
	}
	if _, _, err := ValidateOperations([]Operation{op}, 7); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("one digest exceeds this limit", err)
	}
	for name, edit := range map[string]func(*Operation){
		"zero length without the opt-in": func(op *Operation) { op.Checksum.WholeObject = false },
		"chunk size":                     func(op *Operation) { op.Checksum.ChunkSize = 4 },
		"length":                         func(op *Operation) { op.Length = 8 },
		"offset":                         func(op *Operation) { op.Offset = 8 },
		"data":                           func(op *Operation) { op.Data = []byte{1} },
		"seed width":                     func(op *Operation) { op.Checksum.Seed = 1 << 32 },
	} {
		bad := op
		edit(&bad)
		if _, _, err := ValidateOperations([]Operation{bad}, 1024); !errors.Is(err, ErrRequest) {
			t.Errorf("%s: %v", name, err)
		}
	}
	for _, ops := range [][]Operation{{op, {Code: ceph.OSDOpStat}}, {checksumOperation(), op}} {
		if _, _, err := ValidateOperations(ops, 1024); !errors.Is(err, cephosd.ErrOperation) {
			t.Error("whole-object checksum admitted in a compound", err)
		}
	}
	if _, _, err := ValidateOperations([]Operation{{Code: ceph.OSDOpStat, Checksum: cephosd.ChecksumInput{WholeObject: true}}}, 1024); !errors.Is(err, ErrRequest) {
		t.Error("whole-object option admitted on another operation", err)
	}
}

// The expected front is the retained native range request with its offset,
// length and chunk size cleared, the only fields in which the two requests
// differ. It is not a fresh native whole-object vector.
func TestWholeObjectChecksumWire(t *testing.T) {
	for _, tc := range []struct {
		name      string
		algorithm uint8
		seed      uint64
	}{
		{"crc32c", cephosd.ChecksumCRC32C, 0xffffffff},
		{"xxhash32", cephosd.ChecksumXXHash32, 0x89abcdef},
		{"xxhash64", cephosd.ChecksumXXHash64, 0x0123456789abcdef},
	} {
		t.Run(tc.name, func(t *testing.T) {
			native := xattrNativeMessage(t, "checksum-native-request-v6-"+tc.name)
			code := binary.LittleEndian.AppendUint16(nil, ceph.OSDOpChecksum)
			at := bytes.Index(native.Front, append(code, 0, 0, 0, 0, 2))
			if at < 0 {
				t.Fatal("native request lacks its operation")
			}
			want := bytes.Clone(native.Front)
			clear(want[at+6 : at+26])
			r := Request{ClientInc: 1, MapEpoch: 11, Hash: 0x11223344, Object: "checksum-codec", Locator: cephosd.Locator{Pool: 7, Key: "route-key", Namespace: "tenant", Hash: -1}, Operations: []Operation{wholeChecksumOperation(tc.algorithm, tc.seed)}}
			m, err := EncodeRequest(r, oracleFeatures, wire.DefaultLimit)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(m.Front, want) || !bytes.Equal(m.Data, native.Data) {
				t.Fatalf("whole-object request differs\n got %x %x\nwant %x %x", m.Front, m.Data, want, native.Data)
			}
		})
	}
}

func TestWholeObjectChecksumReply(t *testing.T) {
	op := wholeChecksumOperation(cephosd.ChecksumCRC32C, 0)
	reply := func(length uint64, data []byte) OperationResult {
		return OperationResult{Code: ceph.OSDOpChecksum, Length: length, Checksum: ChecksumResult{Type: cephosd.ChecksumCRC32C}, PayloadLength: uint32(len(data)), Data: data}
	}
	for name, valid := range map[string]OperationResult{
		"object with data":           reply(12, checksumValues(9)),
		"object above every limit":   reply(1<<40, checksumValues(9)),
		"empty object":               reply(0, checksumValues()),
		"proxied object with data":   reply(0, checksumValues(9)),
		"digest that equals no data": reply(12, checksumValues(0)),
	} {
		if err := validateChecksumReply(op, valid, outputPolicy{success: true}); err != nil {
			t.Errorf("%s refused: %v", name, err)
		}
	}
	for name, bad := range map[string]OperationResult{
		"no count":                    reply(0, nil),
		"no count for a sized object": reply(12, nil),
		"no digest for data":          reply(12, checksumValues()),
		"two digests":                 reply(12, checksumValues(1, 2)),
		"two digests proxied":         reply(0, checksumValues(1, 2)),
		"count without its digest":    reply(12, []byte{1, 0, 0, 0}),
		"count above its digest":      reply(12, []byte{2, 0, 0, 0, 1, 0, 0, 0}),
		"digest after a zero count":   reply(0, []byte{0, 0, 0, 0, 1, 0, 0, 0}),
	} {
		if err := validateChecksumReply(op, bad, outputPolicy{success: true}); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	for name, edit := range map[string]func(*OperationResult){
		"offset":     func(r *OperationResult) { r.Offset = 1 },
		"chunk size": func(r *OperationResult) { r.Checksum.ChunkSize = 4 },
		"algorithm":  func(r *OperationResult) { r.Checksum.Type = cephosd.ChecksumXXHash32 },
	} {
		bad := reply(12, checksumValues(9))
		edit(&bad)
		if err := validateChecksumReply(op, bad, outputPolicy{success: true}); err == nil {
			t.Errorf("changed %s accepted", name)
		}
	}
	// A failed read follows the length assignment. A refusal precedes it.
	for _, length := range []uint64{0, 12} {
		if err := validateChecksumReply(op, reply(length, nil), outputPolicy{}); err != nil {
			t.Error("failed whole-object checksum refused", length, err)
		}
	}
	if err := validateChecksumReply(op, reply(12, checksumValues(9)), outputPolicy{}); err == nil {
		t.Error("failed whole-object checksum kept output")
	}
	// The range rule still refuses each of these replies.
	bounded := op
	bounded.Checksum.WholeObject, bounded.Length = false, 8
	for _, r := range []OperationResult{reply(12, checksumValues(9)), reply(0, checksumValues()), reply(0, checksumValues(9))} {
		if err := validateChecksumReply(bounded, r, outputPolicy{success: true}); err == nil {
			t.Error("range request accepted a whole-object reply", r)
		}
	}
}
