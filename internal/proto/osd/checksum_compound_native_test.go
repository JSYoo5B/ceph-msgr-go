package osd

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Offline native request encoding/decoding only. These layouts do not prove
// server execution, checksum values, EOF, or a terminal prefix/suffix outcome.
var checksumCompoundNativeShapes = []string{
	"mixed", "compare-boundary", "eof-layout", "assert-boundary", "checksum-boundary",
}

type checksumCompoundNativeOperation struct {
	Code       uint16 `json:"code"`
	Flags      uint32 `json:"flags"`
	Offset     uint64 `json:"offset"`
	Length     uint64 `json:"length"`
	PayloadLen uint32 `json:"payload_len"`
	Union      string `json:"union_hex"`
	Input      string `json:"indata_hex"`
	Output     string `json:"outdata_hex"`
	Result     int32  `json:"result"`
}

type checksumCompoundNativeDecoded struct {
	Features    uint64                            `json:"features"`
	Flags       uint64                            `json:"flags"`
	Pool        uint64                            `json:"pool"`
	Seed        uint32                            `json:"seed"`
	Shard       int8                              `json:"shard"`
	RawHash     uint32                            `json:"raw_hash"`
	ClientInc   uint32                            `json:"client_inc"`
	ReqInc      uint32                            `json:"reqid_inc"`
	ReqTID      uint64                            `json:"reqid_tid"`
	Epoch       uint32                            `json:"epoch"`
	LocatorHash int64                             `json:"locator_hash"`
	Object      string                            `json:"object"`
	Key         string                            `json:"key"`
	Namespace   string                            `json:"namespace"`
	Snap        uint64                            `json:"snap"`
	SnapSeq     uint64                            `json:"snap_seq"`
	Snaps       []uint64                          `json:"snaps"`
	Retry       int32                             `json:"retry_attempt"`
	Seconds     uint32                            `json:"mtime_seconds"`
	Nanoseconds uint32                            `json:"mtime_nanoseconds"`
	OTELValid   bool                              `json:"otel_valid"`
	Final       bool                              `json:"finish_decode_performed"`
	Second      bool                              `json:"second_finish_decode_needed"`
	Operations  []checksumCompoundNativeOperation `json:"operations"`
}

type checksumCompoundNativeFixture struct {
	nativeRequestFixture
	Shape   string                        `json:"shape"`
	Decoded checksumCompoundNativeDecoded `json:"decoded"`
}

type checksumCompoundNativeProof struct {
	nativeRequestReceipt

	Loader   string                                   `json:"loader_audit"`
	Fixtures map[string]checksumCompoundNativeFixture `json:"fixtures"`
}

func checksumCompoundNativeRequest(shape string) Request {
	c := func(algorithm uint8, offset, length uint64, chunk uint32, seed uint64) Operation {
		return Operation{Code: ceph.OSDOpChecksum, Offset: offset, Length: length, Checksum: cephosd.ChecksumInput{Type: algorithm, ChunkSize: chunk, Seed: seed}}
	}
	r := Request{ClientInc: 1, MapEpoch: 11, Locator: cephosd.Locator{Pool: 7, Key: "route-key", Namespace: "tenant", Hash: -1}, Object: "checksum-compound-codec", Hash: 0x11223344}
	switch shape {
	case "mixed":
		r.Operations = []Operation{c(cephosd.ChecksumCRC32C, 0, 8, 4, 0x1234), {Code: ceph.OSDOpStat}, {Code: ceph.OSDOpRead, Offset: 4, Length: 8}, c(cephosd.ChecksumXXHash64, 0, 16, 0, 0xfedcba9876543210)}
	case "compare-boundary":
		r.Operations = []Operation{c(cephosd.ChecksumXXHash32, 0, 8, 0, 0xffffffff), {Code: ceph.OSDOpCompareExtent, Length: 4, Data: []byte{0, 0xff, 'A', '\n'}}, c(cephosd.ChecksumXXHash64, 8, 8, 4, 0x8000000000000001), {Code: ceph.OSDOpStat}}
	case "eof-layout":
		r.Operations = []Operation{c(cephosd.ChecksumCRC32C, 16, 8, 4, 1), {Code: ceph.OSDOpRead, Length: 8}, {Code: ceph.OSDOpStat}}
	case "assert-boundary":
		r.Operations = []Operation{c(cephosd.ChecksumCRC32C, 0, 8, 4, 1), {Code: ceph.OSDOpAssertVersion, Version: 9}, c(cephosd.ChecksumXXHash64, 0, 8, 0, 2), {Code: ceph.OSDOpRead, Length: 4}}
	case "checksum-boundary":
		r.Operations = []Operation{{Code: ceph.OSDOpRead, Length: 4}, c(cephosd.ChecksumCRC32C, 12, 8, 8, 3), {Code: ceph.OSDOpStat}, c(cephosd.ChecksumXXHash32, 0, 8, 0, 4)}
	default:
		panic("outside closed native compound request inventory")
	}
	return r
}

// Form explicit packed expectations without calling the product union/data
// encoders. ASSERT_VER has an unused u64 before its version (rados.h).
func checksumCompoundNativePacked(op Operation) (union, input []byte) {
	union = make([]byte, 28)
	switch op.Code {
	case ceph.OSDOpChecksum:
		binary.LittleEndian.PutUint64(union, op.Offset)
		binary.LittleEndian.PutUint64(union[extentLengthOffset:], op.Length)
		binary.LittleEndian.PutUint32(union[checksumChunkOffset:], op.Checksum.ChunkSize)
		union[20] = op.Checksum.Type
		input = make([]byte, 4)
		if op.Checksum.Type == cephosd.ChecksumXXHash64 {
			input = make([]byte, 8)
			binary.LittleEndian.PutUint64(input, op.Checksum.Seed)
		} else {
			binary.LittleEndian.PutUint32(input, uint32(op.Checksum.Seed))
		}
	case ceph.OSDOpAssertVersion:
		binary.LittleEndian.PutUint64(union[extentLengthOffset:], op.Version)
	case ceph.OSDOpCompareExtent, ceph.OSDOpRead:
		binary.LittleEndian.PutUint64(union, op.Offset)
		binary.LittleEndian.PutUint64(union[extentLengthOffset:], op.Length)
		input = bytes.Clone(op.Data)
	case ceph.OSDOpStat:
	default:
		panic("outside closed native compound operation inventory")
	}
	return union, input
}

// TestChecksumCompoundMatches15FreshNativeRequests compares the 15 requests of
// testdata/checksum-compound-native-provenance.json (generator
// tools/osd_checksum_compound_native_encoder.py, regenerated as described at
// TestIgnoreCacheMatches24FreshNativeRequests): five layouts combining CRC32C,
// xxHash32 and xxHash64 CHECKSUM with READ, STAT, ASSERT_VER or binary CMPEXT
// across v6, v8 and v9, without the cache-pool bit 35. Native ASSERT_VER encodes
// an unused u64 before the version u64. The requests establish no checksum
// value, object content or execution outcome.
func TestChecksumCompoundMatches15FreshNativeRequests(t *testing.T) {
	proof := loadRequestProof[checksumCompoundNativeProof](t, "checksum-compound")
	if len(proof.Fixtures) != 15 {
		t.Fatal("requires exactly 3 versions x 5 compound request layouts")
	}
	for version, features := range nativeRequestFeatures {
		for _, shape := range checksumCompoundNativeShapes {
			name := fmt.Sprintf("checksum-compound-native-v%d-%s", version, shape)
			t.Run(name, func(t *testing.T) {
				f, ok := proof.Fixtures[name]
				if !ok || f.Version != version || f.Shape != shape {
					t.Fatal("native compound request inventory/identity differs")
				}
				r := checksumCompoundNativeRequest(shape)
				got, err := encodeNativeRequest(version, r, features, -1)
				if err != nil {
					t.Fatal(err)
				}
				header, front, middle, data := f.segments(t)
				native, err := message.Decode([][]byte{header, front, middle, data})
				if err != nil {
					t.Fatal(err)
				}
				got.Sequence, got.Transaction, got.AckSequence = 1, 77, 3
				if native.Type != ceph.OSDOpMessage || native.Version != version || native.CompatVersion != 3 || native.Sequence != 1 || native.Transaction != 77 || native.AckSequence != 3 || native.Priority != 127 || len(middle) != 0 || !bytes.Equal(got.Front, front) || !bytes.Equal(got.Middle, middle) || !bytes.Equal(got.Data, data) || !bytes.Equal(got.Segments()[0], header) {
					t.Fatal("Go header/front/middle/data differ from canonical fresh native request")
				}
				d := f.Decoded
				flags := cephosd.FlagOnDisk | FlagReturnVec | FlagRead
				seed := uint32(0x44)
				if version == 6 {
					seed = r.Hash
				}
				if d.Features != features || features&(1<<35) != 0 || d.Flags != flags || d.Pool != 7 || d.Seed != seed || d.Shard != -1 || d.RawHash != r.Hash || d.ClientInc != 1 || d.ReqInc != 1 || d.ReqTID != 77 || d.Epoch != 11 || d.LocatorHash != -1 || d.Object != r.Object || d.Key != r.Locator.Key || d.Namespace != r.Locator.Namespace || d.Snap != cephosd.NoSnap || d.SnapSeq != 0 || len(d.Snaps) != 0 || d.Retry != 0 || d.Seconds != 0 || d.Nanoseconds != 0 || d.OTELValid || d.Final != (version >= 8) || d.Second || len(d.Operations) != len(r.Operations) {
					t.Fatal("native fresh decoder changed compound identity/head/flags/mtime/context/trace", d)
				}
				var expectedData, packedOps []byte
				packedOps = binary.LittleEndian.AppendUint16(packedOps, uint16(len(r.Operations)))
				for i, op := range r.Operations {
					u, input := checksumCompoundNativePacked(op)
					n := d.Operations[i]
					if n.Code != op.Code || n.Flags != 0 || n.Offset != binary.LittleEndian.Uint64(u) || n.Length != binary.LittleEndian.Uint64(u[extentLengthOffset:]) || n.PayloadLen != uint32(len(input)) || n.Union != hex.EncodeToString(u) || n.Input != hex.EncodeToString(input) || n.Output != "" || n.Result != 0 {
						t.Fatalf("native op %d packed union/seed/input differs: %+v", i, n)
					}
					expectedData = append(expectedData, input...)
					packedOps = binary.LittleEndian.AppendUint16(packedOps, op.Code)
					packedOps = binary.LittleEndian.AppendUint32(packedOps, 0)
					packedOps = append(packedOps, u...)
					packedOps = binary.LittleEndian.AppendUint32(packedOps, uint32(len(input)))
				}
				if !bytes.Equal(data, expectedData) || bytes.Count(front, packedOps) != 1 {
					t.Fatal("native wire op order/union/payload lengths or seed/CMPEXT concatenation differs")
				}
				offset := nativeFlagsOffset(version)
				if len(front) < offset+4 || binary.LittleEndian.Uint32(front[offset:]) != uint32(flags) {
					t.Fatal("native flag bytes disagree with fresh decoder")
				}
				if version >= 8 {
					checkNativeTrace(t, front, version)
					const featureSize = 8
					if binary.LittleEndian.Uint64(front[len(front)-featureSize:]) != features {
						t.Fatal("native feature mask differs")
					}
					var target RequestAdmissionTarget
					if version == 8 {
						target, err = DecodeRequestV8AdmissionTarget(native, wire.DefaultLimit)
					} else {
						target, err = DecodeRequestV9AdmissionTarget(native, wire.DefaultLimit)
					}
					if err != nil || target.PG != (PG{Pool: 7, Seed: 0x44}) || target.Shard != -1 || target.Object.Hash != r.Hash || target.Object.Object != r.Object || target.Object.Snap != cephosd.NoSnap || target.Object.Namespace != r.Locator.Namespace || target.Object.Key != r.Locator.Key {
						t.Fatal("compound operations changed modern/backoff admission identity", target, err)
					}
				}
			})
		}
	}
}

func TestChecksumCompoundNativeProofSourceAndSDKClosure(t *testing.T) {
	p := loadRequestProof[checksumCompoundNativeProof](t, "checksum-compound")
	checkCompoundSource(t, p, 15, "osd_checksum_compound_native_encoder")
}
