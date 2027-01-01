package osd

import (
	"bytes"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

const v8OracleFeatures uint64 = oracleFeatures | featureNewOSDOp | featureResendOnSplitMask

func nativeV8Request(kind string) RoutedRequest {
	r := RoutedRequest{Request: Request{ClientInc: 1, MapEpoch: 11, Locator: cephosd.Locator{Pool: 7, Key: "route-key", Namespace: "tenant", Hash: -1}, Object: "v8-codec", Hash: 0x11223344}, PG: PG{Pool: 7, Seed: 0x44}, Shard: -1}
	switch kind {
	case "read":
		r.Operations = []Operation{{Code: ceph.OSDOpStat}, {Code: ceph.OSDOpRead, Offset: 2, Length: 4}}
	case "mutation":
		r.Operations = []Operation{{Code: ceph.OSDOpCreate, Flags: OpExclusive}, {Code: ceph.OSDOpWrite, Offset: 2, Length: 4, Data: []byte{0, 255, 'A', '\n'}}}
		r.MTimeSeconds = 1700000000
		r.MTimeNanoseconds = 123456789
	case "snapshot":
		r.Operations = []Operation{{Code: ceph.OSDOpWriteFull, Length: 4, Data: []byte("snap")}}
		r.ClientInc = 99
		r.MTimeSeconds = 1700000000
		r.MTimeNanoseconds = 123456789
		r.SnapSeq = 7
		r.Snaps = []uint64{7, 5, 2}
		r.OrderSnap = true
	case "checksum":
		r.Operations = []Operation{{Code: ceph.OSDOpChecksum, Offset: 2, Length: 8, Checksum: cephosd.ChecksumInput{Type: cephosd.ChecksumCRC32C, Seed: uint64(^uint32(0)), ChunkSize: 4}}}
	case "shard":
		r.PG.Seed = 0x55
		r.Hash = 0xabcdef01
		r.Shard = 3
		r.ReadSnap = 5
		r.Operations = []Operation{{Code: ceph.OSDOpStat}}
	default:
		panic("unknown native v8 case")
	}
	return r
}

func TestV8RequestRejectsIncompleteIncarnationAndUnsupportedLayout(t *testing.T) {
	r := nativeV8Request("read")
	for _, features := range []uint64{oracleFeatures, v8OracleFeatures &^ featureNewOSDOp, v8OracleFeatures &^ (1 << 21), v8OracleFeatures &^ (1 << 57), v8OracleFeatures &^ featureObjectLocator, v8OracleFeatures &^ featurePGID64, v8OracleFeatures | featureServerSquidMask} {
		if _, err := EncodeRequestV8(r, features, wire.DefaultLimit); !errors.Is(err, ErrFeatures) {
			t.Fatal("unsupported encoding features admitted", features, err)
		}
	}
	if _, err := EncodeRequest(r.Request, v8OracleFeatures, wire.DefaultLimit); !errors.Is(err, ErrFeatures) {
		t.Fatal("legacy encoder silently selected another wire layout", err)
	}
}

func TestV8RequestValidatesTargetSnapshotAndWholeFrameBudget(t *testing.T) {
	for _, edit := range []func(*RoutedRequest){func(r *RoutedRequest) { r.PG.Pool++ }, func(r *RoutedRequest) { r.PG.Pool = 1 << 63 }, func(r *RoutedRequest) { r.Shard = -2 }, func(r *RoutedRequest) { r.MapEpoch = 0 }, func(r *RoutedRequest) { r.Locator.Hash = 0 }, func(r *RoutedRequest) { r.Object = "" }, func(r *RoutedRequest) { r.Operations = nil }, func(r *RoutedRequest) { r.MTimeSeconds = 1 }, func(r *RoutedRequest) { r.ReadSnap = SnapDir }, func(r *RoutedRequest) { r.OrderSnap = true }} {
		r := nativeV8Request("read")
		edit(&r)
		want := ErrRequest
		if r.Shard < -1 {
			want = cephosd.ErrOperation
		}
		if _, err := EncodeRequestV8(r, v8OracleFeatures, wire.DefaultLimit); !errors.Is(err, want) {
			t.Fatal("invalid v8 request admitted", r, err)
		}
	}
	r := nativeV8Request("read")
	if _, err := EncodeRequestV8(r, v8OracleFeatures, 310); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("v8 prefix escaped frame budget", err)
	}
	m, err := EncodeRequestV8(r, v8OracleFeatures, 311)
	if err != nil || 41+len(m.Front) != 311 {
		t.Fatal("exact v8 request frame budget", len(m.Front), err)
	}
	r.Operations = []Operation{{Code: ceph.OSDOpRead, Length: 600}, {Code: ceph.OSDOpRead, Length: 600}}
	if _, err := EncodeRequestV8(r, v8OracleFeatures, 1024); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("v8 aggregate reply escaped limit", err)
	}
	r = nativeV8Request("snapshot")
	r.Snaps = []uint64{5, 7}
	if _, err := EncodeRequestV8(r, v8OracleFeatures, wire.DefaultLimit); !errors.Is(err, ErrRequest) {
		t.Fatal("invalid v8 snapcontext admitted", err)
	}
}

func TestV8PrefixKeepsActualPGAndRawHashIndependent(t *testing.T) {
	for _, kind := range []string{"read", "snapshot", "shard"} {
		t.Run(kind, func(t *testing.T) {
			r := nativeV8Request(kind)
			m, err := EncodeRequestV8(r, v8OracleFeatures, wire.DefaultLimit)
			if err != nil {
				t.Fatal(err)
			}
			d := wire.NewDecoder(m.Front)
			version, spg := d.Struct(1)
			pg := decodePG(spg)
			shard := int8(spg.U8())
			if version != 1 || spg.Done() != nil || pg != r.PG || shard != r.Shard || d.U32() != r.Hash || d.U32() != r.MapEpoch {
				t.Fatal("actual PG/raw hash/shard changed", pg, shard)
			}
			flags := uint64(d.U32())
			v, id := d.Struct(2)
			if v != 2 || id.U8() != 0 || id.U64() != 0 || id.U64() != 0 || id.U32() != r.ClientInc || id.Done() != nil {
				t.Fatal("native default reqid lost client incarnation")
			}
			trace := [3]uint64{d.U64(), d.U64(), d.U64()}
			if trace != [3]uint64{} || d.U32() != r.ClientInc || d.U32() != r.MTimeSeconds || d.U32() != r.MTimeNanoseconds {
				t.Fatal("v8 trace/body prefix changed")
			}
			want, _, err := ValidateOperations(r.Operations, wire.DefaultLimit)
			if err != nil {
				t.Fatal(err)
			}
			want |= cephosd.FlagOnDisk | FlagReturnVec
			if r.OrderSnap {
				want |= FlagOrderSnap
			}
			if flags != want || m.Type != ceph.OSDOpMessage || m.Version != 8 || m.CompatVersion != 3 || m.Transaction != 0 {
				t.Fatal("v8 mode or envelope differs", flags, m)
			}
		})
	}
}

// TestV8RequestsMatchFreshNativeTwoStageEncoder compares the five
// request-v8-native-* vectors (read/stat, create/write, snapshot context with
// incarnation 99, checksum and shard 3; regenerate with `encode-osd-request-v8`,
// see runNativeEncoder in integration/fixture; provenance in
// testdata/request-v8-native-provenance.json). Pinned
// ceph/ceph/blob/v20.2.4/src/messages/MOSDOp.h selects its v8 branch with
// NEW_OSDOP_ENCODING and RESEND_ON_SPLIT and without SERVER_SQUID: actual spg_t
// separate from the raw hobject hash, no v9 trace field. Sharded encoding proves
// no EC I/O, split/retry, live targeting or native execution.
func TestV8RequestsMatchFreshNativeTwoStageEncoder(t *testing.T) {
	for _, kind := range []string{"read", "mutation", "snapshot", "checksum", "shard"} {
		t.Run(kind, func(t *testing.T) {
			r := nativeV8Request(kind)
			got, err := EncodeRequestV8(r, v8OracleFeatures, wire.DefaultLimit)
			if err != nil {
				t.Fatal(err)
			}
			name := "request-v8-native-" + kind
			header := oracleBytes(t, name+".header")
			native, err := message.Decode([][]byte{header, oracleBytes(t, name+".front"), nil, oracleBytes(t, name+".data")})
			if err != nil {
				t.Fatal(err)
			}
			got.Sequence, got.Transaction, got.AckSequence = 1, 77, 3
			if native.Type != ceph.OSDOpMessage || native.Version != 8 || native.CompatVersion != 3 || !bytes.Equal(got.Front, native.Front) || !bytes.Equal(got.Data, native.Data) || !bytes.Equal(got.Segments()[0], header) {
				t.Fatal("v8 header/front/data differ from fresh native encoder", kind)
			}
		})
	}
}
