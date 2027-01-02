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
)

// These are explicit native codec inputs, not a live negotiation or placement
// result. Bit35 is identical for normal/IgnoreCache pairs in each wire branch.
var ignoreCacheNativeFeatures = map[uint16]uint64{
	6: 3026423347916342070 | 1<<35,
	8: 3386711319181820726 | 1<<35,
	9: 3387274269135242038 | 1<<35,
}

var ignoreCacheNativeKinds = []string{"stat", "read", "writefull", "delete"}

type ignoreCacheNativeProof struct {
	nativeRequestReceipt
	Fixtures map[string]nativeRequestFixture `json:"fixtures"`
}

func ignoreCacheNativeRequest(kind string, ignore bool) Request {
	r := Request{ClientInc: 1, MapEpoch: 11, Locator: cephosd.Locator{Pool: 7, Key: "route-key", Namespace: "tenant", Hash: -1}, Object: "cache-codec", Hash: 0x11223344, IgnoreCache: ignore}
	switch kind {
	case "stat":
		r.Operations = []Operation{{Code: ceph.OSDOpStat}}
	case "read":
		r.Operations = []Operation{{Code: ceph.OSDOpRead, Offset: 2, Length: 4}}
	case "writefull":
		r.Operations = []Operation{{Code: ceph.OSDOpWriteFull, Length: 4, Data: []byte{0, 0xff, 'A', '\n'}}}
	case "delete":
		r.Operations = []Operation{{Code: ceph.OSDOpDelete}}
	default:
		panic("outside closed IgnoreCache native operations")
	}
	if kind == "writefull" || kind == "delete" {
		r.MTimeSeconds, r.MTimeNanoseconds = 1700000000, 5
	}
	return r
}

// TestIgnoreCacheMatches24FreshNativeRequests compares the 24 requests of
// testdata/ignore-cache-native-provenance.json (STAT, READ, WRITEFULL and DELETE
// across v6, v8 and untraced v9, each without and with IGNORE_CACHE 0x8000; both
// use the cache-pool feature bit 35) with complete Go segments. Each comes from a
// fresh native ObjectOperation and MOSDOp of Ceph v20.2.4 (commit
// 7f793731f1b39eb4f465e960113d2363c311b964) through one canonical Message::encode,
// decoded into a separate object and never re-encoded. The 41-byte header is an
// offline MessageFrame::Encode projection (sequence 1, TID 77, ACK 3, priority
// 127), not a ProtocolV2 session; nothing about server execution follows.
//
// Replay the retained proof with python3 tools/native_vectors.py compare
// osd_ignore_cache 20.2.4. Use the tentacle producer for a reference build.
func TestIgnoreCacheMatches24FreshNativeRequests(t *testing.T) {
	proof := loadRequestProof[ignoreCacheNativeProof](t, "ignore-cache")
	if len(proof.Fixtures) != 24 {
		t.Fatal("native set must be exactly 3 versions x 4 standalone operations x 2 flags")
	}
	for version, features := range ignoreCacheNativeFeatures {
		for _, kind := range ignoreCacheNativeKinds {
			var normal []byte
			for _, ignore := range []bool{false, true} {
				mode := "normal"
				if ignore {
					mode = "ignore"
				}
				name := fmt.Sprintf("ignore-cache-native-v%d-%s-%s", version, kind, mode)
				t.Run(name, func(t *testing.T) {
					fixture, ok := proof.Fixtures[name]
					if !ok || fixture.Version != version || fixture.Kind != kind || fixture.Ignore != ignore {
						t.Fatal("native fixture identity differs")
					}
					r := ignoreCacheNativeRequest(kind, ignore)
					got, err := encodeNativeRequest(version, r, features, -1)
					if err != nil {
						t.Fatal(err)
					}
					header, front, middle, data := fixture.segments(t)
					native, err := message.Decode([][]byte{header, front, middle, data})
					if err != nil {
						t.Fatal(err)
					}
					got.Sequence, got.Transaction, got.AckSequence = 1, 77, 3
					if native.Type != ceph.OSDOpMessage || native.Version != version || native.CompatVersion != 3 || native.Sequence != 1 || native.Transaction != 77 || native.AckSequence != 3 || native.Priority != 127 || len(middle) != 0 || !bytes.Equal(got.Front, front) || !bytes.Equal(got.Middle, middle) || !bytes.Equal(got.Data, data) || !bytes.Equal(got.Segments()[0], header) {
						t.Fatal("Go header/front/middle/data differ from fresh native canonical Message::encode")
					}
					d := fixture.Decoded
					flags := cephosd.FlagOnDisk | FlagReturnVec | FlagRead
					if kind == "writefull" || kind == "delete" {
						flags = cephosd.FlagOnDisk | FlagReturnVec | FlagWrite
					}
					if ignore {
						flags |= 0x8000
					}
					seed := uint32(0x44)
					if version == 6 {
						seed = r.Hash
					}
					if d.Features != features || d.Flags != flags || d.Pool != 7 || d.Seed != seed || d.Shard != -1 || d.RawHash != r.Hash || d.ClientInc != 1 || d.ReqInc != 1 || d.ReqTID != 77 || d.Epoch != 11 || d.LocatorHash != -1 || d.Object != r.Object || d.Key != r.Locator.Key || d.Namespace != r.Locator.Namespace || d.Snap != cephosd.NoSnap || d.SnapSeq != 0 || len(d.Snaps) != 0 || d.Retry != 0 || d.Seconds != r.MTimeSeconds || d.Nanoseconds != r.MTimeNanoseconds || d.OTELValid || d.Final != (version >= 8) || d.Second {
						t.Fatal("native decoder request/identity/trace receipt differs", d)
					}
					op := r.Operations[0]
					length := op.Length
					if kind == "writefull" {
						length = uint64(len(op.Data))
					}
					packed := make([]byte, 28)
					binary.LittleEndian.PutUint64(packed[:extentLengthOffset], op.Offset)
					binary.LittleEndian.PutUint64(packed[extentLengthOffset:], length)
					if d.Operation.Code != op.Code || d.Operation.Flags != 0 || d.Operation.Offset != op.Offset || d.Operation.Length != length || d.Operation.PayloadLen != uint32(len(op.Data)) || d.Operation.Union != hex.EncodeToString(packed) || d.Operation.Data != hex.EncodeToString(op.Data) {
						t.Fatal("native packed single operation receipt differs", d.Operation)
					}
					offset := nativeFlagsOffset(version)
					if binary.LittleEndian.Uint32(front[offset:offset+4]) != uint32(flags) {
						t.Fatal("native flag bytes contradict receipt")
					}
					checkNativeTrace(t, front, version)
					if !ignore {
						normal = bytes.Clone(front)
					} else {
						cleared := bytes.Clone(front)
						copy(cleared[offset:offset+4], normal[offset:offset+4])
						if !bytes.Equal(normal, cleared) {
							t.Fatal("normal/IgnoreCache differ beyond request flag0x8000")
						}
					}
				})
			}
		}
	}
}

func TestIgnoreCacheNativeProofSourceAndSDKClosure(t *testing.T) {
	p := loadRequestProof[ignoreCacheNativeProof](t, "ignore-cache")
	if p.Commit != "7f793731f1b39eb4f465e960113d2363c311b964" || p.Image != "quay.io/ceph/ceph:v20.2.4@sha256:6bb1c8a42fbc0bf87938946990b65174466997bc11c31eb5a323225a779fd8f9" || p.Architecture != "x86_64" || !p.Canonical || !p.Decoder || !p.Header || p.SDK.Option != "WITH_JAEGER=OFF" || p.SDK.HaveJaeger || len(p.Fixtures) != 24 {
		t.Fatal("native source/SDK/canonical proof is incomplete")
	}
	checkRequestSource(t, p.nativeRequestReceipt, "osd_ignore_cache_native_encoder")
}
