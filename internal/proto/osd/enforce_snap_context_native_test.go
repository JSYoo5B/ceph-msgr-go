package osd

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"slices"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

type enforceSnapContextNativeFixture struct {
	nativeRequestFixture
	Context string `json:"context"`
	Enforce bool   `json:"enforce_snap_context"`
}
type enforceSnapContextNativeProof struct {
	nativeRequestReceipt

	Fixtures map[string]enforceSnapContextNativeFixture `json:"fixtures"`
}

// TestEnforceSnapContextMatches12FreshNativeRequests compares the 12 requests of
// testdata/enforce-snap-context-native-provenance.json (generator
// tools/osd_enforce_snap_context_native_encoder.py, regenerated as described at
// TestIgnoreCacheMatches24FreshNativeRequests): a head WRITEFULL with ORDERSNAP
// and data 00ff410a across v6, v8 and v9, with an empty or seq=7 snaps=[7,5]
// context, without and with ENFORCE_SNAPC. Matched pairs differ only by request
// flag 0x100000. They establish serialization only, not server behaviour.
func TestEnforceSnapContextMatches12FreshNativeRequests(t *testing.T) {
	proof := loadRequestProof[enforceSnapContextNativeProof](t, "enforce-snap-context")
	if len(proof.Fixtures) != 12 {
		t.Fatal("requires exactly 3 versions x 2 contexts x 2 flags")
	}
	for version, features := range nativeRequestFeatures {
		for _, context := range []string{"empty", "nonempty"} {
			var normal []byte
			for _, enforce := range []bool{false, true} {
				mode := "normal"
				if enforce {
					mode = "enforce"
				}
				name := fmt.Sprintf("enforce-snap-context-native-v%d-%s-%s", version, context, mode)
				t.Run(name, func(t *testing.T) {
					f, ok := proof.Fixtures[name]
					if !ok || f.Version != version || f.Context != context || f.Enforce != enforce {
						t.Fatal("native vector identity differs")
					}
					r := Request{ClientInc: 1, MapEpoch: 11, Locator: cephosd.Locator{Pool: 7, Key: "route-key", Namespace: "tenant", Hash: -1}, Object: "enforce-snapc-codec", Hash: 0x11223344,
						MTimeSeconds: 1700000000, MTimeNanoseconds: 5, OrderSnap: true, EnforceSnapContext: enforce, Operations: []Operation{{Code: ceph.OSDOpWriteFull, Length: 4, Data: []byte{0, 0xff, 'A', '\n'}}}}
					if context == "nonempty" {
						r.SnapSeq, r.Snaps = 7, []uint64{7, 5}
					}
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
						t.Fatal("Go envelope/front/middle/data differ from canonical fresh native Message::encode")
					}
					d := f.Decoded
					flags := cephosd.FlagOnDisk | FlagReturnVec | FlagWrite | uint64(0x40)
					if enforce {
						flags |= 0x100000
					}
					seed := uint32(0x44)
					if version == 6 {
						seed = r.Hash
					}
					if d.Features != features || features&(1<<35) != 0 || d.Flags != flags || d.Pool != 7 || d.Seed != seed || d.Shard != -1 || d.RawHash != r.Hash || d.ClientInc != 1 || d.ReqInc != 1 || d.ReqTID != 77 || d.Epoch != 11 || d.LocatorHash != -1 || d.Object != r.Object || d.Key != r.Locator.Key || d.Namespace != r.Locator.Namespace || d.Snap != cephosd.NoSnap || d.SnapSeq != r.SnapSeq || !slices.Equal(d.Snaps, r.Snaps) || d.Retry != 0 || d.Seconds != r.MTimeSeconds || d.Nanoseconds != r.MTimeNanoseconds || d.OTELValid || d.Final != (version >= 8) || d.Second {
						t.Fatal("fresh native decoder changed identity/ORDERSNAP/ENFORCE_SNAPC/SnapContext/mtime", d)
					}
					packed := make([]byte, 28)
					binary.LittleEndian.PutUint64(packed[extentLengthOffset:], 4)
					if d.Operation.Code != ceph.OSDOpWriteFull || d.Operation.Flags != 0 || d.Operation.Offset != 0 || d.Operation.Length != 4 || d.Operation.PayloadLen != 4 || d.Operation.Union != hex.EncodeToString(packed) || d.Operation.Data != "00ff410a" {
						t.Fatal("native packed WRITEFULL receipt differs")
					}
					offset := nativeFlagsOffset(version)
					if binary.LittleEndian.Uint32(front[offset:offset+4]) != uint32(flags) {
						t.Fatal("native flag bytes contradict fresh decoder receipt")
					}
					checkNativeTrace(t, front, version)
					if version >= 8 {
						var target RequestAdmissionTarget
						if version == 8 {
							target, err = DecodeRequestV8AdmissionTarget(native, wire.DefaultLimit)
						} else {
							target, err = DecodeRequestV9AdmissionTarget(native, wire.DefaultLimit)
						}
						if err != nil || target.PG != (PG{Pool: 7, Seed: 0x44}) || target.Shard != -1 || target.Object.Hash != r.Hash || target.Object.Object != r.Object || target.Object.Snap != cephosd.NoSnap || target.Object.Namespace != r.Locator.Namespace || target.Object.Key != r.Locator.Key {
							t.Fatal("ENFORCE_SNAPC changed backoff admission identity", target, err)
						}
					}
					if !enforce {
						normal = bytes.Clone(front)
					} else {
						cleared := bytes.Clone(front)
						copy(cleared[offset:offset+4], normal[offset:offset+4])
						if !bytes.Equal(normal, cleared) {
							t.Fatal("false/true differ beyond request flag0x100000")
						}
					}
				})
			}
		}
	}
}

func TestEnforceSnapContextNativeProofSourceAndSDKClosure(t *testing.T) {
	p := loadRequestProof[enforceSnapContextNativeProof](t, "enforce-snap-context")
	if p.Commit != "7f793731f1b39eb4f465e960113d2363c311b964" || p.Image != "quay.io/ceph/ceph:v20.2.4@sha256:6bb1c8a42fbc0bf87938946990b65174466997bc11c31eb5a323225a779fd8f9" || p.Architecture != "x86_64" || !p.Canonical || !p.Decoder || !p.Header || p.SDK.Option != "WITH_JAEGER=OFF" || p.SDK.HaveJaeger || len(p.Fixtures) != 12 {
		t.Fatal("native source/SDK/canonical proof is incomplete")
	}
	checkRequestSource(t, p.nativeRequestReceipt, "osd_enforce_snap_context_native_encoder")
}
