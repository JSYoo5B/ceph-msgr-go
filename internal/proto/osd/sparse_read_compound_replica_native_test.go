package osd

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"

	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Offline native request encoding/decoding only. These replica-read layouts
// do not prove replica selection, -EAGAIN bounces, clone resolution, server
// execution, allocation maps or EOF. Each closed shape names its op layout
// (the admitted inventory's layout of that name), its read snap and its one
// replica-read flag.
var sparseReadCompoundReplicaNativeShapes = map[string]struct {
	layout   string
	snap     uint64
	balance  bool
	localize bool
}{
	"head-balance":  {"librbd-mixed", 0, true, false},
	"head-localize": {"fadvise-each", 0, false, true},
	"snap-balance":  {"fadvise-each", 5, true, false},
	"snap-localize": {"librbd-mixed", cephosd.MaxSnap, false, true},
}

func sparseReadCompoundReplicaNativeRequest(shape string) Request {
	closed, ok := sparseReadCompoundReplicaNativeShapes[shape]
	ops, admitted := sparseReadCompoundAdmitted()[closed.layout]
	if !ok || !admitted {
		panic("outside closed native replica compound request inventory")
	}
	return Request{ClientInc: 1, MapEpoch: 11, Locator: cephosd.Locator{Pool: 7, Key: "route-key", Namespace: "tenant", Hash: -1}, Object: "sparse-read-compound-replica-codec", Hash: 0x11223344, ReadSnap: closed.snap, BalanceReads: closed.balance, LocalizeReads: closed.localize, Operations: ops}
}

// TestSparseReadCompoundReplicaMatches12FreshNativeRequests compares the 12
// requests of testdata/sparse-read-compound-replica-native-provenance.json
// (generator tools/osd_sparse_read_compound_replica_native_encoder.py,
// regenerated as described at TestIgnoreCacheMatches24FreshNativeRequests): the
// librbd-mixed and fadvise-each layouts with BALANCE_READS (0x100) or
// LOCALIZE_READS (0x2000), each flag once at the head and once at a read snap
// (5 or CEPH_MAXSNAP), across v6, v8 and v9. librbd sends its object read with
// these flags under its replica-read policy
// (ceph/ceph/blob/v20.2.4/src/librbd/io/ObjectRequest.cc 223-255,
// src/librbd/ImageCtx.cc 317-331 and 870-884, src/librbd/io/Utils.cc 28-44).
// The flag travels in the request flag word beside READ, the snap id as the
// hobject snap with no SnapContext. They are request layouts only: no replica
// selection, bounce, clone resolution, allocation map or execution outcome.
func TestSparseReadCompoundReplicaMatches12FreshNativeRequests(t *testing.T) {
	proof := loadCompoundProof(t, "sparse-read-compound-replica")
	if len(proof.Fixtures) != 12 {
		t.Fatal("requires exactly 3 versions x 4 replica compound request layouts")
	}
	for version, features := range checksumCompoundNativeFeatures {
		for _, shape := range []string{"head-balance", "head-localize", "snap-balance", "snap-localize"} {
			name := fmt.Sprintf("sparse-read-compound-replica-native-v%d-%s", version, shape)
			t.Run(name, func(t *testing.T) {
				f, ok := proof.Fixtures[name]
				if !ok || f.Version != version || f.Shape != shape {
					t.Fatal("native compound request inventory/identity differs")
				}
				r := sparseReadCompoundReplicaNativeRequest(shape)
				got, err := encodeCompoundRequest(version, r, features)
				if err != nil {
					t.Fatal(err)
				}
				header := ignoreCacheNativeBytes(t, f.Header, f.HeaderHash)
				front := ignoreCacheNativeBytes(t, f.Front, f.FrontHash)
				middle := ignoreCacheNativeBytes(t, f.Middle, f.MiddleHash)
				data := ignoreCacheNativeBytes(t, f.Data, f.DataHash)
				native, err := message.Decode([][]byte{header, front, middle, data})
				if err != nil {
					t.Fatal(err)
				}
				got.Sequence, got.Transaction, got.AckSequence = 1, 77, 3
				if native.Type != ceph.OSDOpMessage || native.Version != version || native.CompatVersion != 3 || native.Sequence != 1 || native.Transaction != 77 || native.AckSequence != 3 || native.Priority != 127 || len(middle) != 0 || len(data) != 0 || !bytes.Equal(got.Front, front) || !bytes.Equal(got.Middle, middle) || !bytes.Equal(got.Data, data) || !bytes.Equal(got.Segments()[0], header) {
					t.Fatal("Go header/front/middle/data differ from canonical fresh native request")
				}
				d := f.Decoded
				flags := cephosd.FlagOnDisk | FlagReturnVec | FlagRead
				if r.BalanceReads {
					flags |= FlagBalanceReads
				}
				if r.LocalizeReads {
					flags |= FlagLocalizeReads
				}
				snap := r.ReadSnap
				if snap == 0 {
					snap = cephosd.NoSnap
				}
				seed := uint32(0x44)
				if version == 6 {
					seed = r.Hash
				}
				if d.Features != features || features&(1<<35) != 0 || d.Flags != flags || d.Pool != 7 || d.Seed != seed || d.Shard != -1 || d.RawHash != r.Hash || d.ClientInc != 1 || d.ReqInc != 1 || d.ReqTID != 77 || d.Epoch != 11 || d.LocatorHash != -1 || d.Object != r.Object || d.Key != r.Locator.Key || d.Namespace != r.Locator.Namespace || d.Snap != snap || d.SnapSeq != 0 || len(d.Snaps) != 0 || d.Retry != 0 || d.Seconds != 0 || d.Nanoseconds != 0 || d.OTELValid || d.Final != (version >= 8) || d.Second || len(d.Operations) != len(r.Operations) {
					t.Fatal("native fresh decoder changed compound identity/snap/replica flag/mtime/context/trace", d)
				}
				// Form explicit packed expectations without the product union
				// encoder: offset, length, zero truncate size and sequence.
				packedOps := binary.LittleEndian.AppendUint16(nil, uint16(len(r.Operations)))
				for i, op := range r.Operations {
					u := make([]byte, 28)
					binary.LittleEndian.PutUint64(u, op.Offset)
					binary.LittleEndian.PutUint64(u[8:], op.Length)
					n := d.Operations[i]
					if n.Code != op.Code || n.Flags != op.Flags || n.Offset != op.Offset || n.Length != op.Length || n.PayloadLen != 0 || n.Union != hex.EncodeToString(u) || n.Input != "" || n.Output != "" || n.Result != 0 {
						t.Fatalf("native op %d packed union/flags/input differs: %+v", i, n)
					}
					packedOps = binary.LittleEndian.AppendUint16(packedOps, op.Code)
					packedOps = binary.LittleEndian.AppendUint32(packedOps, op.Flags)
					packedOps = append(packedOps, u...)
					packedOps = binary.LittleEndian.AppendUint32(packedOps, 0)
				}
				if bytes.Count(front, packedOps) != 1 {
					t.Fatal("native wire op order/union/flags/payload lengths differ")
				}
				offset := 32
				if version == 6 {
					offset = 8
				}
				if len(front) < offset+4 || binary.LittleEndian.Uint32(front[offset:]) != uint32(flags) {
					t.Fatal("native flag bytes disagree with fresh decoder")
				}
				if version >= 8 {
					if len(front) < 94 || !bytes.Equal(front[63:87], make([]byte, 24)) || binary.LittleEndian.Uint64(front[len(front)-8:]) != features || version == 9 && !bytes.Equal(front[87:94], []byte{1, 1, 1, 0, 0, 0, 0}) {
						t.Fatal("native default features/empty legacy or OTEL trace differ")
					}
					var target RequestAdmissionTarget
					if version == 8 {
						target, err = DecodeRequestV8AdmissionTarget(native, wire.DefaultLimit)
					} else {
						target, err = DecodeRequestV9AdmissionTarget(native, wire.DefaultLimit)
					}
					// Backoff admission keys on the head hobject whatever the
					// read snap (Objecter::get_hobj, PrimaryLogPG::do_op).
					if err != nil || target.PG != (PG{Pool: 7, Seed: 0x44}) || target.Shard != -1 || target.Object.Hash != r.Hash || target.Object.Object != r.Object || target.Object.Snap != cephosd.NoSnap || target.Object.Namespace != r.Locator.Namespace || target.Object.Key != r.Locator.Key {
						t.Fatal("compound operations changed modern/backoff admission identity", target, err)
					}
				}
			})
		}
	}
}

func TestSparseReadCompoundReplicaNativeProofSourceAndSDKClosure(t *testing.T) {
	p := loadCompoundProof(t, "sparse-read-compound-replica")
	checkCompoundSource(t, p, 12, "osd_sparse_read_compound_replica_native_encoder")
}
