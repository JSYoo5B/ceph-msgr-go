package osd

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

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

func loadSparseReadCompoundReplicaNativeProof(t *testing.T) checksumCompoundNativeProof {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "sparse-read-compound-replica-native-provenance.json"))
	if err != nil {
		t.Fatal("requires actual fresh pinned native 12-request evidence; no skip or Go-generated substitute", err)
	}
	var proof checksumCompoundNativeProof
	if err := json.Unmarshal(raw, &proof); err != nil {
		t.Fatal(err)
	}
	return proof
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
	proof := loadSparseReadCompoundReplicaNativeProof(t)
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
				var got message.Message
				var err error
				switch version {
				case 6:
					got, err = EncodeRequest(r, features, wire.DefaultLimit)
				case 8:
					got, err = EncodeRequestV8(RoutedRequest{Request: r, PG: PG{Pool: 7, Seed: 0x44}, Shard: -1}, features, wire.DefaultLimit)
				case 9:
					got, err = EncodeRequestV9(RoutedRequest{Request: r, PG: PG{Pool: 7, Seed: 0x44}, Shard: -1}, features, wire.DefaultLimit)
				}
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
	p := loadSparseReadCompoundReplicaNativeProof(t)
	if p.Archive != "f2144fc4375532342657dc531e256f04aab51ad35e46beec6d6b940eeccbbc1d" || p.Commit != "7f793731f1b39eb4f465e960113d2363c311b964" || p.Image != "quay.io/ceph/ceph:v20.2.4@sha256:6bb1c8a42fbc0bf87938946990b65174466997bc11c31eb5a323225a779fd8f9" || p.Architecture != "x86_64" || !p.Canonical || !p.Decoder || !p.Header || p.SDK.Option != "WITH_JAEGER=OFF" || p.SDK.HaveJaeger || len(p.Fixtures) != 12 {
		t.Fatal("native source/SDK/canonical proof is incomplete")
	}
	if !strings.Contains(p.Loader, "libceph-common.so.2 => /native-cache/work/build/lib/libceph-common.so.2") {
		t.Fatal("native loader does not bind the owned amd64 ceph-common")
	}
	start, startErr := time.Parse(time.RFC3339Nano, p.Execution.Start)
	end, endErr := time.Parse(time.RFC3339Nano, p.Execution.End)
	if startErr != nil || endErr != nil || !end.After(start) || strings.TrimSpace(p.Execution.Name) == "" || p.Execution.Profile != "linux-amd64-native-offline-pinned-20.2.4" || p.Execution.ExitCode == nil || *p.Execution.ExitCode != 0 || p.Execution.ContainerExists == nil || *p.Execution.ContainerExists {
		t.Fatal("native execution/owned-container cleanup proof is incomplete")
	}
	for _, hash := range []string{p.Archive, p.Config, p.Cache, p.Binary, p.Library, p.Compiler, p.BuildLog} {
		raw, err := hex.DecodeString(hash)
		if err != nil || len(raw) != 32 {
			t.Fatal("missing actual native build digest")
		}
	}
	for file, want := range map[string]string{"osd_sparse_read_compound_replica_native_encoder.cc": p.Wrapper, "osd_sparse_read_compound_replica_native_encoder.py": p.Driver, "mon_ping_native_encoder.py": p.SharedDriver, "mon_ping_native_encoder.cc": p.SharedWrapper, "osd_ignore_cache_native_encoder.py": p.HelperDriver} {
		raw, err := os.ReadFile(filepath.Join("..", "..", "..", "tools", file))
		if err != nil {
			t.Fatal(err)
		}
		if fmt.Sprintf("%x", sha256.Sum256(raw)) != want {
			t.Fatal("native producer/shared build source differs from proof", file)
		}
	}
	paths := []string{"src/messages/MOSDOp.h", "src/osdc/Objecter.h", "src/include/rados.h", "src/include/ceph_features.h", "src/msg/Message.h", "src/msg/Message.cc", "src/msg/async/frames_v2.h", "src/common/tracer.h"}
	if len(p.Sources) != len(paths) || len(p.Submodules) < 8 {
		t.Fatal("native source/submodule provenance closure is incomplete")
	}
	for _, path := range paths {
		raw, err := hex.DecodeString(p.Sources[path])
		if err != nil || len(raw) != 32 {
			t.Fatal("missing native codec digest", path)
		}
	}
}
