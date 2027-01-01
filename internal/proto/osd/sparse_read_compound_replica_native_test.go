package osd

import (
	"testing"

	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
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
	proof := loadRequestProof[checksumCompoundNativeProof](t, "sparse-read-compound-replica")
	if len(proof.Fixtures) != 12 {
		t.Fatal("requires exactly 3 versions x 4 replica compound request layouts")
	}
	checkSparseRequests(t, "sparse-read-compound-replica", proof, []string{"head-balance", "head-localize", "snap-balance", "snap-localize"}, sparseReadCompoundReplicaNativeRequest)
}

func TestSparseReadCompoundReplicaNativeProofSourceAndSDKClosure(t *testing.T) {
	p := loadRequestProof[checksumCompoundNativeProof](t, "sparse-read-compound-replica")
	checkCompoundSource(t, p, 12, "osd_sparse_read_compound_replica_native_encoder")
}
