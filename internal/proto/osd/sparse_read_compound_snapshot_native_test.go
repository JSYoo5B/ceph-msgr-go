package osd

import (
	"testing"

	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
)

// Offline native request encoding/decoding only. These layouts at a read snap
// do not prove clone resolution, server execution, allocation maps or EOF.
var sparseReadCompoundSnapshotNativeSnaps = map[string]uint64{"librbd-mixed": 5, "fadvise-each": cephosd.MaxSnap}

func sparseReadCompoundSnapshotNativeRequest(shape string) Request {
	ops, ok := sparseReadCompoundAdmitted()[shape]
	snap, closed := sparseReadCompoundSnapshotNativeSnaps[shape]
	if !ok || !closed {
		panic("outside closed native snapshot compound request inventory")
	}
	return Request{ClientInc: 1, MapEpoch: 11, Locator: cephosd.Locator{Pool: 7, Key: "route-key", Namespace: "tenant", Hash: -1}, Object: "sparse-read-compound-snapshot-codec", Hash: 0x11223344, ReadSnap: snap, Operations: ops}
}

// TestSparseReadCompoundSnapshotMatches6FreshNativeRequests compares the 6
// requests of testdata/sparse-read-compound-snapshot-native-provenance.json
// (generator tools/osd_sparse_read_compound_snapshot_native_encoder.py,
// regenerated as described at TestIgnoreCacheMatches24FreshNativeRequests): the
// librbd-mixed layout at read snap 5 and the fadvise-each layout at CEPH_MAXSNAP
// across v6, v8 and v9, which librbd sends at its read snap
// (ceph/ceph/blob/v20.2.4/src/librbd/io/ObjectRequest.cc 223-255). The snap id
// travels as the hobject snap with no SnapContext. They are request layouts
// only: no clone resolution, allocation map, EOF behaviour or execution outcome.
func TestSparseReadCompoundSnapshotMatches6FreshNativeRequests(t *testing.T) {
	proof := loadRequestProof[checksumCompoundNativeProof](t, "sparse-read-compound-snapshot")
	if len(proof.Fixtures) != 6 {
		t.Fatal("requires exactly 3 versions x 2 snapshot compound request layouts")
	}
	checkSparseRequests(t, "sparse-read-compound-snapshot", proof, []string{"librbd-mixed", "fadvise-each"}, sparseReadCompoundSnapshotNativeRequest)
}

func TestSparseReadCompoundSnapshotNativeProofSourceAndSDKClosure(t *testing.T) {
	p := loadRequestProof[checksumCompoundNativeProof](t, "sparse-read-compound-snapshot")
	checkCompoundSource(t, p, 6, "osd_sparse_read_compound_snapshot_native_encoder")
}
