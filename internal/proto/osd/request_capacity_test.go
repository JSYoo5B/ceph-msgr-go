package osd

import (
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
)

// TestPreparedFrontCapacity keeps the front bound checked at preparation
// large enough for each envelope, so encoding never regrows its storage.
func TestPreparedFrontCapacity(t *testing.T) {
	const v8 = featureObjectLocator | featurePGID64 | featureNewOSDOp | featureResendOnSplitMask
	for _, tc := range []struct {
		version  uint16
		features uint64
	}{{6, featureObjectLocator | featurePGID64}, {8, v8}, {9, v8 | featureServerSquidMask}} {
		for _, ops := range []int{1, 2, MaxOperations} {
			r := RoutedRequest{PG: PG{Pool: 1, Seed: 3}, Shard: -1, Request: Request{
				MapEpoch: 5, ClientInc: 2, Object: "an object name", Hash: 3,
				Locator: cephosd.Locator{Pool: 1, Key: "key", Namespace: "namespace", Hash: -1},
			}}
			for i := range ops {
				r.Operations = append(r.Operations, Operation{Code: ceph.OSDOpWrite, Offset: uint64(i), Length: 1, Data: []byte{1}})
			}
			r.SnapSeq, r.Snaps = 9, []uint64{9, 4}
			p, err := PrepareRequest(r, tc.features, 0, tc.version)
			if err != nil {
				t.Fatal(tc.version, ops, err)
			}
			m, err := p.Encode()
			if err != nil {
				t.Fatal(tc.version, ops, err)
			}
			if uint64(len(m.Front)) > p.frontBytes || uint64(cap(m.Front)) != p.frontBytes {
				t.Fatalf("version %d with %d operations: front %d/%d, prepared %d", tc.version, ops, len(m.Front), cap(m.Front), p.frontBytes)
			}
		}
	}
}
