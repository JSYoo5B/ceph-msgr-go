package osd

import (
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Every extent read the EC primary completes asynchronously beside every
// operation with output is classified, in either order and at any position;
// guards without output, other extent reads and vectors without an extent
// read are not.
func TestErasureReexecutedVectorClassifiesEachPair(t *testing.T) {
	async := []uint16{ceph.OSDOpRead, ceph.OSDOpSparseRead, ceph.OSDOpChecksum, ceph.OSDOpCompareExtent}
	output := []uint16{ceph.OSDOpStat, ceph.OSDOpIsdirty, ceph.OSDOpGetXattr, ceph.OSDOpGetXattrs, ceph.OSDOpOmapGetKeys, ceph.OSDOpOmapGetValues, ceph.OSDOpOmapGetHeader, ceph.OSDOpOmapGetValuesByKeys, ceph.OSDOpCall, ceph.OSDOpListWatchers, ceph.OSDOpListSnaps, ceph.OSDOpMapExt}
	quiet := []uint16{ceph.OSDOpAssertVersion, ceph.OSDOpCompareXattr, ceph.OSDOpOmapCompare}
	ops := func(codes ...uint16) []Operation {
		result := make([]Operation, len(codes))
		for i, code := range codes {
			result[i] = Operation{Code: code}
		}
		return result
	}
	for _, a := range async {
		for _, o := range output {
			for _, vector := range [][]uint16{{a, o}, {o, a}, {ceph.OSDOpAssertVersion, o, ceph.OSDOpCompareXattr, a}, {a, a, o}} {
				if !ErasureReexecutedVector(ops(vector...)) {
					t.Fatalf("%#x beside %#x not classified: %#x", a, o, vector)
				}
			}
		}
		if ErasureReexecutedVector(ops(a)) || ErasureReexecutedVector(ops(a, a)) {
			t.Fatalf("extent reads alone classified: %#x", a)
		}
		for _, q := range quiet {
			if ErasureReexecutedVector(ops(a, q, a)) || ErasureReexecutedVector(ops(q, a)) {
				t.Fatalf("an output-free guard %#x beside %#x classified", q, a)
			}
		}
	}
	for _, o := range output {
		if ErasureReexecutedVector(ops(o)) || ErasureReexecutedVector(ops(o, ceph.OSDOpAssertVersion, o)) {
			t.Fatalf("a vector without an extent read classified: %#x", o)
		}
	}
}

// Each encoder refuses the classified vector on an EC shard before building
// a message, and still encodes it for NO_SHARD and an admitted EC vector on a
// shard.
func TestErasureReexecutedVectorRefusedOnShardEncoders(t *testing.T) {
	read := Operation{Code: ceph.OSDOpRead, Length: 8}
	refused := map[string][]Operation{
		"read-stat":           {read, {Code: ceph.OSDOpStat}},
		"stat-read":           {{Code: ceph.OSDOpStat}, read},
		"getxattrs-read":      {{Code: ceph.OSDOpGetXattrs, Xattr: XattrInput{MaxOutputBytes: 64}}, read},
		"cmpext-getxattr":     {{Code: ceph.OSDOpCompareExtent, Length: 1, Data: []byte{1}}, {Code: ceph.OSDOpGetXattr, Xattr: XattrInput{Name: "a", MaxOutputBytes: 64}}},
		"read-omap-values":    {read, {Code: ceph.OSDOpOmapGetValues, Omap: cephosd.OmapInput{MaxEntries: 4, MaxOutputBytes: 64}}},
		"read-read-mode-call": {read, {Code: ceph.OSDOpCall, Class: ClassInput{Class: "hello", Method: "say_hello", Mode: ClassRead, MaxOutputBytes: 64}}},
	}
	admitted := map[string][]Operation{
		"read-cmpxattr": {read, {Code: ceph.OSDOpCompareXattr, Data: []byte("v"), Xattr: XattrInput{Name: "a", ComparisonOp: XattrCompareEqual, ComparisonMode: XattrCompareString}}},
		"assert-read":   {{Code: ceph.OSDOpAssertVersion, Version: 9}, read},
		"stat-call":     {{Code: ceph.OSDOpStat}, {Code: ceph.OSDOpCall, Class: ClassInput{Class: "hello", Method: "say_hello", Mode: ClassRead, MaxOutputBytes: 64}}},
	}
	encoders := map[string]func(Request, int8) (message.Message, error){
		"v9": func(r Request, shard int8) (message.Message, error) {
			return EncodeRequestV9(RoutedRequest{Request: r, PG: PG{Pool: 7, Seed: 1}, Shard: shard}, v9UnitFeatures, wire.DefaultLimit)
		},
		"v8": func(r Request, shard int8) (message.Message, error) {
			return EncodeRequestV8(RoutedRequest{Request: r, PG: PG{Pool: 7, Seed: 1}, Shard: shard}, v8OracleFeatures, wire.DefaultLimit)
		},
	}
	for version, encode := range encoders {
		for name, ops := range refused {
			if !ErasureReexecutedVector(ops) {
				t.Fatal("refused vector not classified", name)
			}
			if m, err := encode(sparseReadCompoundRequest(ops), 0); !errors.Is(err, cephosd.ErrOperation) || m.Type != 0 || len(m.Front) != 0 || len(m.Data) != 0 {
				t.Fatal("EC re-executed vector encoded on a shard", version, name, err)
			}
			if m, err := encode(sparseReadCompoundRequest(ops), -1); err != nil || m.Type != ceph.OSDOpMessage {
				t.Fatal("replicated vector refused", version, name, err)
			}
		}
		for name, ops := range admitted {
			if m, err := encode(sparseReadCompoundRequest(ops), 2); err != nil || m.Type != ceph.OSDOpMessage {
				t.Fatal("admitted EC vector refused", version, name, err)
			}
		}
	}
}
