package osd

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

// Offline native request encoding/decoding only. These vectors do not prove
// tier state, dirty or pin flags, lock modes or any server execution. Each Go
// request with the matching IgnoreCache/IgnoreOverlay/SkipRWLocks inputs must
// equal its native header, front, middle and data.
var cacheOpNativeShapes = []struct {
	name                            string
	code                            uint16
	flags                           uint64
	write                           bool
	ignoreCache, overlay, skipLocks bool
}{
	{"flush", 0x821f, 0x10 | 0x8000 | 0x20000, false, true, true, false},
	{"try-flush", 0x8221, 0x10 | 0x8000 | 0x20000 | 0x10000, false, true, true, true},
	{"evict", 0x8220, 0x10 | 0x8000 | 0x20000 | 0x10000, false, true, true, true},
	{"pin", 0x2224, 0x20, true, false, false, false},
	{"pin-ignore-cache", 0x2224, 0x20 | 0x8000, true, true, false, false},
	{"unpin", 0x2225, 0x20, true, false, false, false},
	{"unpin-ignore-cache", 0x2225, 0x20 | 0x8000, true, true, false, false},
}

func cacheOpNativeRequest(code uint16, write, ignoreCache, overlay, skipLocks bool) Request {
	r := Request{ClientInc: 1, MapEpoch: 11, Locator: cephosd.Locator{Pool: 7, Key: "route-key", Namespace: "tenant", Hash: -1}, Object: "cache-op-codec", Hash: 0x11223344,
		Operations: []Operation{{Code: code}}, IgnoreCache: ignoreCache, IgnoreOverlay: overlay, SkipRWLocks: skipLocks}
	if write {
		r.MTimeSeconds, r.MTimeNanoseconds = 1700000000, 123456789
	}
	return r
}

// TestCacheOperationsRetain21FreshNativeRequests compares the 21 requests of
// testdata/cache-op-native-provenance.json (generator
// tools/osd_cache_op_native_encoder.py, regenerated as described at
// TestIgnoreCacheMatches24FreshNativeRequests): CACHE_FLUSH, CACHE_TRY_FLUSH,
// CACHE_EVICT and CACHE_PIN/UNPIN with and without IGNORE_CACHE, across v6, v8
// and v9. The request flags follow the pinned native callers:
// ceph/ceph/blob/v20.2.4/src/tools/rados/rados.cc submits flush, try-flush and
// evict as read operations with IGNORE_CACHE|IGNORE_OVERLAY (SKIPRWLOCKS for
// try-flush and evict), translated by src/librados/librados_util.cc
// translate_flags; pin and unpin are write operations. The vectors carry the
// OSD_CACHEPOOL feature bit 35 that a cache-pool session negotiates, because
// MOSDOp encodes its features in the front. They prove request bytes only, not
// tier state, lock mode or flush/evict results.
func TestCacheOperationsRetain21FreshNativeRequests(t *testing.T) {
	proof := loadRequestProof[operationProof](t, "cache-op")
	if len(proof.Fixtures) != 21 || proof.Commit != "7f793731f1b39eb4f465e960113d2363c311b964" || proof.Architecture != "x86_64" {
		t.Fatal("requires exactly 3 versions x 7 cache-operation shapes from the pinned amd64 SDK")
	}
	for _, version := range []uint16{6, 8, 9} {
		for _, shape := range cacheOpNativeShapes {
			name := fmt.Sprintf("cache-op-native-v%d-%s", version, shape.name)
			t.Run(name, func(t *testing.T) {
				f, ok := proof.Fixtures[name]
				if !ok || f.Version != version || f.Shape != shape.name {
					t.Fatal("native cache-operation inventory/identity differs")
				}
				header, front, middle, data := f.segments(t)
				msg, err := message.Decode([][]byte{header, front, middle, data})
				if err != nil || msg.Type != ceph.OSDOpMessage || uint16(msg.Version) != version || len(middle) != 0 || len(data) != 0 {
					t.Fatal("native cache request envelope differs", err)
				}
				flags := cephosd.FlagOnDisk | FlagReturnVec | shape.flags
				offset := nativeFlagsOffset(version)
				if f.Decoded.Features != ignoreCacheNativeFeatures[version] {
					t.Fatal("native vector must carry the negotiated cache-pool capability")
				}
				if f.Decoded.Flags != flags || uint64(binary.LittleEndian.Uint32(front[offset:])) != flags {
					t.Fatalf("native request flags %#x, want %#x", f.Decoded.Flags, flags)
				}
				if shape.write != (f.Decoded.MTime != 0 || f.Decoded.MTimeNanos != 0) {
					t.Fatal("native mutation mtime presence differs")
				}
				ops := f.Decoded.Operations
				if len(ops) != 1 || ops[0].Code != shape.code || ops[0].Flags != 0 || ops[0].PayloadLen != 0 || ops[0].Union != fmt.Sprintf("%056x", 0) || ops[0].Input != "" {
					t.Fatal("native cache operation union differs")
				}
				packed := binary.LittleEndian.AppendUint16(binary.LittleEndian.AppendUint16(nil, 1), shape.code)
				packed = append(packed, make([]byte, 4+28+4)...)
				if bytes.Count(front, packed) != 1 {
					t.Fatal("native wire op count/order/packed union differs")
				}
				r := cacheOpNativeRequest(shape.code, shape.write, shape.ignoreCache, shape.overlay, shape.skipLocks)
				features := ignoreCacheNativeFeatures[version]
				got, err := encodeNativeRequest(version, r, features, -1)
				if err != nil {
					t.Fatal(err)
				}
				// Both sides encode the negotiated cache-pool bit 35 in the front.
				got.Sequence, got.Transaction, got.AckSequence = 1, 77, 3
				if !bytes.Equal(got.Segments()[0], header) || !bytes.Equal(got.Front, front) || !bytes.Equal(got.Middle, middle) || !bytes.Equal(got.Data, data) {
					t.Fatal("Go header/front/middle/data differ from canonical fresh native request")
				}
			})
		}
	}
}
