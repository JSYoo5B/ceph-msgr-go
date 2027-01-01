package osd

import (
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

func cachePoolEncode(version int, r RoutedRequest, cacheFeature bool) (message.Message, error) {
	features := oracleFeatures
	if cacheFeature {
		features |= FeatureCachePool
	}
	if version >= 8 {
		features |= featureNewOSDOp | featureResendOnSplitMask
	}
	if version == 9 {
		features |= featureServerSquidMask
	}
	return encodeRoutedVersion(uint16(version), r, features, 4096)
}

func cachePoolInput(op Operation) RoutedRequest {
	r := nativeV8Request("read")
	r.Operations = []Operation{op}
	r.IgnoreCache = true
	return r
}

func TestCachePoolFlagsRequireCapabilityAndKeepWireProfile(t *testing.T) {
	for _, version := range []int{6, 8, 9} {
		for _, op := range []Operation{{Code: ceph.OSDOpStat}, {Code: ceph.OSDOpRead, Length: 2}, {Code: ceph.OSDOpWriteFull, Length: 2, Data: []byte{0, 255}}, {Code: ceph.OSDOpDelete}} {
			t.Run(fmt.Sprintf("v%d/op%x", version, op.Code), func(t *testing.T) {
				r := cachePoolInput(op)
				if _, err := cachePoolEncode(version, r, false); !errors.Is(err, ErrFeatures) {
					t.Fatal("flag without negotiated feature", err)
				}
				got, err := cachePoolEncode(version, r, true)
				if err != nil {
					t.Fatal(err)
				}
				r.IgnoreCache = false
				plain, err := cachePoolEncode(version, r, true)
				if err != nil {
					t.Fatal(err)
				}
				old, err := cachePoolEncode(version, r, false)
				if err != nil {
					t.Fatal(err)
				}
				offset := nativeFlagsOffset(uint16(version))
				flags := binary.LittleEndian.Uint32(got.Front[offset:])
				want := binary.LittleEndian.Uint32(plain.Front[offset:]) | uint32(FlagIgnoreCache)
				if flags != want || got.Version != plain.Version || got.CompatVersion != plain.CompatVersion || string(got.Data) != string(plain.Data) {
					t.Fatal("cache bypass changed envelope/data or unrelated flags")
				}
				// v8/v9 append negotiated features at the end; outside that field,
				// enabling the capability alone must not set IGNORE_CACHE.
				if binary.LittleEndian.Uint32(old.Front[offset:]) != binary.LittleEndian.Uint32(plain.Front[offset:]) {
					t.Fatal("feature opt-in implicitly changed request flags")
				}
			})
		}
	}
}

func TestIgnoreCacheRejectsSnapshotVectorIndependentlyOfSequence(t *testing.T) {
	r := cachePoolInput(Operation{Code: ceph.OSDOpWriteFull, Length: 2, Data: []byte("ok")})
	if err := ValidateIgnoreCache(r.Request, oracleFeatures|FeatureCachePool); err != nil {
		t.Fatal(err)
	}
	// Check the cache rule directly, before generic snap-context validation.
	r.Snaps = []uint64{1}
	if err := ValidateIgnoreCache(r.Request, oracleFeatures|FeatureCachePool); !errors.Is(err, ErrRequest) {
		t.Fatal("snapshot vector without sequence", err)
	}
}

func TestCachePoolFlagsRejectUnsupportedCombinationsEveryEncoder(t *testing.T) {
	edits := map[string]func(*RoutedRequest){
		"compound": func(r *RoutedRequest) { r.Operations = append(r.Operations, Operation{Code: ceph.OSDOpStat}) },
		"opcode": func(r *RoutedRequest) {
			r.Operations[0] = Operation{Code: ceph.OSDOpAppend, Length: 2, Data: []byte("ok")}
		},
		"snapshot": func(r *RoutedRequest) { r.ReadSnap = 1 }, "snap-seq": func(r *RoutedRequest) { r.SnapSeq = 1 },
		"enforce-snap-context": func(r *RoutedRequest) { r.EnforceSnapContext = true },
		"snap-context":         func(r *RoutedRequest) { r.SnapSeq, r.Snaps = 1, []uint64{1} }, "order-snap": func(r *RoutedRequest) { r.OrderSnap = true },
		"balance": func(r *RoutedRequest) { r.BalanceReads = true }, "localize": func(r *RoutedRequest) { r.LocalizeReads = true },
		"skip-locks": func(r *RoutedRequest) { r.SkipRWLocks = true }, "redirect": func(r *RoutedRequest) { r.IgnoreRedirect = true },
		"rw-order": func(r *RoutedRequest) { r.OrderReadsWrites = true }, "retry": func(r *RoutedRequest) { r.RetryAttempt = 1 },
		"opflags":       func(r *RoutedRequest) { r.Operations[0].Flags = OpFadviseNoCache },
		"truncate-size": func(r *RoutedRequest) { r.Operations[0].TruncateSize = 1 },
		"truncate-seq":  func(r *RoutedRequest) { r.Operations[0].TruncateSequence = 1 },
	}
	for _, version := range []int{6, 8, 9} {
		for name, edit := range edits {
			t.Run(fmt.Sprintf("v%d/%s", version, name), func(t *testing.T) {
				r := cachePoolInput(Operation{Code: ceph.OSDOpRead, Length: 2})
				if name == "snap-seq" || name == "snap-context" {
					r = cachePoolInput(Operation{Code: ceph.OSDOpWriteFull, Length: 2, Data: []byte("ok")})
				}
				if _, err := cachePoolEncode(version, r, true); err != nil {
					t.Fatal("valid cache request", err)
				}
				edit(&r)
				want := ErrRequest
				if name == "opcode" {
					want = cephosd.ErrOperation
				}
				if err := ValidateIgnoreCache(r.Request, oracleFeatures|FeatureCachePool); !errors.Is(err, want) {
					t.Fatalf("cache rule returned %v, want %v", err, want)
				}
				if _, err := cachePoolEncode(version, r, true); !errors.Is(err, want) {
					t.Fatalf("encoder returned %v, want %v", err, want)
				}
			})
		}
	}
	for _, version := range []int{8, 9} {
		r := cachePoolInput(Operation{Code: ceph.OSDOpStat})
		r.Shard = 0
		if _, err := cachePoolEncode(version, r, true); !errors.Is(err, ErrRequest) {
			t.Fatal("cache bypass accepted an EC shard", version, err)
		}
	}
	for _, version := range []int{6, 8, 9} {
		r := cachePoolInput(Operation{Code: ceph.OSDOpStat})
		r.ReadSnap = cephosd.NoSnap
		if _, err := cachePoolEncode(version, r, true); err != nil {
			t.Fatal("explicit head refused", version, err)
		}
	}
}
