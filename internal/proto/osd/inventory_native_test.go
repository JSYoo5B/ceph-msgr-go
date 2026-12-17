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
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// inventoryNativeShapes are the six implemented opcodes that no other
// retained native suite encodes (see tentacleOpcodes). The request flags
// follow the native librados callers: ISDIRTY reads, UNDIRTY, SET_REDIRECT
// and UNSET_MANIFEST write with an mtime, and the PG operations read with
// PGOP.
var inventoryNativeShapes = []struct {
	name  string
	code  uint16
	flags uint64
}{
	{"isdirty", ceph.OSDOpIsdirty, FlagRead},
	{"undirty", ceph.OSDOpUndirty, FlagWrite},
	{"set-redirect", ceph.OSDOpSetRedirect, FlagWrite},
	{"unset-manifest", ceph.OSDOpUnsetManifest, FlagWrite},
	{"pgnls-filter", ceph.OSDOpPGNLSFilter, FlagRead | flagPGOp},
	{"scrubls-objects", ceph.OSDOpScrubList, FlagRead | flagPGOp},
	{"scrubls-snapsets", ceph.OSDOpScrubList, FlagRead | flagPGOp},
}

type inventoryNativeProof struct {
	ignoreCacheNativeProof
	Loader   string                          `json:"loader_audit"`
	Fixtures map[string]cacheOpNativeFixture `json:"fixtures"`
}

// inventoryNativeRequest is the Go request with the logical input of one
// native shape, encoded in the given request version.
func inventoryNativeRequest(t *testing.T, version uint16, shape string) (message.Message, error) {
	t.Helper()
	features := tierOpFeatures[version]
	pg := PG{Pool: 7, Seed: 0x44}
	var filterInput wire.Encoder
	filterInput.String("_kx")
	filterInput.String("v")
	scrub := ScrubListRequest{ClientInc: 1, MapEpoch: 11, PG: pg, Interval: 9, Snapsets: shape == "scrubls-snapsets",
		StartAfter: cephosd.ScrubObject{Name: "o", Namespace: "n", Snap: 4}, MaxReturn: 5, MaxOutputBytes: 1024}
	listing := PGListRequest{ClientInc: 1, MapEpoch: 11, PG: pg, Namespace: "tenant", Count: 2, StartEpoch: 9,
		MaxOutputBytes: 512, Filter: &cephosd.PGListFilter{Name: "plain", Input: filterInput.Data}}
	switch shape {
	case "pgnls-filter":
		switch version {
		case 6:
			return EncodePGListRequest(listing, features, wire.DefaultLimit)
		case 8:
			return EncodePGListRequestV8(listing, features, wire.DefaultLimit)
		}
		return EncodePGListRequestV9(listing, features, wire.DefaultLimit)
	case "scrubls-objects", "scrubls-snapsets":
		switch version {
		case 6:
			return EncodeScrubListRequest(scrub, features, wire.DefaultLimit)
		case 8:
			return EncodeScrubListRequestV8(scrub, features, wire.DefaultLimit)
		}
		return EncodeScrubListRequestV9(scrub, features, wire.DefaultLimit)
	}
	r := Request{ClientInc: 1, MapEpoch: 11, Locator: cephosd.Locator{Pool: 7, Key: "route-key", Namespace: "tenant", Hash: -1},
		Object: "inventory-codec", Hash: 0x11223344}
	op := Operation{}
	switch shape {
	case "isdirty":
		op.Code = ceph.OSDOpIsdirty
	case "undirty":
		op.Code = ceph.OSDOpUndirty
	case "set-redirect":
		op = Operation{Code: ceph.OSDOpSetRedirect, CopyFrom: CopyFromInput{Object: "redirect-target",
			Locator: cephosd.Locator{Pool: 7, Key: "redirect-key", Namespace: "tenant", Hash: -1}, Version: 5}}
	case "unset-manifest":
		op.Code = ceph.OSDOpUnsetManifest
	default:
		t.Fatal("outside the closed inventory shapes")
	}
	r.Operations = []Operation{op}
	if shape != "isdirty" {
		r.MTimeSeconds, r.MTimeNanoseconds = 1700000000, 123456789
	}
	switch version {
	case 6:
		return EncodeRequest(r, features, wire.DefaultLimit)
	case 8:
		return EncodeRequestV8(RoutedRequest{Request: r, PG: pg, Shard: -1}, features, wire.DefaultLimit)
	}
	return EncodeRequestV9(RoutedRequest{Request: r, PG: pg, Shard: -1}, features, wire.DefaultLimit)
}

// TestInventoryOperationsRetainFreshNativeRequests compares the 21 requests
// of testdata/inventory-native-provenance.json (generator
// tools/osd_inventory_native_encoder.py, regenerated as described at
// TestIgnoreCacheMatches24FreshNativeRequests): ISDIRTY, UNDIRTY,
// SET_REDIRECT, UNSET_MANIFEST, PGNLS_FILTER and SCRUBLS (objects and
// snapsets) across v6, v8 and v9, each built by its native ObjectOperation
// helper (ceph/ceph/blob/v20.2.4/src/osdc/Objecter.h is_dirty, undirty,
// set_redirect, unset_manifest and pg_nls; src/osdc/Objecter.cc scrub_ls).
// They prove request bytes only, not dirty, manifest or scrub state, or any
// server result; the live results are the integration tests of each opcode.
func TestInventoryOperationsRetainFreshNativeRequests(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "inventory-native-provenance.json"))
	if err != nil {
		t.Fatal("requires actual fresh pinned native inventory evidence; no skip or Go-generated substitute", err)
	}
	var proof inventoryNativeProof
	if err := json.Unmarshal(raw, &proof); err != nil {
		t.Fatal(err)
	}
	if len(proof.Fixtures) != 3*len(inventoryNativeShapes) || proof.Commit != "7f793731f1b39eb4f465e960113d2363c311b964" || proof.Architecture != "x86_64" ||
		!proof.Canonical || !proof.Decoder || !proof.Header || proof.Execution.ExitCode == nil || *proof.Execution.ExitCode != 0 ||
		proof.Execution.ContainerExists == nil || *proof.Execution.ContainerExists {
		t.Fatal("requires exactly 3 versions x 7 inventory shapes from one successful, cleaned-up pinned amd64 build")
	}
	// The archive audit covers the shared IgnoreCache set and the out-of-line
	// producers the new helpers reach (Objecter.cc scrub_ls, scrub_ls_arg_t,
	// hobject_t and object_locator_t encoders) with their headers.
	audited := []string{"src/messages/MOSDOp.h", "src/osdc/Objecter.h", "src/include/rados.h",
		"src/include/ceph_features.h", "src/msg/Message.h", "src/msg/Message.cc",
		"src/msg/async/frames_v2.h", "src/common/tracer.h", "src/osdc/Objecter.cc",
		"src/common/scrub_types.h", "src/common/scrub_types.cc", "src/common/hobject.h",
		"src/common/hobject.cc", "src/osd/osd_types.h", "src/osd/osd_types.cc",
		"src/include/object.h", "src/include/rados/rados_types.hpp"}
	if len(proof.Sources) != len(audited) {
		t.Fatal("native proof source inventory differs from the audited set", len(proof.Sources))
	}
	for _, name := range audited {
		if len(proof.Sources[name]) != 64 {
			t.Fatal("native proof lacks the archive hash of", name)
		}
	}
	for name, want := range map[string]string{"osd_inventory_native_encoder.cc": proof.Wrapper, "osd_inventory_native_encoder.py": proof.Driver} {
		source, err := os.ReadFile(filepath.Join("..", "..", "..", "tools", name))
		if err != nil {
			t.Fatal(err)
		}
		if sum := sha256.Sum256(source); hex.EncodeToString(sum[:]) != want {
			t.Fatalf("native proof does not bind the committed %s", name)
		}
	}
	for _, version := range []uint16{6, 8, 9} {
		for _, shape := range inventoryNativeShapes {
			name := fmt.Sprintf("inventory-native-v%d-%s", version, shape.name)
			t.Run(name, func(t *testing.T) {
				f, ok := proof.Fixtures[name]
				if !ok || f.Version != version || f.Shape != shape.name {
					t.Fatal("native inventory identity differs")
				}
				header := ignoreCacheNativeBytes(t, f.Header, f.HeaderHash)
				front := ignoreCacheNativeBytes(t, f.Front, f.FrontHash)
				middle := ignoreCacheNativeBytes(t, f.Middle, f.MiddleHash)
				data := ignoreCacheNativeBytes(t, f.Data, f.DataHash)
				message, err := message.Decode([][]byte{header, front, middle, data})
				if err != nil || message.Type != ceph.OSDOpMessage || uint16(message.Version) != version || len(middle) != 0 {
					t.Fatal("native inventory request envelope differs", err)
				}
				features := tierOpFeatures[version]
				if f.Decoded.Features != features || features&FeatureCachePool != 0 {
					t.Fatal("native vector must carry the default features without the cache-pool capability")
				}
				flags := cephosd.FlagOnDisk | FlagReturnVec | shape.flags
				offset := 8
				if version != 6 {
					offset = 32
				}
				if f.Decoded.Flags != flags || uint64(binary.LittleEndian.Uint32(front[offset:])) != flags {
					t.Fatalf("native request flags %#x, want %#x", f.Decoded.Flags, flags)
				}
				if (shape.flags&FlagWrite != 0) != (f.Decoded.MTime != 0 || f.Decoded.MTimeNanos != 0) {
					t.Fatal("native mutation mtime presence differs")
				}
				ops := f.Decoded.Operations
				if len(ops) != 1 || ops[0].Code != shape.code || ops[0].Flags != 0 || int(ops[0].PayloadLen) != len(data) || ops[0].Input != hex.EncodeToString(data) {
					t.Fatal("native inventory operation differs")
				}
				got, err := inventoryNativeRequest(t, version, shape.name)
				if err != nil {
					t.Fatal(err)
				}
				got.Sequence, got.Transaction, got.AckSequence = 1, 77, 3
				if !bytes.Equal(got.Segments()[0], header) || !bytes.Equal(got.Front, front) || !bytes.Equal(got.Middle, middle) || !bytes.Equal(got.Data, data) {
					t.Fatal("Go header/front/middle/data differ from canonical fresh native request")
				}
			})
		}
	}
}
