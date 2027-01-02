package integration_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func cppComparison(t *testing.T, marker string) bool {
	t.Helper()
	if os.Getenv(marker) == "1" {
		return true
	}
	t.Logf("C++ comparison omitted: no matching client staged for %s", marker)
	return false
}

type nativeSparseRead struct {
	Commit  string             `json:"source_commit"`
	Object  string             `json:"object"`
	Code    int32              `json:"code"`
	Offset  uint64             `json:"offset"`
	Length  uint64             `json:"length"`
	Snap    *uint64            `json:"snap"`
	Extents []cephosd.Extent   `json:"extents"`
	Data    []byte             `json:"data"`
	Version uint64             `json:"version"`
	Before  omapNativeSnapshot `json:"before"`
	After   omapNativeSnapshot `json:"after"`
	Exact   bool               `json:"native_same_range"`
}

func sparseReadOracle(t *testing.T, ctx context.Context, name string, offset, length uint64) nativeSparseRead {
	t.Helper()
	return sparseReadOracleAt(t, ctx, name, offset, length, 0)
}

// sparseReadOracleAt runs the native IoCtx::sparse_read at read snap id snap
// (IoCtx::snap_set_read), or at the head when snap is 0.
func sparseReadOracleAt(t *testing.T, ctx context.Context, name string, offset, length, snap uint64) nativeSparseRead {
	t.Helper()
	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	input := map[string]any{"object": name, "offset": offset, "length": length}
	if snap != 0 {
		input["snap"] = snap
	}
	data, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	if err = testcluster.ControlDaemonInput(ctx, dir, "verify", "osd-sparse-read", "observe", testcluster.ControlInput{Name: "osd-sparse-read-input.json", Data: data}); err != nil {
		t.Fatal(err)
	}
	data, err = os.ReadFile(filepath.Join(dir, "osd-sparse-read-result.json"))
	if err != nil {
		t.Fatal(err)
	}
	var result nativeSparseRead
	if err = json.Unmarshal(data, &result); err != nil {
		t.Fatal(err)
	}
	if result.Object != name || result.Offset != offset || result.Length != length || (result.Snap == nil) != (snap == 0) || result.Snap != nil && *result.Snap != snap ||
		!testcluster.FixtureSource(result.Commit) || !reflect.DeepEqual(result.Before, result.After) {
		t.Fatal("native SPARSE_READ identity/state differs", result)
	}
	return result
}

// TestCephOSDSparseReadIntegration compares Go SPARSE_READ for the exact
// submitted offset and length with public native C++ IoCtx::sparse_read:
// dense, full and partial reads, clipped and exact EOF, past EOF, sparse
// ranges and holes, ENOENT, and an isolated output-budget failure. The native
// success result is an extent count, whereas the Go per-operation result is
// zero. Object bytes, nanosecond mtime, xattrs and version are observed before
// and after. BlueStore and MemStore allocation layouts are compared as
// observed, not normalized into one layout. The comparison needs the optional
// native helper and skips without it.
//
//scenario:covers CLIENT to OSD
func TestCephOSDSparseReadIntegration(t *testing.T) {
	compare := cppComparison(t, "CEPH_MSGR_NATIVE_SPARSE_READ_ORACLE")
	c, _, base, _ := osdFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 240*time.Second)
	defer cancel()
	prepared := false
	t.Cleanup(func() {
		if prepared {
			cleanup, stop := context.WithTimeout(context.Background(), 40*time.Second)
			defer stop()
			if !nativeOmapWrite(t, cleanup, base, "cleanup", omapWriteInput{}).Cleanup.Removed {
				t.Error("owned SPARSE_READ cleanup failed")
			}
		}
	})
	baseline := bytes.Repeat([]byte{0, 255, 65, 10}, 8)
	owned := nativeOmapWrite(t, ctx, base, "prepare", omapWriteInput{Seed: &omapWriteSeed{Baseline: baseline}, Reserve: 2})
	prepared = true
	if len(owned.Objects) != 3 || !bytes.Equal(owned.State.Data, baseline) {
		t.Fatal("native SPARSE_READ ownership/baseline missing")
	}
	main, sparse, absent := owned.Objects[0], owned.Objects[1], owned.Objects[2]
	routes := map[string]osdFixtureOracle{}
	connections := map[string]*osd.Connection{}
	defer func() {
		for _, connection := range connections {
			_ = connection.Close()
		}
	}()
	for _, name := range owned.Objects {
		route := nativeMutation(t, ctx, map[string]any{"compare": false, "placement": true, "object": name, "namespace": ""}).Placement
		routes[name] = route
		connections[name] = mutationConnection(t, c, ctx, route)
	}
	// Explicit consumer-side writes create an owned sparse object. Allocation
	// granularity differs between BlueStore and MemStore; native sparse-read decides
	// the expected map for the active store.
	write := osd.Operation{Code: osd.Write, Offset: 8192, Length: 4, Data: []byte{0, 255, 66, 10}}
	if reply, err := connections[sparse].Request(ctx, osdObjectRequest(routes[sparse], write)); err != nil || reply.Flags&cephosd.FlagOnDisk == 0 {
		t.Fatal("owned sparse object write", reply, err)
	}
	type receipt struct {
		Name   string            `json:"name"`
		Native *nativeSparseRead `json:"native,omitempty"`
		Go     osd.Reply         `json:"go_reply"`
	}
	var evidence []receipt
	defer func() {
		data, err := json.Marshal(evidence)
		if err == nil {
			err = testcluster.WritePublicEvidence(filepath.Join(os.Getenv("CEPH_MSGR_CONTROL_DIR"), "osd-sparse-read-results.json"), data)
		}
		if err != nil {
			t.Error(err)
		}
	}()
	for _, tc := range []struct {
		name, object   string
		offset, length uint64
	}{
		{name: "dense full native operation", object: main, offset: 0, length: 32},
		{name: "partial native map intersection", object: main, offset: 3, length: 7},
		{name: "EOF clipped extent", object: main, offset: 29, length: 100},
		{name: "beyond EOF empty", object: main, offset: 64, length: 1},
		{name: "sparse full native operation", object: sparse, offset: 0, length: 8196},
		{name: "sparse range native map intersection", object: sparse, offset: 8190, length: 10},
		{name: "sparse hole only", object: sparse, offset: 4096, length: 16},
		{name: "exact EOF", object: main, offset: 32, length: 16},
		{name: "absent signed ENOENT", object: absent, offset: 0, length: 16},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var native *nativeSparseRead
			if compare {
				result := sparseReadOracle(t, ctx, tc.object, tc.offset, tc.length)
				native = &result
			}
			op := osd.Operation{Code: osd.SparseRead, Offset: tc.offset, Length: tc.length, SparseRead: osd.SparseReadInput{MaxOutputBytes: 32768}}
			reply, err := connections[tc.object].Request(ctx, osdObjectRequest(routes[tc.object], op))
			evidence = append(evidence, receipt{Name: tc.name, Native: native, Go: reply})
			exists := tc.object != absent
			want := baseline
			if tc.object == sparse {
				want = append(make([]byte, 8192), write.Data...)
			}
			want = want[min(tc.offset, uint64(len(want))):min(tc.offset+tc.length, uint64(len(want)))]
			if !exists {
				var server *osd.Error
				if !errors.As(err, &server) || server.Code != -2 || reply.Code != -2 || compare && native.Code != -2 || len(reply.RawData) != 0 {
					t.Fatal("native SPARSE_READ server error differs", native, reply, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(reply.Operations) != 1 {
				t.Fatal("missing sparse result", reply)
			}
			got := reply.Operations[0]
			if reply.Code != 0 || got.Result != 0 || got.Offset != tc.offset || got.Length != uint64(len(got.SparseRead.Data)) || reply.UserVersion == 0 {
				t.Fatal("sparse read result", reply)
			}
			if compare && (!reflect.DeepEqual(got.SparseRead.Extents, native.Extents) || !bytes.Equal(got.SparseRead.Data, native.Data) || reply.UserVersion != native.Before.Version || native.Version != native.Before.Version || native.Code != int32(len(native.Extents))) {
				t.Fatal("native map/range/version differs", got, native)
			}
			expanded, err := rbdExpandSparse(got.SparseRead.Extents, got.SparseRead.Data, tc.offset, uint64(len(want)))
			if err != nil || !bytes.Equal(expanded, want) {
				t.Fatal("sparse data differs from seed", err)
			}
			expected := make([]byte, 8+16*len(got.SparseRead.Extents)+len(got.SparseRead.Data))
			binary.LittleEndian.PutUint32(expected, uint32(len(got.SparseRead.Extents)))
			for i, e := range got.SparseRead.Extents {
				binary.LittleEndian.PutUint64(expected[4+i*16:], e.Offset)
				binary.LittleEndian.PutUint64(expected[12+i*16:], e.Length)
			}
			binary.LittleEndian.PutUint32(expected[4+16*len(got.SparseRead.Extents):], uint32(len(got.SparseRead.Data)))
			copy(expected[8+16*len(got.SparseRead.Extents):], got.SparseRead.Data)
			if !bytes.Equal(got.Data, expected) || !bytes.Equal(reply.RawData, expected) {
				t.Fatal("raw encoded native extent map differs")
			}
			if compare && !native.Exact {
				t.Fatal("native exact/model scope mislabeled")
			}
			if compare {
				after := sparseReadOracle(t, ctx, tc.object, tc.offset, tc.length)
				if !reflect.DeepEqual(after.After, native.Before) {
					t.Fatal("Go SPARSE_READ altered bytes/mtime/version")
				}
			}
			t.Logf("%s: %d extents, %d sparse bytes, raw=%d bytes", tc.name, len(got.SparseRead.Extents), len(got.SparseRead.Data), len(got.Data))
		})
	}
	t.Run("local output budget invalidates only its connection", func(t *testing.T) {
		// osd.Open reuses an existing handle for the same OSD on one client.
		// A separately authenticated client supplies an independent session.
		options := integrationOptions(t)
		options.EnableOSD = true
		independent, err := control.Dial(ctx, options)
		if err != nil {
			t.Fatal(err)
		}
		defer cleanuptest.Close(independent)
		limited := mutationConnection(t, independent, ctx, routes[main])
		defer cleanuptest.Close(limited)
		op := osd.Operation{Code: osd.SparseRead, Length: 32, SparseRead: osd.SparseReadInput{MaxOutputBytes: 8}}
		reply, err := limited.Request(ctx, osdObjectRequest(routes[main], op))
		var unknown *messenger.OutcomeUnknownError
		if !errors.As(err, &unknown) || reply.Submission.Transaction == 0 || len(reply.RawData) <= 8 {
			t.Fatal("SPARSE_READ budget did not preserve submitted reply", reply, err)
		}
		op.SparseRead.MaxOutputBytes = 32768
		if _, err := connections[main].Request(ctx, osdObjectRequest(routes[main], op)); err != nil {
			t.Fatal("independent connection damaged", err)
		}
	})
}
