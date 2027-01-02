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

type nativeMapExt struct {
	Commit  string             `json:"source_commit"`
	Object  string             `json:"object"`
	Code    int32              `json:"code"`
	Offset  uint64             `json:"offset"`
	Length  uint64             `json:"length"`
	Extents []cephosd.Extent   `json:"extents"`
	Full    []cephosd.Extent   `json:"native_full_extents"`
	Before  omapNativeSnapshot `json:"before"`
	After   omapNativeSnapshot `json:"after"`
	Exact   bool               `json:"native_same_range"`
	Scope   string             `json:"range_scope"`
}

func mapExtOracle(t *testing.T, ctx context.Context, name string, offset, length uint64) nativeMapExt {
	t.Helper()
	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	data, err := json.Marshal(map[string]any{"object": name, "offset": offset, "length": length})
	if err != nil {
		t.Fatal(err)
	}
	if err = testcluster.ControlDaemonInput(ctx, dir, "verify", "osd-mapext", "observe", testcluster.ControlInput{Name: "osd-mapext-input.json", Data: data}); err != nil {
		t.Fatal(err)
	}
	data, err = os.ReadFile(filepath.Join(dir, "osd-mapext-result.json"))
	if err != nil {
		t.Fatal(err)
	}
	var result nativeMapExt
	if err = json.Unmarshal(data, &result); err != nil {
		t.Fatal(err)
	}
	if result.Object != name || result.Offset != offset || result.Length != length || !testcluster.FixtureSource(result.Commit) || !reflect.DeepEqual(result.Before, result.After) {
		t.Fatal("native MAPEXT identity/state differs", result)
	}
	return result
}

// TestCephOSDMapExtIntegration compares dense and sparse full-object maps
// directly with native rados mapext. The CLI exposes only a full-object
// operation, so partial, EOF-clipped and beyond-EOF expectations are the
// intersection of that native full map with the requested range
// (native_same_range=false), not same-range native calls. Store-specific
// allocation layouts are kept as observed; no physical allocation claim
// follows from the logical map. An over-budget output fails only its own,
// separately authenticated connection while the original client keeps reading.
//
//scenario:covers CLIENT to OSD
func TestCephOSDMapExtIntegration(t *testing.T) {
	c, _, base, _ := osdFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 240*time.Second)
	defer cancel()
	prepared := false
	t.Cleanup(func() {
		if prepared {
			cleanup, stop := context.WithTimeout(context.Background(), 40*time.Second)
			defer stop()
			if !nativeOmapWrite(t, cleanup, base, "cleanup", omapWriteInput{}).Cleanup.Removed {
				t.Error("owned MAPEXT cleanup failed")
			}
		}
	})
	baseline := bytes.Repeat([]byte{0, 255, 65, 10}, 8)
	owned := nativeOmapWrite(t, ctx, base, "prepare", omapWriteInput{Seed: &omapWriteSeed{Baseline: baseline}, Reserve: 2})
	prepared = true
	if len(owned.Objects) != 3 || !bytes.Equal(owned.State.Data, baseline) {
		t.Fatal("native MAPEXT ownership/baseline missing")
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
	// granularity differs between BlueStore and MemStore; native mapext decides
	// the expected map for the active store.
	write := osd.Operation{Code: osd.Write, Offset: 8192, Length: 4, Data: []byte{0, 255, 66, 10}}
	if reply, err := connections[sparse].Request(ctx, osdObjectRequest(routes[sparse], write)); err != nil || reply.Flags&cephosd.FlagOnDisk == 0 {
		t.Fatal("owned sparse object write", reply, err)
	}
	type receipt struct {
		Name   string       `json:"name"`
		Native nativeMapExt `json:"native"`
		Go     osd.Reply    `json:"go_reply"`
	}
	var evidence []receipt
	defer func() {
		data, err := json.Marshal(evidence)
		if err == nil {
			err = testcluster.WritePublicEvidence(filepath.Join(os.Getenv("CEPH_MSGR_CONTROL_DIR"), "osd-mapext-results.json"), data)
		}
		if err != nil {
			t.Error(err)
		}
	}()
	for _, tc := range []struct {
		name, object   string
		offset, length uint64
	}{
		{name: "full native operation", object: main, offset: 0, length: ^uint64(0)},
		{name: "partial native map intersection", object: main, offset: 3, length: 7},
		{name: "EOF clipped extent", object: main, offset: 29, length: 100},
		{name: "beyond EOF empty", object: main, offset: 64, length: 1},
		{name: "sparse full native operation", object: sparse, offset: 0, length: ^uint64(0)},
		{name: "sparse range native map intersection", object: sparse, offset: 8190, length: 10},
		{name: "absent signed ENOENT", object: absent, offset: 0, length: ^uint64(0)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			native := mapExtOracle(t, ctx, tc.object, tc.offset, tc.length)
			op := osd.Operation{Code: osd.MapExt, Offset: tc.offset, Length: tc.length, MapExt: osd.MapExtInput{MaxOutputBytes: 4096}}
			reply, err := connections[tc.object].Request(ctx, osdObjectRequest(routes[tc.object], op))
			evidence = append(evidence, receipt{Name: tc.name, Native: native, Go: reply})
			if native.Code < 0 {
				var server *osd.Error
				if !errors.As(err, &server) || server.Code != native.Code || reply.Code != native.Code || len(reply.RawData) != 0 {
					t.Fatal("native MAPEXT server error differs", native, reply, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			got := reply.Operations[0]
			if reply.Code != 0 || got.Result != 0 || got.Offset != tc.offset || got.Length != tc.length || !reflect.DeepEqual(got.Extents, native.Extents) || reply.UserVersion != native.Before.Version {
				t.Fatal("native map/range/version differs", got, native)
			}
			expected := make([]byte, 4+16*len(native.Extents))
			binary.LittleEndian.PutUint32(expected, uint32(len(native.Extents)))
			for i, e := range native.Extents {
				binary.LittleEndian.PutUint64(expected[4+i*16:], e.Offset)
				binary.LittleEndian.PutUint64(expected[12+i*16:], e.Length)
			}
			if !bytes.Equal(got.Data, expected) || !bytes.Equal(reply.RawData, expected) {
				t.Fatal("raw encoded native extent map differs")
			}
			if native.Exact != (tc.offset == 0 && tc.length == ^uint64(0)) {
				t.Fatal("native exact/model scope mislabeled")
			}
			after := mapExtOracle(t, ctx, tc.object, tc.offset, tc.length)
			if !reflect.DeepEqual(after.After, native.Before) {
				t.Fatal("Go MAPEXT altered bytes/mtime/version")
			}
			t.Logf("%s: %d extents, raw=%d bytes, native scope=%s", tc.name, len(got.Extents), len(got.Data), native.Scope)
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
		op := osd.Operation{Code: osd.MapExt, Length: ^uint64(0), MapExt: osd.MapExtInput{MaxOutputBytes: 4}}
		reply, err := limited.Request(ctx, osdObjectRequest(routes[main], op))
		var unknown *messenger.OutcomeUnknownError
		if !errors.As(err, &unknown) || reply.Submission.Transaction == 0 || len(reply.RawData) <= 4 {
			t.Fatal("MAPEXT budget did not preserve submitted reply", reply, err)
		}
		op.MapExt.MaxOutputBytes = 4096
		if _, err := connections[main].Request(ctx, osdObjectRequest(routes[main], op)); err != nil {
			t.Fatal("independent connection damaged", err)
		}
	})
}
