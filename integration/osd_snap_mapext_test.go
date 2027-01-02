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
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

func allZero(b []byte) bool { return bytes.Equal(b, make([]byte, len(b))) }

type nativeMapExtRange struct {
	Commit         string              `json:"source_commit"`
	Object         string              `json:"object"`
	Code           int32               `json:"code"`
	APICode        int32               `json:"native_api_code"`
	Offset         uint64              `json:"offset"`
	Length         uint64              `json:"length"`
	Snap           *uint64             `json:"snap"`
	Extents        []cephosd.Extent    `json:"extents"`
	Before         nativeXattrSnapshot `json:"before"`
	After          nativeXattrSnapshot `json:"after"`
	SelectedBefore nativeXattrSnapshot `json:"selected_before"`
	SelectedAfter  nativeXattrSnapshot `json:"selected_after"`
	Version        uint64              `json:"version"`
	VersionSource  string              `json:"version_source"`
	Exact          bool                `json:"native_same_range"`
}

func mapExtRangeOracle(t *testing.T, ctx context.Context, object string, offset, length, snap uint64) nativeMapExtRange {
	t.Helper()
	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	fields := map[string]any{"object": object, "offset": offset, "length": length}
	if snap != 0 {
		fields["snap"] = snap
	}
	data, err := json.Marshal(fields)
	if err != nil {
		t.Fatal(err)
	}
	if err := testcluster.ControlDaemonInput(ctx, dir, "verify", "osd-mapext-range", "observe", testcluster.ControlInput{Name: "osd-mapext-range-input.json", Data: data}); err != nil {
		t.Fatal(err)
	}
	data, err = os.ReadFile(filepath.Join(dir, "osd-mapext-range-result.json"))
	if err != nil {
		t.Fatal(err)
	}
	var r nativeMapExtRange
	if err := json.Unmarshal(data, &r); err != nil {
		t.Fatal(err)
	}
	if !testcluster.FixtureSource(r.Commit) || r.Object != object || r.Offset != offset || r.Length != length || (r.Snap == nil) != (snap == 0) || r.Snap != nil && *r.Snap != snap || !r.Exact || r.VersionSource != "independent selected-snapshot stat2" || !reflect.DeepEqual(r.Before, r.After) || !reflect.DeepEqual(r.SelectedBefore, r.SelectedAfter) || r.Code >= 0 && int(r.APICode) != len(r.Extents) || r.Code < 0 && r.APICode != r.Code {
		t.Fatal("independent native exact-range identity/state differs", r)
	}
	return r
}

// TestCephOSDSnapshotMapExtIntegration compares Go MAPEXT at an optional read
// snap with a test-only C++ helper calling IoCtx::mapext at exactly the same
// offset, length and snap. The native success code is an extent count,
// normalized to zero for comparison with the Go aggregate; IoCtx::mapext does
// not update get_last_version, so version evidence is an independent STAT2 of
// the selected snapshot. Extent count, order, boundaries, signed errors and
// the raw map are compared; the map is the store's logical allocation, not
// physical usage. Without the staged helper the test checks extent coverage against
// the seeded data and the raw map against the decoded extents. Not verified: EC and compounds.
//
//scenario:covers CLIENT to OSD
func TestCephOSDSnapshotMapExtIntegration(t *testing.T) {
	compare := cppComparison(t, "CEPH_MSGR_NATIVE_MAPEXT_ORACLE")
	c, _, base, _ := osdFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 360*time.Second)
	defer cancel()
	prepared := false
	t.Cleanup(func() {
		if prepared {
			cleanupSnapOracle(t, base)
		}
	})
	baseline := []byte("unchanged-0123456")
	owned := nativeOmapWrite(t, ctx, base, "prepare", omapWriteInput{Seed: &omapWriteSeed{Baseline: baseline}, Reserve: 3})
	prepared = true
	if owned.SeedCode == nil || *owned.SeedCode != 0 || len(owned.Objects) != 4 {
		t.Fatal("native MAPEXT snapshot ownership missing")
	}
	y, x, z, w := owned.Objects[0], owned.Objects[1], owned.Objects[2], owned.Objects[3]
	snaps := nativeSnapCreate(t, ctx, base, 2)
	s1, s2 := snaps[0], snaps[1]
	write := func(object string, snapc snapOracleContext, actions ...snapOracleAction) {
		t.Helper()
		r := nativeSnapWrite(t, ctx, base, object, nil, snapc, false, omapWriteMTime{Seconds: 1760200500, Nanos: 123}, actions...)
		if r.SnapContext == nil || r.SnapContext.Code != 0 || r.Aggregate == nil || *r.Aggregate != 0 {
			t.Fatal("native snapshot setup write failed", r)
		}
	}
	// The selected clone has a hole; later head data and size differ. Store
	// allocation granularity is decided by the native exact-range operation.
	oldX := make([]byte, 20<<10)
	copy(oldX, bytes.Repeat([]byte{0, 255, 1, 128}, 1<<10))
	copy(oldX[16<<10:], bytes.Repeat([]byte{'t', 'a', 'i', 'l'}, 1<<10))
	oldW := bytes.Repeat([]byte("deleted-tail"), 1<<10)
	newX := bytes.Repeat([]byte("head-123"), 4<<10)
	newZ := []byte("new-only")
	write(x, snapOracleContext{}, snapWrite(0, oldX[:4<<10]), snapWrite(16<<10, oldX[16<<10:]))
	write(w, snapOracleContext{}, snapWriteFull(oldW))
	c1 := snapOracleContext{Seq: s1, Snaps: []uint64{s1}}
	write(x, c1, snapWriteFull(newX))
	write(z, c1, snapWriteFull(newZ))
	write(w, c1, snapDelete())
	for _, object := range []string{x, y, z, w} {
		listing := nativeListSnaps(t, ctx, base, object)
		t.Logf("native listsnaps %s: %s", object, listing.JSON)
	}
	routes := map[string]osdFixtureOracle{}
	connections := map[int32]*osd.Connection{}
	defer func() {
		for _, connection := range connections {
			_ = connection.Close()
		}
	}()
	for _, object := range []string{x, y, z, w} {
		route := nativeMutation(t, ctx, map[string]any{"compare": false, "placement": true, "object": object, "namespace": ""}).Placement
		if route.Name != object || route.Pool != base.Pool || route.ID < 0 || route.Address == "" {
			t.Fatal("explicit placement differs", route)
		}
		routes[object] = route
		if connections[route.ID] == nil {
			connections[route.ID] = mutationConnection(t, c, ctx, route)
		}
	}
	type step struct {
		Name   string             `json:"name"`
		Native *nativeMapExtRange `json:"native,omitempty"`
		Go     osd.Reply          `json:"go"`
		After  *nativeMapExtRange `json:"after_go,omitempty"`
	}
	var evidence []step
	defer func() {
		data, err := json.Marshal(evidence)
		if err == nil && len(data) <= 8<<20 {
			err = testcluster.WritePublicEvidence(filepath.Join(os.Getenv("CEPH_MSGR_CONTROL_DIR"), "osd-snap-mapext-results.json"), data)
		} else if err == nil {
			err = errors.New("snapshot MAPEXT evidence exceeds limit")
		}
		if err != nil {
			t.Error(err)
		}
	}()
	for _, tc := range []struct {
		name, object         string
		snap, offset, length uint64
		selected             []byte
	}{
		{name: "clone full exact range", object: x, snap: s1, offset: 0, length: ^uint64(0), selected: oldX},
		{name: "clone range crosses hole", object: x, snap: s1, offset: 2 << 10, length: 16 << 10, selected: oldX},
		{name: "clone hole only", object: x, snap: s1, offset: 6 << 10, length: 4 << 10, selected: oldX},
		{name: "clone EOF clipped", object: x, snap: s1, offset: 18 << 10, length: 16 << 10, selected: oldX},
		{name: "clone exact EOF", object: x, snap: s1, offset: 20 << 10, length: 4 << 10, selected: oldX},
		{name: "past clone EOF inside head", object: x, snap: s1, offset: 24 << 10, length: 4 << 10, selected: oldX},
		{name: "head of cloned object", object: x, snap: 0, offset: 0, length: ^uint64(0), selected: newX},
		{name: "later snap resolves head", object: x, snap: s2, offset: 0, length: ^uint64(0), selected: newX},
		{name: "above sequence resolves head", object: x, snap: s2 + 1000, offset: 0, length: ^uint64(0), selected: newX},
		{name: "unchanged snapshot uses head", object: y, snap: s1, offset: 0, length: ^uint64(0), selected: baseline},
		{name: "unchanged head", object: y, snap: 0, offset: 0, length: ^uint64(0), selected: baseline},
		{name: "created after snapshot", object: z, snap: s1, offset: 0, length: ^uint64(0), selected: nil},
		{name: "created object later snapshot", object: z, snap: s2, offset: 0, length: ^uint64(0), selected: newZ},
		{name: "deleted head retained clone", object: w, snap: s1, offset: 0, length: ^uint64(0), selected: oldW},
		{name: "deleted head clone partial", object: w, snap: s1, offset: 2 << 10, length: 4 << 10, selected: oldW},
		{name: "deleted head read", object: w, snap: 0, offset: 0, length: ^uint64(0), selected: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var native *nativeMapExtRange
			if compare {
				result := mapExtRangeOracle(t, ctx, tc.object, tc.offset, tc.length, tc.snap)
				native = &result
			}
			wantCode := int32(0)
			if tc.selected == nil {
				wantCode = -2
			}
			if compare && (native.Code != wantCode || !bytes.Equal(native.SelectedBefore.Data, tc.selected) || (native.SelectedBefore.Code == -2) != (tc.selected == nil)) {
				t.Fatal("native clone/head selection differs from setup model", native)
			}
			route := routes[tc.object]
			req := osdObjectRequest(route, osd.Operation{Code: osd.MapExt, Offset: tc.offset, Length: tc.length, MapExt: osd.MapExtInput{MaxOutputBytes: 4096}})
			req.ReadSnapshot = tc.snap
			reply, err := connections[route.ID].Request(ctx, req)
			evidence = append(evidence, step{Name: tc.name, Native: native, Go: reply, After: nil})
			if wantCode < 0 {
				var server *osd.Error
				if !errors.As(err, &server) || server.Code != wantCode || reply.Code != wantCode || len(reply.RawData) != 0 {
					t.Fatal("snapshot MAPEXT error differs", native, reply, err)
				}
			} else {
				if err != nil || reply.Code != 0 || len(reply.Operations) != 1 {
					t.Fatal("snapshot MAPEXT failed", reply, err)
				}
				op := reply.Operations[0]
				if op.Result != 0 || op.Offset != tc.offset || op.Length != tc.length || reply.UserVersion == 0 || compare && (!reflect.DeepEqual(op.Extents, native.Extents) || reply.UserVersion != native.Version) {
					t.Fatal("exact native map/range/stat2 version differs", reply, native)
				}
				end := min(uint64(len(tc.selected)), tc.offset+min(tc.length, ^uint64(0)-tc.offset))
				cursor := min(tc.offset, end)
				for _, e := range op.Extents {
					if e.Offset < cursor || e.Offset > end || e.Length == 0 || e.Length > end-e.Offset || !allZero(tc.selected[cursor:e.Offset]) {
						t.Fatal("invalid MAPEXT coverage", op.Extents)
					}
					cursor = e.Offset + e.Length
				}
				if !allZero(tc.selected[cursor:end]) {
					t.Fatal("MAPEXT omitted allocated data", op.Extents)
				}
				raw := make([]byte, 4+16*len(op.Extents))
				binary.LittleEndian.PutUint32(raw, uint32(len(op.Extents)))
				for i, extent := range op.Extents {
					binary.LittleEndian.PutUint64(raw[4+16*i:], extent.Offset)
					binary.LittleEndian.PutUint64(raw[12+16*i:], extent.Length)
				}
				if !bytes.Equal(op.Data, raw) || !bytes.Equal(reply.RawData, raw) {
					t.Fatal("raw native map bytes differ")
				}
			}
			if reply.Transaction == 0 || reply.Submission.Transaction != reply.Transaction || reply.GlobalID == 0 || reply.Object != tc.object || reply.PG.Seed != route.Hash || reply.MapEpoch < route.Epoch {
				t.Fatal("snapshot MAPEXT identity differs", reply)
			}
			if compare {
				after := mapExtRangeOracle(t, ctx, tc.object, tc.offset, tc.length, tc.snap)
				evidence[len(evidence)-1].After = &after
				if !reflect.DeepEqual(native.Before, after.Before) || !reflect.DeepEqual(native.After, after.After) || !reflect.DeepEqual(native.SelectedBefore, after.SelectedBefore) || !reflect.DeepEqual(native.SelectedAfter, after.SelectedAfter) || native.Code != after.Code || !reflect.DeepEqual(native.Extents, after.Extents) {
					t.Fatal("Go MAPEXT changed native head or selected state", native, after)
				}
			}
		})
		if t.Failed() {
			return
		}
	}
}
