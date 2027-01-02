package osd

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	client "github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	proto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
)

// The recorded request carries its original negotiated feature word.
// The peer predates primary overrides and versioned cluster shares.
const vectorObjecterFeatures = policy.OSDObjecterFeatures &^ (1<<ceph.FeatureServerReef | 1<<ceph.FeaturePGPool3 | 1<<ceph.FeatureOSDEnc)
const vectorClusterFeatures = policy.OSDClusterFeatures &^ (1<<ceph.FeatureServerReef | 1<<ceph.FeatureOSDMapEnc | 1<<ceph.FeatureOSDHashPSPool | 1<<ceph.FeatureCrushV2)

func objecterVectors(t *testing.T) map[string]map[string]any {
	data, err := os.ReadFile("../../internal/proto/osd/testdata/osd-objecter-native-provenance.json")
	if err != nil {
		t.Fatal(err)
	}
	var result struct {
		Fixtures map[string]map[string]any
		Objecter string `json:"objecter_features"`
		Cluster  string `json:"cluster_features"`
	}
	if err := json.Unmarshal(data, &result); err != nil {
		t.Fatal(err)
	}
	if result.Objecter != fmt.Sprintf("%x", vectorObjecterFeatures) || result.Cluster != fmt.Sprintf("%x", vectorClusterFeatures) {
		t.Fatal("native session masks differ")
	}
	return result.Fixtures
}

//spec:vector OSD daemon outgoing object operations
func TestOSDObjectRequestFlags(t *testing.T) {
	vectors := objecterVectors(t)
	for name, r := range map[string]ObjectRequest{
		"get":      {CopyGet: &cephosd.CopyGet{MaxBytes: 4096}},
		"continue": {Request: client.Request{Operations: []client.Operation{{Code: client.AssertVersion, Version: 13}}}, CopyGet: &cephosd.CopyGet{MaxBytes: 4096, Cursor: cephosd.CopyCursor{AttrComplete: true, DataOffset: 4096}}},
		"snaps":    {Request: client.Request{Operations: []client.Operation{{Code: client.ListSnapshots, ListSnapshots: client.ListSnapshotsInput{MaxOutputBytes: 4096}}}}},
		"call":     {Request: client.Request{Operations: []client.Operation{{Code: client.Call, Class: client.ClassInput{Class: "cls", Method: "get", Mode: client.CallRead, MaxOutputBytes: 4096}, Data: []byte("in")}}}},
		"delete":   {Request: client.Request{Operations: []client.Operation{{Code: client.Delete}}}},
		"flush":    {Request: client.Request{Operations: []client.Operation{{Code: client.CopyFrom, CopyFrom: client.CopyFromInput{SourceName: "source", SourcePool: 5, SourceVersion: 13, SourceIgnoreCache: true, SourceIgnoreOverlay: true, SourceCloneID: true}}}}, CopyFromFlush: true},
	} {
		t.Run(name, func(t *testing.T) {
			in := proto.Request{ClientInc: 7, Object: "obj", Locator: cephosd.Locator{Pool: 2, Hash: -1}, Hash: 0x1234abcd, MapEpoch: 11}
			if name == "delete" || name == "flush" {
				r.IgnoreOverlay = true
				in.EnforceSnapContext = true
				in.MTimeSeconds = 1700000000
				in.MTimeNanoseconds = 5
			}
			if err := r.check(); err != nil {
				t.Fatal(err)
			}
			for _, op := range r.Operations {
				in.Operations = append(in.Operations, osdConversions.RequestOperation(op))
			}
			r.adjust(&in)
			m, err := proto.EncodeRequest(in, vectorObjecterFeatures, 1<<20)
			if err != nil {
				t.Fatal(err)
			}
			v := vectors[name]
			if m.Version != 6 || m.CompatVersion != 3 || hex.EncodeToString(m.Front) != v["front_hex"] || hex.EncodeToString(m.Data) != v["data_hex"] {
				t.Fatalf("Go %x %x native %s %s", m.Front, m.Data, v["front_hex"], v["data_hex"])
			}
		})
	}
}

//spec:vector OSD daemon peering and replication messages
func TestOSDClusterMapNative(t *testing.T) {
	vectors := objecterVectors(t)
	share := MapShare{FSID: ceph.FSID{1}, OldestMap: 2, NewestMap: 12, IncrementalMaps: []cephmaps.OSDBlob{{Epoch: 10, Data: []byte("a")}, {Epoch: 11, Data: []byte("b")}}, FullMaps: []cephmaps.OSDBlob{{Epoch: 12, Data: []byte("full")}}}
	m, err := share.encode(policy.OSDClusterFeatures, 1<<20)
	if err != nil || hex.EncodeToString(m.Front) != vectors["opaque"]["data_hex"] {
		t.Fatalf("map %x %v", m.Front, err)
	}
	for _, name := range []string{"opaque", "reencoded"} {
		m.Front, err = hex.DecodeString(vectors[name]["data_hex"].(string))
		if err != nil {
			t.Fatal(err)
		}
		batch, err := decodeOSDMapBatch(m, 1<<20)
		if err != nil || batch.FSID != share.FSID || batch.NewestMap != 12 || len(batch.FullMaps) != 1 || batch.FullMaps[0].Epoch != 12 {
			t.Fatal(name, batch, err)
		}
	}
}
