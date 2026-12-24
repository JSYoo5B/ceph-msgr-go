package mgr

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemoncore"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

// TestMgrMonitorNativePublications checks the raw map blobs emitted before
// MOSDMap encoding, including per-pool weights and pg_upmap_items. The MON
// protocol tests verify provenance and both directions of commands and KV.
//
//spec:vector MGR daemon MON channel
func TestMgrMonitorNativePublications(t *testing.T) {
	var proof struct {
		Features map[string]string         `json:"session_features"`
		Fixtures map[string]map[string]any `json:"fixtures"`
	}
	data, err := os.ReadFile("../../internal/proto/mon/testdata/mon-session-native-provenance.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &proof); err != nil {
		t.Fatal(err)
	}
	if proof.Features["mgr_mon"] != fmt.Sprintf("0x%016x", policy.MgrMonFeatures&^(1<<ceph.FeatureServerUmbrella)) {
		t.Fatal("wrong MGR mask")
	}
	h := roleView{admission: &daemoncore.Admission{Generation: 1, MaxFrameSize: 1 << 20}}
	for _, name := range []string{"log-push-mgr", "osdmap-mgr", "kv-full", "kv-incremental", "kv-deletion", "kv-empty"} {
		v := proof.Fixtures[name]
		part := func(field string) []byte {
			text, _ := v[field+"_hex"].(string)
			return prototest.Hex(t, text)
		}
		m, err := message.Decode([][]byte{part("header")})
		if err != nil {
			t.Fatal(name, err)
		}
		m.Front, m.Middle, m.Data = part("front"), part("middle"), part("data")
		got, err := h.decode(m)
		if err != nil || !bytes.Equal(m.Front, got.Front) {
			t.Fatal(name, err)
		}
		switch name {
		case "osdmap-mgr":
			b := got.OSDMap
			if b == nil || len(b.FullMaps) != 1 || len(b.IncrementalMaps) != 1 ||
				b.FullMaps[0].Epoch != 41 || b.IncrementalMaps[0].Epoch != 42 ||
				!bytes.Equal(b.FullMaps[0].Data, part("full")) || !bytes.Equal(b.IncrementalMaps[0].Data, part("incremental")) {
				t.Fatal("native map bytes changed")
			}
		case "log-push-mgr":
			if got.Log == nil || len(got.Log.Entries) != 1 || got.Log.Entries[0].Message != "monitor election" {
				t.Fatal(name)
			}
		default:
			if got.KV == nil || got.KV.Prefix != "mgr/" || got.KV.Incremental != (name != "kv-full") {
				t.Fatal(name)
			}
		}
	}
}
