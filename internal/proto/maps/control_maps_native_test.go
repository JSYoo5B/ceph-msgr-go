package maps

import (
	"encoding/json"
	"errors"
	"os"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// TestControlMapVersions reads the MMonMap and MMgrMap payloads from
// control_maps_native_encoder.cc, including the pre-auth-epoch MonMap.
func TestControlMapVersions(t *testing.T) {
	for _, tc := range []struct {
		path, family      string
		release, mon, mgr byte
	}{
		{"testdata/reef/", "reef", 18, 9, 13}, {"testdata/", "tentacle", 20, 10, 14},
	} {
		t.Run(tc.family, func(t *testing.T) {
			data, err := os.ReadFile(tc.path + "control-maps-native-provenance.json")
			if err != nil {
				t.Fatal(err)
			}
			var proof struct {
				Family    string            `json:"ceph_release"`
				Canonical bool              `json:"canonical_message_encode_verified"`
				Decoded   bool              `json:"native_payload_decoder_verified"`
				Fixtures  map[string]string `json:"fixtures"`
			}
			if err := json.Unmarshal(data, &proof); err != nil || proof.Family != tc.family || !proof.Canonical || !proof.Decoded || len(proof.Fixtures) != 2 {
				t.Fatal("native control map proof", err)
			}
			mon := prototest.Hex(t, proof.Fixtures["mon"])
			mgr := prototest.Hex(t, proof.Fixtures["mgr"])
			if len(mon) < 5 || mon[4] != tc.mon || len(mgr) == 0 || mgr[0] != tc.mgr {
				t.Fatal("native structure versions differ")
			}
			got, err := DecodeMon(mon, wire.DefaultLimit)
			if err != nil || got.Epoch != 17 || got.MinimumRelease != tc.release || got.AuthEpoch != 0 || len(got.Members) != 1 || got.Members[0].Name != "a" || len(got.Addresses) != 1 || got.Addresses[0].Endpoint.String() != "192.0.2.10:3300" {
				t.Fatalf("MonMap %+v: %v", got, err)
			}
			_, err = DecodeDaemonMon(mon, wire.DefaultLimit)
			if tc.release == 18 && !errors.Is(err, ceph.ErrRelease) || tc.release == 20 && err != nil {
				t.Fatalf("daemon admission: %v", err)
			}
			active, err := DecodeMgr(mgr, wire.DefaultLimit)
			if err != nil || active.Epoch != 23 || active.GlobalID != 4242 || !active.Available || active.Name != "mgr-a" {
				t.Fatalf("MgrMap %+v: %v", active, err)
			}
		})
	}
}
