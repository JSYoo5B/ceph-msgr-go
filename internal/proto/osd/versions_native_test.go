package osd

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// TestOSDStructureVersions compares the opaque replication and peering
// contracts to osd_versions_native_encoder.cc. These fields remain raw,
// even when MGR's typed statistics decoder cannot read a new layout.
func TestOSDStructureVersions(t *testing.T) {
	for _, tc := range []struct {
		family, path            string
		history, stat, recovery byte
	}{
		{"tentacle", "testdata/", 10, 30, 3}, {"umbrella", "testdata/umbrella/", 11, 31, 4},
	} {
		t.Run(tc.family, func(t *testing.T) {
			b, err := os.ReadFile(tc.path + "osd-versions-native-provenance.json")
			if err != nil {
				t.Fatal(err)
			}
			var proof struct {
				Family   string            `json:"ceph_release"`
				Encoded  bool              `json:"native_structure_encode_verified"`
				Decoded  bool              `json:"native_payload_decoder_verified"`
				Fixtures map[string]string `json:"fixtures"`
			}
			if err := json.Unmarshal(b, &proof); err != nil || proof.Family != tc.family || !proof.Encoded || !proof.Decoded || len(proof.Fixtures) != 3 {
				t.Fatal("native OSD structure proof", err)
			}
			for _, item := range []struct {
				name                   string
				version, compat, known byte
			}{{"history", tc.history, 4, pgHistoryVersion}, {"stats", tc.stat, 22, PGStatVersion}} {
				raw := prototest.Hex(t, proof.Fixtures[item.name])
				if len(raw) < 6 || raw[0] != item.version || raw[1] != item.compat {
					t.Fatal(item.name, "native version")
				}
				d := wire.NewDecoder(raw)
				got := codec.RawStructure(d, item.known)
				if d.Done() != nil || !bytes.Equal(got, raw) || osdPeerRaw(item.name, raw, item.known) != nil {
					t.Fatal(item.name, "opaque structure changed")
				}
			}
			raw := prototest.Hex(t, proof.Fixtures["recovery"])
			if len(raw) < 6 || raw[0] != tc.recovery || raw[1] != 1 {
				t.Fatal("native recovery info version")
			}
			d := wire.NewDecoder(raw)
			got := recoveryInfo(d)
			budget := recoveryBudget{remaining: uint64(len(raw))}
			budget.info(raw)
			if tc.recovery == 4 {
				if !errors.Is(d.Err(), wire.ErrVersion) || budget.err == nil {
					t.Fatal("unimplemented recovery key count accepted")
				}
			} else if d.Done() != nil || budget.err != nil || !bytes.Equal(got, raw) {
				t.Fatal("reference recovery info refused")
			}
		})
	}
}
