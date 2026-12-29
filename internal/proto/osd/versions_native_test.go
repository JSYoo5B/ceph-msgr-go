package osd

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"testing"

	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// TestOSDStructureVersions compares the opaque replication and peering
// contracts to osd_versions_native_encoder.cc. The raw bytes include
// fields beyond the prefix exposed by the MGR statistics decoder.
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
			checkRecoveryInfo(t, raw)
		})
	}
}

// checkRecoveryInfo carries a native ObjectRecoveryInfo in a push and a pull.
// Both known versions arrive unchanged. The next version and a higher compat
// version are refused, and only 3/1 can be sent.
func checkRecoveryInfo(t *testing.T, raw []byte) {
	t.Helper()
	for _, tc := range []struct {
		name            string
		version, compat byte
		received, sent  bool
	}{
		{"native", raw[0], 1, true, raw[0] == 3},
		{"version 2", 2, 1, false, false},
		{"version 5", 5, 1, false, false},
		{"compat 2", raw[0], 2, false, false},
	} {
		info := bytes.Clone(raw)
		info[0], info[1] = tc.version, tc.compat
		push := cephosd.OSDPGPush{Pushes: []cephosd.RecoveryPush{{Object: cephosd.HObject{Name: "partial"}, Info: info}}}
		pull := cephosd.OSDPGPull{Pulls: []cephosd.RecoveryPull{{Object: cephosd.HObject{Name: "partial"}, Info: info}}}
		// Write without the outbound check to act as a stock peer.
		pushed, err := writeBatch(pushHeader, 4096, push.RecoveryBatch, push.Pushes, func(*recoveryBudget, cephosd.RecoveryPush) {}, writePush, &push.Repair)
		if err != nil {
			t.Fatal(err)
		}
		pulled, err := writeBatch(pullHeader, 4096, pull.RecoveryBatch, pull.Pulls, func(*recoveryBudget, cephosd.RecoveryPull) {}, writePull, nil)
		if err != nil {
			t.Fatal(err)
		}
		gotPush, pushErr := DecodeOSDPGPush(pushed, 4096)
		gotPull, pullErr := DecodeOSDPGPull(pulled, 4096)
		if tc.received {
			if pushErr != nil || pullErr != nil || !bytes.Equal(gotPush.Pushes[0].Info, info) || !bytes.Equal(gotPull.Pulls[0].Info, info) {
				t.Fatalf("%s: recovery info not received unchanged: push %v, pull %v", tc.name, pushErr, pullErr)
			}
		} else if !errors.Is(pushErr, wire.ErrVersion) || !errors.Is(pullErr, wire.ErrVersion) {
			t.Fatalf("%s: received: push %v, pull %v", tc.name, pushErr, pullErr)
		}
		_, pushErr = EncodeOSDPGPush(push, 4096)
		_, pullErr = EncodeOSDPGPull(pull, 4096)
		if tc.sent {
			if pushErr != nil || pullErr != nil {
				t.Fatalf("%s: not sent: push %v, pull %v", tc.name, pushErr, pullErr)
			}
		} else if !errors.Is(pushErr, cephosd.ErrOSDPeerContent) || !errors.Is(pullErr, cephosd.ErrOSDPeerContent) {
			t.Fatalf("%s: sent: push %v, pull %v", tc.name, pushErr, pullErr)
		}
	}
}
