package mon_test

import (
	"encoding/json"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
)

// Regenerate with the pinned Ceph v20.2.4 image on Linux amd64 using
// the daemon_log_native_encoder driver and an empty work directory.
// The retained MessageFrame headers are offline projections.
func daemonLogVectors(t *testing.T) map[string]sessionMessageVector {
	t.Helper()
	var proof struct {
		Commit       string                          `json:"ceph_commit"`
		Image        string                          `json:"image"`
		Architecture string                          `json:"build_architecture"`
		Wrapper      string                          `json:"wrapper_sha256"`
		Driver       string                          `json:"build_driver_sha256"`
		Bootstrap    map[string]string               `json:"bootstrap_sources_sha256"`
		Canonical    bool                            `json:"canonical_message_encode_verified"`
		Decoder      bool                            `json:"native_payload_decoder_verified"`
		Loader       bool                            `json:"matching_native_loader_verified"`
		Features     map[string]string               `json:"session_features"`
		Fixtures     map[string]sessionMessageVector `json:"fixtures"`
	}
	raw, err := os.ReadFile("testdata/daemon-log-native-provenance.json")
	if err != nil || json.Unmarshal(raw, &proof) != nil {
		t.Fatal("native provenance", err)
	}
	if proof.Commit != "7f793731f1b39eb4f465e960113d2363c311b964" ||
		proof.Image != "quay.io/ceph/ceph:v20.2.4@sha256:6bb1c8a42fbc0bf87938946990b65174466997bc11c31eb5a323225a779fd8f9" ||
		proof.Architecture != "x86_64" || !proof.Canonical || !proof.Decoder || !proof.Loader || len(proof.Fixtures) != 9 {
		t.Fatal("pinned native provenance missing")
	}
	// These retained vectors predate the new MON map offers. The bits
	// select map fields on the return path and do not affect MLog.
	for role, mask := range map[string]uint64{
		"osd": policy.OSDMonFeatures &^ (1 << ceph.FeatureServerReef),
		"mds": policy.MDSMonFeatures &^ (1<<ceph.FeatureServerReef | 1<<ceph.FeaturePGPool3 | 1<<ceph.FeatureOSDEnc),
		"mgr": policy.MgrMonFeatures,
	} {
		if proof.Features[role] != fmt.Sprintf("0x%016x", mask) {
			t.Fatal("wrong mask", role)
		}
	}
	producers := map[string]string{"daemon_log_native_encoder.cc": proof.Wrapper, "daemon_log_native_encoder.py": proof.Driver}
	for _, path := range prototest.EncoderInputs {
		producers[path] = proof.Bootstrap[path]
	}
	for path, want := range producers {
		if prototest.TentacleEncoderDigest(t, filepath.Join("..", "..", "..", "tools", path)) != want {
			t.Fatal("producer differs from retained proof", path)
		}
	}
	return proof.Fixtures
}

// TestDaemonLogNative compares both directions against canonical v20.2.4
// encodings for each daemon dialing MON.
//
//spec:vector Daemon logs and configuration
//spec:vector MGR daemon MON channel
//spec:vector OSD daemon control and heartbeat
//spec:vector MDS daemon MON/MGR control
func TestDaemonLogNative(t *testing.T) {
	vectors := daemonLogVectors(t)
	fsid, err := ceph.ParseFSID("00112233-4455-6677-8899-aabbccddeeff")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		role, id string
		kind     uint32
		rank     int64
	}{
		{"osd", "3", ceph.EntityTypeOSD, 3}, {"mds", "a", ceph.EntityTypeMDS, 4242}, {"mgr", "a", ceph.EntityTypeMgr, 4343},
	} {
		t.Run(tc.role, func(t *testing.T) {
			batch := cephmon.LogBatch{FSID: fsid}
			for i := uint32(1); i <= 2; i++ {
				batch.Entries = append(batch.Entries, cephmon.LogEntry{NameType: tc.kind, NameID: tc.id, RankType: uint8(tc.kind), RankNumber: tc.rank,
					Addresses: []ceph.Address{{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.50:6800")}},
					Stamp:     ceph.UTime{Seconds: 123, Nanoseconds: i}, Sequence: uint64(i), Priority: 1, Message: tc.role, Channel: "cluster"})
			}
			log := nativeSessionMessage(t, vectors, "log-"+tc.role)
			encoded, err := mon.EncodeMonLog(batch, uint32(log.FrameSize()))
			if err != nil {
				t.Fatal(err)
			}
			sameMessage(t, "log", encoded, log)
			if got, err := mon.DecodeMonLog(log, 0); err != nil || !reflect.DeepEqual(got, batch) {
				t.Fatal(got, err)
			}
			if _, err := mon.EncodeMonLog(batch, uint32(log.FrameSize()-1)); err == nil {
				t.Fatal("oversize batch accepted")
			}
			ack := nativeSessionMessage(t, vectors, "log-ack-"+tc.role)
			want := cephmon.LogAck{FSID: fsid, Last: 2, Channel: "cluster", HasChannel: true}
			encoded, err = mon.EncodeLogAck(want, 0)
			if err != nil {
				t.Fatal(err)
			}
			sameMessage(t, "log ack", encoded, ack)
			if got, err := mon.DecodeLogAck(ack, 0); err != nil || got != want {
				t.Fatal(got, err)
			}
			config := nativeSessionMessage(t, vectors, "config-"+tc.role)
			options := map[string]string{"debug_ms": "1"}
			encoded, err = mon.EncodeMonConfig(options, 0)
			if err != nil {
				t.Fatal(err)
			}
			sameMessage(t, "config", encoded, config)
			if got, err := mon.DecodeConfig(config, 0); err != nil || !reflect.DeepEqual(got, options) {
				t.Fatal(got, err)
			}
		})
	}
}
