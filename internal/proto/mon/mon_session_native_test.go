package mon_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

type sessionMessageVector struct {
	Type    uint16 `json:"type"`
	Version uint16 `json:"version"`
	Compat  uint16 `json:"compat"`
	TID     uint64 `json:"tid"`
	Front   string `json:"front_hex"`
	Middle  string `json:"middle_hex"`
	Data    string `json:"data_hex"`
	Header  string `json:"header_hex"`
}

// Regenerate with the pinned Ceph v20.2.4 image on Linux amd64 using
// the mon_session_native_encoder driver and an empty work directory.
// The retained MessageFrame headers are offline projections.
func sessionMessageVectors(t *testing.T) map[string]sessionMessageVector {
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
	raw, err := os.ReadFile("testdata/mon-session-native-provenance.json")
	if err != nil || json.Unmarshal(raw, &proof) != nil {
		t.Fatal("native provenance", err)
	}
	if proof.Commit != "7f793731f1b39eb4f465e960113d2363c311b964" ||
		proof.Image != "quay.io/ceph/ceph:v20.2.4@sha256:6bb1c8a42fbc0bf87938946990b65174466997bc11c31eb5a323225a779fd8f9" ||
		proof.Architecture != "x86_64" || !proof.Canonical || !proof.Decoder || !proof.Loader || len(proof.Fixtures) != 18 {
		t.Fatal("pinned native provenance missing")
	}
	// The vectors predate primary overrides and MDS pool encoding bits.
	// OSD command and version vectors also predate OSDMAP_ENC.
	for role, mask := range map[string]uint64{
		"mgr":     policy.MonMgrPeerFeatures,
		"osd":     policy.OSDMonFeatures &^ (1<<ceph.FeatureServerReef | 1<<ceph.FeatureOSDMapEnc),
		"mds":     policy.MDSMonFeatures &^ (1<<ceph.FeatureServerReef | 1<<ceph.FeaturePGPool3 | 1<<ceph.FeatureOSDEnc),
		"mgr_mon": policy.MgrMonFeatures,
	} {
		if proof.Features[role] != fmt.Sprintf("0x%016x", mask) {
			t.Fatal("wrong mask", role)
		}
	}
	producers := map[string]string{"mon_session_native_encoder.cc": proof.Wrapper, "mon_session_native_encoder.py": proof.Driver}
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

// nativeSessionMessage checks a vector's envelope apart from its front: the
// header's type, version, compat and TID, and an empty middle segment.
func nativeSessionMessage(t *testing.T, vectors map[string]sessionMessageVector, name string) message.Message {
	t.Helper()
	v, ok := vectors[name]
	if !ok {
		t.Fatal("missing native vector", name)
	}
	m, err := message.Decode([][]byte{prototest.Hex(t, v.Header)})
	if err != nil || m.Type != v.Type || m.Version != v.Version || m.CompatVersion != v.Compat || m.Transaction != v.TID || m.Priority != 127 || v.Middle != "" {
		t.Fatal("native envelope", name, m, err)
	}
	m.Front, m.Data = prototest.Hex(t, v.Front), prototest.Hex(t, v.Data)
	return m
}

// sameMessage compares a Go-encoded message with a native vector: header
// fields, front and data byte for byte.
func sameMessage(t *testing.T, name string, got, native message.Message) {
	t.Helper()
	if got.Type != native.Type || got.Version != native.Version || got.CompatVersion != native.CompatVersion ||
		got.Transaction != native.Transaction || got.Priority != native.Priority ||
		!bytes.Equal(got.Front, native.Front) || !bytes.Equal(got.Data, native.Data) || len(got.Middle) != 0 {
		t.Fatalf("%s: Go %d %d/%d tid %d front %x data %x; native %d %d/%d tid %d front %x data %x", name,
			got.Type, got.Version, got.CompatVersion, got.Transaction, got.Front, got.Data,
			native.Type, native.Version, native.CompatVersion, native.Transaction, native.Front, native.Data)
	}
}

// TestMonSessionNative compares both directions with fresh native encodings.
//
//spec:vector MGR daemon MON channel
//spec:vector MON daemon role
//spec:vector OSD daemon control and heartbeat
//spec:vector MDS daemon MON/MGR control
func TestMonSessionNative(t *testing.T) {
	vectors := sessionMessageVectors(t)
	for name, v := range map[string]cephmon.KVData{
		"kv-full":        {Version: 7, Prefix: "mgr/", Entries: []cephmon.KVEntry{{Key: "mgr/a", Value: []byte("1")}, {Key: "mgr/b", Value: []byte{}}}},
		"kv-incremental": {Version: 8, Prefix: "mgr/", Incremental: true, Entries: []cephmon.KVEntry{{Key: "mgr/a", Value: []byte("2")}}},
		"kv-deletion":    {Version: 9, Prefix: "mgr/", Incremental: true, Entries: []cephmon.KVEntry{{Key: "mgr/a", Deleted: true}}},
		"kv-empty":       {Version: 10, Prefix: "mgr/", Incremental: true, Entries: []cephmon.KVEntry{}},
	} {
		native := nativeSessionMessage(t, vectors, name)
		limit := uint32(native.FrameSize())
		m, err := mon.EncodeKVData(v, limit)
		if err != nil {
			t.Fatal(name, err)
		}
		sameMessage(t, name, m, native)
		if got, err := mon.DecodeKVData(native, limit); err != nil || !reflect.DeepEqual(got, v) {
			t.Fatal(name, got, err)
		}
		if _, err := mon.EncodeKVData(v, limit-1); err == nil {
			t.Fatal("oversize encode", name)
		}
		if _, err := mon.DecodeKVData(native, limit-1); err == nil {
			t.Fatal("oversize decode", name)
		}
	}
	fsid, err := ceph.ParseFSID("00112233-4455-6677-8899-aabbccddeeff")
	if err != nil {
		t.Fatal(err)
	}
	for role, what := range map[string]string{"osd": "osdmap", "mds": "fsmap", "mgr": "fsmap"} {
		check := func(shape string, m message.Message, tid uint64) message.Message {
			t.Helper()
			name := shape + "-" + role
			native := nativeSessionMessage(t, vectors, name)
			m.Transaction = tid
			sameMessage(t, name, m, native)
			return native
		}
		words := []string{"status"}
		check("command", command.MonCommand(fsid, words, []byte("input")), 32)
		ack, err := mon.EncodeMonCommandAck(cephmon.MonCommandAck{Command: words, Result: -22, Status: "bad", PaxosVersion: 23, Output: []byte("output")}, 0)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := command.CommandReply(check("command-ack", ack, 32), 0); err != nil || got.Code != -22 || got.Message != "bad" || string(got.Data) != "output" {
			t.Fatal(role, got, err)
		}
		check("get-version", mon.MonGetVersion(37, what), 37)
		reply, err := mon.EncodeMonGetVersionReply(37, 45, 1, 0)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := mon.DecodeMonGetVersionReply(check("get-version-reply", reply, 37), 0); err != nil || got.Handle != 37 || got.Newest != 45 || got.Oldest != 1 {
			t.Fatal(role, got, err)
		}
	}
}
