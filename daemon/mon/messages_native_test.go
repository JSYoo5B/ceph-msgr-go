package mon

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephcommand "github.com/JSYoo5B/ceph-msgr-go/ceph/command"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// monServiceVector is one fixture of
// internal/proto/mon/testdata/mon-service-native-provenance.json.
type monServiceVector struct {
	Type      uint16 `json:"type"`
	Version   uint16 `json:"version"`
	Compat    uint16 `json:"compat"`
	Header    string `json:"header_hex"`
	Front     string `json:"front_hex"`
	Middle    string `json:"middle_hex"`
	Data      string `json:"data_hex"`
	Structure string `json:"structure_hex"`
	Admitted  *bool  `json:"native_admitted"`
}

// monServiceVectors loads the MON-role vectors. They come from fresh native
// message objects of Ceph v20.2.4 (commit
// 7f793731f1b39eb4f465e960113d2363c311b964) through Message::encode under
// the session features of this package's MON listener, never from the Go
// encoders; a separate native object decoded each payload, and each
// "-older" vector is the head object encoded under the oldest version of
// its compat range with the native decoder's verdict.
//
// Regenerate on a Linux amd64 Docker host with copies of
// tools/mon_service_native_encoder.{py,cc} and
// tools/native_builder.py, native_env.py, ceph_releases.json and
// native_features.{h,py} in a writable directory mounted at /tools, and an empty
// /work:
//
//	docker run --rm -v <tools>:/tools -v <work>:/work --entrypoint python3 \
//	  quay.io/ceph/ceph:v20.2.4@sha256:6bb1c8a42fbc0bf87938946990b65174466997bc11c31eb5a323225a779fd8f9 \
//	  /tools/mon_service_native_encoder.py --work /work --wrapper /tools/mon_service_native_encoder.cc
//
// The last JSON line of its output is the provenance file. The 41-byte
// headers are an offline MessageFrame projection, not a ProtocolV2 capture.
func monServiceVectors(t *testing.T) map[string]monServiceVector {
	t.Helper()
	var proof struct {
		Commit       string                      `json:"ceph_commit"`
		Image        string                      `json:"image"`
		Architecture string                      `json:"build_architecture"`
		Wrapper      string                      `json:"wrapper_sha256"`
		Driver       string                      `json:"build_driver_sha256"`
		Library      string                      `json:"native_library_sha256"`
		Binary       string                      `json:"binary_sha256"`
		Bootstrap    map[string]string           `json:"bootstrap_sources_sha256"`
		Sources      map[string]string           `json:"source_files_sha256"`
		Canonical    bool                        `json:"canonical_message_encode_verified"`
		Decoder      bool                        `json:"native_payload_decoder_verified"`
		Loader       bool                        `json:"matching_native_loader_verified"`
		Features     map[string]string           `json:"session_features"`
		Fixtures     map[string]monServiceVector `json:"fixtures"`
	}
	raw, err := os.ReadFile("../../internal/proto/mon/testdata/mon-service-native-provenance.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &proof); err != nil {
		t.Fatal(err)
	}
	if proof.Commit != "7f793731f1b39eb4f465e960113d2363c311b964" ||
		proof.Image != "quay.io/ceph/ceph:v20.2.4@sha256:6bb1c8a42fbc0bf87938946990b65174466997bc11c31eb5a323225a779fd8f9" ||
		proof.Architecture != "x86_64" || !proof.Canonical || !proof.Decoder || !proof.Loader {
		t.Fatal("pinned native provenance missing")
	}
	digest := func(value string) {
		t.Helper()
		if b, err := hex.DecodeString(value); err != nil || len(b) != sha256.Size {
			t.Fatal("missing native artifact digest", value)
		}
	}
	digest(proof.Library)
	digest(proof.Binary)
	if len(proof.Sources) == 0 {
		t.Fatal("native source inventory missing")
	}
	for _, value := range proof.Sources {
		digest(value)
	}
	producers := map[string]string{"mon_service_native_encoder.cc": proof.Wrapper, "mon_service_native_encoder.py": proof.Driver}
	for _, path := range prototest.EncoderInputs {
		producers[path] = proof.Bootstrap[path]
	}
	for path, want := range producers {
		if prototest.MultiReleaseEncoderDigest(t, filepath.Join("..", "..", "tools", path)) != want {
			t.Fatal("producer differs from retained proof", path)
		}
	}
	// The retained encoders ignore pool hash and upmap admission bits.
	// The MOSDMap vector already contains opaque inner maps.
	for name, want := range map[string]uint64{"mon_peer": policy.MonPeerFeatures &^ (1<<30 | 1<<ceph.FeatureServerUmbrella), "client": policy.MonClientPeerFeatures,
		"osd": policy.MonOSDPeerFeatures &^ (1<<30 | 1<<21), "mds": policy.MonMDSPeerFeatures, "mgr": policy.MonMgrPeerFeatures} {
		if proof.Features[name] != fmt.Sprintf("0x%016x", want) {
			t.Fatalf("native %s session features %s, listener advertises %#x", name, proof.Features[name], want)
		}
	}
	if len(proof.Features) != 5 || len(proof.Fixtures) != 101 {
		t.Fatal("native vector inventory differs", len(proof.Features), len(proof.Fixtures))
	}
	return proof.Fixtures
}

func monHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func monServiceMessage(t *testing.T, vectors map[string]monServiceVector, name string) message.Message {
	t.Helper()
	v, ok := vectors[name]
	if !ok {
		t.Fatal("missing native vector", name)
	}
	m, err := transport.DecodeMessage(transport.Frame{Tag: transport.Message, Segments: [][]byte{monHex(t, v.Header)}})
	if err != nil || m.Type != v.Type || m.Version != v.Version || m.CompatVersion != v.Compat {
		t.Fatal("native envelope", name, m, err)
	}
	m.Front, m.Middle, m.Data = monHex(t, v.Front), monHex(t, v.Middle), monHex(t, v.Data)
	return m
}

// monSameMessage compares an encoded Go message with the native one: the
// envelope fields a header carries and every payload segment.
func monSameMessage(t *testing.T, name string, got, want message.Message) {
	t.Helper()
	if got.Type != want.Type || got.Version != want.Version || got.CompatVersion != want.CompatVersion ||
		got.Priority != want.Priority {
		t.Errorf("%s: envelope %d %d/%d prio %d, native %d %d/%d prio %d", name, got.Type, got.Version,
			got.CompatVersion, got.Priority, want.Type, want.Version, want.CompatVersion, want.Priority)
	}
	for _, s := range []struct {
		segment   string
		got, want []byte
	}{{"front", got.Front, want.Front}, {"middle", got.Middle, want.Middle}, {"data", got.Data, want.Data}} {
		if !bytes.Equal(s.got, s.want) {
			t.Errorf("%s: %s differs\n go     %x\n native %x", name, s.segment, s.got, s.want)
		}
	}
}

var monNativeFSID = [16]byte{0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff}

func monNativeAddrs(port uint16) []ceph.Address {
	ip := netip.MustParseAddr("192.0.2.50")
	return []ceph.Address{{Type: 2, Endpoint: netip.AddrPortFrom(ip, port)}, {Type: 1, Endpoint: netip.AddrPortFrom(ip, port+1)}}
}

// monInboundNames are the vectors an accepting MON decodes: every quorum
// message and the client and daemon requests.
func monInboundNames(vectors map[string]monServiceVector) []string {
	replies := map[string]bool{"auth-reply": true, "subscribe-ack": true, "mon-command-ack": true, "command-reply": true,
		"statfs-reply": true, "pool-op-reply": true, "pool-op-reply-data": true, "get-pool-stats-reply": true,
		"log-push": true, "config": true, "get-version-reply": true, "monmap": true, "osdmap": true, "mdsmap": true,
		"fsmap": true, "fsmap-user": true, "mgrmap": true, "servicemap": true, "mgr-digest": true, "nvmeof-map": true,
		"remove-snaps-push": true}
	var names []string
	for name, v := range vectors {
		if !replies[name] && v.Admitted == nil {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return names
}

// monEchoValue maps a decoded inbound value to the value encodeMessage
// sends for the same message, or nil for a request a MON only receives.
func monEchoValue(v any) any {
	switch v := v.(type) {
	case cephmon.MonProbe, cephmon.MonSync, cephmon.MonElection, cephmon.MonPing, cephmon.MonPaxos, cephmon.MonJoin, cephmon.MonForward, cephmon.MonRoute, cephmon.MonTimeCheck2,
		cephmon.MonScrub, cephmon.MonGlobalID, cephmon.MonUsedPendingKeys, cephmon.MonHealthChecks, cephmon.LogAck, cephosd.OSDMarkMeDown, cephmds.Beacon:
		return v
	case cephmon.LogBatch:
		return LogPush{Batch: v}
	case RemoveSnaps:
		return v.Snaps
	}
	return nil
}

// TestMonMessagesDecodeNative decodes every native inbound vector exactly at
// its frame limit, refuses it one byte below, and re-encodes each message a
// MON also sends to the native bytes under the MON peer mask.
//
//spec:vector MON daemon role
func TestMonMessagesDecodeNative(t *testing.T) {
	vectors := monServiceVectors(t)
	echoed := 0
	for _, name := range monInboundNames(vectors) {
		m := monServiceMessage(t, vectors, name)
		limit := uint32(m.FrameSize())
		v, err := decodeMessage(m, limit)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if _, err := decodeMessage(m, limit-1); err == nil {
			t.Errorf("%s: decoded above its frame limit", name)
		}
		monCheckNativeRequest(t, name, v)
		echo := monEchoValue(v)
		if echo == nil {
			continue
		}
		echoed++
		got, err := encodeMessage(echo, policy.MonPeerFeatures, limit)
		if err != nil {
			t.Errorf("%s: re-encode: %v", name, err)
			continue
		}
		got.Priority = m.Priority // the header priority is the sender's choice
		monSameMessage(t, name, got, m)
	}
	if echoed == 0 {
		t.Fatal("no native vector was re-encoded")
	}
}

// monCheckNativeRequest compares decoded request fields with the values the
// native producer set.
func monCheckNativeRequest(t *testing.T, name string, v any) {
	t.Helper()
	if monCheckQuorum(t, name, v) {
		return
	}
	pool := int64(3)
	want := map[string]any{
		"get-map":        GetMapRequest{},
		"mgr-beacon":     MgrBeacon{PaxosVersion: 71, Beacon: cephmaps.MgrBeacon{FSID: monNativeFSID, GlobalID: 4242, Name: "reporter", Available: true, ServerAddresses: monNativeAddrs(6810), Metadata: map[string]string{"zone": "a"}, Services: map[string]string{"dashboard": "https://example.org/"}, Features: 0x35}},
		"mon-mgr-report": cephmgr.MonMgrReport{GlobalID: 4343, HealthChecks: []cephmgr.HealthCheck{{Code: "REPORT_WARN", Severity: cephmgr.HealthWarn, Summary: "sample", Detail: []string{}, Count: 3}}, Progress: []cephmgr.ProgressEvent{{ID: "rebuild", Message: "copying", Progress: 0.25, AddToStatus: true}}, ServiceMap: []byte{}, Digest: []byte{}},
		"auth":           cephmon.MonAuth{Protocol: 2, Payload: []byte("\x01\x00cephx-request"), MonMapEpoch: 3},
		"get-osdmap":     cephmon.MonGetOSDMap{FullFirst: 10, FullLast: 12, IncrementalFirst: 13, IncrementalLast: 20},
		"subscribe": cephmon.MonSubscribe{Hostname: "go-client", Entries: []cephmon.MonSubscription{
			{Topic: "mdsmap.1"}, {Topic: "monmap", Start: 4, Flags: 1}, {Topic: "osdmap", Start: 41}}},
		"mon-command": cephmon.MonCommandRequest{FSID: monNativeFSID, Command: []string{`{"prefix": "status", "format": "json"}`},
			Input: []byte("input")},
		"command":        cephcommand.MgrCommandRequest{FSID: monNativeFSID, Command: []string{`{"prefix": "version"}`}},
		"statfs":         cephmon.MonStatfs{FSID: monNativeFSID},
		"statfs-pool":    cephmon.MonStatfs{PaxosVersion: 17, FSID: monNativeFSID, DataPool: &pool},
		"pool-op":        cephmon.MonPoolOp{PaxosVersion: 21, FSID: monNativeFSID, Pool: 3, Op: 0x11, SnapID: 7, Name: "rbd", CrushRule: 1},
		"get-pool-stats": cephmon.MonGetPoolStats{PaxosVersion: 22, FSID: monNativeFSID, Pools: []string{"rbd", ".mgr"}},
		"get-config": cephmon.MonGetConfig{Entity: ceph.EntityName{Type: 4, ID: "3"}, Host: "go-host",
			DeviceClass: "ssd"},
		"get-version":      cephmon.MonGetVersionRequest{Handle: 37, What: "osdmap"},
		"mds-load-targets": cephmon.MonLoadTargets{GlobalID: 4300, Targets: []int32{1, 2}},
		"remove-snaps":     RemoveSnaps{Snaps: cephmds.RemoveSnaps{Snaps: map[int32][]uint64{3: {4, 5}, 4: {}}}},
		"osd-beacon": cephosd.OSDBeacon{PaxosVersion: 44, PGs: []ceph.PGID{{Pool: 2, Seed: 1}}, MinLastEpochClean: 40,
			LastPurgedSnapsScrub: ceph.UTime{Seconds: 1700000040, Nanoseconds: 11}, ReportInterval: 600},
		"osd-pg-temp": cephosd.OSDPGTemp{PaxosVersion: 45, MapEpoch: 45,
			PGTemp: []cephosd.PGTempEntry{{PG: ceph.PGID{Pool: 2, Seed: 1}, OSDs: []int32{3, 4}}}},
		"osd-mark-me-down": cephosd.OSDMarkMeDown{PaxosVersion: 45, FSID: monNativeFSID, TargetOSD: 7,
			TargetAddrs: monNativeAddrs(6800), Epoch: 45, RequestAck: true},
	}[name]
	switch name {
	case "nvmeof-beacon", "nvmeof-beacon-enhanced":
		b, ok := v.(cephmon.NVMeofGwBeacon)
		if !ok || b.GatewayID != "gw-a" || b.Pool != "nvme" || b.Group != "grp" {
			t.Errorf("%s: decoded %+v", name, v)
		}
		return
	case "mds-beacon":
		b, ok := v.(cephmds.Beacon)
		if !ok || b.FSID != monNativeFSID || b.GlobalID != 4300 || b.Name != "a" || b.Seq != 6 || b.LastEpochSeen != 50 {
			t.Errorf("%s: decoded %+v", name, v)
		}
		return
	case "log":
		b, ok := v.(cephmon.LogBatch)
		if !ok || b.FSID != monNativeFSID || len(b.Entries) != 1 || b.Entries[0].Message != "slow request" ||
			b.Entries[0].Sequence != 5 || b.Entries[0].NameID != "3" || b.Entries[0].Channel != "cluster" ||
			!reflect.DeepEqual(b.Entries[0].Addresses, monNativeAddrs(6800)) {
			t.Errorf("%s: decoded %+v", name, v)
		}
		return
	}
	if want == nil {
		t.Fatalf("%s: missing native request expectation", name)
	}
	if !reflect.DeepEqual(v, want) {
		t.Errorf("%s: decoded\n %#v\nnative values\n %#v", name, v, want)
	}
}

// TestMonMessagesEncodeNative encodes the values the native producer used
// for every message an accepting MON sends and compares the bytes under
// the session mask of the peer kind the producer encoded for.
//
//spec:vector MON daemon role
func TestMonMessagesEncodeNative(t *testing.T) {
	vectors := monServiceVectors(t)
	structure := func(name string) []byte { return monHex(t, vectors[name].Structure) }
	entry := cephmon.LogEntry{NameType: 1, NameID: "a", RankType: 1, Addresses: monNativeAddrs(3300),
		Stamp: ceph.UTime{Seconds: 1700000031, Nanoseconds: 10}, Sequence: 6, Priority: 1, Message: "mon.a calling monitor election",
		Channel: "cluster"}
	cases := []struct {
		name     string
		features uint64
		value    any
	}{
		{"auth-reply", policy.MonClientPeerFeatures, cephmon.MonAuthReply{Protocol: 2, Result: -13, GlobalID: 4242,
			Payload: []byte("cephx-reply"), Message: "denied"}},
		{"subscribe-ack", policy.MonClientPeerFeatures, cephmon.MonSubscribeAck{Interval: 300, FSID: monNativeFSID}},
		{"mon-command-ack", policy.MonClientPeerFeatures, cephmon.MonCommandAck{PaxosVersion: 23, Result: -22, Status: "bad",
			Command: []string{`{"prefix": "status"}`}, Output: []byte("output")}},
		{"command-reply", policy.MonClientPeerFeatures, TellCommandReply{Result: -2, Status: "missing", Output: []byte("out")}},
		{"statfs-reply", policy.MonClientPeerFeatures, cephmon.StatfsReplyResult{FSID: monNativeFSID, Version: 24, KB: 1000,
			KBUsed: 10, KBAvail: 990, Objects: 3}},
		{"pool-op-reply", policy.MonClientPeerFeatures, cephmon.MonPoolOpReply{PaxosVersion: 26, FSID: monNativeFSID,
			Code: -17, Epoch: 25}},
		{"pool-op-reply-data", policy.MonClientPeerFeatures, cephmon.MonPoolOpReply{PaxosVersion: 26, FSID: monNativeFSID,
			Epoch: 25, Response: []byte("snap")}},
		{"get-pool-stats-reply", policy.MonClientPeerFeatures, cephmon.MonGetPoolStatsReply{PaxosVersion: 27, FSID: monNativeFSID,
			PoolStats: structure("get-pool-stats-reply"), PerPool: true}},
		{"log-push", policy.MonClientPeerFeatures, LogPush{Batch: cephmon.LogBatch{FSID: monNativeFSID, Entries: []cephmon.LogEntry{entry}}}},
		{"config", policy.MonClientPeerFeatures, Config{Config: map[string]string{"debug_ms": "1", "osd_pool_default_size": "1"}}},
		{"get-version-reply", policy.MonClientPeerFeatures, GetVersionReply{Handle: 37, Version: 45, OldestVersion: 1}},
		{"monmap", policy.MonClientPeerFeatures, MapPush{MonMap: structure("monmap")}},
		{"osdmap", policy.MonOSDPeerFeatures, cephmaps.OSDMessage{FSID: monNativeFSID, OldestMap: 30, NewestMap: 42,
			FullMaps:        []cephmaps.OSDBlob{{Epoch: 41, Data: []byte("full-osdmap-41")}},
			IncrementalMaps: []cephmaps.OSDBlob{{Epoch: 42, Data: []byte("incremental-42")}}}},
		{"mdsmap", policy.MonMDSPeerFeatures, cephmon.MonMDSMap{FSID: monNativeFSID, Epoch: 2, Map: structure("mdsmap"), FSName: "cephfs"}},
		{"fsmap", policy.MonMgrPeerFeatures, FSMap{Epoch: 1, Map: structure("fsmap")}},
		{"fsmap-user", policy.MonClientPeerFeatures, FSMap{User: true, Epoch: 5, Map: structure("fsmap-user")}},
		{"mgrmap", policy.MonMgrPeerFeatures, MgrMap{Map: structure("mgrmap")}},
		{"servicemap", policy.MonMgrPeerFeatures, ServiceMap{Map: structure("servicemap")}},
		{"mgr-digest", policy.MonMgrPeerFeatures, MgrDigest{MonStatus: []byte(`{"quorum":[0]}`),
			Health: []byte(`{"status":"HEALTH_OK"}`)}},
		{"nvmeof-map", policy.MonClientPeerFeatures, NVMeofGwMap{Epoch: 10, Map: []byte{1, 1, 4, 0, 0, 0, 0, 0, 0, 0}}},
		{"remove-snaps-push", policy.MonOSDPeerFeatures, cephmds.RemoveSnaps{Snaps: map[int32][]uint64{3: {6}}}},
	}
	for _, c := range cases {
		want := monServiceMessage(t, vectors, c.name)
		limit := uint32(want.FrameSize())
		got, err := encodeMessage(c.value, c.features, limit)
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		if _, err := encodeMessage(c.value, c.features, limit-1); err == nil {
			t.Errorf("%s: encoded above its frame limit", c.name)
		}
		got.Priority = want.Priority // the header priority is the sender's choice
		monSameMessage(t, c.name, got, want)
	}
}

// TestMonMessagesRefuseNative refuses every truncation of each native
// inbound front and middle, a trailing byte, and every older-version
// vector. Ceph's own decoders admit the older forms (native_admitted); the
// MON role decodes only the head version a Tentacle peer sends.
//
//spec:vector MON daemon role
func TestMonMessagesRefuseNative(t *testing.T) {
	vectors := monServiceVectors(t)
	// A log ack without its channel is the native 24-byte form, and an
	// NVMe-oF beacon's front after its 41-byte prefix (PaxosServiceMessage
	// and three strings) is the raw body, delivered as is: a shorter body
	// is not a truncation the codec can see.
	optional := func(name string, n int) bool {
		switch name {
		case "log-ack", "log-ack-channel":
			return n == 24
		case "nvmeof-beacon", "nvmeof-beacon-enhanced":
			return n >= 41
		}
		return false
	}
	for _, name := range monInboundNames(vectors) {
		m := monServiceMessage(t, vectors, name)
		limit := uint32(m.FrameSize()) + 1
		for _, segment := range []*[]byte{&m.Front, &m.Middle} {
			whole := *segment
			for n := 0; n < len(whole); n++ {
				*segment = whole[:n]
				if _, err := decodeMessage(m, limit); err == nil && (segment != &m.Front || !optional(name, n)) {
					t.Errorf("%s: decoded a %d-byte truncation", name, n)
				}
			}
			*segment = append(append([]byte(nil), whole...), 0)
			if (len(whole) > 0 || segment == &m.Front) && !optional(name, len(whole)+1) {
				if _, err := decodeMessage(m, limit); err == nil {
					t.Errorf("%s: decoded a trailing byte", name)
				}
			}
			*segment = whole
		}
	}
	older := 0
	for name, v := range vectors {
		if v.Admitted == nil {
			continue
		}
		older++
		// MMonSubscribe 1 is the old subscription map, which the head
		// front is not; every other older form is a native decode.
		if *v.Admitted != (name != "subscribe-older") {
			t.Errorf("%s: native verdict admitted=%v", name, *v.Admitted)
		}
		m := monServiceMessage(t, vectors, name)
		_, err := decodeMessage(m, uint32(m.FrameSize()))
		if err == nil || (name != "mds-beacon-older" && !errors.Is(err, ceph.ErrMonMessageVersion)) {
			t.Errorf("%s: older form %d/%d: %v", name, v.Version, v.Compat, err)
		}
	}
	if older != 13 {
		t.Fatal("older vector inventory differs", older)
	}
}

// NativeLoadTargetsForTest passes a native frame through the peer decoder
// for the external package's public type switch.
func NativeLoadTargetsForTest(t *testing.T) InboundMessage {
	t.Helper()
	m := monServiceMessage(t, monServiceVectors(t), "mds-load-targets")
	p := Peer{endpoint: &Endpoint{options: EndpointOptions{MaxFrameSize: uint32(m.FrameSize())}}}
	return p.decoded(InboundMessage{Type: m.Type, Version: m.Version, CompatVersion: m.CompatVersion, Front: m.Front, Middle: m.Middle, Data: m.Data})
}

func TestMonLoadTargetsDecodesToPublicType(t *testing.T) {
	m := monServiceMessage(t, monServiceVectors(t), "mds-load-targets")
	v, err := decodeMessage(m, uint32(m.FrameSize()))
	if err != nil {
		t.Fatal(err)
	}
	got, ok := v.(cephmon.MonLoadTargets)
	if !ok {
		t.Fatalf("decoded %T, not MonLoadTargets", v)
	}
	if got.GlobalID != 4300 || !slices.Equal(got.Targets, []int32{1, 2}) {
		t.Fatalf("decoded %+v", got)
	}
}

// Compare the wrapper inputs independently of the re-encoding check.
func monCheckQuorum(t *testing.T, name string, value any) bool {
	t.Helper()
	var ok bool
	switch v := value.(type) {
	case cephmon.MonProbe:
		var first, last, required uint64
		if name == "probe-2" {
			first, last = 10, 20
		}
		if name == "probe-6" {
			required = 0x0401020002040000
		}
		ok = name == fmt.Sprintf("probe-%d", v.Op) && v.PaxosFirst == first && v.PaxosLast == last && v.RequiredFeatures == required && v.Name == "b"
	case cephmon.MonSync:
		cookie := uint64(0x1122334455667788)
		if name == "sync-1" {
			cookie = 0
		}
		ok = name == fmt.Sprintf("sync-%d", v.Op) && v.Cookie == cookie && v.LastCommitted == 40+uint64(v.Op)
	case cephmon.MonElection:
		ok = name == fmt.Sprintf("election-%d", v.Op) && v.Epoch == 7+uint32(v.Op) && v.FSID == monNativeFSID
	case cephmon.MonPaxos:
		var uncommitted uint64
		if name == "paxos-2" {
			uncommitted = 399
		}
		ok = name == fmt.Sprintf("paxos-%d", v.Op) && v.Epoch == 9 && v.FirstCommitted == 100 && v.LastCommitted == 120+uint64(v.Op) && v.PNFrom == 300 && v.PN == 400+uint64(v.Op) && v.UncommittedPN == uncommitted &&
			v.LeaseTimestamp == (ceph.UTime{Seconds: 1700000005, Nanoseconds: 6}) && v.SentTimestamp == (ceph.UTime{Seconds: 1700000001, Nanoseconds: 5})
	case cephmon.MonTimeCheck2:
		ok = name == fmt.Sprintf("timecheck-%d", v.Op) && v.Epoch == 9 && v.Round == 4+uint64(v.Op)
	case cephmon.MonPing:
		ok = name == "ping-plain" && v.MinMessageSize == 13 || name == "ping-reply-padded" && v.MinMessageSize == 96
	case cephmon.MonJoin:
		ok = (name == "join" || name == "join-location") && v.PaxosVersion == 55 && v.Name == "d" && v.ForceLoc == (name == "join-location")
	case cephmon.MonForward:
		n := v.Message
		ok = (name == "forward-command" || name == "forward-statfs") && v.TID == 77 && n.FrontCRC == wire.CRC(0, n.Front) && n.MiddleCRC == wire.CRC(0, n.Middle) && n.DataCRC == wire.CRC(0, n.Data)
	case cephmon.MonRoute:
		ok = (name == "route-command" || name == "route-statfs" || name == "route-none") && v.SessionMonTID == 78 && (v.Message == nil) == (name == "route-none")
	case cephmon.MonScrub:
		ok = name == fmt.Sprintf("scrub-%d", v.Op) && v.Version == 120
	case cephmon.MonGlobalID:
		ok = name == "global-id" && v.OldMaxID == 14096 && v.PaxosVersion == 60
	case cephmon.MonUsedPendingKeys:
		ok = name == "used-pending-keys" && len(v.Keys) == 2
	case cephmon.MonHealthChecks:
		ok = (name == "health-checks" || name == "health-checks-empty") && v.PaxosVersion == 61
	case cephmon.LogAck:
		ok = (name == "log-ack" || name == "log-ack-channel") && v.Last == 88
	default:
		return false
	}
	if !ok {
		t.Errorf("%s: quorum input differs: %+v", name, value)
	}
	return true
}
