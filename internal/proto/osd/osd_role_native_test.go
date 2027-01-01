package osd_test

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

// The OSD role's messages compared with native vectors. Regenerate
// testdata/osd-role-native-provenance.json on a Linux amd64 Docker host
// with the tools directory mounted writable at /tools and a cache or empty
// directory at /work:
//
//	docker run --rm -v <tools>:/tools -v <work>:/work \
//	  quay.io/ceph/ceph:v20.2.4@sha256:6bb1c8a42fbc0bf87938946990b65174466997bc11c31eb5a323225a779fd8f9 \
//	  python3 /tools/osd_role_native_encoder.py --work /work --wrapper /tools/osd_role_native_encoder.cc
//
// The last JSON line of its output is the provenance file. Every vector
// comes from a fresh native message through Message::encode, decoded again
// natively before it was written; the OSD-to-MON messages were encoded for
// the OSD-role MON mask before OSDMAP_ENC was added for incoming maps.

type osdRoleVector struct {
	Type          uint16 `json:"type"`
	Version       uint16 `json:"version"`
	Compat        uint16 `json:"compat"`
	Front         string `json:"front_hex"`
	Header        string `json:"header_hex"`
	NativeRefused bool   `json:"native_refused"`
	Structure     string `json:"structure_hex"`
}

func osdRoleVectors(t *testing.T) map[string]osdRoleVector {
	t.Helper()
	var proof struct {
		Commit       string                     `json:"ceph_commit"`
		Image        string                     `json:"image"`
		Architecture string                     `json:"build_architecture"`
		Wrapper      string                     `json:"wrapper_sha256"`
		Driver       string                     `json:"build_driver_sha256"`
		Bootstrap    map[string]string          `json:"bootstrap_sources_sha256"`
		Canonical    bool                       `json:"canonical_message_encode_verified"`
		Decoder      bool                       `json:"native_payload_decoder_verified"`
		Loader       bool                       `json:"matching_native_loader_verified"`
		MonFeatures  string                     `json:"osd_mon_session_features"`
		Fixtures     map[string]json.RawMessage `json:"fixtures"`
	}
	raw, err := os.ReadFile("testdata/osd-role-native-provenance.json")
	if err != nil || json.Unmarshal(raw, &proof) != nil {
		t.Fatal("native provenance", err)
	}
	if proof.Commit != "7f793731f1b39eb4f465e960113d2363c311b964" ||
		proof.Image != "quay.io/ceph/ceph:v20.2.4@sha256:6bb1c8a42fbc0bf87938946990b65174466997bc11c31eb5a323225a779fd8f9" ||
		proof.Architecture != "x86_64" || !proof.Canonical || !proof.Decoder || !proof.Loader || proof.MonFeatures != "0x2e01061052a4ea37" || len(proof.Fixtures) != 35 {
		t.Fatal("pinned native provenance missing")
	}
	producers := map[string]string{"osd_role_native_encoder.cc": proof.Wrapper, "osd_role_native_encoder.py": proof.Driver}
	for _, path := range prototest.EncoderInputs {
		producers[path] = proof.Bootstrap[path]
	}
	for path, want := range producers {
		if prototest.TentacleEncoderDigest(t, filepath.Join("..", "..", "..", "tools", path)) != want {
			t.Fatal("producer differs from retained proof", path)
		}
	}
	out := map[string]osdRoleVector{}
	for name, fixture := range proof.Fixtures {
		if name == "exchange-aes256k" || name == "exchange-aes" {
			continue // internal/cephx reads these
		}
		var v osdRoleVector
		if err := json.Unmarshal(fixture, &v); err != nil {
			t.Fatal(name, err)
		}
		out[name] = v
	}
	return out
}

func osdRoleMessage(t *testing.T, vectors map[string]osdRoleVector, name string) message.Message {
	t.Helper()
	v, ok := vectors[name]
	if !ok {
		t.Fatal("missing native vector", name)
	}
	m, err := message.Decode([][]byte{prototest.Hex(t, v.Header)})
	if err != nil || m.Type != v.Type || m.Version != v.Version || m.CompatVersion != v.Compat || m.Priority != 127 {
		t.Fatal("native envelope", name, m, err)
	}
	m.Front = prototest.Hex(t, v.Front)
	return m
}

var nativeOSDFSID = [16]byte{0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff}

func nativeOSDAddrs(port uint16) []ceph.Address {
	ip := netip.MustParseAddr("192.0.2.40")
	return []ceph.Address{{Type: 2, Nonce: 1234, Endpoint: netip.AddrPortFrom(ip, port)}, {Type: 1, Nonce: 1234, Endpoint: netip.AddrPortFrom(ip, port+1)}}
}

// TestOSDControlEncodersMatchNative encodes every OSD-to-MON message from
// the values the native producer used and compares it with the native
// vector byte for byte. The Paxos version, a consumer value, is the native
// constructor's.
//
//spec:vector OSD daemon control and heartbeat
func TestOSDControlEncodersMatchNative(t *testing.T) {
	vectors := osdRoleVectors(t)
	boot := osdRoleMessage(t, vectors, "boot")
	superblock := prototest.Hex(t, vectors["boot.superblock"].Structure)
	all := binary.LittleEndian.Uint64(boot.Front[len(boot.Front)-8:])
	cases := map[string]func() (message.Message, error){
		"boot": func() (message.Message, error) {
			return osd.EncodeOSDBoot(cephosd.OSDBoot{PaxosVersion: 42, Superblock: superblock, HBBackAddrs: nativeOSDAddrs(6810), HBFrontAddrs: nativeOSDAddrs(6820),
				ClusterAddrs: nativeOSDAddrs(6830), BootEpoch: 40, Metadata: map[string]string{"arch": "x86_64", "ceph_release": "tentacle", "hostname": "go-osd"}, OSDFeatures: all}, 1<<20)
		},
		"alive": func() (message.Message, error) {
			return osd.EncodeOSDAlive(cephosd.OSDAlive{PaxosVersion: 42, Want: 43}, 1<<20)
		},
		"failure": func() (message.Message, error) {
			return osd.EncodeOSDFailure(cephosd.OSDFailure{PaxosVersion: 44, FSID: nativeOSDFSID, TargetOSD: 5, TargetAddrs: nativeOSDAddrs(6840), Epoch: 44, Flags: cephosd.OSDFailureFailed, FailedFor: 25}, 1<<20)
		},
		"failure-alive": func() (message.Message, error) {
			return osd.EncodeOSDFailure(cephosd.OSDFailure{PaxosVersion: 44, FSID: nativeOSDFSID, TargetOSD: 5, TargetAddrs: nativeOSDAddrs(6840), Epoch: 44, Flags: cephosd.OSDFailureAlive, FailedFor: 25}, 1<<20)
		},
		"mark-me-down": func() (message.Message, error) {
			return osd.EncodeOSDMarkMeDown(cephosd.OSDMarkMeDown{PaxosVersion: 45, FSID: nativeOSDFSID, TargetOSD: 7, TargetAddrs: nativeOSDAddrs(6800), Epoch: 45, RequestAck: true}, 1<<20)
		},
		"mark-me-down-dead": func() (message.Message, error) {
			return osd.EncodeOSDMarkMeDown(cephosd.OSDMarkMeDown{PaxosVersion: 45, FSID: nativeOSDFSID, TargetOSD: 7, TargetAddrs: nativeOSDAddrs(6800), Epoch: 45, RequestAck: true, DownAndDead: true}, 1<<20)
		},
		"mark-me-dead": func() (message.Message, error) {
			return osd.EncodeOSDMarkMeDead(cephosd.OSDMarkMeDead{PaxosVersion: 46, FSID: nativeOSDFSID, TargetOSD: 7, Epoch: 46}, 1<<20)
		},
		"full": func() (message.Message, error) {
			return osd.EncodeOSDFull(cephosd.OSDFull{PaxosVersion: 47, MapEpoch: 47, State: 1<<5 | 1<<6}, 1<<20)
		},
		"beacon": func() (message.Message, error) {
			return osd.EncodeOSDBeacon(cephosd.OSDBeacon{PaxosVersion: 48, PGs: []ceph.PGID{{Pool: 1, Seed: 0}, {Pool: 1, Seed: 3}, {Pool: 2, Seed: 0x1f}}, MinLastEpochClean: 30, LastPurgedSnapsScrub: ceph.UTime{Seconds: 1700000100, Nanoseconds: 7}, ReportInterval: 300}, 1<<20)
		},
		"pg-temp": func() (message.Message, error) {
			return osd.EncodeOSDPGTemp(cephosd.OSDPGTemp{PaxosVersion: 49, MapEpoch: 49, PGTemp: []cephosd.PGTempEntry{{PG: ceph.PGID{Pool: 1, Seed: 2}, OSDs: []int32{7, 3}}, {PG: ceph.PGID{Pool: 1, Seed: 5}, OSDs: nil}, {PG: ceph.PGID{Pool: 3, Seed: 1}, OSDs: []int32{4, 7, 2}}}, Forced: true}, 1<<20)
		},
		"pg-created": func() (message.Message, error) {
			return osd.EncodeOSDPGCreated(cephosd.OSDPGCreated{PG: ceph.PGID{Pool: 4, Seed: 9}}, 1<<20)
		},
		"pg-ready-to-merge": func() (message.Message, error) {
			return osd.EncodeOSDPGReadyToMerge(cephosd.OSDPGReadyToMerge{PaxosVersion: 54, PG: ceph.PGID{Pool: 4, Seed: 3}, SourceVersion: ceph.EVersion{Version: 1001, Epoch: 50}, TargetVersion: ceph.EVersion{Version: 1002, Epoch: 51}, LastEpochStarted: 52, LastEpochClean: 53}, 1<<20)
		},
		"get-purged-snaps": func() (message.Message, error) {
			return osd.EncodeMonGetPurgedSnaps(cephosd.MonGetPurgedSnaps{Start: 10, Last: 20}, 1<<20)
		},
		"subscribe": func() (message.Message, error) {
			return mon.SubscribeItems([]cephmon.SubscribeItem{{What: "osdmap", Start: 42}, {What: "osd_pg_creates"}, {What: "mgrmap", Flags: 1}}, "go-osd", 1<<20)
		},
	}
	for _, name := range []string{"scrub2", "scrub2-plain", "scrub2-deep"} {
		cases[name] = func() (message.Message, error) {
			return osd.EncodeOSDScrub2(cephosd.OSDScrub2{FSID: nativeOSDFSID, Epoch: 61, PGs: []cephosd.SPGID{{PG: ceph.PGID{Pool: 1, Seed: 2}, Shard: -1}, {PG: ceph.PGID{Pool: 2, Seed: 1}, Shard: 2}}, Repair: name == "scrub2", Deep: name == "scrub2-deep"}, 1<<20)
		}
	}
	for name, opt := range map[string]uint8{"force-recovery": 5, "force-recovery-set": 1, "force-backfill": 2, "force-backfill-cancel": 6} {
		cases[name] = func() (message.Message, error) {
			return osd.EncodeOSDForceRecovery(cephosd.OSDForceRecovery{FSID: nativeOSDFSID, PGs: []cephosd.SPGID{{PG: ceph.PGID{Pool: 1, Seed: 2}, Shard: -1}, {PG: ceph.PGID{Pool: 3, Seed: 4}, Shard: -1}}, Options: opt}, 1<<20)
		}
	}
	for name, encode := range cases {
		got, err := encode()
		if err != nil {
			t.Fatal(name, err)
		}
		native := osdRoleMessage(t, vectors, name)
		if got.Type != native.Type || got.Version != native.Version || got.CompatVersion != native.CompatVersion || got.Priority != 127 || !bytes.Equal(got.Front, native.Front) {
			t.Fatalf("%s: Go %d %d/%d %x; native %d %d/%d %x", name, got.Type, got.Version, got.CompatVersion, got.Front, native.Type, native.Version, native.CompatVersion, native.Front)
		}
		if _, err := encode(); err != nil {
			t.Fatal(name, err)
		}
	}
	// The superblock is a raw structure: a truncated one is refused.
	if _, err := osd.EncodeOSDBoot(cephosd.OSDBoot{Superblock: superblock[:len(superblock)-1]}, 1<<20); !errors.Is(err, cephosd.ErrOSDControlContent) {
		t.Fatal("truncated superblock", err)
	}
	if _, err := osd.EncodeOSDAlive(cephosd.OSDAlive{}, uint32(len(osdRoleMessage(t, vectors, "alive").Front)-1)); err == nil {
		t.Fatal("MOSDAlive over the frame limit encoded")
	}
}

// TestOSDControlDecodersMatchNative decodes the native MON-to-OSD vectors,
// checks the native producer's values and re-encodes the mark-me-down echo,
// then refuses mutations: truncation, trailing bytes, another header
// version and compat above head.
//
//spec:vector OSD daemon control and heartbeat
func TestOSDControlDecodersMatchNative(t *testing.T) {
	vectors := osdRoleVectors(t)
	reply, err := osd.DecodeMonGetPurgedSnapsReply(osdRoleMessage(t, vectors, "purged-snaps-reply"), 1<<20)
	want := cephosd.MonGetPurgedSnapsReply{Start: 10, Last: 20, Epochs: []cephosd.PurgedSnapsEpoch{
		{Epoch: 11, Pools: []cephosd.PurgedSnapsPool{{Pool: 1, Snaps: []ceph.SnapInterval{{Start: 2, Length: 3}, {Start: 9, Length: 1}}}, {Pool: 3, Snaps: []ceph.SnapInterval{{Start: 4, Length: 2}}}}},
		{Epoch: 15, Pools: []cephosd.PurgedSnapsPool{{Pool: 1, Snaps: []ceph.SnapInterval{{Start: 100, Length: 50}}}}},
		{Epoch: 16},
	}}
	if err != nil || !reflect.DeepEqual(reply, want) {
		t.Fatalf("purged snaps reply %+v %v", reply, err)
	}
	create, err := osd.DecodeOSDPGCreate2(osdRoleMessage(t, vectors, "pg-create2"), 1<<20)
	wantCreate := cephosd.OSDPGCreate2{Epoch: 60, PGs: []cephosd.PGCreate{
		{PG: cephosd.SPGID{PG: ceph.PGID{Pool: 1, Seed: 2}, Shard: -1}, Epoch: 55, Stamp: ceph.UTime{Seconds: 1700000200, Nanoseconds: 8}},
		{PG: cephosd.SPGID{PG: ceph.PGID{Pool: 2, Seed: 1}, Shard: 1}, Epoch: 56, Stamp: ceph.UTime{Seconds: 1700000300, Nanoseconds: 9}},
	}, Extra: []cephosd.PGCreateExtra{{PG: cephosd.SPGID{PG: ceph.PGID{Pool: 1, Seed: 2}, Shard: -1}, History: prototest.Hex(t, vectors["pg-create2.history"].Structure), PastIntervals: prototest.Hex(t, vectors["pg-create2.past_intervals"].Structure)}}}
	if err != nil || !reflect.DeepEqual(create, wantCreate) {
		t.Fatalf("pg-create2 %+v %v", create, err)
	}
	scrub, err := osd.DecodeOSDScrub2(osdRoleMessage(t, vectors, "scrub2"), 1<<20)
	if err != nil || !reflect.DeepEqual(scrub, cephosd.OSDScrub2{FSID: nativeOSDFSID, Epoch: 61, PGs: []cephosd.SPGID{{PG: ceph.PGID{Pool: 1, Seed: 2}, Shard: -1}, {PG: ceph.PGID{Pool: 2, Seed: 1}, Shard: 2}}, Repair: true}) {
		t.Fatalf("scrub2 %+v %v", scrub, err)
	}
	force, err := osd.DecodeOSDForceRecovery(osdRoleMessage(t, vectors, "force-recovery"), 1<<20)
	if err != nil || !reflect.DeepEqual(force, cephosd.OSDForceRecovery{FSID: nativeOSDFSID, PGs: []cephosd.SPGID{{PG: ceph.PGID{Pool: 1, Seed: 2}, Shard: -1}, {PG: ceph.PGID{Pool: 3, Seed: 4}, Shard: -1}}, Options: 1 | 4}) {
		t.Fatalf("force recovery %+v %v", force, err)
	}
	if _, err := osd.DecodeOSDForceRecovery(osdRoleMessage(t, vectors, "force-recovery-v1"), 1<<20); err == nil {
		t.Fatal("MOSDForceRecovery 1/1 admitted")
	}
	for _, name := range []string{"mark-me-down", "mark-me-down-dead"} {
		native := osdRoleMessage(t, vectors, name)
		echo, err := osd.DecodeOSDMarkMeDown(native, 1<<20)
		if err != nil || echo.TargetOSD != 7 || echo.Epoch != 45 || !echo.RequestAck || echo.DownAndDead != (name == "mark-me-down-dead") || !reflect.DeepEqual(echo.TargetAddrs, nativeOSDAddrs(6800)) {
			t.Fatalf("%s: %+v %v", name, echo, err)
		}
		again, _ := osd.EncodeOSDMarkMeDown(echo, 1<<20)
		if !bytes.Equal(again.Front, native.Front) {
			t.Fatal(name, "re-encoding differs")
		}
	}
	decoders := map[string]func(message.Message) error{
		"purged-snaps-reply": func(m message.Message) error { _, err := osd.DecodeMonGetPurgedSnapsReply(m, 1<<20); return err },
		"pg-create2":         func(m message.Message) error { _, err := osd.DecodeOSDPGCreate2(m, 1<<20); return err },
		"scrub2":             func(m message.Message) error { _, err := osd.DecodeOSDScrub2(m, 1<<20); return err },
		"force-recovery":     func(m message.Message) error { _, err := osd.DecodeOSDForceRecovery(m, 1<<20); return err },
		"mark-me-down":       func(m message.Message) error { _, err := osd.DecodeOSDMarkMeDown(m, 1<<20); return err },
	}
	for name, decode := range decoders {
		native := osdRoleMessage(t, vectors, name)
		for mutation, m := range map[string]message.Message{
			"truncated":      prototest.WithFront(native, native.Front[:len(native.Front)-1]),
			"trailing":       prototest.WithFront(native, append(bytes.Clone(native.Front), 0)),
			"version":        prototest.WithHeader(native, native.Version+1, native.CompatVersion),
			"compat":         prototest.WithHeader(native, native.Version, native.Version+1),
			"over the limit": prototest.WithFront(native, native.Front),
		} {
			var err error
			if mutation == "over the limit" {
				switch name {
				case "purged-snaps-reply":
					_, err = osd.DecodeMonGetPurgedSnapsReply(m, uint32(m.FrameSize()-1))
				case "pg-create2":
					_, err = osd.DecodeOSDPGCreate2(m, uint32(m.FrameSize()-1))
				case "scrub2":
					_, err = osd.DecodeOSDScrub2(m, uint32(m.FrameSize()-1))
				case "force-recovery":
					_, err = osd.DecodeOSDForceRecovery(m, uint32(m.FrameSize()-1))
				case "mark-me-down":
					_, err = osd.DecodeOSDMarkMeDown(m, uint32(m.FrameSize()-1))
				}
			} else {
				err = decode(m)
			}
			if err == nil {
				t.Errorf("%s %s admitted", name, mutation)
			}
		}
	}
}

// TestOSDPingMatchesNative decodes and re-encodes every native MOSDPing,
// with and without padding and delta_ub and with negative stamps, and
// refuses the fronts the native decoder refused.
//
//spec:vector OSD daemon control and heartbeat
func TestOSDPingMatchesNative(t *testing.T) {
	vectors := osdRoleVectors(t)
	ping := cephosd.Span{Seconds: 12, Nanoseconds: 345}
	send := cephosd.Span{Seconds: 13, Nanoseconds: 678}
	plus, minus := cephosd.Span{Seconds: 0, Nanoseconds: 1500000}, cephosd.Span{Seconds: 0, Nanoseconds: -2500000}
	want := map[string]cephosd.OSDPing{
		"ping-padded": {Op: cephosd.OSDPingPing, MonoPingStamp: ping, MonoSendStamp: send, DeltaUB: &plus, Padding: osd.OSDPingPadding(2000)},
		"ping-plain":  {Op: cephosd.OSDPingPing, MonoPingStamp: ping, MonoSendStamp: send},
		"ping-reply":  {Op: cephosd.OSDPingReply, MonoPingStamp: ping, MonoSendStamp: send, DeltaUB: &minus, Padding: osd.OSDPingPadding(2000)},
		"you-died":    {Op: cephosd.OSDPingYouDied, MonoPingStamp: cephosd.Span{Seconds: -12, Nanoseconds: -345}, MonoSendStamp: cephosd.Span{Seconds: -13, Nanoseconds: -678}, Padding: osd.OSDPingPadding(64)},
	}
	for name, w := range want {
		w.FSID, w.MapEpoch, w.PingStamp, w.UpFrom = nativeOSDFSID, 70, ceph.UTime{Seconds: 1700000400, Nanoseconds: 11}, 65
		native := osdRoleMessage(t, vectors, name)
		got, err := osd.DecodeOSDPing(native, 1<<20)
		if err != nil || !reflect.DeepEqual(got, w) {
			t.Fatalf("%s: %+v %v", name, got, err)
		}
		encoded, err := osd.EncodeOSDPing(w, 1<<20)
		if err != nil || encoded.Version != 5 || encoded.CompatVersion != 4 || encoded.Priority != 127 || !bytes.Equal(encoded.Front, native.Front) {
			t.Fatalf("%s: Go encoding differs: %v", name, err)
		}
		if w.MonoPingStamp.Duration() != osd.SpanOf(w.MonoPingStamp.Duration()).Duration() {
			t.Fatal(name, "span round trip")
		}
	}
	padded := osdRoleMessage(t, vectors, "ping-padded")
	for _, name := range []string{"ping-truncated", "ping-padding-over"} {
		v := vectors[name]
		if !v.NativeRefused {
			t.Fatal(name, "not refused natively")
		}
		if _, err := osd.DecodeOSDPing(prototest.WithFront(padded, prototest.Hex(t, v.Front)), 1<<20); err == nil {
			t.Fatal(name, "admitted")
		}
	}
	if _, err := osd.DecodeOSDPing(prototest.WithHeader(padded, 4, 4), 1<<20); err == nil {
		t.Fatal("MOSDPing 4/4 admitted")
	}
	if _, err := osd.EncodeOSDPing(want["ping-padded"], uint32(len(padded.Front)-1)); err == nil {
		t.Fatal("MOSDPing over the frame limit encoded")
	}
}

func TestManagerRequestsRefuseOversizedPGVectorsAndFrames(t *testing.T) {
	for _, tc := range []struct {
		count int
		limit uint32
	}{{osd.MaxOSDControlEntries + 1, 1 << 30}, {1, 64}} {
		pgs := make([]cephosd.SPGID, tc.count)
		if _, err := osd.EncodeOSDScrub2(cephosd.OSDScrub2{PGs: pgs}, tc.limit); !errors.Is(err, cephosd.ErrOSDControlContent) {
			t.Fatal("scrub", tc, err)
		}
		if _, err := osd.EncodeOSDForceRecovery(cephosd.OSDForceRecovery{PGs: pgs}, tc.limit); !errors.Is(err, cephosd.ErrOSDControlContent) {
			t.Fatal("force recovery", tc, err)
		}
	}
}
