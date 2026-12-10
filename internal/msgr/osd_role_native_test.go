package msgr

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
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
// the Go OSD-role MON session mask (session.OSDMonFeatures).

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
		proof.Architecture != "x86_64" || !proof.Canonical || !proof.Decoder || !proof.Loader || proof.MonFeatures != "0x2e01061052a4ea37" || len(proof.Fixtures) != 30 {
		t.Fatal("pinned native provenance missing")
	}
	producers := map[string]string{"osd_role_native_encoder.cc": proof.Wrapper, "osd_role_native_encoder.py": proof.Driver}
	for _, path := range []string{"mon_ping_native_encoder.py", "mon_ping_native_encoder.cc"} {
		producers[path] = proof.Bootstrap[path]
	}
	for path, want := range producers {
		b, err := os.ReadFile(filepath.Join("..", "..", "tools", path))
		if err != nil {
			t.Fatal(err)
		}
		if sum := sha256.Sum256(b); hex.EncodeToString(sum[:]) != want {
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
	m, err := DecodeMessage(Frame{Tag: Message, Segments: [][]byte{unhex(t, v.Header)}})
	if err != nil || m.Type != v.Type || m.Version != v.Version || m.CompatVersion != v.Compat || m.Priority != 127 {
		t.Fatal("native envelope", name, m, err)
	}
	m.Front = unhex(t, v.Front)
	return m
}

var nativeOSDFSID = [16]byte{0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff}

func nativeOSDAddrs(port uint16) []Address {
	ip := netip.MustParseAddr("192.0.2.40")
	return []Address{{Type: 2, Nonce: 1234, Endpoint: netip.AddrPortFrom(ip, port)}, {Type: 1, Nonce: 1234, Endpoint: netip.AddrPortFrom(ip, port+1)}}
}

// TestOSDControlEncodersMatchNative encodes every OSD-to-MON message from
// the values the native producer used and compares it with the native
// vector byte for byte. The Paxos version, a consumer value, is the native
// constructor's.
func TestOSDControlEncodersMatchNative(t *testing.T) {
	vectors := osdRoleVectors(t)
	boot := osdRoleMessage(t, vectors, "boot")
	superblock := unhex(t, vectors["boot.superblock"].Structure)
	all := binary.LittleEndian.Uint64(boot.Front[len(boot.Front)-8:])
	cases := map[string]func() (message.Message, error){
		"boot": func() (message.Message, error) {
			return EncodeOSDBoot(OSDBoot{PaxosVersion: 42, Superblock: superblock, HBBackAddrs: nativeOSDAddrs(6810), HBFrontAddrs: nativeOSDAddrs(6820),
				ClusterAddrs: nativeOSDAddrs(6830), BootEpoch: 40, Metadata: map[string]string{"arch": "x86_64", "ceph_release": "tentacle", "hostname": "go-osd"}, OSDFeatures: all}, 1<<20)
		},
		"alive": func() (message.Message, error) { return EncodeOSDAlive(OSDAlive{PaxosVersion: 42, Want: 43}, 1<<20) },
		"failure": func() (message.Message, error) {
			return EncodeOSDFailure(OSDFailure{PaxosVersion: 44, FSID: nativeOSDFSID, TargetOSD: 5, TargetAddrs: nativeOSDAddrs(6840), Epoch: 44, Flags: OSDFailureFailed, FailedFor: 25}, 1<<20)
		},
		"failure-alive": func() (message.Message, error) {
			return EncodeOSDFailure(OSDFailure{PaxosVersion: 44, FSID: nativeOSDFSID, TargetOSD: 5, TargetAddrs: nativeOSDAddrs(6840), Epoch: 44, Flags: OSDFailureAlive, FailedFor: 25}, 1<<20)
		},
		"mark-me-down": func() (message.Message, error) {
			return EncodeOSDMarkMeDown(OSDMarkMeDown{PaxosVersion: 45, FSID: nativeOSDFSID, TargetOSD: 7, TargetAddrs: nativeOSDAddrs(6800), Epoch: 45, RequestAck: true}, 1<<20)
		},
		"mark-me-down-dead": func() (message.Message, error) {
			return EncodeOSDMarkMeDown(OSDMarkMeDown{PaxosVersion: 45, FSID: nativeOSDFSID, TargetOSD: 7, TargetAddrs: nativeOSDAddrs(6800), Epoch: 45, RequestAck: true, DownAndDead: true}, 1<<20)
		},
		"mark-me-dead": func() (message.Message, error) {
			return EncodeOSDMarkMeDead(OSDMarkMeDead{PaxosVersion: 46, FSID: nativeOSDFSID, TargetOSD: 7, Epoch: 46}, 1<<20)
		},
		"full": func() (message.Message, error) {
			return EncodeOSDFull(OSDFull{PaxosVersion: 47, MapEpoch: 47, State: 1<<5 | 1<<6}, 1<<20)
		},
		"beacon": func() (message.Message, error) {
			return EncodeOSDBeacon(OSDBeacon{PaxosVersion: 48, PGs: []PGID{{1, 0}, {1, 3}, {2, 0x1f}}, MinLastEpochClean: 30, LastPurgedSnapsScrub: UTime{1700000100, 7}, ReportInterval: 300}, 1<<20)
		},
		"pg-temp": func() (message.Message, error) {
			return EncodeOSDPGTemp(OSDPGTemp{PaxosVersion: 49, MapEpoch: 49, PGTemp: []PGTempEntry{{PGID{1, 2}, []int32{7, 3}}, {PGID{1, 5}, nil}, {PGID{3, 1}, []int32{4, 7, 2}}}, Forced: true}, 1<<20)
		},
		"pg-created": func() (message.Message, error) { return EncodeOSDPGCreated(OSDPGCreated{PG: PGID{4, 9}}, 1<<20) },
		"pg-ready-to-merge": func() (message.Message, error) {
			return EncodeOSDPGReadyToMerge(OSDPGReadyToMerge{PaxosVersion: 54, PG: PGID{4, 3}, SourceVersion: EVersion{Version: 1001, Epoch: 50}, TargetVersion: EVersion{Version: 1002, Epoch: 51}, LastEpochStarted: 52, LastEpochClean: 53}, 1<<20)
		},
		"get-purged-snaps": func() (message.Message, error) {
			return EncodeMonGetPurgedSnaps(MonGetPurgedSnaps{Start: 10, Last: 20}, 1<<20)
		},
		"subscribe": func() (message.Message, error) {
			return SubscribeItems([]SubscribeItem{{What: "osdmap", Start: 42}, {What: "osd_pg_creates"}, {What: "mgrmap", Flags: 1}}, "go-osd", 1<<20)
		},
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
	if _, err := EncodeOSDBoot(OSDBoot{Superblock: superblock[:len(superblock)-1]}, 1<<20); !errors.Is(err, ErrOSDControlContent) {
		t.Fatal("truncated superblock", err)
	}
	if _, err := EncodeOSDAlive(OSDAlive{}, uint32(len(osdRoleMessage(t, vectors, "alive").Front)-1)); err == nil {
		t.Fatal("MOSDAlive over the frame limit encoded")
	}
}

// TestOSDControlDecodersMatchNative decodes the native MON-to-OSD vectors,
// checks the native producer's values and re-encodes the mark-me-down echo,
// then refuses mutations: truncation, trailing bytes, another header
// version and compat above head.
func TestOSDControlDecodersMatchNative(t *testing.T) {
	vectors := osdRoleVectors(t)
	reply, err := DecodeMonGetPurgedSnapsReply(osdRoleMessage(t, vectors, "purged-snaps-reply"), 1<<20)
	want := MonGetPurgedSnapsReply{Start: 10, Last: 20, Epochs: []PurgedSnapsEpoch{
		{Epoch: 11, Pools: []PurgedSnapsPool{{Pool: 1, Snaps: []SnapInterval{{2, 3}, {9, 1}}}, {Pool: 3, Snaps: []SnapInterval{{4, 2}}}}},
		{Epoch: 15, Pools: []PurgedSnapsPool{{Pool: 1, Snaps: []SnapInterval{{100, 50}}}}},
		{Epoch: 16},
	}}
	if err != nil || !reflect.DeepEqual(reply, want) {
		t.Fatalf("purged snaps reply %+v %v", reply, err)
	}
	create, err := DecodeOSDPGCreate2(osdRoleMessage(t, vectors, "pg-create2"), 1<<20)
	wantCreate := OSDPGCreate2{Epoch: 60, PGs: []PGCreate{
		{PG: SPGID{PGID{1, 2}, -1}, Epoch: 55, Stamp: UTime{1700000200, 8}},
		{PG: SPGID{PGID{2, 1}, 1}, Epoch: 56, Stamp: UTime{1700000300, 9}},
	}, Extra: []PGCreateExtra{{PG: SPGID{PGID{1, 2}, -1}, History: unhex(t, vectors["pg-create2.history"].Structure), PastIntervals: unhex(t, vectors["pg-create2.past_intervals"].Structure)}}}
	if err != nil || !reflect.DeepEqual(create, wantCreate) {
		t.Fatalf("pg-create2 %+v %v", create, err)
	}
	scrub, err := DecodeOSDScrub2(osdRoleMessage(t, vectors, "scrub2"), 1<<20)
	if err != nil || !reflect.DeepEqual(scrub, OSDScrub2{FSID: nativeOSDFSID, Epoch: 61, PGs: []SPGID{{PGID{1, 2}, -1}, {PGID{2, 1}, 2}}, Repair: true}) {
		t.Fatalf("scrub2 %+v %v", scrub, err)
	}
	force, err := DecodeOSDForceRecovery(osdRoleMessage(t, vectors, "force-recovery"), 1<<20)
	if err != nil || !reflect.DeepEqual(force, OSDForceRecovery{FSID: nativeOSDFSID, PGs: []SPGID{{PGID{1, 2}, -1}, {PGID{3, 4}, -1}}, Options: 1 | 4}) {
		t.Fatalf("force recovery %+v %v", force, err)
	}
	if _, err := DecodeOSDForceRecovery(osdRoleMessage(t, vectors, "force-recovery-v1"), 1<<20); err == nil {
		t.Fatal("MOSDForceRecovery 1/1 admitted")
	}
	for _, name := range []string{"mark-me-down", "mark-me-down-dead"} {
		native := osdRoleMessage(t, vectors, name)
		echo, err := DecodeOSDMarkMeDown(native, 1<<20)
		if err != nil || echo.TargetOSD != 7 || echo.Epoch != 45 || !echo.RequestAck || echo.DownAndDead != (name == "mark-me-down-dead") || !reflect.DeepEqual(echo.TargetAddrs, nativeOSDAddrs(6800)) {
			t.Fatalf("%s: %+v %v", name, echo, err)
		}
		again, _ := EncodeOSDMarkMeDown(echo, 1<<20)
		if !bytes.Equal(again.Front, native.Front) {
			t.Fatal(name, "re-encoding differs")
		}
	}
	decoders := map[string]func(message.Message) error{
		"purged-snaps-reply": func(m message.Message) error { _, err := DecodeMonGetPurgedSnapsReply(m, 1<<20); return err },
		"pg-create2":         func(m message.Message) error { _, err := DecodeOSDPGCreate2(m, 1<<20); return err },
		"scrub2":             func(m message.Message) error { _, err := DecodeOSDScrub2(m, 1<<20); return err },
		"force-recovery":     func(m message.Message) error { _, err := DecodeOSDForceRecovery(m, 1<<20); return err },
		"mark-me-down":       func(m message.Message) error { _, err := DecodeOSDMarkMeDown(m, 1<<20); return err },
	}
	for name, decode := range decoders {
		native := osdRoleMessage(t, vectors, name)
		for mutation, m := range map[string]message.Message{
			"truncated":      withFront(native, native.Front[:len(native.Front)-1]),
			"trailing":       withFront(native, append(bytes.Clone(native.Front), 0)),
			"version":        withHeader(native, native.Version+1, native.CompatVersion),
			"compat":         withHeader(native, native.Version, native.Version+1),
			"over the limit": withFront(native, native.Front),
		} {
			var err error
			if mutation == "over the limit" {
				switch name {
				case "purged-snaps-reply":
					_, err = DecodeMonGetPurgedSnapsReply(m, uint32(len(m.Front)-1))
				case "pg-create2":
					_, err = DecodeOSDPGCreate2(m, uint32(len(m.Front)-1))
				case "scrub2":
					_, err = DecodeOSDScrub2(m, uint32(len(m.Front)-1))
				case "force-recovery":
					_, err = DecodeOSDForceRecovery(m, uint32(len(m.Front)-1))
				case "mark-me-down":
					_, err = DecodeOSDMarkMeDown(m, uint32(len(m.Front)-1))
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

func withFront(m message.Message, front []byte) message.Message { m.Front = front; return m }
func withHeader(m message.Message, version, compat uint16) message.Message {
	m.Version, m.CompatVersion = version, compat
	return m
}

// TestOSDPingMatchesNative decodes and re-encodes every native MOSDPing,
// with and without padding and delta_ub and with negative stamps, and
// refuses the fronts the native decoder refused.
func TestOSDPingMatchesNative(t *testing.T) {
	vectors := osdRoleVectors(t)
	ping := Span{12, 345}
	send := Span{13, 678}
	plus, minus := Span{0, 1500000}, Span{0, -2500000}
	want := map[string]OSDPing{
		"ping-padded": {Op: OSDPingPing, MonoPingStamp: ping, MonoSendStamp: send, DeltaUB: &plus, Padding: OSDPingPadding(2000)},
		"ping-plain":  {Op: OSDPingPing, MonoPingStamp: ping, MonoSendStamp: send},
		"ping-reply":  {Op: OSDPingReply, MonoPingStamp: ping, MonoSendStamp: send, DeltaUB: &minus, Padding: OSDPingPadding(2000)},
		"you-died":    {Op: OSDPingYouDied, MonoPingStamp: Span{-12, -345}, MonoSendStamp: Span{-13, -678}, Padding: OSDPingPadding(64)},
	}
	for name, w := range want {
		w.FSID, w.MapEpoch, w.PingStamp, w.UpFrom = nativeOSDFSID, 70, UTime{1700000400, 11}, 65
		native := osdRoleMessage(t, vectors, name)
		got, err := DecodeOSDPing(native, 1<<20)
		if err != nil || !reflect.DeepEqual(got, w) {
			t.Fatalf("%s: %+v %v", name, got, err)
		}
		encoded, err := EncodeOSDPing(w, 1<<20)
		if err != nil || encoded.Version != 5 || encoded.CompatVersion != 4 || encoded.Priority != 127 || !bytes.Equal(encoded.Front, native.Front) {
			t.Fatalf("%s: Go encoding differs: %v", name, err)
		}
		if w.MonoPingStamp.Duration() != SpanOf(w.MonoPingStamp.Duration()).Duration() {
			t.Fatal(name, "span round trip")
		}
	}
	padded := osdRoleMessage(t, vectors, "ping-padded")
	for _, name := range []string{"ping-truncated", "ping-padding-over"} {
		v := vectors[name]
		if !v.NativeRefused {
			t.Fatal(name, "not refused natively")
		}
		if _, err := DecodeOSDPing(withFront(padded, unhex(t, v.Front)), 1<<20); err == nil {
			t.Fatal(name, "admitted")
		}
	}
	if _, err := DecodeOSDPing(withHeader(padded, 4, 4), 1<<20); err == nil {
		t.Fatal("MOSDPing 4/4 admitted")
	}
	if _, err := EncodeOSDPing(want["ping-padded"], uint32(len(padded.Front)-1)); err == nil {
		t.Fatal("MOSDPing over the frame limit encoded")
	}
}
