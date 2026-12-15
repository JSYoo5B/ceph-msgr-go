package mds

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"math"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

type mdsRoleVector struct {
	Type     uint16          `json:"type"`
	Version  uint16          `json:"version"`
	Compat   uint16          `json:"compat"`
	Priority uint16          `json:"priority"`
	Header   string          `json:"header_hex"`
	Front    string          `json:"front_hex"`
	Middle   string          `json:"middle_hex"`
	Data     string          `json:"data_hex"`
	Decoded  json.RawMessage `json:"decoded"`
}

// mdsRoleVectors loads testdata/mds-role-native-provenance.json: the MDS
// daemon role's MON control messages built by fresh native Ceph v20.2.4
// (commit 7f793731f1b39eb4f465e960113d2363c311b964) objects and encoded by
// the canonical Message::encode with a stock MON session's MDS features,
// each decoded again by the native decoder: MMDSBeacon at boot and as a
// standby, the MON's beacon reply (MDSMonitor::preprocess_beacon's
// construction), MMDSLoadTargets, MRemoveSnaps and the MON's reply copying
// it, the null MDSMap and the null MDSMap holding only a standby's own entry
// (MDSMonitor::check_sub). Regenerate on a Linux amd64 Docker host with
// copies of tools/mds_role_native_encoder.{py,cc} and
// tools/mon_ping_native_encoder.{py,cc} in a writable directory mounted at
// /tools and an empty /work:
//
//	docker run --rm -v <tools>:/tools -v <work>:/work --entrypoint python3 \
//	  quay.io/ceph/ceph:v20.2.4@sha256:6bb1c8a42fbc0bf87938946990b65174466997bc11c31eb5a323225a779fd8f9 \
//	  /tools/mds_role_native_encoder.py --work /work --wrapper /tools/mds_role_native_encoder.cc
//
// The last JSON line of its output is the provenance file. Headers are an
// offline MessageFrame projection (sequence 1, ACK 3), not a ProtocolV2
// capture.
func mdsRoleVectors(t *testing.T) map[string]mdsRoleVector {
	t.Helper()
	var proof struct {
		Commit       string                   `json:"ceph_commit"`
		Image        string                   `json:"image"`
		Architecture string                   `json:"build_architecture"`
		Wrapper      string                   `json:"wrapper_sha256"`
		Driver       string                   `json:"build_driver_sha256"`
		Bootstrap    map[string]string        `json:"bootstrap_sources_sha256"`
		Canonical    bool                     `json:"canonical_message_encode_verified"`
		Decoder      bool                     `json:"native_payload_decoder_verified"`
		Loader       bool                     `json:"matching_native_loader_verified"`
		Fixtures     map[string]mdsRoleVector `json:"fixtures"`
	}
	raw, err := os.ReadFile("testdata/mds-role-native-provenance.json")
	if err != nil || json.Unmarshal(raw, &proof) != nil {
		t.Fatal("native provenance", err)
	}
	if proof.Commit != "7f793731f1b39eb4f465e960113d2363c311b964" ||
		proof.Image != "quay.io/ceph/ceph:v20.2.4@sha256:6bb1c8a42fbc0bf87938946990b65174466997bc11c31eb5a323225a779fd8f9" ||
		proof.Architecture != "x86_64" || !proof.Canonical || !proof.Decoder || !proof.Loader || len(proof.Fixtures) != 8 {
		t.Fatal("pinned native provenance missing")
	}
	producers := map[string]string{"mds_role_native_encoder.cc": proof.Wrapper, "mds_role_native_encoder.py": proof.Driver}
	for _, path := range []string{"mon_ping_native_encoder.py", "mon_ping_native_encoder.cc"} {
		producers[path] = proof.Bootstrap[path]
	}
	for path, want := range producers {
		b, err := os.ReadFile(filepath.Join("..", "..", "..", "tools", path))
		if err != nil {
			t.Fatal(err)
		}
		if sum := sha256.Sum256(b); hex.EncodeToString(sum[:]) != want {
			t.Fatal("producer differs from retained proof", path)
		}
	}
	return proof.Fixtures
}

func mdsRoleHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// nativeMDSRoleMessage checks a vector's envelope: the header's type,
// version, compat and priority, TID 0, and empty middle and data segments.
func nativeMDSRoleMessage(t *testing.T, vectors map[string]mdsRoleVector, name string) message.Message {
	t.Helper()
	v, ok := vectors[name]
	if !ok {
		t.Fatal("missing native vector", name)
	}
	header := mdsRoleHex(t, v.Header)
	m, err := message.Decode([][]byte{header, mdsRoleHex(t, v.Front), nil, nil})
	if err != nil || m.Type != v.Type || m.Version != v.Version || m.CompatVersion != v.Compat || m.Priority != v.Priority ||
		m.Transaction != 0 || m.Sequence != 1 || m.AckSequence != 3 || v.Middle != "" || v.Data != "" || !bytes.Equal(header, m.Segments()[0]) {
		t.Fatal("native envelope", name, m, err)
	}
	return m
}

// sameMDSRoleMessage compares a Go encoding with a native one: type,
// versions, priority and front bytes.
func sameMDSRoleMessage(t *testing.T, name string, got, native message.Message) {
	t.Helper()
	if got.Type != native.Type || got.Version != native.Version || got.CompatVersion != native.CompatVersion ||
		got.Priority != native.Priority || !bytes.Equal(got.Front, native.Front) || len(got.Data) != 0 {
		t.Fatalf("%s differs from the native encoding:\n go     %x\n native %x", name, got.Front, native.Front)
	}
}

// TestMDSRoleControlMatchesNativeEncoder decodes every native MDS role
// control vector into the values the native wrapper built and re-encodes
// the MDS-to-MON messages from them byte for byte: MMDSBeacon 8/6 at
// CEPH_MSG_PRIO_HIGH with and without sys_info, with a health metric, an
// opaque incompat feature and fs; MMDSLoadTargets 1/1 and MRemoveSnaps 1/1.
// It decodes the MON's beacon reply, its MRemoveSnaps reply and the null and
// own-standby MDSMaps.
//
//spec:vector MDS daemon MON/MGR control
func TestMDSRoleControlMatchesNativeEncoder(t *testing.T) {
	vectors := mdsRoleVectors(t)
	fsid := [16]byte{0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff}
	health := []cephmds.HealthMetric{{Type: 1, Severity: cephmds.HealthWarn, Message: "behind on trimming", Metadata: map[string]string{"num_segments": "42", "max_segments": "8"}}}
	for _, tc := range []struct {
		name    string
		state   int32
		sysInfo map[string]string
	}{{"beacon-boot", cephmds.StateBoot, map[string]string{"hostname": "h", "arch": "x86_64"}}, {"beacon-standby", cephmds.StateStandby, nil}} {
		t.Run(tc.name, func(t *testing.T) {
			native := nativeMDSRoleMessage(t, vectors, tc.name)
			b, err := DecodeBeacon(native, wire.DefaultLimit)
			if err != nil {
				t.Fatal(err)
			}
			incompat := b.Compat.Incompatible
			if b.FSID != fsid || b.GlobalID != 4242 || b.Name != "go-a0" || b.LastEpochSeen != 12 || b.State != tc.state || b.Seq != 7 ||
				b.MDSFeatures != 0x3fff || b.FS != "cephfs" || !reflect.DeepEqual(b.Health, health) || !reflect.DeepEqual(b.SysInfo, tc.sysInfo) ||
				incompat.Mask&(1<<62) == 0 || incompat.Names[len(incompat.Names)-1] != (cephmds.NamedFeature{ID: 62, Name: "opaque-wire-feature"}) {
				t.Fatalf("native beacon decodes to %+v", b)
			}
			got, err := EncodeBeacon(b, wire.DefaultLimit)
			if err != nil {
				t.Fatal(err)
			}
			sameMDSRoleMessage(t, tc.name, got, native)
		})
	}
	t.Run("beacon-reply", func(t *testing.T) {
		native := nativeMDSRoleMessage(t, vectors, "beacon-reply")
		var receipt struct {
			Features uint64 `json:"features"`
		}
		if err := json.Unmarshal(vectors["beacon-reply"].Decoded, &receipt); err != nil || receipt.Features == 0 {
			t.Fatal("native reply receipt", err)
		}
		b, err := DecodeBeacon(native, wire.DefaultLimit)
		if err != nil || b.GlobalID != 4242 || b.Seq != 7 || b.LastEpochSeen != 31 || b.State != cephmds.StateStandby ||
			b.MDSFeatures != receipt.Features || len(b.Health) != 0 || b.FS != "" || b.SysInfo != nil {
			t.Fatalf("native beacon reply decodes to %+v %v", b, err)
		}
	})
	t.Run("load-targets", func(t *testing.T) {
		got, err := EncodeLoadTargets(cephmds.LoadTargets{GlobalID: 4242, Targets: []int32{0, 2}}, wire.DefaultLimit)
		if err != nil {
			t.Fatal(err)
		}
		sameMDSRoleMessage(t, "load-targets", got, nativeMDSRoleMessage(t, vectors, "load-targets"))
	})
	want := map[int32][]uint64{1: {2}, 3: {9, 4}}
	got, err := EncodeRemoveSnaps(cephmds.RemoveSnaps{Snaps: want}, wire.DefaultLimit)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"remove-snaps", "remove-snaps-reply"} {
		native := nativeMDSRoleMessage(t, vectors, name)
		sameMDSRoleMessage(t, name, got, native)
		r, version, err := DecodeRemoveSnaps(native, wire.DefaultLimit)
		if err != nil || version != 0 || !reflect.DeepEqual(r.Snaps, want) {
			t.Fatalf("native %s decodes to %+v %d %v", name, r, version, err)
		}
	}
	for _, name := range []string{"mdsmap-null", "mdsmap-standby"} {
		t.Run(name, func(t *testing.T) {
			var receipt struct {
				Epoch uint32 `json:"epoch"`
				Map   string `json:"encoded_map_hex"`
			}
			if err := json.Unmarshal(vectors[name].Decoded, &receipt); err != nil {
				t.Fatal(err)
			}
			m, err := DecodeMDSMapMessage(nativeMDSRoleMessage(t, vectors, name), wire.DefaultLimit)
			if err != nil || m.FSID != fsid || m.Epoch != receipt.Epoch || m.Map.Epoch != receipt.Epoch || !bytes.Equal(m.RawMap, mdsRoleHex(t, receipt.Map)) {
				t.Fatalf("native %s decodes to epoch %d/%d: %v", name, m.Epoch, m.Map.Epoch, err)
			}
			if name == "mdsmap-null" {
				if m.Epoch != math.MaxUint32 || len(m.Map.Daemons) != 0 {
					t.Fatalf("native null map: epoch %d, %d daemons", m.Epoch, len(m.Map.Daemons))
				}
				return
			}
			address := ceph.Address{Type: 2, Nonce: 9, Endpoint: netip.MustParseAddrPort("192.0.2.7:6800")}
			if m.Epoch != 12 || len(m.Map.Daemons) != 1 {
				t.Fatalf("native standby map: epoch %d, %d daemons", m.Epoch, len(m.Map.Daemons))
			}
			d := m.Map.Daemons[0]
			if d.GID != 4242 || d.Name != "go-a0" || d.Rank != -1 || d.State != cephmds.StateStandby || d.StateSequence != 3 ||
				!reflect.DeepEqual(d.Addresses, []ceph.Address{address}) || d.MDSFeatures != 0x3fff || d.JoinFSCID != -1 {
				t.Fatalf("native standby entry decodes to %+v", d)
			}
		})
	}
}
