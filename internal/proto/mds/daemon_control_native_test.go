package mds

import (
	"bytes"
	"encoding/json"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"math"
	"net/netip"
	"reflect"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// mdsRoleVectors loads testdata/mds-role-native-provenance.json: the MDS
// daemon role's MON control messages built by fresh native Ceph v20.2.4
// (commit 7f793731f1b39eb4f465e960113d2363c311b964) objects and encoded by
// the canonical Message::encode with a stock MON session's MDS features,
// each decoded again by the native decoder: MMDSBeacon at boot and as a
// standby, the MON's beacon reply (MDSMonitor::preprocess_beacon's
// construction), MMDSLoadTargets, MRemoveSnaps and the MON's reply copying
// it, the null MDSMap and the null MDSMap holding only a standby's own entry
// (MDSMonitor::check_sub). Replay on Linux amd64 with Docker.
//
//	python3 tools/native_vectors.py compare mds_role 20.2.4
//
// Headers are an
// offline MessageFrame projection (sequence 1, ACK 3), not a ProtocolV2
// capture.
func mdsRoleVectors(t *testing.T) map[string]mdsVector {
	t.Helper()
	return daemonVectors(t, "tentacle", "role", 8)
}

// nativeMDSRoleMessage checks a vector's envelope: the header's type,
// version, compat and priority, TID 0, and empty middle and data segments.
func nativeMDSRoleMessage(t *testing.T, vectors map[string]mdsVector, name string) message.Message {
	t.Helper()
	v, ok := vectors[name]
	if !ok {
		t.Fatal("missing native vector", name)
	}
	m, _ := v.frame(t, name)
	if m.Transaction != 0 || v.Middle != "" || v.Data != "" {
		t.Fatal("unexpected control envelope", name, m)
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
