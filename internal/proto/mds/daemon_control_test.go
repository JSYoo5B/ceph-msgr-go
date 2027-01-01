package mds

import (
	"bytes"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"reflect"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Synthetic round trips and refusals of the MDS daemon-role control codecs.
// Native byte parity is checked against the pinned encoder's vectors in
// TestMDSRoleControlMatchesNativeEncoder.

func testBeacon(state int32) cephmds.Beacon {
	b := cephmds.Beacon{
		LastEpochSeen: 12, GlobalID: 4242, State: state, Seq: 7, Name: "go-a0",
		Compat: cephmds.CompatSet{
			Compatible:         cephmds.FeatureSet{Names: []cephmds.NamedFeature{}},
			ReadOnlyCompatible: cephmds.FeatureSet{Names: []cephmds.NamedFeature{}},
			Incompatible:       cephmds.FeatureSet{Mask: 0x6, Names: []cephmds.NamedFeature{{ID: 1, Name: "base v0.20"}, {ID: 2, Name: "client writeable ranges"}}},
		},
		Health:      []cephmds.HealthMetric{{Type: 3, Severity: cephmds.HealthWarn, Message: "slow", Metadata: map[string]string{"b": "2", "a": "1"}}},
		MDSFeatures: 0x3fff, FS: "cephfs",
	}
	b.FSID[0], b.FSID[15] = 0xaa, 0x55
	if state == cephmds.StateBoot {
		b.SysInfo = map[string]string{"hostname": "h", "arch": "x86_64"}
	}
	return b
}

func TestBeaconRoundTripsWithAndWithoutSysInfo(t *testing.T) {
	for _, state := range []int32{cephmds.StateBoot, cephmds.StateStandby} {
		b := testBeacon(state)
		m, err := EncodeBeacon(b, 0)
		if err != nil {
			t.Fatal(err)
		}
		if m.Type != 100 || m.Version != 8 || m.CompatVersion != 6 || m.Priority != 196 || len(m.Middle) != 0 || len(m.Data) != 0 {
			t.Fatalf("envelope %+v", m)
		}
		got, err := DecodeBeacon(m, 0)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, b) {
			t.Fatalf("state %d: %+v != %+v", state, got, b)
		}
		// The boot beacon carries a sys_info map the standby one has not.
		other := cephmds.StateBoot
		if state == cephmds.StateBoot {
			other = cephmds.StateStandby
		}
		om, err := EncodeBeacon(testBeacon(other), 0)
		if err != nil {
			t.Fatal(err)
		}
		if (state == cephmds.StateBoot) != (len(m.Front) > len(om.Front)) {
			t.Fatalf("sys_info presence in state %d", state)
		}
	}
}

func TestBeaconRefusesContentThePinnedEncoderCannotWrite(t *testing.T) {
	for name, mutate := range map[string]func(*cephmds.Beacon){
		"compat bit 0":          func(b *cephmds.Beacon) { b.Compat.Compatible.Mask = 1 },
		"names out of order":    func(b *cephmds.Beacon) { b.Compat.Incompatible.Names[1].ID = 1 },
		"health null type":      func(b *cephmds.Beacon) { b.Health[0].Type = 0 },
		"health severity":       func(b *cephmds.Beacon) { b.Health[0].Severity = 3 },
		"sys_info in standby":   func(b *cephmds.Beacon) { b.State = cephmds.StateStandby },
		"exceeds a frame limit": func(b *cephmds.Beacon) { b.Name = string(make([]byte, 5000)) },
	} {
		b := testBeacon(cephmds.StateBoot)
		mutate(&b)
		if _, err := EncodeBeacon(b, 4096); !errors.Is(err, cephmds.ErrDaemonControlContent) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestBeaconHealthMetricLimit(t *testing.T) {
	b := testBeacon(cephmds.StateBoot)
	b.Health = make([]cephmds.HealthMetric, MaxHealthMetrics)
	for i := range b.Health {
		b.Health[i].Type = 1
	}
	if _, err := EncodeBeacon(b, 0); err != nil {
		t.Fatal("at limit", err)
	}
	b.Health = append(b.Health, b.Health[0])
	if _, err := EncodeBeacon(b, 0); !errors.Is(err, cephmds.ErrDaemonControlContent) {
		t.Fatal("too many metrics", err)
	}
}

func TestBeaconDecodeRefusesNonPinnedFields(t *testing.T) {
	m, err := EncodeBeacon(testBeacon(cephmds.StateStandby), 0)
	if err != nil {
		t.Fatal(err)
	}
	// Offsets in the standby beacon front: Paxos prefix 18, fsid 16,
	// global_id 8, state 4, seq 8, name 4+5, then standby_for_rank.
	const sessionMon = 8
	const epochHigh = 4
	const rank = 18 + 16 + 8 + 4 + 8 + 9
	mutate := func(f func([]byte)) message.Message {
		c := m
		c.Front = bytes.Clone(m.Front)
		f(c.Front)
		return c
	}
	for name, bad := range map[string]message.Message{
		"session mon":      mutate(func(p []byte) { p[sessionMon] = 0 }),
		"standby for rank": mutate(func(p []byte) { p[rank] = 0 }),
		"epoch over u32":   mutate(func(p []byte) { p[epochHigh] = 1 }),
		"trailing byte":    {Type: ceph.MDSBeaconMessage, Version: 8, CompatVersion: 6, Front: append(bytes.Clone(m.Front), 0)},
		"other header":     {Type: ceph.MDSBeaconMessage, Version: 7, CompatVersion: 6, Front: m.Front},
		"data segment":     {Type: ceph.MDSBeaconMessage, Version: 8, CompatVersion: 6, Front: m.Front, Data: []byte{1}},
	} {
		want := ErrMap
		switch name {
		case "other header":
			want = wire.ErrVersion
		case "data segment", "trailing byte":
			want = message.ErrFrame
		}
		if _, err := DecodeBeacon(bad, 0); !errors.Is(err, want) {
			t.Errorf("%s: got %v, want %v", name, err, want)
		}
	}
	for n := range len(m.Front) {
		if _, err := DecodeBeacon(message.Message{Type: ceph.MDSBeaconMessage, Version: 8, CompatVersion: 6, Front: m.Front[:n]}, 0); !errors.Is(err, message.ErrFrame) {
			t.Fatalf("truncation at %d: want frame error, got %v", n, err)
		}
	}
	if _, err := DecodeBeacon(m, 64); !errors.Is(err, wire.ErrLimit) {
		t.Fatalf("limit: %v", err)
	}
}

func TestLoadTargetsEncodesAnOrderedRankSet(t *testing.T) {
	m, err := EncodeLoadTargets(cephmds.LoadTargets{GlobalID: 4242, Targets: []int32{0, 2}}, 0)
	if err != nil {
		t.Fatal(err)
	}
	want := []byte{0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 0, 0, 0, 0, 0, 0, 0, 0, 0x92, 0x10, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0}
	if m.Type != 0x20a || m.Version != 1 || m.CompatVersion != 1 || !bytes.Equal(m.Front, want) {
		t.Fatalf("%+v", m)
	}
	for _, targets := range [][]int32{{2, 0}, {1, 1}} {
		if _, err := EncodeLoadTargets(cephmds.LoadTargets{Targets: targets}, 0); !errors.Is(err, cephmds.ErrDaemonControlContent) {
			t.Fatalf("%v: %v", targets, err)
		}
	}
}

func TestRemoveSnapsRoundTripsAndRefusesUnorderedPools(t *testing.T) {
	r := cephmds.RemoveSnaps{Snaps: map[int32][]uint64{3: {9, 4}, 1: {2}}}
	m, err := EncodeRemoveSnaps(r, 0)
	if err != nil {
		t.Fatal(err)
	}
	got, version, err := DecodeRemoveSnaps(m, 0)
	if err != nil || version != 0 || !reflect.DeepEqual(got, r) {
		t.Fatalf("%+v %d %v", got, version, err)
	}
	// Swap the two pool entries (pool 1 with one snapshot first).
	front := bytes.Clone(m.Front)
	first, second := front[22:22+4+4+8], front[22+16:]
	swapped := append(append(append([]byte(nil), front[:22]...), second...), first...)
	if _, _, err := DecodeRemoveSnaps(message.Message{Type: 90, Version: 1, CompatVersion: 1, Front: swapped}, 0); !errors.Is(err, ErrMap) {
		t.Fatalf("unordered pools: %v", err)
	}
	big := cephmds.RemoveSnaps{Snaps: map[int32][]uint64{0: make([]uint64, MaxSnapEntries)}}
	if _, err := EncodeRemoveSnaps(big, 0); !errors.Is(err, cephmds.ErrDaemonControlContent) {
		t.Fatalf("bound: %v", err)
	}
}
