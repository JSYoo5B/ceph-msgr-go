package mds

import (
	"bytes"
	"errors"
	"reflect"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/msgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/wire"
)

// Synthetic round trips and refusals of the MDS daemon-role control codecs.
// Native byte parity is checked against the pinned encoder's vectors in
// daemon_control_native_test.go.

func testBeacon(state int32) Beacon {
	b := Beacon{
		LastEpochSeen: 12, GlobalID: 4242, State: state, Seq: 7, Name: "go-a0",
		Compat: CompatSet{
			Compatible:         FeatureSet{Names: []NamedFeature{}},
			ReadOnlyCompatible: FeatureSet{Names: []NamedFeature{}},
			Incompatible:       FeatureSet{Mask: 0x6, Names: []NamedFeature{{ID: 1, Name: "base v0.20"}, {ID: 2, Name: "client writeable ranges"}}},
		},
		Health:      []HealthMetric{{Type: 3, Severity: HealthWarn, Message: "slow", Metadata: map[string]string{"b": "2", "a": "1"}}},
		MDSFeatures: 0x3fff, FS: "cephfs",
	}
	b.FSID[0], b.FSID[15] = 0xaa, 0x55
	if state == StateBoot {
		b.SysInfo = map[string]string{"hostname": "h", "arch": "x86_64"}
	}
	return b
}

func TestBeaconRoundTripsWithAndWithoutSysInfo(t *testing.T) {
	for _, state := range []int32{StateBoot, StateStandby} {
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
		other := testBeacon(StateBoot + StateStandby - state)
		om, _ := EncodeBeacon(other, 0)
		if (state == StateBoot) != (len(m.Front) > len(om.Front)) {
			t.Fatalf("sys_info presence in state %d", state)
		}
	}
}

func TestBeaconRefusesContentThePinnedEncoderCannotWrite(t *testing.T) {
	for name, mutate := range map[string]func(*Beacon){
		"compat bit 0":          func(b *Beacon) { b.Compat.Compatible.Mask = 1 },
		"names out of order":    func(b *Beacon) { b.Compat.Incompatible.Names[1].ID = 1 },
		"health null type":      func(b *Beacon) { b.Health[0].Type = 0 },
		"health severity":       func(b *Beacon) { b.Health[0].Severity = 3 },
		"sys_info in standby":   func(b *Beacon) { b.State = StateStandby },
		"too many metrics":      func(b *Beacon) { b.Health = make([]HealthMetric, MaxHealthMetrics+1) },
		"exceeds a frame limit": func(b *Beacon) { b.Name = string(make([]byte, 5000)) },
	} {
		b := testBeacon(StateBoot)
		mutate(&b)
		if _, err := EncodeBeacon(b, 4096); !errors.Is(err, ErrDaemonControlContent) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestBeaconDecodeRefusesNonPinnedFields(t *testing.T) {
	m, err := EncodeBeacon(testBeacon(StateStandby), 0)
	if err != nil {
		t.Fatal(err)
	}
	// Offsets in the standby beacon front: Paxos prefix 18, fsid 16,
	// global_id 8, state 4, seq 8, name 4+5, then standby_for_rank.
	rank := 18 + 16 + 8 + 4 + 8 + 9
	mutate := func(f func([]byte)) msgr.MessageData {
		c := m
		c.Front = bytes.Clone(m.Front)
		f(c.Front)
		return c
	}
	for name, bad := range map[string]msgr.MessageData{
		"session mon":      mutate(func(p []byte) { p[8] = 0 }),
		"standby for rank": mutate(func(p []byte) { p[rank] = 0 }),
		"epoch over u32":   mutate(func(p []byte) { p[4] = 1 }),
		"trailing byte":    {Type: 100, Version: 8, CompatVersion: 6, Front: append(bytes.Clone(m.Front), 0)},
		"other header":     {Type: 100, Version: 7, CompatVersion: 6, Front: m.Front},
		"data segment":     {Type: 100, Version: 8, CompatVersion: 6, Front: m.Front, Data: []byte{1}},
	} {
		if _, err := DecodeBeacon(bad, 0); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	for n := range len(m.Front) {
		if _, err := DecodeBeacon(msgr.MessageData{Type: 100, Version: 8, CompatVersion: 6, Front: m.Front[:n]}, 0); err == nil {
			t.Fatalf("truncation at %d accepted", n)
		}
	}
	if _, err := DecodeBeacon(m, 64); !errors.Is(err, wire.ErrLimit) {
		t.Fatalf("limit: %v", err)
	}
}

func TestLoadTargetsEncodesAnOrderedRankSet(t *testing.T) {
	m, err := EncodeLoadTargets(LoadTargets{GlobalID: 4242, Targets: []int32{0, 2}}, 0)
	if err != nil {
		t.Fatal(err)
	}
	want := []byte{0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 0, 0, 0, 0, 0, 0, 0, 0, 0x92, 0x10, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0}
	if m.Type != 0x20a || m.Version != 1 || m.CompatVersion != 1 || !bytes.Equal(m.Front, want) {
		t.Fatalf("%+v", m)
	}
	for _, targets := range [][]int32{{2, 0}, {1, 1}} {
		if _, err := EncodeLoadTargets(LoadTargets{Targets: targets}, 0); !errors.Is(err, ErrDaemonControlContent) {
			t.Fatalf("%v: %v", targets, err)
		}
	}
}

func TestRemoveSnapsRoundTripsAndRefusesUnorderedPools(t *testing.T) {
	r := RemoveSnaps{Snaps: map[int32][]uint64{3: {9, 4}, 1: {2}}}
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
	if _, _, err := DecodeRemoveSnaps(msgr.MessageData{Type: 90, Version: 1, CompatVersion: 1, Front: swapped}, 0); !errors.Is(err, ErrMap) {
		t.Fatalf("unordered pools: %v", err)
	}
	big := RemoveSnaps{Snaps: map[int32][]uint64{0: make([]uint64, MaxSnapEntries)}}
	if _, err := EncodeRemoveSnaps(big, 0); !errors.Is(err, ErrDaemonControlContent) {
		t.Fatalf("bound: %v", err)
	}
}
