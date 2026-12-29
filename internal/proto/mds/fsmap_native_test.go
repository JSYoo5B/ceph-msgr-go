package mds

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

// TestFullMapNativeTakeover checks the stock MON fronts observed by
// TestCephFullFSMapIntegration over secure IPv4:
//   - Tentacle v20.2.4 writes structure version 8. Key type aes256k,
//     quay.io/ceph/ceph at sha256:6bb1c8a42fbc0bf87938946990b65174466997bc11c31eb5a323225a779fd8f9.
//   - Reef v18.2.7 writes structure version 7. Key type aes,
//     quay.io/ceph/ceph at sha256:1b9158ce28975f95def6a0ad459fa19f1336506074267a4b47c1bd914a00fec0.
//
// Save RawFront for the first and promoted maps in a disposable run.
// Replace the four IPv4 octets per daemon with TEST-NET-1 addresses.
// For each sanitized RawMap (the front after the first four bytes),
// the same image's ceph-dencoder type FSMap import INPUT decode dump_json supplied the
// fields below and decode encode export reproduced the bytes exactly.
// These vectors cover the front only. The live row checks the original
// addresses against fs dump before any sanitization.
//
//spec:vector MDS/CephFS transport
func TestFullMapNativeTakeover(t *testing.T) {
	type daemon struct {
		gid            uint64
		name, endpoint string
		nonce          uint32
	}
	first := daemon{14668, "map-first-0", "192.0.2.1:6800", 3173857943}
	promoted := daemon{14855, "map-second-0", "192.0.2.2:6800", 4039912149}
	reefFirst := daemon{14780, "map-first-0", "192.0.2.1:6800", 3168792863}
	reefPromoted := daemon{15002, "map-second-1", "192.0.2.2:6800", 801954855}
	check := func(got cephmds.Daemon, want daemon, rank, state int32) {
		t.Helper()
		if got.GID != want.gid || got.Name != want.name || got.Rank != rank || got.State != state || len(got.Addresses) != 1 || got.Addresses[0].Endpoint.String() != want.endpoint || got.Addresses[0].Type != 2 || got.Addresses[0].Nonce != want.nonce {
			t.Fatal("native MDS differs", got, want)
		}
	}
	for _, tc := range []struct {
		name, hash           string
		version              byte
		epoch, firstEpoch    uint32
		first, active, spare daemon
	}{
		{"fsmap-before", "bf50394d3ad32deaeeaf93636b8dfdf9aa1195c58f6dcdaf572e0cc1165f2102", 8, 13, 7, first, daemon{4986, "map-second-1", "192.0.2.3:6800", 2251320309}, promoted},
		{"fsmap-after", "9ca28d440b581848824a7bf86193952f2d33cdb2581dfe631e1d8160c19fa228", 8, 18, 7, first, promoted, daemon{5037, "map-second-1", "192.0.2.3:6800", 1720305566}},
		{"reef/fsmap-before", "a50c2a6a969ccf3b90afe1a2019a0724773a41ab8b51cbdf100b284842d2a6c8", 7, 17, 9, reefFirst, daemon{5088, "map-second-0", "192.0.2.3:6800", 4167094776}, reefPromoted},
		{"reef/fsmap-after", "57c1571ed6883d54a41caef6d10bae9f42914801e442674b60d5bc75456b71b2", 7, 22, 9, reefFirst, reefPromoted, daemon{15056, "map-second-0", "192.0.2.3:6800", 349559852}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := nativeMapBytes(t, tc.name, "front")
			if fmt.Sprintf("%x", sha256.Sum256(raw)) != tc.hash {
				t.Fatal("native front changed")
			}
			m, err := DecodeFSMap(message.Message{Type: ceph.FSMapMessage, Version: 1, CompatVersion: 1, Front: raw}, 0)
			if err != nil || m.Epoch != tc.epoch || !bytes.Equal(m.RawFront, raw) || !bytes.Equal(m.RawMap, raw[4:]) || m.RawMap[0] != tc.version || len(m.Filesystems) != 2 || len(m.Standbys) != 1 {
				t.Fatal(m.Epoch, err)
			}
			a, b := m.Filesystems[0], m.Filesystems[1]
			if a.ID != 1 || a.Map.Name != "map-first" || a.Map.Epoch != tc.firstEpoch || b.ID != 2 || b.Map.Name != "map-second" || b.Map.Epoch != tc.epoch || len(a.Map.Daemons) != 1 || len(b.Map.Daemons) != 1 {
				t.Fatal("filesystem mismatch")
			}
			check(a.Map.Daemons[0], tc.first, 0, cephmds.StateActive)
			check(b.Map.Daemons[0], tc.active, 0, cephmds.StateActive)
			check(m.Standbys[0], tc.spare, -1, cephmds.StateStandby)
		})
	}
}
