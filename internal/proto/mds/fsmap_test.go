package mds

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func testFullMap() message.Message { return testFullMapVersion(8, 6) }

// testFullMapVersion ends the structure where the given version ends it.
func testFullMapVersion(version, compat uint8) message.Message {
	return fullMapWithMirror(version, compat, make([]byte, 5))
}

func fullMapWithMirror(version, compat uint8, mirror []byte) message.Message {
	var body, entry, front wire.Encoder
	body.U32(37)
	body.U64(2)
	body.U32(1)
	emptyCompat(&body)
	body.U8(1)
	body.U32(1)
	entry.U32(1)
	blob, _ := testMDSMap()
	entry.Bytes(blob)
	entry.Struct(1, 1, mirror)
	body.Struct(2, 1, entry.Data)
	body.U32(1)
	body.U64(50)
	body.U32(1)
	body.U32(0)
	body.U32(0)
	body.U8(1)
	if version >= 8 {
		body.U64(0) // btime
	}
	front.U32(37)
	front.Struct(version, compat, body.Data)
	return message.Message{Type: ceph.FSMapMessage, Version: 1, CompatVersion: 1, Front: front.Data}
}

func TestFullMapEnvelopeAndBounds(t *testing.T) {
	m := testFullMap()
	got, err := DecodeFSMap(m, 0)
	if err != nil || got.Epoch != 37 || len(got.Filesystems) != 1 || got.Filesystems[0].Map.Epoch != 23 || !bytes.Equal(got.RawMap, m.Front[4:]) {
		t.Fatal(err, got)
	}
	m.Front[4] = 9
	m.Front[5] = 9
	if got.RawFront[4] != 8 || got.RawMap[0] != 8 {
		t.Fatal("input still aliases decoded map")
	}
	if _, err := DecodeFSMap(m, 0); !errors.Is(err, wire.ErrVersion) {
		t.Fatal("new schema", err)
	}
	m = testFullMap()
	if _, err := DecodeFSMap(m, uint32(len(m.Front))+40); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("frame bound", err)
	}
	for i := range m.Front {
		short := m
		short.Front = m.Front[:i]
		if _, err := DecodeFSMap(short, 0); err == nil {
			t.Fatal("accepted prefix", i)
		}
	}
	m.Front[0]++
	if _, err := DecodeFSMap(m, 0); !errors.Is(err, ErrMap) {
		t.Fatal("unmatched epochs", err)
	}
	m = testFullMap()
	// Supply enough bytes to isolate the count cap from truncation.
	m.Front = append(m.Front, make([]byte, 31*(MaxMapEntries+1))...)
	binary.LittleEndian.PutUint32(m.Front[6:], uint32(len(m.Front)-10))
	binary.LittleEndian.PutUint32(m.Front[63:], MaxMapEntries+1)
	if _, err := DecodeFSMap(m, 0); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("filesystem count", err)
	}
}

func TestFullMapStructVersions(t *testing.T) {
	for _, tc := range []struct {
		version, compat uint8
		ok              bool
	}{{6, 6, false}, {7, 6, true}, {8, 6, true}, {9, 6, true}, {9, 9, false}, {7, 5, false}, {7, 7, false}, {8, 7, false}} {
		got, err := DecodeFSMap(testFullMapVersion(tc.version, tc.compat), 0)
		if tc.ok && (err != nil || got.Epoch != 37 || len(got.Filesystems) != 1 || got.RawMap[0] != tc.version) || !tc.ok && !errors.Is(err, wire.ErrVersion) {
			t.Fatal(tc.version, tc.compat, err)
		}
	}
	// The version decides whether btime follows, never the length.
	m := testFullMapVersion(7, 6)
	m.Front[4] = 8
	if _, err := DecodeFSMap(m, 0); err == nil {
		t.Fatal("version 8 without btime")
	}
	m = testFullMapVersion(8, 6)
	m.Front[4] = 7
	if _, err := DecodeFSMap(m, 0); err == nil {
		t.Fatal("version 7 with trailing bytes")
	}
	m = testFullMapVersion(7, 6)
	for i := range m.Front {
		short := m
		short.Front = m.Front[:i]
		if _, err := DecodeFSMap(short, 0); err == nil {
			t.Fatal("accepted version 7 prefix", i)
		}
	}
}

func TestFullMapMirrorPeer(t *testing.T) {
	var mirror, peer, remote wire.Encoder
	mirror.U8(1)
	mirror.U32(1)
	peer.Bytes([]byte("peer-id"))
	for _, field := range []string{"client.mirror", "remote", "remote-fs"} {
		remote.Bytes([]byte(field))
	}
	peer.Struct(1, 1, remote.Data)
	mirror.Struct(1, 1, peer.Data)
	for _, version := range []uint8{7, 8} {
		m := fullMapWithMirror(version, 6, mirror.Data)
		got, err := DecodeFSMap(m, 0)
		if err != nil || len(got.Filesystems) != 1 || !bytes.Contains(got.RawMap, mirror.Data) {
			t.Fatalf("FSMap %d lost mirror peer: %v", version, err)
		}
		if _, err := DecodeFSMap(fullMapWithMirror(version, 6, mirror.Data[:len(mirror.Data)-1]), 0); err == nil {
			t.Fatalf("FSMap %d accepted truncated mirror", version)
		}
	}
}
