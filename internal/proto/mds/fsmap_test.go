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

func testFullMap() message.Message {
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
	entry.Struct(1, 1, make([]byte, 5))
	body.Struct(2, 1, entry.Data)
	body.U32(1)
	body.U64(50)
	body.U32(1)
	body.U32(0)
	body.U32(0)
	body.U8(1)
	body.U64(0)
	front.U32(37)
	front.Struct(8, 6, body.Data)
	return message.Message{Type: ceph.FSMapMessage, Version: 1, CompatVersion: 1, Front: front.Data}
}

func TestFullMapEnvelopeAndBounds(t *testing.T) {
	m := testFullMap()
	got, err := DecodeFSMap(m, 0)
	if err != nil || got.Epoch != 37 || len(got.Filesystems) != 1 || got.Filesystems[0].Map.Epoch != 23 || !bytes.Equal(got.RawMap, m.Front[4:]) {
		t.Fatal(err, got)
	}
	m.Front[4] = 9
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
