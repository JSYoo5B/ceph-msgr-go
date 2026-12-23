package mon

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"reflect"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

//spec:unit MON daemon role
func TestKVDataForms(t *testing.T) {
	for _, tc := range []struct {
		v     cephmon.KVData
		front string
	}{
		{cephmon.KVData{Version: 1, Prefix: "p", Entries: []cephmon.KVEntry{{Key: "pa", Value: []byte{0, 255}}, {Key: "pb", Value: []byte{}}}},
			"0100000000000000" + "0100000070" + "00" + "02000000" + "02000000706101" + "0200000000ff" + "02000000706201" + "00000000"},
		{cephmon.KVData{Version: 2, Prefix: "p", Incremental: true, Entries: []cephmon.KVEntry{{Key: "pa", Deleted: true}}},
			"0200000000000000" + "0100000070" + "01" + "01000000" + "02000000706100"},
		{cephmon.KVData{Version: 3, Prefix: "p", Incremental: true, Entries: []cephmon.KVEntry{}},
			"0300000000000000" + "0100000070" + "01" + "00000000"},
	} {
		m, err := EncodeKVData(tc.v, 0)
		if err != nil || hex.EncodeToString(m.Front) != tc.front {
			t.Fatalf("encoded %x: %v", m.Front, err)
		}
		for n := range len(m.Front) {
			short := m
			short.Front = m.Front[:n]
			if _, err := DecodeKVData(short, 0); !errors.Is(err, message.ErrFrame) {
				t.Fatalf("truncation %d: %v", n, err)
			}
		}
		got, err := DecodeKVData(m, 0)
		clear(m.Front)
		if err != nil || !reflect.DeepEqual(got, tc.v) {
			t.Fatalf("decoded %#v: %v", got, err)
		}
	}
}

func TestKVDataRefusals(t *testing.T) {
	for _, entries := range [][]cephmon.KVEntry{
		{{Key: "b"}, {Key: "a"}}, {{Key: "a"}, {Key: "a"}}, {{Deleted: true, Value: []byte{0}}}, make([]cephmon.KVEntry, codec.MaxMonEntries+1),
	} {
		if _, err := EncodeKVData(cephmon.KVData{Entries: entries}, 0); !errors.Is(err, ceph.ErrMonMessageContent) {
			t.Fatal(err)
		}
	}
	v := cephmon.KVData{Entries: []cephmon.KVEntry{{Key: "a"}, {Key: "b", Value: []byte("data")}}}
	m, err := EncodeKVData(v, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, limit := range []uint32{message.HeaderSize + 17 + 4, uint32(m.FrameSize() - 1)} {
		if _, err := EncodeKVData(v, limit); !errors.Is(err, wire.ErrLimit) {
			t.Fatal(limit, err)
		}
		if _, err := DecodeKVData(m, limit); !errors.Is(err, wire.ErrLimit) {
			t.Fatal(limit, err)
		}
	}
	m.Front = bytes.Replace(m.Front, []byte("b"), []byte("a"), 1)
	if _, err := DecodeKVData(m, 0); !errors.Is(err, message.ErrFrame) {
		t.Fatal("duplicate key", err)
	}
	binary.LittleEndian.PutUint32(m.Front[13:], codec.MaxMonEntries+1)
	if _, err := DecodeKVData(m, 0); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("count", err)
	}
}
