package mon

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Exercise the client direction against the independently encoded Ceph
// v20.2.4 MON service fixtures. The native request uses Paxos version 22
// so it is distinct from a fresh client's zero.
func TestPoolStatsNative(t *testing.T) {
	data, err := os.ReadFile("testdata/mon-service-native-provenance.json")
	if err != nil {
		t.Fatal(err)
	}
	var proof struct {
		Fixtures map[string]struct {
			Type, Version, Compat uint16
			Front                 string `json:"front_hex"`
		}
	}
	if err := json.Unmarshal(data, &proof); err != nil {
		t.Fatal(err)
	}
	vector := func(name string) message.Message {
		v := proof.Fixtures[name]
		front, err := hex.DecodeString(v.Front)
		if err != nil || len(front) == 0 {
			t.Fatal(name, err)
		}
		return message.Message{Type: v.Type, Version: v.Version, CompatVersion: v.Compat, Front: front}
	}
	fsid, err := ceph.ParseFSID("00112233-4455-6677-8899-aabbccddeeff")
	if err != nil {
		t.Fatal(err)
	}
	req := cephmon.MonGetPoolStats{PaxosVersion: 22, FSID: fsid, Pools: []string{"rbd", ".mgr"}}
	want := vector("get-pool-stats")
	got, err := EncodeGetPoolStats(req, uint32(want.FrameSize()))
	if err != nil || got.Type != want.Type || got.Version != want.Version || got.CompatVersion != want.CompatVersion || !bytes.Equal(got.Front, want.Front) {
		t.Fatal(got, err)
	}
	if _, err := EncodeGetPoolStats(req, uint32(want.FrameSize()-1)); !errors.Is(err, wire.ErrLimit) {
		t.Fatal(err)
	}
	reply := vector("get-pool-stats-reply")
	r, err := DecodeGetPoolStatsReply(reply, req, uint32(reply.FrameSize()))
	stat := r.Pools["rbd"]
	const start = 18 + 16 + 4 + 4 + 3
	if err != nil || r.Version != 27 || !r.PerPool || len(r.Pools) != 1 || stat.Bytes != 4096 || stat.Objects != 2 || !bytes.Equal(stat.Raw, reply.Front[start:len(reply.Front)-1]) {
		t.Fatal(r, err)
	}
	if _, err := DecodeGetPoolStatsReply(reply, req, uint32(reply.FrameSize()-1)); !errors.Is(err, wire.ErrLimit) {
		t.Fatal(err)
	}
	for i := range reply.Front {
		short := reply
		short.Front = short.Front[:i]
		if _, err := DecodeGetPoolStatsReply(short, req, 0); !errors.Is(err, message.ErrFrame) {
			t.Fatalf("prefix %d: %v", i, err)
		}
	}
	for _, offset := range []int{18, 34, 42, start + 1, start + 6 + 6, len(reply.Front) - 1} {
		bad := reply
		bad.Front = bytes.Clone(reply.Front)
		bad.Front[offset] = 255
		if _, err := DecodeGetPoolStatsReply(bad, req, 0); !errors.Is(err, message.ErrFrame) {
			t.Fatalf("offset %d: %v", offset, err)
		}
	}
}

func TestPoolStatsLegacyZeroAndOmission(t *testing.T) {
	var collection, stat, front wire.Encoder
	collection.Struct(20, 14, make([]byte, 304))
	collection.U32(0)
	stat.U8(4)
	stat.Struct(2, 2, collection.Data)
	stat.U64(0)
	stat.U64(0)
	front.Raw(make([]byte, 34))
	front.U32(2)
	for _, name := range []string{"a", "c"} {
		front.String(name)
		front.Raw(stat.Data)
	}
	front.U8(0)
	m := message.Message{Type: ceph.GetPoolStatsReplyMessage, Version: 2, CompatVersion: 1, Front: front.Data}
	req := cephmon.MonGetPoolStats{Pools: []string{"c", "b", "a"}}
	r, err := DecodeGetPoolStatsReply(m, req, 0)
	if err != nil || r.PerPool || len(r.Pools) != 2 {
		t.Fatal(r, err)
	}
	if _, ok := r.Pools["b"]; ok {
		t.Fatal("absent name reported")
	}
	for _, name := range []string{"a", "c"} {
		s, ok := r.Pools[name]
		if !ok || s.Objects != 0 || s.Bytes != 0 || !bytes.Equal(s.Raw, stat.Data) {
			t.Fatal(name, s)
		}
	}
	m.Front[42] = 'c'
	if _, err := DecodeGetPoolStatsReply(m, req, 0); !errors.Is(err, message.ErrFrame) {
		t.Fatal("duplicate name", err)
	}
	req.Pools = make([]string, codec.MaxMonEntries+1)
	if _, err := EncodeGetPoolStats(req, 0); !errors.Is(err, wire.ErrLimit) {
		t.Fatal(err)
	}
}
