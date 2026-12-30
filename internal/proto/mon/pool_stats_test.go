package mon

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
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
	// This record was encoded with no store report added to it.
	if stat.Sum != (ceph.ObjectStatSum{NumBytes: 4096, NumObjects: 2}) || stat.Store == nil || *stat.Store != (ceph.StoreStatfs{}) || stat.NumStoreStats != 0 {
		t.Fatalf("%+v store %+v", stat, stat.Store)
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
		if !ok || s.Objects != 0 || s.Bytes != 0 || s.Sum != (ceph.ObjectStatSum{}) || s.Store != nil || s.NumStoreStats != 0 || !bytes.Equal(s.Raw, stat.Data) {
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

// TestPoolStatsNativeCounters reads pool records that Ceph v20.2.4 encoded in
// a PG map digest with a different nonzero value in every field, and compares
// each field with Ceph's own dump of that digest. The version 4 record is the
// same native collection and log sizes behind its version byte, as a MON sends
// it without OSDENC.
func TestPoolStatsNativeCounters(t *testing.T) {
	data, err := os.ReadFile("../mgr/testdata/mgr-report-native-provenance.json")
	if err != nil {
		t.Fatal(err)
	}
	var proof struct {
		Fixtures map[string]struct {
			Bytes   string `json:"bytes_hex"`
			Decoded struct {
				Dump struct {
					Pools []struct {
						Sum           map[string]int64 `json:"stat_sum"`
						Store         map[string]int64 `json:"store_stats"`
						NumStoreStats int32            `json:"num_store_stats"`
					} `json:"pool_stats"`
				} `json:"dump"`
			} `json:"decoded"`
		} `json:"fixtures"`
	}
	if err := json.Unmarshal(data, &proof); err != nil {
		t.Fatal(err)
	}
	fixture := proof.Fixtures["digest-a"]
	native := fixture.Decoded.Dump.Pools[0]
	seen := map[int64]string{}
	for _, fields := range []map[string]int64{native.Sum, native.Store} {
		for name, v := range fields {
			if other, ok := seen[v]; ok || v == 0 {
				t.Fatalf("%s and %q share %d, or it is zero", name, other, v)
			}
			seen[v] = name
		}
	}
	const envelope = 1 + 1 + 4
	// The first pool record follows the digest envelope, four counters, the
	// pool count and the pool ID.
	digest := prototest.Hex(t, fixture.Bytes)[envelope+4*8+4+4:]
	size := func(b []byte) int { return envelope + int(binary.LittleEndian.Uint32(b[2:])) }
	v7 := digest[:size(digest)]
	collection := v7[envelope:]
	v4 := append([]byte{4}, collection[:size(collection)+2*8]...)

	req := cephmon.MonGetPoolStats{Pools: []string{"a"}}
	reply := func(record []byte) message.Message {
		var front wire.Encoder
		front.Raw(make([]byte, 34))
		front.U32(1)
		front.String("a")
		front.Raw(record)
		front.U8(1)
		return message.Message{Type: ceph.GetPoolStatsReplyMessage, Version: 2, CompatVersion: 1, Front: front.Data}
	}
	for name, record := range map[string][]byte{"version 7": v7, "version 4": v4} {
		t.Run(name, func(t *testing.T) {
			r, err := DecodeGetPoolStatsReply(reply(record), req, 0)
			if err != nil {
				t.Fatal(err)
			}
			got := r.Pools["a"]
			if sum := prototest.ObjectStatSum(got.Sum); !maps.Equal(sum, native.Sum) {
				t.Errorf("stat_sum %v, native %v", sum, native.Sum)
			}
			if got.Bytes != native.Sum["num_bytes"] || got.Objects != native.Sum["num_objects"] || !bytes.Equal(got.Raw, record) {
				t.Errorf("bytes %d objects %d raw %x", got.Bytes, got.Objects, got.Raw)
			}
			if record[0] == 4 {
				if got.Store != nil || got.NumStoreStats != 0 {
					t.Errorf("version 4 reports a store: %+v %d", got.Store, got.NumStoreStats)
				}
			} else if got.Store == nil || !maps.Equal(prototest.StoreStatfs(*got.Store), native.Store) || got.NumStoreStats != native.NumStoreStats {
				t.Errorf("store_stats %+v of %d, native %v of %d", got.Store, got.NumStoreStats, native.Store, native.NumStoreStats)
			}
			for i := range record {
				if _, err := DecodeGetPoolStatsReply(reply(record[:i]), req, 0); !errors.Is(err, message.ErrFrame) {
					t.Fatalf("record cut to %d bytes: %v", i, err)
				}
			}
		})
	}
	for version := range 7 {
		if version == 4 {
			continue
		}
		record := bytes.Clone(v7)
		record[0] = byte(version)
		if _, err := DecodeGetPoolStatsReply(reply(record), req, 0); !errors.Is(err, message.ErrFrame) {
			t.Errorf("version %d: %v", version, err)
		}
	}
}
