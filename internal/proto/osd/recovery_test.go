package osd

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	c "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func checkRecoveryFrame[T any](t *testing.T, v T, encode func(T, uint32) (message.Message, error), decode func(message.Message, uint32) (T, error)) {
	t.Helper()
	m, err := encode(v, 4096)
	if err != nil {
		t.Fatal(err)
	}
	size := uint32(41 + len(m.Front) + len(m.Data))
	if _, err := encode(v, size); err != nil {
		t.Fatal(err)
	}
	got, err := decode(m, size)
	if err != nil || !reflect.DeepEqual(v, got) {
		t.Fatalf("decoded %#v expected %#v: %v", got, v, err)
	}
	if _, err := encode(v, size-1); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("encode limit", err)
	}
	if _, err := decode(m, size-1); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("decode limit", err)
	}
	for i := range m.Front {
		short := m
		short.Front = short.Front[:i]
		if got, err := decode(short, size); !errors.Is(err, message.ErrFrame) || !reflect.DeepEqual(got, *new(T)) {
			t.Fatalf("accepted prefix %d", i)
		}
	}
	m.Version++
	if _, err := decode(m, size); !errors.Is(err, wire.ErrVersion) || !strings.Contains(err.Error(), "MOSD") || !strings.Contains(err.Error(), "admitted") {
		t.Fatal("version", err)
	}
}

func TestRecoveryBounds(t *testing.T) {
	obj := c.HObject{Name: "chunk"}
	info := []byte{3, 1, 1, 0, 0, 0, 8}
	cursor := c.RecoveryProgress{DataTo: 1234, OmapTo: "next"}
	batch := c.RecoveryBatch{MapEpoch: 42, MinEpoch: 31, From: ceph.PGShard{OSD: 4, Shard: -1}}
	checkRecoveryFrame(t, c.OSDPGPull{RecoveryBatch: batch, Pulls: []c.RecoveryPull{{Object: obj, Info: info, Progress: cursor}}}, EncodeOSDPGPull, DecodeOSDPGPull)
	push := c.OSDPGPush{RecoveryBatch: batch, Repair: true, Pushes: []c.RecoveryPush{{Object: obj, Info: info, Before: cursor, After: c.RecoveryProgress{DataTo: 2048}, Included: []c.RecoveryExtent{{Offset: 1400, Length: 1}}, Data: []byte{42}, OmapHeader: []byte{5}}}}
	checkRecoveryFrame(t, push, EncodeOSDPGPush, DecodeOSDPGPush)
	push.Pushes[0].Included[0].Length = 2
	if _, err := EncodeOSDPGPush(push, 4096); !errors.Is(err, c.ErrOSDPeerContent) {
		t.Fatal("short payload", err)
	}
	checkRecoveryFrame(t, c.OSDPGPushReply{RecoveryBatch: batch, Objects: []c.HObject{obj}}, EncodeOSDPGPushReply, DecodeOSDPGPushReply)
	checkRecoveryFrame(t, c.OSDPGScan{Op: 2, MapEpoch: 42, QueryEpoch: 30, Begin: obj, Digest: []byte{0, 0, 0, 0}}, EncodeOSDPGScan, DecodeOSDPGScan)
	checkRecoveryFrame(t, c.OSDPGBackfill{Op: 4, MapEpoch: 42, QueryEpoch: 30, Last: obj, LegacyStats: []byte{2, 2, 0, 0, 0, 0}, Stats: []byte{30, 22, 0, 0, 0, 0}}, EncodeOSDPGBackfill, DecodeOSDPGBackfill)
}

func TestRecoveryAggregateLimits(t *testing.T) {
	var limits pushLimits
	if err := limits.addOmap(maxOSDPeerEntries); err != nil {
		t.Fatal(err)
	}
	if err := limits.addOmap(1); !errors.Is(err, c.ErrRecoveryOmapCount) {
		t.Fatal(err)
	}
	if err := limits.addAttribute(1, (16<<20)-9); err != nil {
		t.Fatal(err)
	}
	if err := limits.addAttribute(0, 0); !errors.Is(err, c.ErrRecoveryAttributes) {
		t.Fatal(err)
	}
	m, err := EncodeOSDPGPush(c.OSDPGPush{}, 1024)
	if err != nil {
		t.Fatal(err)
	}
	const batchCount = 17 + 4 // pg_t and map epoch
	binary.LittleEndian.PutUint32(m.Front[batchCount:], maxPushCount+1)
	if _, err := DecodeOSDPGPush(m, 1024); !errors.Is(err, c.ErrRecoveryPushCount) {
		t.Fatal(err)
	}
}

func TestRecoveryControlBounds(t *testing.T) {
	pg := c.SPGID{PG: ceph.PGID{Pool: 42}, Shard: -1}
	objects := []c.RecoveryObject{{Object: c.HObject{Name: "old"}, Version: ceph.EVersion{Epoch: 4, Version: 25}}}
	checkRecoveryFrame(t, c.OSDRecoveryReserve{PG: pg, Op: 3}, EncodeOSDRecoveryReserve, DecodeOSDRecoveryReserve)
	checkRecoveryFrame(t, c.OSDBackfillReserve{PG: pg, Op: 5, PrimaryBytes: 12}, EncodeOSDBackfillReserve, DecodeOSDBackfillReserve)
	checkRecoveryFrame(t, c.OSDBackfillReserve{PG: pg, Legacy: true, Op: 1}, EncodeOSDBackfillReserve, DecodeOSDBackfillReserve)
	checkRecoveryFrame(t, c.OSDPGBackfillRemove{PG: pg, Objects: objects}, EncodeOSDPGBackfillRemove, DecodeOSDPGBackfillRemove)
	checkRecoveryFrame(t, c.OSDPGRecoveryDelete{RecoveryBatch: c.RecoveryBatch{PG: pg, Cost: 10}, Objects: objects}, EncodeOSDPGRecoveryDelete, DecodeOSDPGRecoveryDelete)
	checkRecoveryFrame(t, c.OSDPGRecoveryDeleteReply{PG: pg, Objects: objects}, EncodeOSDPGRecoveryDeleteReply, DecodeOSDPGRecoveryDeleteReply)
}

func TestRecoveryExtentRefusals(t *testing.T) {
	push := c.RecoveryPush{Info: []byte{3, 1, 0, 0, 0, 0}, Data: []byte("abc"), Included: []c.RecoveryExtent{{Offset: 100, Length: 1}, {Offset: 200, Length: 2}}}
	encode := func(p c.RecoveryPush) (message.Message, error) {
		return EncodeOSDPGPush(c.OSDPGPush{Pushes: []c.RecoveryPush{p}}, 4096)
	}
	good, err := encode(push)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = DecodeOSDPGPush(good, 4096); err != nil {
		t.Fatal(err)
	}
	// Locate the second extent by its unique wire value.
	var extent wire.Encoder
	extent.U64(200)
	extent.U64(2)
	start := bytes.Index(good.Front, extent.Data)
	if start < 0 || start != bytes.LastIndex(good.Front, extent.Data) {
		t.Fatal("ambiguous extent")
	}
	for _, tc := range []struct {
		name           string
		offset, length uint64
	}{
		{"overlap", 100, 2}, {"wrap", math.MaxUint64, 2}, {"short data", 200, 3}, {"long data", 200, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := good
			bad.Front = bytes.Clone(good.Front)
			binary.LittleEndian.PutUint64(bad.Front[start:], tc.offset)
			binary.LittleEndian.PutUint64(bad.Front[start+8:], tc.length)
			got, err := DecodeOSDPGPush(bad, 4096)
			if !errors.Is(err, message.ErrFrame) || !reflect.DeepEqual(got, c.OSDPGPush{}) {
				t.Fatal(got, err)
			}
		})
	}
	push.Included = append(push.Included, c.RecoveryExtent{Offset: 300})
	if _, err := encode(push); !errors.Is(err, c.ErrOSDPeerContent) {
		t.Fatal("empty extent", err)
	}
}

func TestRecoveryOperationRefusals(t *testing.T) {
	scan := c.OSDPGScan{Op: 2, Digest: []byte{0, 0, 0, 0}}
	m, err := EncodeOSDPGScan(scan, 4096)
	if err != nil {
		t.Fatal(err)
	}
	for _, op := range []uint32{1, 3} {
		scan.Op = op
		if _, err := EncodeOSDPGScan(scan, 4096); !errors.Is(err, c.ErrOSDPeerContent) {
			t.Fatal(op, err)
		}
		binary.LittleEndian.PutUint32(m.Front, op)
		if _, err := DecodeOSDPGScan(m, 4096); !errors.Is(err, message.ErrFrame) {
			t.Fatal(op, err)
		}
	}
	const reserveOp = 17 + 4 // pg_t and query epoch
	reserve, err := EncodeOSDRecoveryReserve(c.OSDRecoveryReserve{Op: 3}, 4096)
	if err != nil {
		t.Fatal(err)
	}
	binary.LittleEndian.PutUint32(reserve.Front[reserveOp:], 4)
	if _, err := DecodeOSDRecoveryReserve(reserve, 4096); !errors.Is(err, message.ErrFrame) {
		t.Fatal(err)
	}
	if _, err := EncodeOSDRecoveryReserve(c.OSDRecoveryReserve{Op: 4}, 4096); !errors.Is(err, c.ErrOSDPeerContent) {
		t.Fatal(err)
	}
	if _, err := EncodeOSDBackfillReserve(c.OSDBackfillReserve{Op: 6}, 4096); !errors.Is(err, c.ErrOSDPeerContent) {
		t.Fatal(err)
	}
	for _, legacy := range []bool{false, true} {
		last := uint32(5)
		if legacy {
			last = 2
		}
		m, err := EncodeOSDBackfillReserve(c.OSDBackfillReserve{Op: last, Legacy: legacy}, 4096)
		if err != nil {
			t.Fatal(err)
		}
		binary.LittleEndian.PutUint32(m.Front[reserveOp:], last+1)
		if _, err := DecodeOSDBackfillReserve(m, 4096); !errors.Is(err, message.ErrFrame) {
			t.Fatal(legacy, err)
		}
		m.CompatVersion++
		if _, err := DecodeOSDBackfillReserve(m, 4096); !errors.Is(err, wire.ErrVersion) || !strings.Contains(err.Error(), "3/3 or 5/4") {
			t.Fatal(err)
		}
	}
}
