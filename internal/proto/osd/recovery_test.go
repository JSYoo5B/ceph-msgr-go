package osd

import (
	"encoding/binary"
	"errors"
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
	binary.LittleEndian.PutUint32(m.Front[21:], maxPushCount+1)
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
