package osd

import (
	"bytes"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Unit tests of the part-2 peering and replication codecs: round trips of
// every message with each optional field present and absent, refusal of the
// header versions inside each compat range that no pinned encoder writes
// (MOSDRepOp 1 and 2 among them), and refusal of malformed input.
// TestOSDPeeringMatchesNative and TestOSDPeeringNativeRefusals check native
// parity.

func testStructure(version, compat uint8, payload ...byte) []byte {
	e := wire.Encoder{}
	e.Struct(version, compat, payload)
	return e.Data
}

func testPGInfo(pg ceph.PGID) []byte {
	e := wire.Encoder{}
	EncodePGID(&e, pg)
	e.Raw([]byte{1, 2, 3})
	return testStructure(34, 26, e.Data...)
}

var (
	testHistory       = testStructure(10, 4, 9, 9)
	testPastIntervals = testStructure(1, 1, 0)
	testLease         = cephosd.PGLease{ReadableUntil: SpanOf(1500 * time.Millisecond), ReadableUntilUB: SpanOf(3250 * time.Millisecond), Interval: SpanOf(-250 * time.Millisecond)}
	testLeaseAck      = cephosd.PGLeaseAck{ReadableUntilUB: SpanOf(3250 * time.Millisecond)}
	testReqID         = cephosd.OSDReqID{NameType: 8, NameNum: 4123, TID: 0x1122, Inc: 7}
	testObject        = cephosd.HObject{Name: "go-obj", Snap: 0xfffffffffffffffe, Hash: 0x8c3d2115, Namespace: "ns", Pool: 5}
	testTrace         = cephosd.BlkinTrace{TraceID: 1, SpanID: 2, ParentSpanID: 3}
)

func testHObject(o cephosd.HObject) []byte {
	e := wire.Encoder{}
	encodeHObject(&e, o)
	return e.Data
}

type osdPeerCase struct {
	encode func(uint32) (message.Message, error)
	decode func(message.Message, uint32) (any, error)
	value  any
}

func osdPeerCases() map[string]osdPeerCase {
	ec := cephosd.SPGID{PG: ceph.PGID{Pool: 6, Seed: 3}, Shard: 2}
	rep := cephosd.SPGID{PG: ceph.PGID{Pool: 5, Seed: 0x15}, Shard: -1}
	notify := cephosd.OSDPGNotify2{PG: cephosd.SPGID{PG: ceph.PGID{Pool: 6, Seed: 3}, Shard: 1}, Notify: cephosd.PGNotify{QueryEpoch: 40, EpochSent: 41, Info: testPGInfo(ceph.PGID{Pool: 6, Seed: 3}), To: 1, From: 2, PastIntervals: testPastIntervals, PGFeatures: 1}}
	query := cephosd.OSDPGQuery2{PG: ec, Query: cephosd.PGQuery{Type: cephosd.PGQueryLog, Since: ceph.EVersion{Version: 7, Epoch: 40}, History: testHistory, EpochSent: 43, To: 2, From: 1}}
	info := cephosd.OSDPGInfo2{PG: rep, EpochSent: 45, MinEpoch: 44, Info: testPGInfo(rep.PG)}
	infoBoth := info
	infoBoth.Lease, infoBoth.LeaseAck = &testLease, &testLeaseAck
	infoAck := info
	infoAck.LeaseAck = &testLeaseAck
	log := cephosd.OSDPGLog{Epoch: 46, QueryEpoch: 45, Info: testPGInfo(rep.PG), Log: testStructure(7, 3, 1), Missing: testStructure(5, 2, 2), PastIntervals: testPastIntervals, To: 1, From: 0}
	logLease := log
	logLease.Lease = &testLease
	repop := cephosd.OSDRepOp{TID: 0x7788, MapEpoch: 50, MinEpoch: 48, ReqID: testReqID, PG: rep, Object: testObject, AcksWanted: cephosd.OSDFlagAck | cephosd.OSDFlagOnDisk,
		Version: ceph.EVersion{Version: 13, Epoch: 50}, LogEntries: []byte("entries"), PGStats: testStructure(30, 22, 4), PGTrimTo: ceph.EVersion{Version: 2, Epoch: 40},
		NewTempObject: testHObject(cephosd.HObject{Name: "temp_go-obj", Pool: 5}), DiscardTempObject: testHObject(cephosd.HObject{Pool: -1 << 63}),
		From: ceph.PGShard{OSD: 1, Shard: -1}, PGCommittedTo: ceph.EVersion{Version: 12, Epoch: 50}, Middle: []byte("txn-meta"), Data: []byte("txn-data")}
	repopTraced := repop
	repopTraced.Trace, repopTraced.HitSetHistory, repopTraced.Middle = testTrace, testStructure(1, 1, 5), nil
	reply := cephosd.OSDRepOpReply{TID: 0x99aa, MapEpoch: 52, MinEpoch: 49, Trace: testTrace, ReqID: testReqID, PG: cephosd.SPGID{PG: ec.PG, Shard: 0}, AckType: cephosd.OSDFlagOnDisk, Result: -5,
		LastCompleteOnDisk: ceph.EVersion{Version: 1, Epoch: 51}, From: ceph.PGShard{OSD: 4, Shard: 2}}
	ulm := cephosd.OSDPGUpdateLogMissing{MapEpoch: 54, PG: cephosd.SPGID{PG: ec.PG, Shard: 1}, From: 0, RepTID: 0x55aa, Entries: [][]byte{testStructure(15, 4, 1), testStructure(15, 4, 2)},
		MinEpoch: 52, PGTrimTo: ceph.EVersion{Version: 2, Epoch: 40}, PGCommittedTo: ceph.EVersion{Version: 30, Epoch: 54}}
	ulmReply := ulm.Reply(1, ceph.EVersion{Version: 31, Epoch: 54})
	write := cephosd.OSDECSubOpWrite{PG: ec, MapEpoch: 55, MinEpoch: 53, Op: cephosd.ECSubWrite{Version: 5, From: ceph.PGShard{OSD: 1, Shard: 0}, TID: 0x6611, ReqID: testReqID, Rest: []byte("rest")}, Trace: testTrace, Data: []byte("data")}
	write4 := write
	write4.Op.Version, write4.Data = 4, nil
	writeReply := cephosd.OSDECSubOpWriteReply{PG: cephosd.SPGID{PG: ec.PG, Shard: 0}, MapEpoch: 55, MinEpoch: 53, Op: cephosd.ECSubWriteReply{From: ceph.PGShard{OSD: 3, Shard: 2}, TID: 0x6611, LastComplete: ceph.EVersion{Version: 40, Epoch: 55}, Committed: true, Applied: true}}
	read := cephosd.OSDECSubOpRead{PG: ec, MapEpoch: 56, MinEpoch: 53, Op: cephosd.ECSubRead{Version: 3, From: ceph.PGShard{OSD: 1, Shard: 0}, TID: 0x6622, Rest: []byte("extents")}, Trace: testTrace, Cost: 4096}
	readReply := cephosd.OSDECSubOpReadReply{PG: cephosd.SPGID{PG: ec.PG, Shard: 0}, MapEpoch: 56, MinEpoch: 53, Op: cephosd.ECSubReadReply{Version: 2, From: ceph.PGShard{OSD: 3, Shard: 2}, TID: 0x6622, Rest: []byte("lengths")}, Data: []byte("buffers")}
	readReply1 := readReply
	readReply1.Op.Version, readReply1.Data = 1, nil

	cases := map[string]osdPeerCase{}
	add := func(name string, value any, encode func(uint32) (message.Message, error), decode func(message.Message, uint32) (any, error)) {
		cases[name] = osdPeerCase{encode: encode, decode: decode, value: value}
	}
	add("notify2", notify, func(l uint32) (message.Message, error) { return EncodeOSDPGNotify2(notify, l) },
		func(m message.Message, l uint32) (any, error) { return DecodeOSDPGNotify2(m, l) })
	add("query2", query, func(l uint32) (message.Message, error) { return EncodeOSDPGQuery2(query, l) },
		func(m message.Message, l uint32) (any, error) { return DecodeOSDPGQuery2(m, l) })
	for name, v := range map[string]cephosd.OSDPGInfo2{"info2": info, "info2-both": infoBoth, "info2-ack": infoAck} {
		add(name, v, func(l uint32) (message.Message, error) { return EncodeOSDPGInfo2(v, l) },
			func(m message.Message, l uint32) (any, error) { return DecodeOSDPGInfo2(m, l) })
	}
	for name, v := range map[string]cephosd.OSDPGLog{"log": log, "log-lease": logLease} {
		add(name, v, func(l uint32) (message.Message, error) { return EncodeOSDPGLog(v, l) },
			func(m message.Message, l uint32) (any, error) { return DecodeOSDPGLog(m, l) })
	}
	trim := cephosd.OSDPGTrim{Epoch: 47, PG: cephosd.SPGID{PG: ec.PG, Shard: 1}, TrimTo: ceph.EVersion{Version: 20, Epoch: 46}}
	add("trim", trim, func(l uint32) (message.Message, error) { return EncodeOSDPGTrim(trim, l) },
		func(m message.Message, l uint32) (any, error) { return DecodeOSDPGTrim(m, l) })
	lease := cephosd.OSDPGLease{Epoch: 48, PG: rep, Lease: testLease}
	add("lease", lease, func(l uint32) (message.Message, error) { return EncodeOSDPGLease(lease, l) },
		func(m message.Message, l uint32) (any, error) { return DecodeOSDPGLease(m, l) })
	ack := cephosd.OSDPGLeaseAck{Epoch: 48, PG: rep, LeaseAck: testLeaseAck}
	add("lease-ack", ack, func(l uint32) (message.Message, error) { return EncodeOSDPGLeaseAck(ack, l) },
		func(m message.Message, l uint32) (any, error) { return DecodeOSDPGLeaseAck(m, l) })
	remove := cephosd.OSDPGRemove{Epoch: 49, PGs: []cephosd.SPGID{rep, ec, rep}}
	add("remove", remove, func(l uint32) (message.Message, error) { return EncodeOSDPGRemove(remove, l) },
		func(m message.Message, l uint32) (any, error) { return DecodeOSDPGRemove(m, l) })
	for name, v := range map[string]cephosd.OSDRepOp{"repop": repop, "repop-traced": repopTraced} {
		add(name, v, func(l uint32) (message.Message, error) { return EncodeOSDRepOp(v, l) },
			func(m message.Message, l uint32) (any, error) { return DecodeOSDRepOp(m, l) })
	}
	add("repop-reply", reply, func(l uint32) (message.Message, error) { return EncodeOSDRepOpReply(reply, l) },
		func(m message.Message, l uint32) (any, error) { return DecodeOSDRepOpReply(m, l) })
	pct := cephosd.OSDPGPCT{MapEpoch: 53, MinEpoch: 51, PG: rep, PGCommittedTo: ceph.EVersion{Version: 20, Epoch: 53}}
	add("pct", pct, func(l uint32) (message.Message, error) { return EncodeOSDPGPCT(pct, l) },
		func(m message.Message, l uint32) (any, error) { return DecodeOSDPGPCT(m, l) })
	add("update-log-missing", ulm, func(l uint32) (message.Message, error) { return EncodeOSDPGUpdateLogMissing(ulm, l) },
		func(m message.Message, l uint32) (any, error) { return DecodeOSDPGUpdateLogMissing(m, l) })
	add("update-log-missing-reply", ulmReply, func(l uint32) (message.Message, error) { return EncodeOSDPGUpdateLogMissingReply(ulmReply, l) },
		func(m message.Message, l uint32) (any, error) { return DecodeOSDPGUpdateLogMissingReply(m, l) })
	for name, v := range map[string]cephosd.OSDECSubOpWrite{"ec-write": write, "ec-write-v4": write4} {
		add(name, v, func(l uint32) (message.Message, error) { return EncodeOSDECSubOpWrite(v, l) },
			func(m message.Message, l uint32) (any, error) { return DecodeOSDECSubOpWrite(m, l) })
	}
	add("ec-write-reply", writeReply, func(l uint32) (message.Message, error) { return EncodeOSDECSubOpWriteReply(writeReply, l) },
		func(m message.Message, l uint32) (any, error) { return DecodeOSDECSubOpWriteReply(m, l) })
	add("ec-read", read, func(l uint32) (message.Message, error) { return EncodeOSDECSubOpRead(read, l) },
		func(m message.Message, l uint32) (any, error) { return DecodeOSDECSubOpRead(m, l) })
	for name, v := range map[string]cephosd.OSDECSubOpReadReply{"ec-read-reply": readReply, "ec-read-reply-v1": readReply1} {
		add(name, v, func(l uint32) (message.Message, error) { return EncodeOSDECSubOpReadReply(v, l) },
			func(m message.Message, l uint32) (any, error) { return DecodeOSDECSubOpReadReply(m, l) })
	}
	return cases
}

// TestOSDPeerRoundTrips encodes each message, decodes it to the same value
// and refuses truncation, trailing bytes, compat above the admitted one,
// another header version and a message one byte over the limit.
func TestOSDPeerRoundTrips(t *testing.T) {
	for name, c := range osdPeerCases() {
		m, err := c.encode(1 << 20)
		if err != nil {
			t.Fatal(name, err)
		}
		got, err := c.decode(m, 1<<20)
		if err != nil || !reflect.DeepEqual(got, c.value) {
			t.Fatalf("%s: %+v %v; want %+v", name, got, err, c.value)
		}
		total := uint32(osdPeerMessageHeader + len(m.Front) + len(m.Middle) + len(m.Data))
		for mutation, bad := range map[string]message.Message{
			"truncated": prototest.WithFront(m, m.Front[:len(m.Front)-1]),
			"trailing":  prototest.WithFront(m, append(bytes.Clone(m.Front), 0)),
			"compat":    prototest.WithHeader(m, m.Version, m.CompatVersion+1),
			"version":   prototest.WithHeader(m, m.Version+1, m.CompatVersion),
		} {
			value, err := c.decode(bad, 1<<20)
			if !errors.Is(err, message.ErrFrame) || !reflect.ValueOf(value).IsZero() {
				t.Errorf("%s %s: partial result or wrong cause: %v", name, mutation, err)
			}
			if mutation == "compat" || mutation == "version" {
				if !errors.Is(err, wire.ErrVersion) || !errors.Is(err, cephosd.ErrOSDPeerVersion) || !strings.Contains(err.Error(), "admitted") {
					t.Errorf("%s %s: %v", name, mutation, err)
				}
			}
		}
		if _, err := c.decode(m, total-1); !errors.Is(err, wire.ErrLimit) {
			t.Errorf("%s over the limit: %v", name, err)
		}
		if _, err := c.decode(m, total); err != nil {
			t.Errorf("%s at the limit: %v", name, err)
		}
		if _, err := c.encode(1 << 20); err != nil {
			t.Fatal(name, "second encode", err)
		}
	}
}

// TestOSDPeerEncodersBoundTheWholeMessage encodes each message again with
// the limit at exactly its 41-byte message header and segments (accepted)
// and one byte less (refused with ErrLimit).
func TestOSDPeerEncodersBoundTheWholeMessage(t *testing.T) {
	for name, c := range osdPeerCases() {
		m, err := c.encode(1 << 20)
		if err != nil {
			t.Fatal(name, err)
		}
		total := uint32(osdPeerMessageHeader + len(m.Front) + len(m.Middle) + len(m.Data))
		if got, err := c.encode(total); err != nil || len(got.Front) != len(m.Front) {
			t.Errorf("%s at its size %d: %v", name, total, err)
		}
		if _, err := c.encode(total - 1); !errors.Is(err, wire.ErrLimit) {
			t.Errorf("%s one byte under its size %d: %v", name, total, err)
		}
	}
}

// TestOSDPeerRefusesUnadmittedVersions refuses every header version inside
// each message's compat range that no pinned encoder writes, with
// ErrOSDPeerVersion: MOSDRepOp 1 and 2, MOSDRepOpReply 1, the log-missing
// update and reply 1 and 2, the EC sub-operations below their heads.
func TestOSDPeerRefusesUnadmittedVersions(t *testing.T) {
	cases := osdPeerCases()
	for name, versions := range map[string][]uint16{
		"repop": {1, 2}, "repop-reply": {1}, "update-log-missing": {1, 2}, "update-log-missing-reply": {1, 2},
		"ec-write": {1}, "ec-write-reply": {1}, "ec-read": {1, 2, 3}, "ec-read-reply": {1},
	} {
		c := cases[name]
		m, err := c.encode(1 << 20)
		if err != nil {
			t.Fatal(name, err)
		}
		for _, v := range versions {
			if _, err := c.decode(prototest.WithHeader(m, v, m.CompatVersion), 1<<20); !errors.Is(err, cephosd.ErrOSDPeerVersion) || !errors.Is(err, message.ErrFrame) {
				t.Errorf("%s version %d: %v", name, v, err)
			}
		}
	}
}

// TestOSDPeerSegments refuses a middle or data segment a pinned encoder
// never writes and delivers the transaction segments unchanged.
func TestOSDPeerSegments(t *testing.T) {
	for name, c := range osdPeerCases() {
		m, _ := c.encode(1 << 20)
		switch name {
		case "repop", "repop-traced", "ec-write", "ec-write-v4", "ec-read-reply", "ec-read-reply-v1":
		default:
			bad := m
			bad.Data = []byte{1}
			if _, err := c.decode(bad, 1<<20); !errors.Is(err, message.ErrFrame) {
				t.Errorf("%s with data: %v", name, err)
			}
		}
		if name != "repop" && name != "repop-traced" {
			bad := m
			bad.Middle = []byte{1}
			if _, err := c.decode(bad, 1<<20); !errors.Is(err, message.ErrFrame) {
				t.Errorf("%s with middle: %v", name, err)
			}
		}
		other := m
		other.Type++
		if _, err := c.decode(other, 1<<20); !errors.Is(err, message.ErrFrame) {
			t.Errorf("%s of another type: %v", name, err)
		}
	}
	// An empty middle with the whole transaction in data is the pre-Tentacle
	// shape, not an absent transaction.
	op := cephosd.OSDRepOp{PGStats: testStructure(30, 22), NewTempObject: testHObject(cephosd.HObject{}), DiscardTempObject: testHObject(cephosd.HObject{}), Data: []byte("txn")}
	m, err := EncodeOSDRepOp(op, 1<<20)
	if err != nil || len(m.Middle) != 0 || !bytes.Equal(m.Data, []byte("txn")) {
		t.Fatal("data-only transaction", m, err)
	}
	got, err := DecodeOSDRepOp(m, 1<<20)
	if err != nil || got.Middle != nil || !bytes.Equal(got.Data, []byte("txn")) {
		t.Fatal("data-only transaction decode", got, err)
	}
}

// TestOSDRepOpReplyCorrelation builds the reply as the native constructor
// does: header TID and request ID from the request, PG from the request's
// pg_t and the requesting primary's shard, not the request's target shard.
func TestOSDRepOpReplyCorrelation(t *testing.T) {
	op := cephosd.OSDRepOp{TID: 0x99aa, MapEpoch: 51, MinEpoch: 49, ReqID: testReqID, PG: cephosd.SPGID{PG: ceph.PGID{Pool: 6, Seed: 3}, Shard: 2}, From: ceph.PGShard{OSD: 1, Shard: 0}}
	r := op.Reply(ceph.PGShard{OSD: 4, Shard: 2}, 0, 52, cephosd.OSDFlagOnDisk, ceph.EVersion{Version: 1, Epoch: 51})
	want := cephosd.OSDRepOpReply{TID: 0x99aa, MapEpoch: 52, MinEpoch: 49, ReqID: testReqID, PG: cephosd.SPGID{PG: ceph.PGID{Pool: 6, Seed: 3}, Shard: 0}, AckType: cephosd.OSDFlagOnDisk, LastCompleteOnDisk: ceph.EVersion{Version: 1, Epoch: 51}, From: ceph.PGShard{OSD: 4, Shard: 2}}
	if r != want {
		t.Fatalf("%+v", r)
	}
	m, err := EncodeOSDRepOpReply(r, 1<<20)
	if err != nil || m.Transaction != 0x99aa || m.Priority != 196 {
		t.Fatal(m, err)
	}
	u := cephosd.OSDPGUpdateLogMissing{MapEpoch: 54, PG: cephosd.SPGID{PG: ceph.PGID{Pool: 6, Seed: 3}, Shard: 1}, From: 0, RepTID: 0x55aa, MinEpoch: 52}
	if got := u.Reply(1, ceph.EVersion{Version: 31, Epoch: 54}); got != (cephosd.OSDPGUpdateLogMissingReply{MapEpoch: 54, PG: cephosd.SPGID{PG: ceph.PGID{Pool: 6, Seed: 3}, Shard: 0}, From: 1, RepTID: 0x55aa, MinEpoch: 52, LastCompleteOnDisk: ceph.EVersion{Version: 31, Epoch: 54}}) {
		t.Fatalf("%+v", got)
	}
}

// TestOSDPeerPriorities checks the priority each encoder writes: HIGH where
// the pinned constructor or sender sets it, the default otherwise.
func TestOSDPeerPriorities(t *testing.T) {
	high := map[string]bool{"notify2": true, "query2": true, "info2": true, "info2-both": true, "info2-ack": true, "log": true, "log-lease": true,
		"repop-reply": true, "update-log-missing-reply": true, "ec-write-reply": true}
	for name, c := range osdPeerCases() {
		m, _ := c.encode(1 << 20)
		want := uint16(127)
		if high[name] {
			want = 196
		}
		if m.Priority != want {
			t.Errorf("%s priority %d", name, m.Priority)
		}
	}
}

// TestOSDPeerMalformedNested refuses nested structures in a form no pinned
// encoder writes and malformed consumer content.
func TestOSDPeerMalformedNested(t *testing.T) {
	cases := osdPeerCases()
	// The spg_t, the first structure of most fronts, at version 2.
	m, _ := cases["notify2"].encode(1 << 20)
	bad := bytes.Clone(m.Front)
	bad[0] = 2
	if _, err := DecodeOSDPGNotify2(prototest.WithFront(m, bad), 1<<20); err == nil {
		t.Fatal("spg_t 2/1 admitted")
	}
	// A pg_notify_t at 3/2.
	bad = bytes.Clone(m.Front)
	bad[24] = 3
	if _, err := DecodeOSDPGNotify2(prototest.WithFront(m, bad), 1<<20); err == nil {
		t.Fatal("pg_notify_t 3/2 admitted")
	}
	// A pg_info_t whose compat exceeds the pinned version.
	bad = bytes.Clone(m.Front)
	bad[24+6+8+1] = 35
	if _, err := DecodeOSDPGNotify2(prototest.WithFront(m, bad), 1<<20); err == nil {
		t.Fatal("pg_info_t compat 35 admitted")
	}
	// An optional lease flag other than 0 or 1.
	info, _ := cases["info2"].encode(1 << 20)
	bad = bytes.Clone(info.Front)
	bad[len(bad)-2] = 2
	if _, err := DecodeOSDPGInfo2(prototest.WithFront(info, bad), 1<<20); err == nil {
		t.Fatal("lease flag 2 admitted")
	}
	// The nested EC structures in versions no pinned encoder writes, the next
	// unknown one first.
	for name, headers := range map[string][][2]byte{
		"ec-write":      {{6, 1}, {5, 2}, {3, 3}, {1, 2}},
		"ec-read":       {{5, 2}, {4, 1}, {4, 4}, {3, 3}, {1, 1}},
		"ec-read-reply": {{4, 2}, {3, 1}, {3, 3}, {2, 1}, {1, 2}},
	} {
		m, _ := cases[name].encode(1 << 20)
		for _, header := range headers {
			bad := bytes.Clone(m.Front)
			bad[24+4], bad[24+5] = header[0], header[1]
			if _, err := cases[name].decode(prototest.WithFront(m, bad), 1<<20); !errors.Is(err, message.ErrFrame) || !errors.Is(err, wire.ErrVersion) {
				t.Errorf("%s nested %d/%d admitted", name, header[0], header[1])
			}
		}
	}
	// ECSubRead 2/1: written without OSD_FADVISE_FLAGS, but its pair extents
	// are not readable by the pinned decoder and no stock peer writes it.
	read, _ := cases["ec-read"].encode(1 << 20)
	bad = bytes.Clone(read.Front)
	bad[24+4], bad[24+5] = 2, 1
	if _, err := DecodeOSDECSubOpRead(prototest.WithFront(read, bad), 1<<20); !errors.Is(err, message.ErrFrame) || !errors.Is(err, wire.ErrVersion) {
		t.Fatal("nested ECSubRead 2/1 admitted", err)
	}
	if _, err := EncodeOSDECSubOpRead(cephosd.OSDECSubOpRead{Op: cephosd.ECSubRead{Version: 2}}, 1<<20); !errors.Is(err, cephosd.ErrOSDPeerContent) {
		t.Fatal("ECSubRead 2/1 encoded", err)
	}
	// A log entry count larger than the remaining bytes.
	ulm, _ := cases["update-log-missing"].encode(1 << 20)
	bad = bytes.Clone(ulm.Front)
	bad[4+24+1+8] = 0xff
	if _, err := DecodeOSDPGUpdateLogMissing(prototest.WithFront(ulm, bad), 1<<20); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("oversized entry count", err)
	}

	// Encoders refuse malformed raw structures, unknown nested versions and
	// content over the limit before building the message.
	for name, encode := range map[string]func() (message.Message, error){
		"notify info": func() (message.Message, error) {
			return EncodeOSDPGNotify2(cephosd.OSDPGNotify2{Notify: cephosd.PGNotify{Info: []byte{1}, PastIntervals: testPastIntervals}}, 1<<20)
		},
		"query history": func() (message.Message, error) {
			return EncodeOSDPGQuery2(cephosd.OSDPGQuery2{Query: cephosd.PGQuery{History: testStructure(11, 11)}}, 1<<20)
		},
		"info2 trailing": func() (message.Message, error) {
			return EncodeOSDPGInfo2(cephosd.OSDPGInfo2{Info: append(testPGInfo(ceph.PGID{}), 0)}, 1<<20)
		},
		"log missing": func() (message.Message, error) {
			return EncodeOSDPGLog(cephosd.OSDPGLog{Info: testPGInfo(ceph.PGID{}), Log: testStructure(7, 3), PastIntervals: testPastIntervals}, 1<<20)
		},
		"repop stats": func() (message.Message, error) {
			return EncodeOSDRepOp(cephosd.OSDRepOp{NewTempObject: testHObject(cephosd.HObject{}), DiscardTempObject: testHObject(cephosd.HObject{})}, 1<<20)
		},
		"repop hit set": func() (message.Message, error) {
			return EncodeOSDRepOp(cephosd.OSDRepOp{PGStats: testStructure(30, 22), NewTempObject: testHObject(cephosd.HObject{}), DiscardTempObject: testHObject(cephosd.HObject{}), HitSetHistory: []byte{}}, 1<<20)
		},
		"repop limit": func() (message.Message, error) { return EncodeOSDRepOp(cephosd.OSDRepOp{Data: make([]byte, 33)}, 32) },
		"log entry": func() (message.Message, error) {
			return EncodeOSDPGUpdateLogMissing(cephosd.OSDPGUpdateLogMissing{Entries: [][]byte{testStructure(16, 16)}}, 1<<20)
		},
		"ec write v6": func() (message.Message, error) {
			return EncodeOSDECSubOpWrite(cephosd.OSDECSubOpWrite{Op: cephosd.ECSubWrite{Version: 6}}, 1<<20)
		},
		"ec read v5": func() (message.Message, error) {
			return EncodeOSDECSubOpRead(cephosd.OSDECSubOpRead{Op: cephosd.ECSubRead{Version: 5}}, 1<<20)
		},
		"ec read reply v4": func() (message.Message, error) {
			return EncodeOSDECSubOpReadReply(cephosd.OSDECSubOpReadReply{Op: cephosd.ECSubReadReply{Version: 4}}, 1<<20)
		},
		"trim limit": func() (message.Message, error) { return EncodeOSDPGTrim(cephosd.OSDPGTrim{}, 10) },
	} {
		if _, err := encode(); !errors.Is(err, cephosd.ErrOSDPeerContent) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// TestOSDPGLogSPG reads the PG a stock receiver files MOSDPGLog under.
func TestOSDPGLogSPG(t *testing.T) {
	l := cephosd.OSDPGLog{Info: testPGInfo(ceph.PGID{Pool: 5, Seed: 0x15}), To: 1}
	if spg, err := PGLogSPG(l); err != nil || spg != (cephosd.SPGID{PG: ceph.PGID{Pool: 5, Seed: 0x15}, Shard: 1}) {
		t.Fatal(spg, err)
	}
	for name, info := range map[string][]byte{
		"empty":    {34, 26, 0, 0, 0, 0},
		"trailing": append(bytes.Clone(l.Info), 0),
	} {
		bad := l
		bad.Info = info
		spg, err := PGLogSPG(bad)
		if spg != (cephosd.SPGID{}) || !errors.Is(err, cephosd.ErrOSDPeerContent) || !strings.Contains(err.Error(), "MOSDPGLog") {
			t.Fatal(name, spg, err)
		}
	}
}
