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
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestServerRequestNestedFields(t *testing.T) {
	m := serverTestRequest(t)
	got, err := DecodeServerRequest(m, 0)
	if err != nil {
		t.Fatal(err)
	}
	const (
		spgVersion  = 0
		shard       = 6 + 17
		reqVersion  = shard + 1 + 4 + 4 + 4
		otelVersion = reqVersion + 6 + 21 + 3*8
		// This request ends with two operations, snap, sequence, empty
		// snapshot vector, retry attempt and the feature word.
		tail = 8 + 8 + 4 + 4 + 8
	)
	count := len(m.Front) - tail - len(got.Operations)*opWireSize - 2
	if binary.LittleEndian.Uint16(m.Front[count:]) != 2 {
		t.Fatal("unexpected operation count")
	}
	for _, tc := range []struct {
		name   string
		offset int
		value  byte
		want   error
	}{
		{"spg version", spgVersion, 2, wire.ErrVersion},
		{"shard", shard, 0xfe, message.ErrFrame},
		{"request id version", reqVersion, 3, wire.ErrVersion},
		{"trace version", otelVersion, 2, wire.ErrVersion},
		{"operation count", count, 3, wire.ErrLimit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := m
			bad.Front = bytes.Clone(m.Front)
			bad.Front[tc.offset] = tc.value
			if v, err := DecodeServerRequest(bad, 0); !errors.Is(err, tc.want) || !reflect.DeepEqual(v, ServerRequest{}) {
				t.Fatal(v, err)
			}
		})
	}
	for _, id := range []ReqID{{NameType: 1}, {NameNum: 1}, {TID: 1}} {
		got.ReqID = id
		if got.EffectiveReqID(2, 3, 4) != id {
			t.Fatal("explicit id replaced", id)
		}
	}
}

func TestRecoveryRangeFields(t *testing.T) {
	scan := cephosd.OSDPGScan{Op: 1}
	m, err := EncodeOSDPGScan(scan, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeOSDPGScan(m, 0); err != nil {
		t.Fatal(err)
	}
	scan.Op = 3
	if _, err := EncodeOSDPGScan(scan, 0); !errors.Is(err, cephosd.ErrOSDPeerContent) {
		t.Fatal(err)
	}
	binary.LittleEndian.PutUint32(m.Front, scan.Op)
	if _, err := DecodeOSDPGScan(m, 0); !errors.Is(err, message.ErrFrame) {
		t.Fatal(err)
	}
	v := cephosd.OSDPGBackfill{Op: 2, LegacyStats: []byte{2, 1, 0, 0, 0, 0}, Stats: []byte{30, 1, 0, 0, 0, 0}}
	m, err = EncodeOSDPGBackfill(v, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeOSDPGBackfill(m, 0); err != nil {
		t.Fatal(err)
	}
	for _, op := range []uint32{1, 5} {
		bad := v
		bad.Op = op
		if _, err := EncodeOSDPGBackfill(bad, 0); !errors.Is(err, cephosd.ErrOSDPeerContent) {
			t.Fatal(op, err)
		}
		binary.LittleEndian.PutUint32(m.Front, op)
		if _, err := DecodeOSDPGBackfill(m, 0); !errors.Is(err, message.ErrFrame) {
			t.Fatal(op, err)
		}
	}
	for _, legacy := range []bool{false, true} {
		bad := v
		if legacy {
			bad.LegacyStats = nil
		} else {
			bad.Stats = nil
		}
		if _, err := EncodeOSDPGBackfill(bad, 0); !errors.Is(err, cephosd.ErrOSDPeerContent) {
			t.Fatal(legacy, err)
		}
	}
}

func TestRecoveryCollectionCounts(t *testing.T) {
	m, err := EncodeOSDPGPushReply(cephosd.OSDPGPushReply{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeOSDPGPushReply(m, 0); err != nil {
		t.Fatal(err)
	}
	const countOffset = 17 + 4 // pg_t and map epoch
	binary.LittleEndian.PutUint32(m.Front[countOffset:], 1)
	if _, err := DecodeOSDPGPushReply(m, 0); !errors.Is(err, wire.ErrLimit) {
		t.Fatal(err)
	}
	var e wire.Encoder
	e.U32(1)
	e.String("key")
	e.Bytes(nil)
	for _, tc := range []struct {
		name string
		used int
		raw  []byte
		want error
	}{
		{"last entry", maxOSDPeerEntries - 1, e.Data, nil},
		{"aggregate", maxOSDPeerEntries, e.Data, wire.ErrLimit},
		{"short", 0, e.Data[:4], wire.ErrLimit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := wire.NewDecoder(tc.raw)
			limits := pushLimits{omap: tc.used}
			entries := limits.readEntries(d, false)
			if !errors.Is(d.Err(), tc.want) || tc.want == nil && len(entries) != 1 {
				t.Fatal(entries, d.Err())
			}
		})
	}
}

func TestBackoffCursorProjection(t *testing.T) {
	cursor, err := DecodePGCursor(initialPGCursor())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := backoffCursorBytes(cursor, 4096); err != nil {
		t.Fatal(err)
	}
	for name, edit := range map[string]func(*cephosd.PGCursor){
		"key":       func(c *cephosd.PGCursor) { c.Key = "k" },
		"object":    func(c *cephosd.PGCursor) { c.Object = "o" },
		"namespace": func(c *cephosd.PGCursor) { c.Namespace = "n" },
		"hash":      func(c *cephosd.PGCursor) { c.Hash = 1 },
		"snap":      func(c *cephosd.PGCursor) { c.Snap = 1 },
		"max":       func(c *cephosd.PGCursor) { c.Max = true },
		"pool":      func(c *cephosd.PGCursor) { c.Pool = 1 },
	} {
		t.Run(name, func(t *testing.T) {
			bad := cursor
			edit(&bad)
			if _, err := backoffCursorBytes(bad, 4096); !errors.Is(err, ErrRequest) {
				t.Fatal(err)
			}
		})
	}
	bad := cursor
	bad.Raw = bytes.Clone(cursor.Raw)
	const compat = 1
	bad.Raw[compat] = 2
	if _, err := backoffCursorBytes(bad, 4096); !errors.Is(err, wire.ErrVersion) {
		t.Fatal(err)
	}
	end := bytes.Clone(cursor.Raw)
	binary.LittleEndian.PutUint64(end[len(end)-8:], 5)
	last, err := DecodePGCursor(end)
	if err != nil {
		t.Fatal(err)
	}
	b := Backoff{Op: cephosd.BackoffBlock, Begin: cursor, End: last}
	m, err := EncodeBackoff(b, 4096)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeBackoff(m, 4096); err != nil {
		t.Fatal(err)
	}
	for _, op := range []uint8{cephosd.BackoffBlock - 1, cephosd.BackoffUnblock + 1} {
		b.Op = op
		if _, err := EncodeBackoff(b, 4096); !errors.Is(err, cephosd.ErrOperation) {
			t.Fatal(err)
		}
	}
	start := bytes.Index(m.Front, cursor.Raw)
	if start < 0 {
		t.Fatal("cursor not present")
	}
	pool := start + len(cursor.Raw) - 8
	binary.LittleEndian.PutUint64(m.Front[pool:], math.MaxUint64)
	alias, err := DecodePGCursor(m.Front[start : start+len(cursor.Raw)])
	if err != nil {
		t.Fatal(err)
	}
	if _, err := backoffCursorBytes(alias, 4096); !errors.Is(err, ErrRequest) {
		t.Fatal(err)
	}
	if _, err := DecodeBackoff(m, 4096); !errors.Is(err, ErrRequest) {
		t.Fatal(err)
	}
	binary.LittleEndian.PutUint64(m.Front[pool:], 7)
	if _, err := DecodeBackoff(m, 4096); !errors.Is(err, ErrRequest) {
		t.Fatal("reversed", err)
	}
}

func TestNotifyCompletionFields(t *testing.T) {
	v := cephosd.WatchNotifyEvent{Opcode: cephosd.WatchEventComplete, Replies: []cephosd.NotifyReply{{NotifyIdentity: cephosd.NotifyIdentity{Cookie: 1}}}}
	if _, err := EncodeWatchNotify(v, 0); err != nil {
		t.Fatal(err)
	}
	for name, edit := range map[string]func(*cephosd.WatchNotifyEvent){
		"notify with replies":     func(v *cephosd.WatchNotifyEvent) { v.Opcode = cephosd.WatchEventNotify },
		"completion with payload": func(v *cephosd.WatchNotifyEvent) { v.Payload = []byte{1} },
		"reply count": func(v *cephosd.WatchNotifyEvent) {
			v.Replies = make([]cephosd.NotifyReply, 65537)
			for i := range v.Replies {
				v.Replies[i].Cookie = uint64(i)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			bad := v
			edit(&bad)
			if _, err := EncodeWatchNotify(bad, 0); !errors.Is(err, cephosd.ErrOperation) {
				t.Fatal(err)
			}
		})
	}
	m, err := EncodeWatchNotify(cephosd.WatchNotifyEvent{Opcode: cephosd.WatchEventNotify, Payload: []byte{1}}, 0)
	if err != nil {
		t.Fatal(err)
	}
	const opcode = 1
	m.Front[opcode] = cephosd.WatchEventComplete
	m.Data = make([]byte, 8)
	if _, err := DecodeWatchEvent(m, 0); !errors.Is(err, message.ErrFrame) {
		t.Fatal(err)
	}
	op := watchNativeOperation("notify")
	echo := OperationResult{Code: op.Code, Watch: cephosd.WatchInput{Cookie: op.Watch.Cookie}, Data: make([]byte, 8), PayloadLength: 8}
	echo.PayloadLength--
	if err := validateWatchReply(op, echo, outputPolicy{success: true}); err == nil || !strings.Contains(err.Error(), "invalid output") {
		t.Fatal(err)
	}
}

func TestMonitorControlFields(t *testing.T) {
	m, err := EncodeOSDMarkMeDown(cephosd.OSDMarkMeDown{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeMonOSDMarkMeDown(m, 0); err != nil {
		t.Fatal(err)
	}
	for _, field := range []*uint16{&m.Version, &m.CompatVersion} {
		*field++
		if _, err := DecodeMonOSDMarkMeDown(m, 0); !errors.Is(err, ceph.ErrMonMessageVersion) {
			t.Fatal(err)
		}
		*field--
	}
	m, err = EncodeOSDPGTemp(cephosd.OSDPGTemp{PGTemp: []cephosd.PGTempEntry{{PG: ceph.PGID{Seed: 1}}, {PG: ceph.PGID{Seed: 2}}}}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeOSDPGTemp(m, 0); err != nil {
		t.Fatal(err)
	}
	// The last PG seed precedes preferred, an empty OSD vector and forced.
	seed := len(m.Front) - 4 - 4 - 4 - 1
	binary.LittleEndian.PutUint32(m.Front[seed:], 1)
	if _, err := DecodeOSDPGTemp(m, 0); !errors.Is(err, message.ErrFrame) || !strings.Contains(err.Error(), "pg_temp keys") {
		t.Fatal(err)
	}
}

func TestRecoveryAttributeBudget(t *testing.T) {
	var e wire.Encoder
	e.U32(1)
	e.String("k")
	e.Bytes([]byte{1})
	const entryBytes = 4 + 1 + 4 + 1
	for _, extra := range []int{0, 1} {
		d := wire.NewDecoder(e.Data)
		limits := pushLimits{attrs: (16 << 20) - entryBytes + extra}
		got := limits.readEntries(d, true)
		if extra == 0 {
			if d.Err() != nil || len(got) != 1 {
				t.Fatal(got, d.Err())
			}
		} else if !errors.Is(d.Err(), cephosd.ErrRecoveryAttributes) || !errors.Is(d.Err(), wire.ErrLimit) {
			t.Fatal(d.Err())
		}
	}
}

func TestRecoveryBatchBounds(t *testing.T) {
	// Leave enough space to pass the minimum-width check. The count alone
	// must fail before a decoder attempts to read the first structure.
	const oversized = maxOSDPeerEntries + 1
	m, err := EncodeOSDPGPushReply(cephosd.OSDPGPushReply{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	const countOffset = 17 + 4
	front := make([]byte, countOffset+4+oversized*45)
	copy(front, m.Front)
	m.Front = front
	binary.LittleEndian.PutUint32(front[countOffset:], oversized)
	if _, err := DecodeOSDPGPushReply(m, uint32(m.FrameSize())); !errors.Is(err, wire.ErrLimit) {
		t.Fatal(err)
	}
	attr := front[:4+oversized*8]
	binary.LittleEndian.PutUint32(attr, oversized)
	// Stop at the first key even if the count guard is accidentally lost.
	binary.LittleEndian.PutUint32(attr[4:], uint32(len(attr)))
	d := wire.NewDecoder(attr)
	var limits pushLimits
	limits.readEntries(d, true)
	if !errors.Is(d.Err(), wire.ErrLimit) || d.Remaining() != len(attr)-4 {
		t.Fatal(d.Err(), d.Remaining())
	}
}

func TestScrubReservationOpcode(t *testing.T) {
	v := cephosd.OSDScrubReserve{Op: cephosd.ScrubReject}
	m, err := EncodeOSDScrubReserve(v, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeOSDScrubReserve(m, 0); err != nil {
		t.Fatal(err)
	}
	const opcode = 24 + 4 // spg_t and map epoch
	if got := binary.LittleEndian.Uint32(m.Front[opcode:]); got != uint32(v.Op) {
		t.Fatal(got)
	}
	v.Op++
	if _, err := EncodeOSDScrubReserve(v, 0); !errors.Is(err, cephosd.ErrOSDPeerContent) {
		t.Fatal(err)
	}
	binary.LittleEndian.PutUint32(m.Front[opcode:], uint32(v.Op))
	if _, err := DecodeOSDScrubReserve(m, 0); !errors.Is(err, message.ErrFrame) {
		t.Fatal(err)
	}
}

func TestPingPaddingLength(t *testing.T) {
	m, err := EncodeOSDPing(cephosd.OSDPing{Padding: 1}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeOSDPing(m, 0); err != nil {
		t.Fatal(err)
	}
	binary.LittleEndian.PutUint32(m.Front[osdPingPrefix:], 2)
	if _, err := DecodeOSDPing(m, 0); !errors.Is(err, wire.ErrLimit) {
		t.Fatal(err)
	}
}
