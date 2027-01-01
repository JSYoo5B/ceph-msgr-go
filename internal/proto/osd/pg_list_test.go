package osd

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func pgListNativeRequest() PGListRequest {
	return PGListRequest{ClientInc: 1, MapEpoch: 11, PG: PG{Pool: 7, Seed: 0x44}, Namespace: "tenant", Count: 2, StartEpoch: 9, MaxOutputBytes: 512}
}
func pgListTestPage() []byte {
	b := wire.Encoder{}
	b.Data = append(b.Data, initialPGCursor()...)
	b.U32(2)
	for _, e := range []cephosd.PGListEntry{{Namespace: "tenant", Object: "one", Key: ""}, {Namespace: "tenant", Object: "two", Key: "route"}} {
		b.String(e.Namespace)
		b.String(e.Object)
		b.String(e.Key)
	}
	e := wire.Encoder{}
	e.Struct(1, 1, b.Data)
	return e.Data
}

// The outer length is checked against the configured byte limit before
// the decoder attempts to read the complete body.
func truncatedEnvelopeCause(cut, size int) error {
	const header = 6
	if cut == 0 || cut >= 2 && cut < 4 || cut >= header && cut < size-header {
		return wire.ErrLimit
	}
	return io.ErrUnexpectedEOF
}

func TestPGListBoundsAndMalformedCursor(t *testing.T) {
	r := pgListNativeRequest()
	if _, err := EncodePGListRequest(r, oracleFeatures, 1024); err != nil {
		t.Fatal(err)
	}
	for _, edit := range []func(*PGListRequest){
		func(r *PGListRequest) { r.Count = 0 }, func(r *PGListRequest) { r.MapEpoch = 0 }, func(r *PGListRequest) { r.PG.Pool = 1 << 63 },
		func(r *PGListRequest) { r.Cursor = []byte{0} }, func(r *PGListRequest) { r.MaxOutputBytes = 48 }, func(r *PGListRequest) { r.MaxOutputBytes = 1025 },
	} {
		bad := r
		edit(&bad)
		want := ErrRequest
		if len(bad.Cursor) != 0 {
			want = io.ErrUnexpectedEOF
		}
		if _, err := EncodePGListRequest(bad, oracleFeatures, 1024); !errors.Is(err, want) {
			t.Fatalf("bad request %+v: got %v, want %v", bad, err, want)
		}
	}
	if _, _, err := ValidateOperations([]Operation{{Code: ceph.OSDOpPGNLS}}, 1024); !errors.Is(err, cephosd.ErrOperation) {
		t.Fatal("object request admitted PG opcode without PGOP")
	}
	cursor := initialPGCursor()
	for n := 0; n < len(cursor); n++ {
		if _, err := DecodePGCursor(cursor[:n]); !errors.Is(err, truncatedEnvelopeCause(n, len(cursor))) {
			t.Fatalf("cursor prefix %d: %v, want %v", n, err, truncatedEnvelopeCause(n, len(cursor)))
		}
	}
	max := bytes.Clone(cursor)
	const (
		cursorSnap = 6 + 4 + 4          // structure header and two empty strings
		cursorMax  = cursorSnap + 8 + 4 // snap and hash
	)
	max[cursorMax] = 2
	if _, err := DecodePGCursor(max); !errors.Is(err, wire.ErrVersion) {
		t.Fatal("nonboolean max admitted")
	}
	max = bytes.Clone(cursor)
	max[cursorMax] = 1
	max[cursorSnap] = 1
	if _, err := DecodePGCursor(max); !errors.Is(err, ErrRequest) {
		t.Fatal("noncanonical max admitted")
	}
	c, err := DecodePGCursor(cursor)
	if err != nil || c.Pool != -1<<63 || c.Max || !bytes.Equal(c.Raw, cursor) {
		t.Fatal(c, err)
	}
}

func TestPGListPageMalformedAndReplyIdentity(t *testing.T) {
	data := pgListTestPage()
	page, err := DecodePGList(data, 2)
	if err != nil || len(page.Entries) != 2 || page.Entries[1].Key != "route" || !bytes.Equal(page.Cursor.Raw, initialPGCursor()) {
		t.Fatal(page, err)
	}
	for n := 0; n < len(data); n++ {
		if _, err := DecodePGList(data[:n], 2); !errors.Is(err, truncatedEnvelopeCause(n, len(data))) {
			t.Fatalf("page prefix %d: %v, want %v", n, err, truncatedEnvelopeCause(n, len(data)))
		}
	}
	if _, err := DecodePGList(append(bytes.Clone(data), 0), 2); err == nil || !strings.Contains(err.Error(), "trailing bytes") {
		t.Fatal("PG list trailing byte", err)
	}
	badCount := bytes.Clone(data)
	const pageHeader = 6
	binary.LittleEndian.PutUint32(badCount[pageHeader+len(initialPGCursor()):], ^uint32(0))
	if _, err := DecodePGList(badCount, 2); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("PG list entry count", err)
	}
	if got, err := DecodePGList(data, 1); !errors.Is(err, wire.ErrLimit) || !reflect.DeepEqual(got, PGListPage{}) {
		t.Fatal("server exceeded requested count")
	}
	r := pgListNativeRequest()
	reply := Reply{PG: r.PG, Result: 1, Operations: []OperationResult{{Code: ceph.OSDOpPGNLS, Offset: r.Count, Length: uint64(r.StartEpoch), PayloadLength: uint32(len(data)), Data: data}}}
	if err := ValidatePGListReply(r, reply, false); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, reason string
		edit         func(*Reply)
	}{
		{"result", "completion result", func(r *Reply) { r.Result = 2 }},
		{"object", "identity", func(r *Reply) { r.Object = "x" }},
		{"seed", "identity", func(r *Reply) { r.PG.Seed++ }},
		{"retry", "identity", func(r *Reply) { r.RetryAttempt = 1 }},
		{"count", "identity", func(r *Reply) { r.Operations = nil }},
		{"opcode", "union", func(r *Reply) { r.Operations[0].Code = ceph.OSDOpRead }},
		{"flags", "union", func(r *Reply) { r.Operations[0].Flags = 1 }},
		{"offset", "union", func(r *Reply) { r.Operations[0].Offset++ }},
		{"epoch", "union", func(r *Reply) { r.Operations[0].Length |= 1 << 32 }},
		{"truncate size", "union", func(r *Reply) { r.Operations[0].TruncateSize = 1 }},
		{"truncate sequence", "union", func(r *Reply) { r.Operations[0].TruncateSequence = 1 }},
		{"op result", "completion result", func(r *Reply) { r.Operations[0].Result = 1 }},
		{"payload", "union", func(r *Reply) { r.Operations[0].PayloadLength-- }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := reply
			bad.Operations = append([]OperationResult(nil), reply.Operations...)
			tc.edit(&bad)
			if err := ValidatePGListReply(r, bad, false); err == nil || !strings.Contains(err.Error(), tc.reason) {
				t.Fatal(err)
			}
		})
	}
	other := r
	other.Namespace = "other"
	if err := ValidatePGListReply(other, reply, false); err == nil || !strings.Contains(err.Error(), "namespace") {
		t.Fatal(err)
	}
	small := r
	small.MaxOutputBytes = uint32(len(data) - 1)
	if err := ValidatePGListReply(small, reply, false); err == nil || !strings.Contains(err.Error(), "budget") {
		t.Fatal(err)
	}
	if err := ValidatePGListReply(r, reply, true); err == nil || !strings.Contains(err.Error(), "failed OSD PG listing has output") {
		t.Fatal("redirect returned inventory")
	}
}

func TestPGListRequestMatchesFreshNativeEncoder(t *testing.T) {
	r := pgListNativeRequest()
	got, err := EncodePGListRequest(r, oracleFeatures, wire.DefaultLimit)
	if err != nil {
		t.Fatal(err)
	}
	got.Sequence, got.Transaction, got.AckSequence = 1, 77, 3
	native := nativeV6Message(t, "pg-list-native-request-v6-list")
	if !bytes.Equal(got.Front, native.Front) || !bytes.Equal(got.Data, native.Data) || !bytes.Equal(got.Segments()[0], native.Segments()[0]) {
		t.Fatal("native PGOP request differs")
	}
	r.MaxOutputBytes = 1024
	changed, err := EncodePGListRequest(r, oracleFeatures, wire.DefaultLimit)
	if err != nil || !bytes.Equal(changed.Front, native.Front) {
		t.Fatal("local budget changed wire", err)
	}
}

func TestDecodeFreshNativePGListReplies(t *testing.T) {
	for _, tc := range []struct {
		name string
		code int32
		n    int
	}{{"populated", 0, 2}, {"empty-end", 1, 0}, {"einval", -22, 0}, {"eacces", -13, 0}} {
		t.Run(tc.name, func(t *testing.T) {
			m := nativeV6Message(t, "pg-list-native-reply-v6-"+tc.name)
			reply, err := DecodeReply(m, wire.DefaultLimit)
			if err != nil {
				t.Fatal(err)
			}
			if reply.Result != tc.code || reply.Object != "" || reply.PG != (PG{Pool: 7, Seed: 0x44}) || reply.MapEpoch != 11 || reply.UserVersion != 19 {
				t.Fatal(reply)
			}
			if err := ValidatePGListReply(pgListNativeRequest(), reply, false); err != nil {
				t.Fatal(err)
			}
			if tc.code < 0 {
				return
			}
			page, err := DecodePGList(reply.RawData, 2)
			if err != nil || len(page.Entries) != tc.n || page.Cursor.Object != "last" || page.Cursor.Key != "route" || page.Cursor.Snap != cephosd.NoSnap || page.Cursor.Hash != 0x11223344 || page.Cursor.Pool != 7 || page.Cursor.Namespace != "tenant" {
				t.Fatal(page, err)
			}
		})
	}
}
