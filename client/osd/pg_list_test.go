package osd

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func pgListRequest() PGListRequest {
	return PGListRequest{MapEpoch: 11, PG: PGListTarget{Pool: 7, Seed: 0}, Namespace: "tenant", Count: 2, StartEpoch: 9, MaxOutputBytes: 512}
}
func pgListData() []byte {
	c := wire.Encoder{}
	c.String("route")
	c.String("last")
	c.U64(cephosd.NoSnap)
	c.U32(42)
	c.U8(0)
	c.String("tenant")
	c.U64(7)
	b := wire.Encoder{}
	b.Struct(4, 3, c.Data)
	b.U32(1)
	b.String("tenant")
	b.String("one")
	b.String("route")
	e := wire.Encoder{}
	e.Struct(1, 1, b.Data)
	return e.Data
}
func pgListSyntheticReply(t *testing.T, r PGListRequest, data []byte, code int32) message.Message {
	t.Helper()
	op := Operation{Code: Opcode(ceph.OSDOpPGNLS), Offset: r.Count, Length: uint64(r.StartEpoch)}
	return pgSyntheticReply(t, r.PG.Seed, op, data, code)
}
func pgSyntheticReply(t *testing.T, seed uint32, op Operation, data []byte, code int32) message.Message {
	t.Helper()
	result := int32(0)
	if code < 0 {
		result = code
	}
	m := osdXattrSyntheticReply(t, []Operation{op}, [][]byte{data}, []int32{result}, code, cephosd.FlagOnDisk|cephosd.FlagAck)
	// This independent synthetic helper's object identity is osd-codec (9 bytes).
	n := int(binary.LittleEndian.Uint32(m.Front))
	m.Front = append(make([]byte, 4), m.Front[4+n:]...)
	const seedOffset = 4 + 1 + 8 // empty object, PG version and pool
	binary.LittleEndian.PutUint32(m.Front[seedOffset:], seed)
	return m
}
func TestOSDPGListLocalRejectionNeverSends(t *testing.T) {
	c, peers, _ := osdTestClient(t)
	o, err := Open(osdTestContext(t), c, Target{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(o)
	peer := nextOSDPeer(t, peers)
	for _, tc := range []struct {
		edit func(*PGListRequest)
		want error
	}{
		{func(r *PGListRequest) { r.PG.Primary = 99 }, ErrPGListTarget},
		{func(r *PGListRequest) { r.PG.Shard = 1 }, cephosd.ErrRequest},
		{func(r *PGListRequest) { r.PG.Erasure = true }, cephosd.ErrRequest},
		{func(r *PGListRequest) { r.MapEpoch = 0 }, cephosd.ErrRequest},
		{func(r *PGListRequest) { r.Count = 0 }, cephosd.ErrRequest},
		{func(r *PGListRequest) { r.Cursor = []byte{0} }, io.ErrUnexpectedEOF},
		{func(r *PGListRequest) { r.MaxOutputBytes = 48 }, cephosd.ErrRequest},
	} {
		edit := tc.edit
		r := pgListRequest()
		edit(&r)
		before := refOf(c).osdConns().next.Load()
		reply, err := o.ListPG(osdTestContext(t), r)
		if !errors.Is(err, tc.want) || reply.Submission != (Submission{}) || refOf(c).osdConns().next.Load() != before {
			t.Fatal("invalid listing submitted", err)
		}
		peer.requireNoRequest(t, o)
	}
}
func TestOSDPGListDecodedResultAndMalformedReply(t *testing.T) {
	for _, kind := range []string{"page", "end", "refusal", "truncated", "budget", "count", "identity", "unknown-result"} {
		t.Run(kind, func(t *testing.T) {
			c, peers, dials := osdTestClient(t)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
			if err != nil {
				t.Fatal(err)
			}
			defer cleanuptest.Close(o)
			peer := nextOSDPeer(t, peers)
			r := pgListRequest()
			if kind == "budget" {
				r.MaxOutputBytes = 49
			}
			if kind == "count" {
				r.Count = 1
			}
			type outcome struct {
				r PGListReply
				e error
			}
			done := make(chan outcome, 1)
			go func() { reply, err := o.ListPG(ctx, r); done <- outcome{reply, err} }()
			sent := peer.next(t)
			data, code := pgListData(), int32(0)
			switch kind {
			case "end":
				code = 1
			case "refusal":
				code = -13
				data = nil
			case "truncated":
				data = data[:len(data)-1]
			case "unknown-result":
				code = 2
			case "count":
				binary.LittleEndian.PutUint32(data[6+6+5+4+4+4+8+4+1+4+6+8:], 2)
			}
			reply := pgListSyntheticReply(t, r, data, code)
			reply.Transaction = sent.Transaction
			if kind == "identity" {
				reply.Front[13]++
			}
			_ = osdMapsWrite(peer, reply)
			got := <-done
			switch kind {
			case "page", "end":
				if got.e != nil || got.r.End != (kind == "end") || len(got.r.Entries) != 1 || got.r.Cursor.Object != "last" || got.r.Cursor.Key != "route" || got.r.Cursor.Hash != 42 || got.r.Entries[0].Object != "one" || got.r.Entries[0].Namespace != "tenant" || !bytes.Equal(got.r.RawData, data) || got.r.Submission.Transaction != sent.Transaction {
					t.Fatal(got.r, got.e)
				}
			case "refusal":
				var server *Error
				if !errors.As(got.e, &server) || server.Code != -13 {
					t.Fatal(got.e)
				}
			default:
				var unknown *messenger.OutcomeUnknownError
				if !errors.As(got.e, &unknown) || !errors.Is(got.e, message.ErrFrame) {
					t.Fatal("bad listing completed", got.e)
				}
			}
			if dials.Load() != 1 {
				t.Fatal("listing reconnected")
			}
			peer.requireNoRequest(t, o)
		})
	}
}

func TestOSDPGListCancellationAndCloseNeverReplay(t *testing.T) {
	for _, closeConnection := range []bool{false, true} {
		t.Run(map[bool]string{false: "cancel", true: "close"}[closeConnection], func(t *testing.T) {
			c, peers, dials := osdTestClient(t)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
			if err != nil {
				t.Fatal(err)
			}
			defer cleanuptest.Close(o)
			peer := nextOSDPeer(t, peers)
			type outcome struct {
				r PGListReply
				e error
			}
			done := make(chan outcome, 1)
			go func() { r, e := o.ListPG(ctx, pgListRequest()); done <- outcome{r, e} }()
			sent := peer.next(t)
			if closeConnection {
				_ = o.Close()
			} else {
				cancel()
			}
			got := <-done
			var unknown *messenger.OutcomeUnknownError
			if !errors.As(got.e, &unknown) || got.r.Submission.Transaction != sent.Transaction || got.r.Submission.MapEpoch != 11 {
				t.Fatal("submitted listing outcome lost", got.r, got.e)
			}
			placement := got.r.Submission.Placement
			if placement == nil || placement.PG != (PG{Pool: 7, Seed: 0}) || placement.Primary != 0 {
				t.Fatal("submitted listing lost explicit PG selection", got.r.Submission)
			}
			if closeConnection && !errors.Is(got.e, messenger.ErrClosed) {
				t.Fatal("Close identity lost", got.e)
			}
			if dials.Load() != 1 {
				t.Fatal("listing reconnected")
			}
			peer.requireNoRequest(t, o)
		})
	}
}

func TestListInconsistent(t *testing.T) {
	c, peers, _ := osdTestClient(t)
	ctx := osdTestContext(t)
	o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer := nextOSDPeer(t, peers)
	r := InconsistentRequest{MapEpoch: 11, PG: PGListTarget{Pool: 7, Seed: 3}, MaxOutputBytes: 512}
	if reply, err := o.ListInconsistent(ctx, r); !errors.Is(err, cephosd.ErrRequest) || reply.Submission.Transaction != 0 {
		t.Fatal("zero MaxReturn", err)
	}
	peer.requireNoRequest(t, o)
	r.MaxReturn = 1
	for _, code := range []int32{0, -2} {
		done := clienttest.Go(func() (InconsistentReply, error) { return o.ListInconsistent(ctx, r) })
		sent := peer.next(t)
		var data []byte
		if code == 0 {
			body := wire.Encoder{}
			body.U32(19)
			body.U32(1)
			body.Bytes([]byte("raw"))
			e := wire.Encoder{}
			e.Struct(1, 1, body.Data)
			data = e.Data
		}
		m := pgSyntheticReply(t, r.PG.Seed, Operation{Code: Opcode(ceph.OSDOpScrubList)}, data, code)
		m.Transaction = sent.Transaction
		if err := osdMapsWrite(peer, m); err != nil {
			t.Fatal(err)
		}
		got := <-done
		if got.Value.Submission.Transaction != sent.Transaction || got.Value.Code != code {
			t.Fatal("submission", got)
		}
		if code == 0 {
			if got.Err != nil || got.Value.Interval != 19 || len(got.Value.Values) != 1 || string(got.Value.Values[0]) != "raw" {
				t.Fatal(got)
			}
		} else if !errors.As(got.Err, new(*Error)) || len(got.Value.Values) != 0 {
			t.Fatal(got)
		}
	}
}
