package osd

import (
	"context"
	"encoding/binary"
	"errors"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"testing"
	"time"

	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestOSDSnapshotInvalidInputsNeverAllocateTIDOrSend(t *testing.T) {
	c, peers, dials := osdTestClient(t)
	o, err := Open(context.Background(), c, Target{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer := <-peers
	write := []Operation{{Code: Write, Length: 1, Data: []byte{1}}}
	rollback := []Operation{{Code: Rollback, Snapshot: 4}}
	list := []Operation{{Code: ListSnapshots, ListSnapshots: ListSnapshotsInput{MaxOutputBytes: 256}}}
	for _, tc := range []struct {
		name string
		edit func(*Request)
		want error
	}{
		{"write at a snapshot", func(r *Request) { r.Operations, r.ReadSnapshot = write, 4 }, osdproto.ErrRequest},
		{"SnapContext on a read", func(r *Request) { r.SnapContext = SnapContext{Sequence: 2, Snapshots: []uint64{2}} }, osdproto.ErrRequest},
		{"ORDERSNAP on a read", func(r *Request) { r.OrderSnapshots = true }, osdproto.ErrRequest},
		{"unordered snapshots", func(r *Request) {
			r.Operations, r.SnapContext = write, SnapContext{Sequence: 5, Snapshots: []uint64{2, 5}}
		}, osdproto.ErrRequest},
		{"rollback beside a guard", func(r *Request) {
			r.Operations = []Operation{{Code: AssertVersion, Version: 1}, rollback[0]}
		}, cephosd.ErrOperation},
		{"rollback to snap 0", func(r *Request) { r.Operations = []Operation{{Code: Rollback}} }, osdproto.ErrRequest},
		{"listing at a snapshot", func(r *Request) { r.Operations, r.ReadSnapshot = list, 3 }, osdproto.ErrRequest},
		{"listing beside STAT", func(r *Request) { r.Operations = append([]Operation{{Code: Stat}}, list...) }, cephosd.ErrOperation},
		{"read at SNAPDIR", func(r *Request) { r.ReadSnapshot = ^uint64(0) }, osdproto.ErrRequest},
	} {
		input := osdValidationRequest()
		tc.edit(&input)
		if input.Operations[0].Code == Write || input.Operations[0].Code == Rollback {
			input.ModificationTime = Time{Seconds: 1}
		}
		before := refOf(c).osdConns().next.Load()
		reply, err := o.Request(context.Background(), input)
		if !errors.Is(err, tc.want) || reply.Submission != (Submission{}) || refOf(c).osdConns().next.Load() != before {
			t.Fatalf("%s reached submission or lost cause: %v", tc.name, err)
		}
		select {
		case m := <-peer.requests:
			t.Fatalf("%s was transmitted as %d", tc.name, m.Transaction)
		default:
		}
	}
	if o.session.Err() != nil || dials.Load() != 1 {
		t.Fatal("local snapshot rejection failed/reconnected the session")
	}
}

func osdSnapListBytes(clones []Clone, seq uint64) []byte {
	body := wire.Encoder{}
	body.U32(uint32(len(clones)))
	for _, c := range clones {
		entry := wire.Encoder{}
		entry.U64(c.ID)
		entry.U32(uint32(len(c.Snapshots)))
		for _, s := range c.Snapshots {
			entry.U64(s)
		}
		entry.U32(uint32(len(c.Overlap)))
		for _, o := range c.Overlap {
			entry.U64(o.Offset)
			entry.U64(o.Length)
		}
		entry.U64(c.Size)
		body.Struct(1, 1, entry.Data)
	}
	body.U64(seq)
	out := wire.Encoder{}
	out.Struct(2, 1, body.Data)
	return out.Data
}

func TestOSDSnapshotSentRequestsPreserveContextAndResults(t *testing.T) {
	ondisk := uint64(cephosd.FlagOnDisk | cephosd.FlagAck)
	listing := osdSnapListBytes([]Clone{{ID: 2, Snapshots: []uint64{2}, Overlap: []cephosd.Extent{{Offset: 0, Length: 3}}, Size: 3}, {ID: cephosd.NoSnap, Size: 9}}, 2)
	rollback := Operation{Code: Rollback, Snapshot: 4}
	list := Operation{Code: ListSnapshots, ListSnapshots: ListSnapshotsInput{MaxOutputBytes: 256}}
	for _, tc := range []struct {
		name    string
		input   func(*Request)
		reply   Operation // synthetic union: Offset carries the ROLLBACK snap id
		output  []byte
		code    int32
		flags   uint64
		snap    uint64
		invalid bool
	}{
		{name: "read at a snapshot", input: func(r *Request) { r.ReadSnapshot = 4; r.Operations = []Operation{{Code: Stat}} },
			reply: Operation{Code: Stat}, output: make([]byte, 16), flags: ondisk, snap: 4},
		{name: "ordered write refused as old", input: func(r *Request) {
			r.Operations = []Operation{{Code: WriteFull, Length: 2, Data: []byte("v2")}}
			r.SnapContext, r.OrderSnapshots = SnapContext{Sequence: 3, Snapshots: []uint64{3}}, true
		}, reply: Operation{Code: WriteFull, Length: 2}, code: cephosd.OldSnapContext, flags: uint64(cephosd.FlagOnDisk), snap: cephosd.NoSnap},
		{name: "rollback committed", input: func(r *Request) {
			r.Operations, r.SnapContext = []Operation{rollback}, SnapContext{Sequence: 7, Snapshots: []uint64{7, 4}}
		}, reply: Operation{Code: Rollback, Offset: 4}, flags: ondisk, snap: cephosd.NoSnap},
		{name: "rollback echo changed", input: func(r *Request) { r.Operations = []Operation{rollback} },
			reply: Operation{Code: Rollback, Offset: 5}, flags: ondisk, snap: cephosd.NoSnap, invalid: true},
		{name: "rollback without ONDISK", input: func(r *Request) { r.Operations = []Operation{rollback} },
			reply: Operation{Code: Rollback, Offset: 4}, flags: uint64(cephosd.FlagAck), snap: cephosd.NoSnap, invalid: true},
		{name: "snapshot listing", input: func(r *Request) { r.Operations = []Operation{list} },
			reply: Operation{Code: ListSnapshots}, output: listing, flags: ondisk, snap: osdproto.SnapDir},
		{name: "listing above budget", input: func(r *Request) {
			r.Operations = []Operation{{Code: ListSnapshots, ListSnapshots: ListSnapshotsInput{MaxOutputBytes: uint32(len(listing) - 1)}}}
		}, reply: Operation{Code: ListSnapshots}, output: listing, flags: ondisk, snap: osdproto.SnapDir, invalid: true},
		{name: "malformed listing", input: func(r *Request) { r.Operations = []Operation{list} },
			reply: Operation{Code: ListSnapshots}, output: listing[:len(listing)-1], flags: ondisk, snap: osdproto.SnapDir, invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, peers, _ := osdTestClient(t)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
			if err != nil {
				t.Fatal(err)
			}
			peer := <-peers
			input := osdValidationRequest()
			tc.input(&input)
			if input.Operations[0].Code != Stat && input.Operations[0].Code != ListSnapshots {
				input.ModificationTime = Time{Seconds: 1700000000}
			}
			type response struct {
				reply Reply
				err   error
			}
			done := make(chan response, 1)
			go func() { reply, err := o.Request(ctx, input); done <- response{reply, err} }()
			m := peer.next(t)
			// hobj.snap follows the 38-byte operations of the request.
			tail := 113 + 38*len(input.Operations)
			if got := binary.LittleEndian.Uint64(m.Front[tail : tail+8]); got != tc.snap {
				t.Fatalf("transmitted hobj.snap %x, want %x", got, tc.snap)
			}
			if input.OrderSnapshots != (binary.LittleEndian.Uint32(m.Front[8:12])&uint32(osdproto.FlagOrderSnap) != 0) {
				t.Fatal("ORDERSNAP flag differs from the request")
			}
			if seq := binary.LittleEndian.Uint64(m.Front[tail+8 : tail+16]); seq != input.SnapContext.Sequence {
				t.Fatal("snap_seq differs", seq)
			}
			reply := osdXattrSyntheticReply(t, []Operation{tc.reply}, [][]byte{tc.output}, []int32{0}, tc.code, tc.flags)
			reply.Transaction = m.Transaction
			_ = osdMapsWrite(peer, reply)
			got := <-done
			var unknown *messenger.OutcomeUnknownError
			var server *Error
			switch {
			case tc.invalid:
				if !errors.As(got.err, &unknown) || !errors.Is(got.err, message.ErrFrame) {
					t.Fatal("contradictory snapshot reply completed", got.err)
				}
				return
			case tc.code < 0:
				if !errors.As(got.err, &server) || server.Code != tc.code {
					t.Fatal("known snapshot refusal changed", got.err)
				}
			default:
				if got.err != nil {
					t.Fatal("valid snapshot reply rejected", got.err)
				}
			}
			op := got.reply.Operations[0]
			switch tc.reply.Code {
			case Rollback:
				if op.Snapshot != 4 || len(op.Data) != 0 {
					t.Fatal("rollback echo lost", op)
				}
			case ListSnapshots:
				l := op.Snapshots
				if l.Sequence != 2 || len(l.Clones) != 2 || l.Clones[0].ID != 2 || l.Clones[0].Overlap[0] != (cephosd.Extent{Offset: 0, Length: 3}) || l.Clones[1].ID != cephosd.NoSnap || l.Clones[1].Size != 9 || len(op.Data) != len(listing) {
					t.Fatalf("snapshot listing not decoded: %+v", l)
				}
			}
			select {
			case replay := <-peer.requests:
				t.Fatal("snapshot request was resent", replay.Transaction)
			default:
			}
		})
	}
}
