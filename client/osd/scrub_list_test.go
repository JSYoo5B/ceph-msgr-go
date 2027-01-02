package osd

import (
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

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
	for _, tc := range []struct {
		name string
		edit func(*PGListTarget)
		want error
	}{
		{"primary", func(p *PGListTarget) { p.Primary++ }, ErrPGListTarget},
		{"replicated shard", func(p *PGListTarget) { p.Shard = 1 }, cephosd.ErrRequest},
		{"erasure without placement profile", func(p *PGListTarget) { p.Erasure = true }, cephosd.ErrRequest},
	} {
		invalid := r
		tc.edit(&invalid.PG)
		before := refOf(c).osdConns().next.Load()
		reply, err := o.ListInconsistent(ctx, invalid)
		if !errors.Is(err, tc.want) || reply.Submission != (Submission{}) || refOf(c).osdConns().next.Load() != before {
			t.Fatal(tc.name, reply.Submission, err)
		}
		peer.requireNoRequest(t, o)
	}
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
		if err := peer.writeMessage(m); err != nil {
			t.Fatal(err)
		}
		got := clienttest.Receive(t, done)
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
