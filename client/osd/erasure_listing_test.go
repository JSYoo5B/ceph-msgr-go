package osd

import (
	"errors"
	"fmt"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestErasureListingBackoff(t *testing.T) {
	for _, profile := range []control.OSDProfile{control.OSDProfileReplicatedPGReplyV8, control.OSDProfileReplicatedPGRequestV9ReplyV8} {
		for _, scrub := range []bool{false, true} {
			t.Run(fmt.Sprintf("v9=%t/scrub=%t", profile.RequestV9(), scrub), func(t *testing.T) {
				checkErasureListing(t, profile, scrub)
			})
		}
	}
}

func checkErasureListing(t *testing.T, profile control.OSDProfile, scrub bool) {
	_, o, peer, ctx, _ := replicatedReplyV8ProfileOpen(t, profile)
	r := pgListRequest()
	r.PG.Erasure, r.PG.Shard, r.PG.Seed = true, 2, 3
	op := Operation{Code: Opcode(ceph.OSDOpPGNLS), Offset: r.Count, Length: uint64(r.StartEpoch)}
	data := pgListData()
	if scrub {
		r.Namespace = ""
		op = Operation{Code: Opcode(ceph.OSDOpScrubList)}
		body := wire.Encoder{}
		body.U32(19)
		body.U32(0)
		page := wire.Encoder{}
		page.Struct(1, 1, body.Data)
		data = page.Data
	}
	list := func() (Reply, error) {
		if scrub {
			page, err := o.ListInconsistent(ctx, InconsistentRequest{MapEpoch: r.MapEpoch, PG: r.PG, MaxReturn: 1, MaxOutputBytes: r.MaxOutputBytes})
			if err == nil && page.Interval != 19 {
				return page.Reply, fmt.Errorf("scrub interval %d", page.Interval)
			}
			return page.Reply, err
		}
		page, err := o.ListPG(ctx, r)
		if err == nil && (len(page.Entries) != 1 || page.Entries[0].Object != "one") {
			return page.Reply, fmt.Errorf("PG entries %v", page.Entries)
		}
		return page.Reply, err
	}
	block := func(seed uint32) {
		t.Helper()
		point := cephosd.PGCursor{Pool: 7, Hash: r.PG.Seed, Namespace: r.Namespace, Snap: cephosd.NoSnap}
		msg, err := osdproto.EncodeBackoff(osdproto.Backoff{PG: osdproto.PG{Pool: 7, Seed: seed}, Shard: 2, MapEpoch: r.MapEpoch, ID: uint64(seed), Op: cephosd.BackoffBlock, Begin: point, End: point}, 4096)
		if err != nil {
			t.Fatal(err)
		}
		if err := osdMapsWrite(peer, msg); err != nil {
			t.Fatal(err)
		}
		if event, err := o.NextBackoff(ctx); err != nil || event.ID != uint64(seed) {
			t.Fatal(event, err)
		}
	}
	for _, other := range []bool{false, true} {
		if other {
			block(r.PG.Seed + 1)
		}
		done := clienttest.Go(list)
		select {
		case got := <-done:
			t.Fatal("listing ended before reply", other, got.Err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case sent := <-peer.requests:
			assertReplicatedRequestProfile(t, profile, sent)
			if len(sent.Front) < 24 || sent.Front[23] != r.PG.Shard {
				t.Fatal("missing shard in spg_t")
			}
			req := Request{Object: Object{Pool: 7}, Placement: &Placement{PG: PG{Pool: 7, Seed: r.PG.Seed}}, MapEpoch: r.MapEpoch, Operations: []Operation{op}}
			reply := replyV8ProfileMessage(req, [][]byte{data}, []int32{0}, 0, cephosd.FlagAck|cephosd.FlagOnDisk, false)
			reply.Transaction = sent.Transaction
			if err := osdMapsWrite(peer, reply); err != nil {
				t.Fatal(err)
			}
			got := <-done
			if got.Err != nil || got.Value.Submission.Transaction != sent.Transaction {
				t.Fatal(got)
			}
		}
	}
	block(r.PG.Seed)
	got, err := list()
	if !errors.Is(err, ErrBackoff) || errors.As(err, new(*messenger.OutcomeUnknownError)) || got.Submission.Transaction == 0 {
		t.Fatal("covered PG", got, err)
	}
	peer.requireNoRequest(t, o)
}
