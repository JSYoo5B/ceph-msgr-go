package mds

import (
	"reflect"
	"testing"

	m "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
)

// TestRankServiceDelivery exchanges every service envelope on the same
// authenticated rank link, including the two client-format messages.
//
//spec:unit MDS daemon peer and client sessions
func TestRankServiceDelivery(t *testing.T) {
	pair := newMDSPair(t, nil)
	dialed, accepted := pair.connect(t)
	ctx := daemontest.Bounded(t)
	for _, body := range []m.PeerMessage{
		{PeerRequest: &m.PeerRequest{TID: 3, Op: -4, Attempt: 5}},
		{Lock: &m.Lock{Asker: 1, Action: -2, Data: []byte("lock")}},
		{InodeFileCaps: &m.InodeFileCaps{Ino: 2, Caps: 4}},
		{TableRequest: &m.TableRequest{TID: 17, Table: 1, Op: -4, ReqID: 14}},
		{Heartbeat: &m.Heartbeat{Beat: 91}},
		{RankPing: &m.RankPing{Sequence: 37}},
		{RankMetrics: &m.RankMetrics{Rank: 1, Sequence: 37}},
		{Scrub: &m.Scrub{Tag: "scrub"}},
		{ScrubStats: &m.ScrubStats{Epoch: 9}},
		{QuiesceListing: &m.QuiesceListing{Epoch: 9, Version: 22}},
		{QuiesceAck: &m.QuiesceAck{Epoch: 9, Version: 22}},
		{RankRequest: &m.RankRequest{TID: 55, Request: m.ClientRequest{MDSMapEpoch: 12, Data: []byte("value")}}},
		{RankReply: &m.RankReply{TID: 55, Reply: m.ClientReply{ReplyHead: m.ReplyHead{MDSMapEpoch: 12, Safe: true}}}},
	} {
		if _, err := dialed.Send(ctx, 1, PeerOutbound{Content: &body}); err != nil {
			t.Fatal(err)
		}
		in := nextPeer(t, accepted)
		if in.Identity.Entity != "mds.b" || in.Identity.GlobalID != 51 || in.Generation != 1 || !reflect.DeepEqual(in.Content, &body) {
			t.Fatalf("accepted type %d: %+v", in.Type, in)
		}
		if _, err := in.Reply(ctx, PeerOutbound{Content: in.Content}); err != nil {
			t.Fatal(err)
		}
		out := nextPeer(t, dialed)
		if !out.Identity.Dialed || out.Generation != 1 || out.Transaction != in.Transaction || !reflect.DeepEqual(out.Content, &body) {
			t.Fatalf("dialed type %d: %+v", in.Type, out)
		}
	}
	if len(pair.a.seenClients())+len(pair.b.seenClients()) != 0 {
		t.Fatal("rank traffic opened a CLIENT session")
	}
}
