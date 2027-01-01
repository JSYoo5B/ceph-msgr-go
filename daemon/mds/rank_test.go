package mds

import (
	"reflect"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	m "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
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
		{Scrub: &m.Scrub{Op: 1, Tag: "dirty", Flags: 1 << 4}},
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

// Exercise the v21.2.2 metrics_message_t prefix on an authenticated test
// link, then send a scrub on that same generation.
func TestRankMetricsPreservePeer(t *testing.T) {
	dialed, accepted := newMDSPair(t, nil).connect(t)
	ctx := daemontest.Bounded(t)
	var rank, body, front wire.Encoder
	rank.U64(40)
	rank.U64(82)
	body.U64(37)
	body.U32(1)
	body.U32(0)
	body.U32(0)
	body.Struct(1, 1, rank.Data)
	front.Struct(3, 1, body.Data)
	raw := &presence.OutboundMessage{Type: ceph.MDSMetricsMessage, Version: 1, CompatVersion: 1, Front: front.Data}
	if _, err := dialed.Send(ctx, 1, PeerOutbound{Raw: raw}); err != nil {
		t.Fatal(err)
	}
	if in := nextPeer(t, accepted); in.Generation != 1 || !reflect.DeepEqual(in.Content, &m.PeerMessage{RankMetrics: &m.RankMetrics{Rank: 1, Sequence: 37}}) {
		t.Fatalf("metrics %+v", in)
	}
	scrub := &m.PeerMessage{Scrub: &m.Scrub{Tag: "after metrics"}}
	if _, err := dialed.Send(ctx, 1, PeerOutbound{Content: scrub}); err != nil {
		t.Fatal(err)
	}
	if in := nextPeer(t, accepted); in.Generation != 1 || !reflect.DeepEqual(in.Content, scrub) {
		t.Fatalf("scrub %+v", in)
	}
}
