package osd

import (
	"bytes"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
)

//spec:unit OSD daemon scrub messages
func TestClusterScrubExplicitExchange(t *testing.T) {
	primary, replica := newClusterPair(t).connect(t)
	send := func(p *ClusterPeer, v ClusterOutbound) {
		t.Helper()
		if _, err := p.Send(daemontest.Bounded(t), 1, v); err != nil {
			t.Fatal(err)
		}
	}
	request := cephosd.OSDScrubReserve{PG: testClusterPG, From: ceph.PGShard{OSD: 7}, MapEpoch: 19, Nonce: 28}
	send(primary, ClusterOutbound{ScrubReserve: &request})
	got := nextCluster(t, replica)
	if got.ScrubReserve == nil || *got.ScrubReserve != request {
		t.Fatal(got)
	}
	// Reject explicitly. Any automatic grant would precede the rejection.
	reject := request
	reject.Op = cephosd.ScrubReject
	reject.From.OSD = 3
	send(replica, ClusterOutbound{ScrubReserve: &reject})
	if got := nextCluster(t, primary); got.ScrubReserve == nil || *got.ScrubReserve != reject {
		t.Fatal(got)
	}
	chunk := cephosd.OSDRepScrub{PG: testClusterPG, MapEpoch: 22, MinEpoch: 19, Chunky: true, AllowPreemption: true}
	send(primary, ClusterOutbound{RepScrub: &chunk})
	if got := nextCluster(t, replica); got.RepScrub == nil || *got.RepScrub != chunk {
		t.Fatal(got)
	}
	data := []byte{0, 1, 2, 3}
	reply := cephosd.OSDRepScrubMap{PG: chunk.PG, MapEpoch: chunk.MinEpoch, From: reject.From, Preempted: true, Map: bytes.Clone(data)}
	send(replica, ClusterOutbound{RepScrubMap: &reply})
	clear(reply.Map)
	got = nextCluster(t, primary)
	if got.RepScrubMap == nil || !got.RepScrubMap.Preempted || got.RepScrubMap.MapEpoch != 19 || !bytes.Equal(got.RepScrubMap.Map, data) {
		t.Fatal(got)
	}
	got.Data[0] = 9
	if got.RepScrubMap.Map[0] != 9 {
		t.Fatal("map must alias owned data")
	}
}
