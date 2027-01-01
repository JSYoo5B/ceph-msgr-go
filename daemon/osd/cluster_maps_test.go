package osd

import (
	"errors"
	"reflect"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

//spec:unit OSD daemon peering and replication messages
func TestOSDClusterSharesMaps(t *testing.T) {
	client, server := newClusterPair(t).connect(t)
	ctx := daemontest.Bounded(t)
	share := MapShare{FSID: ceph.FSID{1}, OldestMap: 2, NewestMap: 12, IncrementalMaps: []cephmaps.OSDBlob{{Epoch: 10, Data: []byte("a")}, {Epoch: 11, Data: []byte("b")}}, FullMaps: []cephmaps.OSDBlob{{Epoch: 12, Data: []byte("full")}}}
	out := ClusterOutbound{MapShare: &share}
	for _, bit := range []uint64{featurePGID64, featurePGPool3, featureOSDEnc} {
		if _, err := out.encode(policy.OSDClusterFeatures&^bit, 4096); !errors.Is(err, ErrPeerFeature) || !errors.Is(err, messenger.ErrNotSent) {
			t.Fatal(bit, err)
		}
	}
	if _, err := client.Send(ctx, 2, out); !errors.Is(err, messenger.ErrStaleGeneration) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal(err)
	}
	big := share
	big.FullMaps = []cephmaps.OSDBlob{{Epoch: 12, Data: make([]byte, client.cluster.options.MaxFrameSize)}}
	if _, err := client.Send(ctx, 1, ClusterOutbound{MapShare: &big}); !errors.Is(err, messenger.ErrLimitExceeded) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal(err)
	}
	for _, m := range []ClusterOutbound{out, testLease(12), {Raw: &presence.OutboundMessage{Type: ceph.OSDMapMessage, Version: 1, CompatVersion: 1, Front: []byte{1}}}} {
		if _, err := client.Send(ctx, 1, m); err != nil {
			t.Fatal(err)
		}
	}
	in := nextCluster(t, server)
	b := in.OSDMap
	if b == nil || in.Version != 4 || in.CompatVersion != 3 || in.Priority != 127 || b.FSID != share.FSID || b.OldestMap != 2 || b.NewestMap != 12 || !reflect.DeepEqual(b.FullMaps, share.FullMaps) || !reflect.DeepEqual(b.IncrementalMaps, share.IncrementalMaps) {
		t.Fatalf("map %+v, batch %+v", in, b)
	}
	if nextCluster(t, server).Lease == nil {
		t.Fatal("lease missing")
	}
	if old := nextCluster(t, server); old.OSDMap != nil || old.Type != ceph.OSDMapMessage {
		t.Fatal(old)
	}
	if _, err := client.Send(ctx, 1, ClusterOutbound{Raw: &presence.OutboundMessage{Type: ceph.OSDMapMessage, Version: 4, CompatVersion: 3, Front: []byte{1}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := server.Next(ctx); !errors.Is(err, ErrPeerExpired) || !errors.Is(err, message.ErrFrame) {
		t.Fatal(err)
	}
}

func TestOSDClusterMapCompatibility(t *testing.T) {
	out := ClusterOutbound{MapShare: &MapShare{FSID: ceph.FSID{1}, OldestMap: 1, NewestMap: 2, FullMaps: []cephmaps.OSDBlob{{Epoch: 2, Data: []byte("full")}}}}
	m, err := out.encode(policy.OSDClusterFeatures, 4096)
	if err != nil {
		t.Fatal(err)
	}
	m.Version++
	m.Front = append(m.Front, 1)
	decode := decodeOSDCluster(4096)
	if got, err := decode(nil, messenger.LinkIdentity{}, m); err != nil || got == nil {
		t.Fatal("compatible cluster map", got, err)
	}
	m.CompatVersion = m.Version
	if _, err := decode(nil, messenger.LinkIdentity{}, m); !errors.Is(err, wire.ErrVersion) {
		t.Fatal("incompatible cluster map", err)
	}
}
