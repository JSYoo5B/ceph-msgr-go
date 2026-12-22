package osd

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	c "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

//spec:unit OSD daemon recovery and backfill
func TestRecoveryPartialResume(t *testing.T) {
	a, b := newClusterPair(t).connect(t)
	ctx := daemontest.Bounded(t)
	batch := c.RecoveryBatch{PG: testClusterPG, MapEpoch: 31, MinEpoch: 27, From: ceph.PGShard{OSD: 7, Shard: -1}, Cost: 300}
	obj := c.HObject{Name: "partial", Pool: 7}
	info := []byte{3, 1, 1, 0, 0, 0, 42}
	cursor := c.RecoveryProgress{DataTo: 1024, OmapTo: "b"}
	v := c.OSDPGPush{RecoveryBatch: batch, Pushes: []c.RecoveryPush{{Object: obj, Version: ceph.EVersion{Epoch: 19, Version: 24}, Info: info, OmapHeader: []byte{4}, Before: c.RecoveryProgress{First: true}, After: cursor, Data: []byte{1, 2}, Included: []c.RecoveryExtent{{Offset: 500, Length: 2}}, Omap: []c.RecoveryEntry{{Key: "a", Value: []byte{3}}}}}}
	out := ClusterOutbound{Push: &v}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := a.Send(canceled, 1, out); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := a.Send(ctx, 2, out); !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal(err)
	}
	first, err := a.Send(ctx, 1, out)
	if err != nil {
		t.Fatal(err)
	}
	a.Break()
	got := nextCluster(t, b)
	if got.Generation != 1 || !reflect.DeepEqual(got.Push, &v) {
		t.Fatalf("first push %+v", got.Push)
	}
	if err := first.Result(ctx); err != nil {
		t.Fatal(err)
	}
	batch.From.OSD = 3
	reply := c.OSDPGPushReply{RecoveryBatch: batch, Objects: []c.HObject{obj}}
	if _, err := b.Send(ctx, got.Generation, ClusterOutbound{PushReply: &reply}); err != nil {
		t.Fatal(err)
	}
	if m := nextCluster(t, a); !reflect.DeepEqual(m.PushReply, &reply) {
		t.Fatal(m)
	}
	v.Pushes[0].Before = cursor
	v.Pushes[0].After = c.RecoveryProgress{DataTo: 1026, DataComplete: true, OmapComplete: true}
	v.Pushes[0].Included[0].Offset = 1024
	v.Pushes[0].Omap[0].Key = "b"
	if _, err := a.Send(ctx, 1, out); err != nil {
		t.Fatal(err)
	}
	if m := nextCluster(t, b); m.Generation != 1 || !reflect.DeepEqual(m.Push, &v) {
		t.Fatal(m)
	}
}

// A partial transfer can outlive a local wait. Hold the response until the
// sender has restarted and verify that the old request cannot be answered
// in its replacement generation.
func TestRecoveryDelayedReplyAfterRestart(t *testing.T) {
	pair := newClusterPair(t)
	a, b := pair.connect(t)
	ctx := daemontest.Bounded(t)
	batch := c.RecoveryBatch{PG: testClusterPG, MapEpoch: 42, MinEpoch: 40, From: ceph.PGShard{OSD: 7, Shard: -1}}
	request := c.OSDPGPull{RecoveryBatch: batch, Pulls: []c.RecoveryPull{{
		Object: c.HObject{Name: "resume"}, Info: []byte{3, 1, 0, 0, 0, 0}, Progress: c.RecoveryProgress{DataTo: 500, OmapTo: "next"},
	}}}
	sent, err := a.Send(ctx, 1, ClusterOutbound{Pull: &request})
	if err != nil {
		t.Fatal(err)
	}
	m := nextCluster(t, b)
	if !reflect.DeepEqual(m.Pull, &request) {
		t.Fatal(m)
	}
	if err := sent.Result(ctx); err != nil {
		t.Fatal(err)
	}
	if err := pair.clientCluster.Close(); err != nil {
		t.Fatal(err)
	}
	// Keep the old server-side session active across the replacement.
	pending, err := b.Send(ctx, m.Generation, testLease(43))
	if err != nil {
		t.Fatal(err)
	}
	pair.startClient(t)
	if _, err := pair.clientCluster.Dial(ctx, pair.serverAddress); err != nil {
		t.Fatal(err)
	}
	select {
	case <-pending.Done():
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if id := b.Identity(); id.Generation != 2 || !id.PeerRestarted {
		t.Fatal(id)
	}
	batch.From.OSD = 3
	part := request.Pulls[0]
	out := c.OSDPGPush{RecoveryBatch: batch, Pushes: []c.RecoveryPush{{
		Object: part.Object, Info: part.Info, Before: part.Progress, After: c.RecoveryProgress{DataTo: 501},
		Included: []c.RecoveryExtent{{Offset: 500, Length: 1}}, Data: []byte{10},
	}}}
	if _, err := b.Send(ctx, m.Generation, ClusterOutbound{Push: &out}); !errors.Is(err, messenger.ErrNotSent) || !errors.Is(err, messenger.ErrStaleGeneration) {
		t.Fatal("old generation", err)
	}
}

// A receiver refuses a malformed second chunk before sending an ACK.
// The sender cannot infer that refusal from a transport failure.
func TestRecoveryUncertainAfterRefusal(t *testing.T) {
	a, b := newClusterPair(t).connect(t)
	ctx := daemontest.Bounded(t)
	first := c.OSDPGPush{RecoveryBatch: c.RecoveryBatch{PG: testClusterPG}, Pushes: []c.RecoveryPush{{
		Object: c.HObject{Name: "partial"}, Info: []byte{3, 1, 0, 0, 0, 0}, Before: c.RecoveryProgress{First: true}, After: c.RecoveryProgress{DataTo: 1}, Included: []c.RecoveryExtent{{Length: 1}}, Data: []byte{1},
	}}}
	sent, err := a.Send(ctx, 1, ClusterOutbound{Push: &first})
	if err != nil {
		t.Fatal(err)
	}
	if m := nextCluster(t, b); m.Push == nil || m.Push.Pushes[0].After.DataComplete {
		t.Fatal(m)
	}
	if err := sent.Result(ctx); err != nil {
		t.Fatal(err)
	}
	bad, err := a.Send(ctx, 1, ClusterOutbound{Raw: &presence.OutboundMessage{Type: ceph.OSDPGPushMessage, Version: 4, CompatVersion: 2, Front: []byte{1}}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = b.Next(ctx); !errors.Is(err, message.ErrFrame) {
		t.Fatal(err)
	}
	var unknown *messenger.OutcomeUnknownError
	if err = bad.Result(ctx); !errors.As(err, &unknown) || bad.AcknowledgedIn() != 0 {
		t.Fatal(err)
	}
}

func TestRecoveryBackfillNegotiation(t *testing.T) {
	for _, tc := range []struct {
		name            string
		legacy          bool
		version, compat uint16
	}{{"current", false, 5, 4}, {"legacy", true, 3, 3}} {
		t.Run(tc.name, func(t *testing.T) {
			pair := newClusterPair(t)
			if tc.legacy {
				// Limit the acceptor's advertisement before admitting the first handshake.
				server := pair.serverCluster
				server.mu.Lock()
				peer := uint8(ceph.EntityTypeOSD)
				masks := server.policy.Peers[peer]
				masks.Supported &^= 1 << ceph.FeatureRecoveryReservation2
				server.policy.Peers[peer] = masks
				server.mu.Unlock()
			}
			a, b := pair.connect(t)
			ctx := daemontest.Bounded(t)
			slot := c.OSDBackfillReserve{PG: testClusterPG, QueryEpoch: 81, PrimaryBytes: 513, ShardBytes: 77, Legacy: !tc.legacy}
			sent, err := a.Send(ctx, 1, ClusterOutbound{BackfillReserve: &slot})
			if err != nil {
				t.Fatal(err)
			}
			m := nextCluster(t, b)
			want := slot
			want.Legacy = tc.legacy
			if tc.legacy {
				want.PrimaryBytes, want.ShardBytes = 0, 0
			}
			if m.Version != tc.version || m.CompatVersion != tc.compat || m.BackfillReserve == nil || *m.BackfillReserve != want || slot.Legacy == tc.legacy {
				t.Fatalf("reservation %d/%d %+v, input %+v", m.Version, m.CompatVersion, m.BackfillReserve, slot)
			}
			if err := sent.Result(ctx); err != nil {
				t.Fatal(err)
			}
			// Bypass typed Send to inject the opposite, otherwise valid format.
			slot.Op = 2
			wrong, err := osdproto.EncodeOSDBackfillReserve(slot, 1024)
			if err != nil {
				t.Fatal(err)
			}
			bad, err := a.send(ctx, 1, wrong)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := b.Next(ctx); !errors.Is(err, c.ErrOSDPeerVersion) || !errors.Is(err, message.ErrFrame) || !errors.Is(err, messenger.ErrLinkMessageRefused) {
				t.Fatal("mismatched reservation", err)
			}
			var unknown *messenger.OutcomeUnknownError
			if err := bad.Result(ctx); !errors.As(err, &unknown) || bad.AcknowledgedIn() != 0 {
				t.Fatal(err, bad.AcknowledgedIn())
			}
		})
	}
}
