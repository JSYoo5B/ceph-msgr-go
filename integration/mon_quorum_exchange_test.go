package integration_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cm "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/mon"
	proto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// verifyMonQuorum checks the first election on the private two-member
// fixture. The test voter has an empty store and never applies a transaction.
// Only the stock rank zero can propose, win and collect on this session.
func verifyMonQuorum(t *testing.T, ctx context.Context, p *mon.Peer, dir string) {
	var plan struct {
		FSID          ceph.FSID
		Voter         string
		VoteFor       uint64 `json:"vote_for"`
		LastCommitted uint64 `json:"last_committed"`
	}
	raw, err := os.ReadFile(filepath.Join(dir, "mon-vote.json"))
	if err != nil || json.Unmarshal(raw, &plan) != nil || plan.FSID == (ceph.FSID{}) || plan.Voter != "b" || plan.VoteFor != 0 || plan.LastCommitted != 0 {
		t.Fatal("invalid private voter plan", err)
	}
	id := p.Identity()
	if id.Entity != "mon." || id.PresentedID != plan.VoteFor || id.Generation == 0 || !id.Lossless {
		t.Fatal("unexpected stock voter")
	}
	gen := id.Generation
	// The private stock voter runs inside the oracle container.
	voterRelease := testcluster.ReleaseOf(t, "oracle").Number
	fsid := plan.FSID
	var proposal, epoch uint32
	var pn uint64
	var mapped, pong, lease bool
	stamp := ceph.UTime{Seconds: 42}
	for seq := uint64(1); seq <= 64; seq++ {
		m, err := p.Next(ctx)
		if err != nil || m.DecodeErr != nil || m.Generation != gen || m.Sequence != seq {
			t.Fatalf("stock rank 0 seq %d: type %d generation %d, %v %v", seq, m.Type, m.Generation, err, m.DecodeErr)
		}
		t.Logf("rank 0 generation %d seq %d %T", gen, seq, m.Decoded)
		switch v := m.Decoded.(type) {
		case cm.MonProbe:
			if v.Name != "a" || v.FSID != fsid {
				t.Fatal("wrong bootstrap probe")
			}
			if seq == 1 && v.Op == proto.MonProbeOpProbe {
				monSend(t, ctx, p, gen, 0, cm.MonProbe{Op: proto.MonProbeOpProbe, Name: plan.Voter, FSID: fsid, Leader: -1, MonRelease: voterRelease})
				continue
			}
			if seq != 2 || v.Op != proto.MonProbeOpReply || len(v.MonMap) == 0 || mapped || v.PaxosLast != 0 {
				t.Fatal("expected empty stock store and bootstrap map")
			}
			mapped = true
			monSend(t, ctx, p, gen, 0, cm.MonProbe{Op: proto.MonProbeOpReply, Name: plan.Voter, FSID: fsid, Leader: -1, MonRelease: voterRelease, MonMap: v.MonMap})
		case cm.MonElection:
			if !mapped || v.FSID != fsid || len(v.MonMap) == 0 {
				t.Fatal("unbound election")
			}
			switch v.Op {
			case proto.MonElectionOpPropose:
				if proposal != 0 || v.Epoch%2 != 1 || len(v.Scoring) == 0 {
					t.Fatal("invalid proposal")
				}
				proposal = v.Epoch
				monSend(t, ctx, p, gen, 0, cm.MonPing{Op: proto.MonPingOpPing, Stamp: stamp, Tracker: v.Scoring})
				monSend(t, ctx, p, gen, 0, cm.MonElection{Op: proto.MonElectionOpAck, FSID: fsid, Epoch: proposal, MonMap: v.MonMap, MonFeatures: v.MonFeatures, MonRelease: v.MonRelease, Strategy: v.Strategy})
			case proto.MonElectionOpVictory:
				if proposal == 0 || v.Epoch != proposal+1 || !slices.Equal(v.Quorum, []int32{0, 1}) {
					t.Fatal("unexpected victory")
				}
				epoch = v.Epoch
			default:
				t.Fatalf("election op %d", v.Op)
			}
		case cm.MonPing:
			if v.Op == proto.MonPingOpReply && v.Stamp == stamp && len(v.Tracker) > 0 {
				pong = true
			} else if v.Op != proto.MonPingOpPing {
				t.Fatal("unexpected heartbeat")
			}
		case cm.MonPaxos:
			if epoch == 0 || v.Epoch != epoch || v.LastCommitted != 0 {
				t.Fatalf("Paxos op %d epoch %d last %d", v.Op, v.Epoch, v.LastCommitted)
			}
			switch v.Op {
			case proto.MonPaxosOpCollect:
				if v.PN == 0 || pn != 0 {
					t.Fatal("invalid collect")
				}
				pn = v.PN
				monSend(t, ctx, p, gen, 0, cm.MonPaxos{Op: proto.MonPaxosOpLast, Epoch: epoch, PN: pn, LastCommitted: plan.LastCommitted})
			case proto.MonPaxosOpLease:
				if pn == 0 || v.LeaseTimestamp.Seconds == 0 {
					t.Fatal("lease without collect")
				}
				lease = true
			case proto.MonPaxosOpBegin:
				if !lease || v.PN != pn || len(v.Values) != 1 || v.Values[0].Version != 1 || len(v.Values[0].Value) == 0 {
					t.Fatal("invalid first proposal")
				}
				if !pong {
					t.Fatal("missing heartbeat reply")
				}
				t.Logf("victory epoch %d proposal %d version 1 bytes %d", epoch, pn, len(v.Values[0].Value))
				return
			default:
				t.Fatalf("Paxos op %d", v.Op)
			}
		default:
			t.Fatalf("unexpected type %d", m.Type)
		}
	}
	t.Fatal("no first Paxos proposal")
}
