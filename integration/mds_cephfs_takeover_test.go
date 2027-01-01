package integration_test

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/mds"
)

// Sample the same native takeover control for standbys and replay followers.
// Keep the complete topology in the replay timeline.
type rankTakeover struct {
	native *mdsCephFSRanksControl
	armed  *nativeMDSCephFSRanksTakeover
	record func(*nativeMDSCephFSRanksDaemon, nativeMDSCephFSRanksStatus)
}

func rankTimeline(fired time.Time, timeline *[]ranksStatusSample) func(*nativeMDSCephFSRanksDaemon, nativeMDSCephFSRanksStatus) {
	return func(_ *nativeMDSCephFSRanksDaemon, s nativeMDSCephFSRanksStatus) {
		sample := ranksStatusSample{AfterFireMillis: time.Since(fired).Milliseconds(), FSMapEpoch: s.Topology.FSMapEpoch, Standbys: s.Topology.Standbys, Failed: s.Topology.Failed, ArmedPresent: s.ArmedPresent, ArmedBlocklist: s.ArmedBlocklist}
		if len(s.Topology.Ranks) == 2 {
			sample.Rank0, sample.Rank1 = s.Topology.Ranks[0], s.Topology.Ranks[1]
		}
		*timeline = append(*timeline, sample)
	}
}

func (a rankTakeover) sample(t *testing.T, ctx context.Context) (*nativeMDSCephFSRanksDaemon, nativeMDSCephFSRanksTopology) {
	t.Helper()
	r, err := a.native.request(ctx, "takeover-status")
	if err != nil {
		t.Fatal(err)
	}
	topo := r.Status.Topology
	var rank *nativeMDSCephFSRanksDaemon
	if len(topo.Ranks) == 2 || a.armed.Follow && len(topo.Ranks) > 0 {
		rank = topo.Ranks[0]
	}
	a.record(rank, *r.Status)
	return rank, topo
}

func (a rankTakeover) awaitReconnect(t *testing.T, ctx context.Context) *nativeMDSCephFSRanksDaemon {
	t.Helper()
	deadline := time.Now().Add(time.Minute)
	spare := a.armed.Standby
	for {
		rank, topo := a.sample(t, ctx)
		if rank != nil && rank.GID == spare.GID {
			switch rank.State {
			case "up:replay", "up:resolve":
			case "up:reconnect":
				if rank.Name != spare.Name || rank.Name == a.armed.Armed.Name || rank.Endpoint != spare.Endpoint || rank.Nonce != spare.Nonce || rank.Incarnation == a.armed.Armed.Incarnation {
					t.Fatal("rank 0 is not the registered spare in a new incarnation", rank, spare)
				}
				return rank
			default:
				t.Fatal("the spare left rank 0 reconnect before the client reconnected", rank)
			}
		}
		if !pollAgain(deadline, 100*time.Millisecond) {
			t.Fatal("the spare did not reach rank 0 reconnect", topo)
		}
	}
}

func (a rankTakeover) adopt(t *testing.T, ctx context.Context) (*nativeMDSCephFSRanksTakeover, time.Time) {
	t.Helper()
	limit := time.Minute
	if a.armed.Follow {
		limit = 90 * time.Second
	}
	deadline := time.Now().Add(limit)
	for {
		rank, topo := a.sample(t, ctx)
		ready := len(topo.Standbys) == 1
		if a.armed.Follow {
			ready = len(topo.Followers) == 1 && topo.Followers[0].Name == a.armed.Armed.Name
		}
		if rank != nil && rank.GID == a.armed.Standby.GID && rank.State == "up:active" && ready {
			break
		}
		if !pollAgain(deadline, 250*time.Millisecond) {
			t.Fatal("the new rank 0 did not become active with its spare", topo)
		}
	}
	active := time.Now()
	r, err := a.native.request(ctx, "takeover-adopt")
	if err != nil {
		t.Fatal(err)
	}
	for _, address := range r.Takeover.ArmedAddresses {
		if !slices.ContainsFunc(r.Takeover.OldFencing, func(b nativeMDSSessionsBlock) bool { return b.Address == address && !b.Range }) {
			t.Fatal("failed rank 0 address is not blocklisted", address, r.Takeover.OldFencing)
		}
	}
	return r.Takeover, active
}

func takeoverState(t *testing.T, conn *mds.Connection, previous *cephfsCapAgent, realms map[uint64]cephmds.SnapRealm) mds.ReconnectState {
	t.Helper()
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	previous.mu.Lock()
	maps.Copy(realms, previous.realms)
	previous.mu.Unlock()
	caps, rs, err := previous.reconnectState(realms)
	if err != nil || len(caps) == 0 {
		t.Fatal("no rank 0 reconnect state", err)
	}
	return mds.ReconnectState{Caps: caps, Realms: rs}
}

func (c cephfsConsumer) release(t *testing.T, ctx context.Context) ([]cephmds.CapItem, uint32) {
	t.Helper()
	items, barrier := c.agent.releaseAll()
	release, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := c.session.ReleaseCaps(release, items, barrier); err != nil {
		t.Fatal("release caps", c.session.Status().Target, err)
	}
	return items, barrier
}

func (c cephfsConsumer) close(t *testing.T, ctx context.Context) cephfsAgentSnapshot {
	t.Helper()
	closing, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := c.session.Close(closing); err != nil || c.session.Status().State != mds.SessionClosed || !errors.Is(c.session.Err(), mds.ErrSessionClosed) {
		t.Fatal("Close was not confirmed", c.session.Status().Target, err, c.session.Err())
	}
	select {
	case <-c.agent.done:
	case <-time.After(10 * time.Second):
		t.Fatal("agent did not observe session end", c.session.Status().Target)
	}
	s := c.agent.snapshot()
	if len(s.Errors) != 0 || s.Pending != 0 || !strings.Contains(s.EndError, mds.ErrSessionClosed.Error()) {
		t.Fatal("agent ended with errors or unapplied pushes", c.session.Status().Target, s.Errors, s.Pending, s.EndError)
	}
	return s
}
