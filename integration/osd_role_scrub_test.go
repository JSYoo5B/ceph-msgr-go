package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// TestCephOSDRoleScrubIntegration schedules a periodic shallow scrub on a
// newly created empty PG. Require a reservation, a terminal map exchange,
// release and a new clean scrub stamp on the stock primary in the same
// acting set. No object checksums, preemption or repair are exercised.
//
//scenario:row osd-role.aes256k.ip4.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-osdrolescrub key=aes256k service=aes256k family=4 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 capabilities=osd-role-peering
//scenario:row osd-role.aes.ip4.crc.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-osdrolescrub key=aes service=aes mode=crc family=4 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 capabilities=osd-role-peering
//scenario:covers Messenger/CephX
//scenario:covers Daemon-to-daemon
//fixture:isolated boots and purges an extra OSD identity, adds it to the default CRUSH root and upmaps a size-2 pool to it
func TestCephOSDRoleScrubIntegration(t *testing.T) {
	runReplicaScenario(t, replicaScrub)
}

func exerciseScrub(t *testing.T, ctx context.Context, admin *control.Client, id int, poolID int64, pgid string, events <-chan scrubEvent) {
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd pg-upmap", "pgid": pgid, "id": []int{0, id}})

	primary := int32(0)
	command := func(prefix string) osdCommandReceipt {
		return nativeOSDCommand(t, ctx, osdCommandNativeInput{OSD: &primary, Command: fmt.Sprintf(`{"prefix":%q,"pgid":%q}`, prefix, pgid), Timeout: 5})
	}
	type status struct {
		State  string
		Acting []int
		Info   struct {
			PGID    string
			History struct {
				Clean string `json:"last_clean_scrub_stamp"`
			}
		}
	}
	var last status
	var baseline string
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	phase := 0
	for {
		select {
		case <-ctx.Done():
			t.Fatalf("scrub phase %d, last PG report %+v", phase, last)
		case ev := <-events:
			if ev.err != nil {
				t.Fatal(ev.err)
			}
			t.Logf("scrub phase %d PG %+v epoch %d nonce %d", ev.phase, ev.pg, ev.epoch, ev.nonce)
			if ev.pg != (cephosd.SPGID{PG: ceph.PGID{Pool: uint64(poolID)}, Shard: -1}) || ev.phase != phase+1 || ev.epoch == 0 || baseline == "" {
				t.Fatal("unexpected scrub exchange", ev)
			}
			phase = ev.phase

		case <-ticker.C:
			if phase != 3 && baseline != "" {
				continue
			}
			result := command("query")
			if result.Code != 0 && baseline == "" {
				continue
			}
			last = status{}
			if result.Code != 0 || json.Unmarshal(result.Data, &last) != nil || last.Info.PGID != pgid {
				t.Fatalf("primary PG query %d %.500s", result.Code, result.Data)
			}
			if last.State != "active+clean" || !slices.Equal(last.Acting, []int{0, id}) {
				continue
			}
			stamp := last.Info.History.Clean
			if stamp == "" {
				t.Fatal("missing clean scrub stamp")
			}
			if baseline == "" {
				baseline = stamp
				r := command("schedule-scrub")
				if r.Code != 0 {
					t.Fatalf("schedule-scrub %d %s", r.Code, r.Message)
				}
			} else if stamp > baseline {
				t.Logf("stock primary acting %v %s clean scrub stamp %s -> %s", last.Acting, last.State, baseline, stamp)
				return
			}
		}
	}
}

type scrubEvent struct {
	phase        int
	pg           cephosd.SPGID
	epoch, nonce uint32
	err          error
}

func serveScrubReplica(ctx context.Context, c *osd.Cluster, dir string, id int32, store *osdMapStore, info, past []byte, events chan<- scrubEvent) {
	send := func(ev scrubEvent) {
		select {
		case events <- ev:
		case <-ctx.Done():
		}
	}
	p, err := c.Accept(ctx)
	if err != nil {
		send(scrubEvent{err: err})
		return
	}
	self := ceph.PGShard{OSD: id, Shard: -1}
	for {
		m, err := p.Next(ctx)
		if err != nil {
			send(scrubEvent{err: err})
			return
		}
		var ev scrubEvent
		switch {
		case m.Query != nil:
			q := m.Query
			if q.Query.Type != cephosd.PGQueryInfo {
				send(scrubEvent{err: errors.New("expected info query")})
				return
			}
			var template []byte
			template, err = emptyPGInfo(info, q.PG.PG)
			if err == nil {
				_, err = m.ReplyQueryNotify(ctx, osd.QueryNotifyResponse{EpochSent: max(store.newest(), q.Query.EpochSent), Info: template, PastIntervals: past, PGFeatures: 1})
			}
		case m.Log != nil || m.Info != nil && m.Info.Lease != nil:
			var out cephosd.OSDPGInfo2
			var lease *cephosd.PGLease
			if m.Log != nil {
				out.PG, err = osd.PGLogSPG(*m.Log)
				out.Info, lease, out.EpochSent = m.Log.Info, m.Log.Lease, m.Log.Epoch
			} else {
				out.PG, out.Info, lease, out.EpochSent = m.Info.PG, m.Info.Info, m.Info.Lease, m.Info.EpochSent
			}
			out.EpochSent = max(store.newest(), out.EpochSent)
			out.MinEpoch = out.EpochSent
			if lease != nil {
				out.LeaseAck = &cephosd.PGLeaseAck{ReadableUntilUB: lease.ReadableUntilUB}
			}
			if err == nil {
				_, err = p.Send(ctx, m.Generation, osd.ClusterOutbound{Info: &out})
			}
		case m.Lease != nil:
			_, err = m.AckLease(ctx, max(store.newest(), m.Lease.Epoch), -1, cephosd.PGLeaseAck{ReadableUntilUB: m.Lease.Lease.ReadableUntilUB})
		case m.ScrubReserve != nil:
			v := *m.ScrubReserve
			ev = scrubEvent{phase: 1, pg: v.PG, epoch: v.MapEpoch, nonce: v.Nonce}
			if v.From != (ceph.PGShard{OSD: 0, Shard: -1}) {
				err = errors.New("wrong reserving shard")
			} else if v.Op == cephosd.ScrubRelease {
				ev.phase = 3
			} else if v.Op != cephosd.ScrubRequest {
				err = errors.New("unexpected reservation op")
			} else if _, err = scrubDecision(ctx, dir, "reserve"); err == nil {
				v.Op, v.From = cephosd.ScrubGrant, self
				_, err = p.Send(ctx, m.Generation, osd.ClusterOutbound{ScrubReserve: &v})
			}
		case m.RepScrub != nil:
			v := m.RepScrub
			ev = scrubEvent{phase: 2, pg: v.PG, epoch: v.MinEpoch}
			if !v.Chunky || !v.End.Max || v.Deep || v.MinEpoch > v.MapEpoch {
				err = fmt.Errorf("unexpected empty PG chunk %+v", v)
				break
			}
			var data []byte
			data, err = scrubDecision(ctx, dir, "chunk")
			if err == nil {
				_, err = p.Send(ctx, m.Generation, osd.ClusterOutbound{RepScrubMap: &cephosd.OSDRepScrubMap{PG: v.PG, MapEpoch: v.MinEpoch, From: self, Map: data}})
			}
		}
		if err != nil {
			send(scrubEvent{err: err})
			return
		}
		if ev.phase != 0 {
			send(ev)
		}
	}
}

func scrubDecision(ctx context.Context, dir, action string) ([]byte, error) {
	if err := testcluster.RequestControl(ctx, dir, "osd-scrub", "osd-scrub-completed", action); err != nil {
		return nil, err
	}
	b, err := os.ReadFile(filepath.Join(dir, "osd-scrub-decision.json"))
	if err != nil {
		return nil, err
	}
	var r struct {
		Grant bool
		Map   []byte
	}
	if json.Unmarshal(b, &r) != nil || r.Grant != (action == "reserve") || (len(r.Map) > 0) != (action == "chunk") {
		return nil, errors.New("unexpected fixture scrub decision")
	}
	return r.Map, nil
}
