package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

type managerPeerEvent struct {
	id      presence.PeerIdentity
	open    *cephmgr.MgrDaemonOpen
	report  *presence.PeerReport
	command *presence.PeerCommand
	err     error
}

// managerPeerEvents drains each connection independently so the MON
// serving the command can be any member of the quorum.
func managerPeerEvents(t *testing.T, ctx context.Context, l presence.Listener) <-chan managerPeerEvent {
	ctx, stop := context.WithCancel(ctx)
	events := make(chan managerPeerEvent)
	var workers sync.WaitGroup
	publish := func(e managerPeerEvent) {
		select {
		case events <- e:
		case <-ctx.Done():
		}
	}
	serve := func(p *presence.Peer) {
		defer workers.Done()
		id := p.Identity()
		reported := false
		for {
			m, err := p.Next(ctx)
			if err != nil {
				publish(managerPeerEvent{id: id, err: err})
				return
			}
			switch {
			case m.Open != nil:
				publish(managerPeerEvent{id: id, open: m.Open})
				config := cephmgr.MgrConfigureData{StatsPeriod: 1}
				if id.EntityType == ceph.EntityTypeMDS {
					// MDSConfigPayload 1/1 with an empty query map.
					config.MetricConfig = &cephmgr.MgrMetricPayload{Type: 1, Payload: []byte{1, 1, 4, 0, 0, 0, 0, 0, 0, 0}}
				}
				if err := p.Configure(ctx, config); err != nil {
					publish(managerPeerEvent{id: id, err: err})
					return
				}
			case m.Report != nil && !reported:
				publish(managerPeerEvent{id: id, report: m.Report})
				reported = true
			case m.Command != nil:
				publish(managerPeerEvent{id: id, command: m.Command})
			}
		}
	}
	workers.Add(1)
	go func() {
		defer workers.Done()
		for {
			p, err := l.Accept(ctx)
			if err != nil {
				publish(managerPeerEvent{err: err})
				return
			}
			workers.Add(1)
			go serve(p)
		}
	}()
	t.Cleanup(func() { stop(); workers.Wait() })
	return events
}

// TestCephMgrDaemonPeersIntegration checks the authenticated identities
// against native maps, an MDS metric report after configuration and the
// binary response to a command routed by the stock MON.
//
//scenario:row mgr-peer-reset.aes256k.ip4.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-mgrdaemonpeers key=aes256k service=aes256k family=4 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 capabilities=mgr-daemon-control,mgr-peer-mds
//scenario:covers Daemon-to-daemon
//scenario:covers CLIENT to MON/MGR
//fixture:isolated replaces the active manager and owns a disposable filesystem
func TestCephMgrDaemonPeersIntegration(t *testing.T) {
	dir := stockFixture(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	admission, err := mgrPeerMDS(ctx, dir, "peer-admission", "admission")
	if err != nil {
		t.Fatal(err)
	}
	if !admission.Admitted {
		t.Skip("requires mgr-peer-mds")
	}
	started, err := mgrPeerMDS(ctx, dir, "peer-start", "start")
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 4*time.Minute)
		defer stop()
		receipt, err := mgrPeerMDS(cleanup, dir, "peer-finish", "finish")
		if err != nil || receipt.Error != "" || !receipt.Cleanup.Confirmed {
			t.Errorf("filesystem cleanup: %v %+v", err, receipt)
		}
	})
	if err != nil || started.Error != "" || len(started.MDS) != 1 {
		t.Fatal("owned MDS", err, started)
	}
	mds := started.MDS[0]
	commands := []cephmaps.MgrCommand{{Command: "service dump", Help: "Return the test service map", Module: "mgr", Permissions: "r"}}
	run := activeTestManager(t, ctx, dir, commands, func(_ context.Context, id presence.PeerIdentity) error {
		if id.Entity == "mon." || id.Entity == "mds."+mds.Name || id.EntityType == ceph.EntityTypeMgr {
			return nil
		}
		return presence.ErrPeerDenied
	})
	events := managerPeerEvents(t, ctx, run.listener)
	var mons struct {
		Mons []nativeMonEntry `json:"mons"`
	}
	if err := json.Unmarshal(adminCommand(t, ctx, run.admin, map[string]any{"prefix": "mon dump", "format": "json"}), &mons); err != nil || len(mons.Mons) == 0 {
		t.Fatal("mon dump", err)
	}
	ranks := map[uint64]string{}
	for _, mon := range mons.Mons {
		ranks[mon.Rank] = mon.Name
	}
	if err := testcluster.ControlDaemon(ctx, dir, "start", "mgr", run.stock); err != nil {
		t.Fatal(err)
	}
	delete(run.stopped, run.stock)
	dump := waitMgrDump(t, ctx, dir, "peer-standby", func(d nativeMgrDump) bool {
		return d.ActiveGID == run.daemon.Identity().GlobalID && len(d.Standbys) == 1 && d.Standbys[0].Name == run.stock
	})
	standby := dump.Standbys[0]
	opened := map[uint64]string{}
	seen := map[uint32]bool{}
	next := func() managerPeerEvent {
		t.Helper()
		select {
		case e := <-events:
			if e.err != nil {
				t.Fatal(e.id.Entity, e.err)
			}
			return e
		case <-ctx.Done():
			t.Fatalf("reports %v, listener %+v", seen, run.listener.State())
		}
		return managerPeerEvent{}
	}
	for len(seen) < 3 {
		e := next()
		id := e.id
		var name string
		switch id.EntityType {
		case ceph.EntityTypeMon:
			if id.Entity != "mon." || id.GlobalID != 0 {
				t.Fatal(id)
			}
			name = ranks[id.PeerID]
		case ceph.EntityTypeMDS:
			if id.Entity != "mds."+mds.Name || id.GlobalID != mds.GID || id.Features&(1<<ceph.FeatureServerPacific) == 0 {
				t.Fatal(id)
			}
			name = mds.Name
		case ceph.EntityTypeMgr:
			if id.Entity != "mgr."+standby.Name || id.GlobalID != standby.GID || id.PeerID != standby.GID {
				t.Fatal(id)
			}
			name = standby.Name
		}
		if name == "" {
			t.Fatal("unknown peer", id)
		}
		if e.open != nil {
			if e.open.DaemonName != name || e.open.ServiceDaemon {
				t.Fatal(id, e.open)
			}
			opened[id.Generation] = name
			continue
		}
		if e.report == nil || opened[id.Generation] != name || e.report.DaemonName != name {
			t.Fatal("unexpected report", id, name)
		}
		if id.EntityType == ceph.EntityTypeMDS && (e.report.MetricReport == nil || e.report.MetricReport.Type != 1) {
			t.Fatal("missing MDS metric report")
		}
		seen[id.EntityType] = true
		t.Logf("%s opened and reported as %s on generation %d", id.Entity, name, id.Generation)
	}
	result := make(chan error, 1)
	go func() {
		r, err := run.admin.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"service dump"}`)})
		var server *ceph.CommandError
		if !errors.As(err, &server) || r.Code != -61 || r.Message != "proxy receipt" || string(r.Data) != "mgr\x00reply" {
			result <- errors.New("MON proxy response differs")
			return
		}
		result <- nil
	}()
	for {
		select {
		case err := <-result:
			if err != nil {
				t.Fatal(err)
			}
			return
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case e := <-events:
			if e.err != nil {
				t.Fatal(e.err)
			}
			if e.command == nil {
				continue
			}
			c := e.command
			if e.id.EntityType != ceph.EntityTypeMon || c.Family != presence.MgrCommandFamily || len(c.Command) != 1 || !strings.Contains(c.Command[0], "service dump") {
				t.Fatal("unexpected proxy request", c)
			}
			if err := c.Reply(ctx, -61, "proxy receipt", []byte("mgr\x00reply")); err != nil {
				t.Fatal(err)
			}
			t.Logf("MON rank %d proxied service dump tid %d", e.id.PeerID, c.Transaction)
		}
	}
}
