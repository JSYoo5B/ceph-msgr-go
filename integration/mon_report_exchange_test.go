package integration_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cm "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/mon"
	proto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// The three one-way reports have no service reply. Check transport ACKs
// separately from the log commit. Never acknowledge unsolicited stock logs.
func verifyLeaderReports(t *testing.T, ctx context.Context, p *mon.Peer, fsid ceph.FSID, name string, addr ceph.Address) {
	gen := p.Identity().Generation
	for _, o := range []mon.Outbound{
		mon.NewOutbound(cm.MonGlobalID{}),
		mon.NewOutbound(cm.MonUsedPendingKeys{}),
		// health_check_map_t 1/1 with an empty map.
		mon.NewOutbound(cm.MonHealthChecks{PaxosVersion: 1, HealthChecks: []byte{1, 1, 4, 0, 0, 0, 0, 0, 0, 0}}),
	} {
		o.Generation = gen
		sent, err := p.SendMessage(ctx, o)
		if err != nil {
			t.Fatal(err)
		}
		if err = sent.Result(ctx); err != nil {
			t.Fatal(err)
		}
		if state, _ := sent.State(); state != messenger.SendAcknowledged {
			t.Fatal("unacknowledged report", state)
		}
	}
	now := time.Now()
	entry := cm.LogEntry{NameType: 1, NameID: name, RankType: 1, RankNumber: 7, Addresses: []ceph.Address{addr},
		Stamp: ceph.UTime{Seconds: uint32(now.Unix()), Nanoseconds: uint32(now.Nanosecond())}, Sequence: 71, Priority: 1, Channel: "cluster", Message: "disposable MON log exchange"}
	monSend(t, ctx, p, gen, 0, mon.LogPush{Batch: cm.LogBatch{FSID: fsid, Entries: []cm.LogEntry{entry}}})
	m := monNext(t, ctx, p, "stock log commit", func(v any) bool { _, ok := v.(cm.LogAck); return ok })
	ack := m.Decoded.(cm.LogAck)
	if m.Generation != gen || ack.FSID != fsid || ack.Last != entry.Sequence {
		t.Fatal("wrong log acknowledgment")
	}
	t.Logf("leader generation %d: three report transport ACKs, log commit through %d", gen, ack.Last)
}

func verifyPeonReplies(t *testing.T, ctx context.Context, p *mon.Peer, admin *control.Client, fsid ceph.FSID, name string, epoch uint64) {
	gen := p.Identity().Generation
	var status struct {
		Checks struct{ Epoch, Round uint64 } `json:"timechecks"`
	}
	if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "time-sync-status", "format": "json"}), &status); err != nil || epoch == 0 || status.Checks.Epoch != epoch {
		t.Fatal("stock timecheck epoch", epoch, status, err)
	}
	// Use the next odd round. An old election epoch must not produce
	// a PONG ahead of the matching request on the same session.
	round := status.Checks.Round | 1
	monSend(t, ctx, p, gen, 0, cm.MonTimeCheck2{Op: proto.MonTimeCheckOpPing, Epoch: epoch - 1, Round: round})
	monSend(t, ctx, p, gen, 0, cm.MonTimeCheck2{Op: proto.MonTimeCheckOpPing, Epoch: epoch, Round: round})
	m := monNext(t, ctx, p, "stock timecheck", func(v any) bool { _, ok := v.(cm.MonTimeCheck2); return ok })
	pong := m.Decoded.(cm.MonTimeCheck2)
	if m.Generation != gen || pong.Op != proto.MonTimeCheckOpPong || pong.Epoch != epoch || pong.Round != round || pong.Timestamp.Seconds == 0 {
		t.Fatal("wrong timecheck reply")
	}
	// A peon silently drops a scrub if its store advanced. Follow each
	// request with a probe and retry only at a newer observed version.
	probe := cm.MonProbe{Op: proto.MonProbeOpProbe, Name: name, FSID: fsid, MonRelease: testcluster.FixtureRelease(t).Number, Leader: -1}
	monSend(t, ctx, p, gen, 0, probe)
	var version uint64
	for range 16 {
		m, err := p.Next(ctx)
		if err != nil || m.Generation != gen || m.DecodeErr != nil {
			t.Fatalf("scrub delivery: %v %v", err, m.DecodeErr)
		}
		switch v := m.Decoded.(type) {
		case cm.MonProbe:
			if v.Op != proto.MonProbeOpReply || v.FSID != fsid || v.PaxosLast <= version {
				t.Fatal("no fresh scrub version")
			}
			version = v.PaxosLast
			monSend(t, ctx, p, gen, 0, cm.MonScrub{Op: proto.MonScrubOpScrub, Version: version, NumKeys: 8})
			monSend(t, ctx, p, gen, 0, probe)
		case cm.MonScrub:
			if v.Op != proto.MonScrubOpResult || v.Version != version || len(v.PrefixKeys) == 0 || len(v.PrefixCRC) == 0 {
				t.Fatal("wrong scrub result")
			}
			// Drain the ordered probe before the next exchange.
			follow, err := p.Next(ctx)
			after, ok := follow.Decoded.(cm.MonProbe)
			if err != nil || !ok || follow.Generation != gen || after.Op != proto.MonProbeOpReply || after.FSID != fsid || after.PaxosLast < version {
				t.Fatal("missing post-scrub probe", err)
			}
			t.Logf("peon epoch %d timecheck round %d scrub version %d prefixes %d", epoch, round, version, len(v.PrefixKeys))
			return
		default:
			t.Fatalf("unexpected scrub response %d", m.Type)
		}
	}
	t.Fatal("store advanced through all scrub requests")
}
