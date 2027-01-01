package integration_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephcommand "github.com/JSYoo5B/ceph-msgr-go/ceph/command"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	monproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// MON-role quorum, synchronization and service messages against stock
// peers (TestCephMonRoleIntegration). The fake-MON decisions (which map to
// serve, what a command answers) are this test's; the map it serves is
// built by the fixture's stock monmaptool (control mon-role-peer monmap).

// monNext returns the next message of p whose decoded value satisfies want,
// logging the ones it skips.
func monNext(t *testing.T, ctx context.Context, p *mon.Peer, what string, want func(any) bool) mon.InboundMessage {
	t.Helper()
	for {
		m, err := p.Next(ctx)
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		if m.DecodeErr != nil && !errors.Is(m.DecodeErr, mon.ErrMessageType) {
			t.Fatalf("%s: type %d %d/%d not decoded: %v", what, m.Type, m.Version, m.CompatVersion, m.DecodeErr)
		}
		if m.Decoded != nil && want(m.Decoded) {
			return m
		}
		t.Logf("%s: skipped type %d (%T) in generation %d", what, m.Type, m.Decoded, m.Generation)
	}
}

func monSend[T mon.Payload](t *testing.T, ctx context.Context, p *mon.Peer, generation, transaction uint64, m T) {
	t.Helper()
	out := mon.NewOutbound(m)
	out.Generation = generation
	out.Transaction = transaction
	if _, err := p.SendMessage(ctx, out); err != nil {
		t.Fatalf("send %T: %v", m, err)
	}
}

// monQuorumExchanges runs the part-2 exchanges with no sender-membership
// check against a stock MON over a Go MON-peer session: MMonProbe, MForward
// of an MStatfs answered through MRoute, and store synchronization (a full
// scan, with a forced transport break in the middle, and a recent catch-up)
// to OP_LAST_CHUNK.
func monQuorumExchanges(t *testing.T, ctx context.Context, peer *mon.Peer, fsid [16]byte, name string) {
	id := peer.Identity()
	gen := id.Generation
	monSend(t, ctx, peer, gen, 0, cephmon.MonProbe{FSID: fsid, Op: monproto.MonProbeOpProbe, Name: name, MonRelease: testcluster.ReleaseOf(t, "mon").Number, Leader: -1})
	reply := monNext(t, ctx, peer, "MMonProbe answer", func(v any) bool { _, ok := v.(cephmon.MonProbe); return ok })
	probe := reply.Decoded.(cephmon.MonProbe)
	if probe.FSID != fsid || probe.Op != monproto.MonProbeOpReply || len(probe.MonMap) == 0 || probe.PaxosFirst > probe.PaxosLast || reply.Generation != gen {
		t.Fatalf("stock MMonProbe answer %+v in generation %d", probe, reply.Generation)
	}
	t.Logf("MMonProbe: stock mon.%s answered op %d, quorum %v, leader %d, paxos %d..%d, monmap %d bytes, required features %#x, release %d",
		probe.Name, probe.Op, probe.Quorum, probe.Leader, probe.PaxosFirst, probe.PaxosLast, len(probe.MonMap), probe.RequiredFeatures, probe.MonRelease)

	// MForward of a read-only MStatfs under forwarded caps, answered by an
	// MRoute carrying the MStatfsReply.
	statfs := monproto.Statfs(fsid, nil)
	const forwardTID, statfsTID = 9001, 9002
	monSend(t, ctx, peer, gen, 0, cephmon.MonForward{TID: forwardTID, ClientType: 8, Caps: "allow r", ConFeatures: id.Features,
		Entity: ceph.EntityName{Type: 8, ID: "admin"},
		Message: cephmon.MonNestedMessage{Sequence: 1, Transaction: statfsTID, Type: statfs.Type, Priority: statfs.Priority,
			Version: statfs.Version, CompatVersion: statfs.CompatVersion, SourceType: 8, SourceNum: 4242, Front: statfs.Front}})
	routed := monNext(t, ctx, peer, "MRoute of MStatfsReply", func(v any) bool { _, ok := v.(cephmon.MonRoute); return ok })
	route := routed.Decoded.(cephmon.MonRoute)
	if route.SessionMonTID != forwardTID || route.Message == nil || route.Message.Type != ceph.StatfsReplyMessage || route.Message.Transaction != statfsTID {
		t.Fatalf("stock MRoute %+v", route)
	}
	result, err := monproto.DecodeStatfsReply(message.Message{Type: route.Message.Type, Version: route.Message.Version,
		CompatVersion: route.Message.CompatVersion, Front: route.Message.Front}, 1<<20)
	// The monrole rows run without OSDs, so the totals may be zero; the
	// cluster fsid and a nonzero map version show the stock MON answered.
	if err != nil || result.FSID != fsid || result.Version == 0 {
		t.Fatalf("routed MStatfsReply %+v: %v", result, err)
	}
	t.Logf("MForward/MRoute: stock MON executed the forwarded MStatfs and routed MStatfsReply (tid %d, %d KB, %d objects)", route.Message.Transaction, result.KB, result.Objects)

	// Store synchronization: a full scan with a forced break after the
	// cookie, then a recent catch-up.
	sync := func(op uint32, lastCommitted uint64, breakAfterCookie bool) {
		gen := peer.Identity().Generation
		monSend(t, ctx, peer, gen, 0, cephmon.MonSync{Op: op, LastCommitted: lastCommitted})
		cookie := monNext(t, ctx, peer, "MMonSync cookie", func(v any) bool { _, ok := v.(cephmon.MonSync); return ok }).Decoded.(cephmon.MonSync)
		if cookie.Op != monproto.MonSyncOpCookie || cookie.Cookie == 0 {
			t.Fatalf("stock MMonSync answer to op %d: %+v", op, cookie)
		}
		// After a forced break with nothing queued the session stays in
		// standby, as native lossless_peer_reuse does, and continues when the
		// first GET_CHUNK is queued (or when the stock MON reconnects to write
		// an unacknowledged message again). The first chunk is therefore what
		// shows the session continued.
		var resumesBefore, resetsBefore uint64
		if breakAfterCookie {
			before := peer.State()
			resumesBefore, resetsBefore = before.Resumes, before.Resets
			peer.Break()
		}
		chunks, bytes, largest := 0, 0, 0
		for {
			monSend(t, ctx, peer, peer.Identity().Generation, 0, cephmon.MonSync{Op: monproto.MonSyncOpGetChunk, Cookie: cookie.Cookie})
			chunk := monNext(t, ctx, peer, "MMonSync chunk", func(v any) bool { _, ok := v.(cephmon.MonSync); return ok }).Decoded.(cephmon.MonSync)
			if chunk.Cookie != cookie.Cookie || (chunk.Op != monproto.MonSyncOpChunk && chunk.Op != monproto.MonSyncOpLastChunk) {
				t.Fatalf("stock MMonSync chunk %+v", chunk)
			}
			chunks++
			bytes += len(chunk.Chunk)
			largest = max(largest, len(chunk.Chunk))
			if breakAfterCookie && chunks == 1 {
				snapshot := peer.State()
				resumes, resets := snapshot.Resumes, snapshot.Resets
				after := peer.Identity().Generation
				if resumes+resets <= resumesBefore+resetsBefore {
					t.Fatalf("MMonSync: the first chunk after the forced break arrived without a resumption or reset: resumes %d, resets %d", resumes, resets)
				}
				if after != gen {
					out := mon.NewOutbound(cephmon.MonSync{Op: monproto.MonSyncOpGetChunk, Cookie: cookie.Cookie})
					out.Generation = gen
					if _, err := peer.SendMessage(ctx, out); !errors.Is(err, messenger.ErrStaleGeneration) {
						t.Fatalf("send for the generation before the reset: %v", err)
					}
				}
				t.Logf("MMonSync: forced break after the cookie: resumes %d -> %d, resets %d -> %d, generation %d -> %d", resumesBefore, resumes, resetsBefore, resets, gen, after)
			}
			if chunk.Op == monproto.MonSyncOpLastChunk {
				// A fresh application request after LAST cannot replay it.
				generation := peer.Identity().Generation
				monSend(t, ctx, peer, generation, 0, cephmon.MonSync{Op: monproto.MonSyncOpGetChunk, Cookie: cookie.Cookie})
				expired := monNext(t, ctx, peer, "spent sync cookie", func(v any) bool { _, ok := v.(cephmon.MonSync); return ok })
				refusal := expired.Decoded.(cephmon.MonSync)
				if expired.Generation != generation || refusal.Op != monproto.MonSyncOpNoCookie || refusal.Cookie != cookie.Cookie || len(refusal.Chunk) != 0 {
					t.Fatalf("spent cursor: op %d generation %d bytes %d", refusal.Op, expired.Generation, len(refusal.Chunk))
				}
				t.Logf("MMonSync op %d: %d chunks, %d transaction bytes (largest %d), last committed %d, last key %q", op, chunks, bytes, largest, chunk.LastCommitted, chunk.LastKey)
				return
			}
			if chunks > 100000 {
				t.Fatal("MMonSync did not reach its last chunk")
			}
		}
	}
	sync(monproto.MonSyncOpGetCookieFull, 0, true)
	last := max(probe.PaxosFirst, probe.PaxosLast-min(probe.PaxosLast, 3))
	sync(monproto.MonSyncOpGetCookieRecent, last, false)
}

// monServicePlan is the disposable provider's reply policy. Its map
// bodies are native encodings for the corresponding service sessions.
type monServicePlan struct {
	MonMap              string
	Maps                map[string][]byte
	Epochs              map[string]uint32
	Ping, Version, Pool string
	Statfs              cephmon.StatfsReplyResult
	Health, Status      json.RawMessage
	Log                 cephmon.LogEntry
}

func (f *fakeMon) pushService(id mon.PeerIdentity, s cephmon.MonSubscription, send func(uint64, mon.Outbound)) {
	plan := f.plan
	epoch := plan.Epochs[s.Topic]
	if epoch != 0 && s.Start > uint64(epoch) {
		return
	}
	if s.Topic == "mdsmap" {
		if strings.HasPrefix(id.Entity, "mds.") {
			send(0, mon.NewOutbound(cephmon.MonMDSMap{FSID: f.fsid, Epoch: epoch, Map: plan.Maps[s.Topic], FSName: "cephfs"}))
		}
		return
	}
	if !strings.HasPrefix(id.Entity, "mgr.") {
		return
	}
	switch s.Topic {
	case "mgrdigest":
		send(0, mon.NewOutbound(mon.MgrDigest{MonStatus: plan.Status, Health: plan.Health}))
	case "fsmap":
		send(0, mon.NewOutbound(mon.FSMap{Epoch: epoch, Map: plan.Maps[s.Topic]}))
	case "servicemap":
		send(0, mon.NewOutbound(mon.ServiceMap{Map: plan.Maps[s.Topic]}))
	case "log-info":
		if s.Start == 0 {
			send(0, mon.NewOutbound(mon.LogPush{Batch: cephmon.LogBatch{Version: 1, FSID: f.fsid, Entries: []cephmon.LogEntry{plan.Log}}}))
		}
	}
}

// fakeMon answers one stock peer at the Go listener as a minimal MON would
// for the requests the peer makes before it needs real cluster state: the
// served MonMap (one member, this listener), an empty configuration, the
// stock OSDMap the fixture's OSDMap epoch names, version answers, CephX
// renewals, the CLI's command table and health for a command, and MDS
// beacon acknowledgements. It supplies the fixture's empty maps and
// synthetic statistics and echoes no command or pool mutation to the
// provider. A successful pool operation here creates no real pool.
type fakeMon struct {
	plan     *monServicePlan
	monmap   []byte
	osdmap   []byte
	osdEpoch uint32
	fsid     [16]byte

	mu       sync.Mutex
	received map[string]int
	refused  []string
}

// monKind is the key fakeMon records a decoded value under: its dynamic
// type, which names the underlying type of an alias.
func monKind(v any) string { return fmt.Sprintf("%T", v) }

func (f *fakeMon) note(kind string) {
	f.mu.Lock()
	f.received[kind]++
	f.mu.Unlock()
}

func (f *fakeMon) seen(kind string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.received[kind]
}

func (f *fakeMon) serve(ctx context.Context, t *testing.T, p *mon.Peer) {
	id := p.Identity()
	var answeredPurges bool
	send := func(transaction uint64, m mon.Outbound) {
		m.Generation = id.Generation
		m.Transaction = transaction
		if _, err := p.SendMessage(ctx, m); err != nil && ctx.Err() == nil {
			t.Logf("fake MON to %s: send %T: %v", id.Entity, m, err)
		}
	}
	for {
		m, err := p.Next(ctx)
		if err != nil {
			return
		}
		if m.Generation != id.Generation || id.Generation == 0 {
			t.Errorf("stock %s generation %d, expected %d", id.Entity, m.Generation, id.Generation)
			return
		}
		if m.DecodeErr != nil {
			f.mu.Lock()
			f.refused = append(f.refused, fmt.Sprintf("%s type %d %d/%d: %v", id.Entity, m.Type, m.Version, m.CompatVersion, m.DecodeErr))
			f.mu.Unlock()
			continue
		}
		f.note(monKind(m.Decoded))
		switch v := m.Decoded.(type) {
		case cephosd.MonGetPurgedSnaps:
			// OSD::_get_purged_snaps asks through current_epoch + 1.
			// This fresh store has no prior coverage and the fake service
			// has no purges, so answer the entire range with an empty map.
			if f.osdEpoch <= 1 || v.Start != 1 || v.Last != f.osdEpoch+1 {
				t.Errorf("OSDMap epoch %d: unexpected purge request %d..%d", f.osdEpoch, v.Start, v.Last)
				return
			}
			reply := mon.NewOutbound(cephosd.MonGetPurgedSnapsReply{Start: v.Start, Last: v.Last})
			reply.Generation, reply.Transaction = id.Generation, m.Transaction
			if _, err := p.SendMessage(ctx, reply); err != nil {
				t.Errorf("purged snaps reply: %v", err)
				return
			}
			answeredPurges = true
			t.Logf("OSDMap epoch %d: answered MMonGetPurgedSnaps %d..%d", f.osdEpoch, v.Start, v.Last)
		case cephosd.OSDBoot:
			if f.osdEpoch > 1 && !answeredPurges {
				t.Errorf("MOSDBoot before purged snaps reply at epoch %d", f.osdEpoch)
			}
			t.Logf("MOSDBoot at served OSDMap epoch %d, purge reply %t", f.osdEpoch, answeredPurges)
		case mon.PingRequest:
			send(m.Transaction, mon.NewOutbound(mon.PingReply{Payload: []byte(f.plan.Ping)}))
		case cephcommand.MgrCommandRequest:
			send(m.Transaction, mon.NewOutbound(mon.TellCommandReply{Output: []byte(f.plan.Version)}))
		case cephmon.MonPoolOp:
			if v.FSID == f.fsid && v.Name == f.plan.Pool {
				send(m.Transaction, mon.NewOutbound(cephmon.MonPoolOpReply{FSID: f.fsid, Epoch: f.osdEpoch}))
			}
		case cephmon.MonGetPoolStats:
			if v.FSID == f.fsid {
				send(m.Transaction, mon.NewOutbound(cephmon.MonGetPoolStatsReply{FSID: f.fsid, PoolStats: make([]byte, 4), PerPool: true}))
			}
		case cephmon.MonStatfs:
			if v.FSID == f.fsid {
				stats := f.plan.Statfs
				stats.FSID = f.fsid
				send(m.Transaction, mon.NewOutbound(stats))
			}
		case cephmon.LogBatch:
			if v.FSID == f.fsid && len(v.Entries) > 0 {
				send(m.Transaction, mon.NewOutbound(cephmon.LogAck{FSID: f.fsid, Last: v.Entries[len(v.Entries)-1].Sequence}))
			}
		case cephmon.MonSubscribe:
			for _, s := range v.Entries {
				f.note("subscribe " + s.Topic)
				switch s.Topic {
				case "mdsmap", "mgrdigest", "fsmap", "servicemap", "log-info":
					f.pushService(id, s, send)
				case "mgrmap":
					if strings.HasPrefix(id.Entity, "mgr.") && s.Start <= 1 {
						send(0, mon.NewOutbound(mon.MgrMap{Map: clienttest.ManagerMap(1, id.GlobalID, false, nil)}))
					}
				case "kv:mgr/", "kv:config/", "kv:device/":
					if !strings.HasPrefix(id.Entity, "mgr.") {
						continue
					}
					prefix := strings.TrimPrefix(s.Topic, "kv:")
					if s.Start == 0 {
						full := cephmon.KVData{Prefix: prefix, Version: 10}
						if prefix == "mgr/" {
							full.Entries = []cephmon.KVEntry{{Key: "mgr/go/a", Value: []byte("1")}, {Key: "mgr/go/b"}}
						}
						send(0, mon.NewOutbound(full))
					}
					if prefix == "mgr/" && s.Start <= 11 {
						send(0, mon.NewOutbound(cephmon.KVData{Prefix: prefix, Version: 11, Incremental: true, Entries: []cephmon.KVEntry{{Key: "mgr/go/a", Deleted: true}, {Key: "mgr/go/c", Value: []byte("2")}}}))
					}
				case "monmap":
					send(0, mon.NewOutbound(mon.MapPush{MonMap: f.monmap}))
				case "config":
					send(0, mon.NewOutbound(mon.Config{Config: map[string]string{}}))
				case "osdmap":
					send(0, mon.NewOutbound(cephmaps.OSDMessage{FSID: f.fsid, OldestMap: f.osdEpoch, NewestMap: f.osdEpoch,
						FullMaps: []cephmaps.OSDBlob{{Epoch: f.osdEpoch, Data: f.osdmap}}}))
				}
			}
		case cephmon.MonGetVersionRequest:
			version := uint64(1)
			if v.What == "osdmap" {
				version = uint64(f.osdEpoch)
			}
			send(0, mon.NewOutbound(mon.GetVersionReply{Handle: v.Handle, Version: version, OldestVersion: version}))
		case cephmon.MonAuth:
			payload, status := p.CephX(v.Payload)
			send(m.Transaction, mon.NewOutbound(cephmon.MonAuthReply{Protocol: v.Protocol, Result: status, GlobalID: id.GlobalID, Payload: payload}))
		case cephmon.MonCommandRequest:
			// Keep the active MGR in startup, where it logs each applied key.
			if strings.HasPrefix(id.Entity, "mgr.") && strings.Contains(strings.Join(v.Command, " "), `metadata"`) {
				f.note("mgr metadata")
				continue
			}
			// The ceph CLI first asks for the command table (ceph.in,
			// parse_json_funcsigs of src/pybind/ceph_argparse.py) and
			// validates its command against it; this MON knows only health.
			output := []byte("HEALTH_OK\n")
			if len(v.Command) == 1 && strings.Contains(v.Command[0], `"get_command_descriptions"`) {
				output = []byte(`{"cmd000":{"sig":["health"],"help":"show cluster health","module":"mon","perm":"r","flags":0}}`)
			}
			f.note("command " + strings.Join(v.Command, " "))
			send(m.Transaction, mon.NewOutbound(cephmon.MonCommandAck{Result: 0, Command: v.Command, Output: output}))
		case mon.GetMapRequest:
			send(0, mon.NewOutbound(mon.MapPush{MonMap: f.monmap}))
		case cephmds.Beacon:
			send(0, mon.NewOutbound(v))
		}
	}
}

// monServiceExchanges points the stock client, OSD, MDS and MGR programs at
// the Go listener (control mon-role-peer) and serves each with a fakeMon;
// it returns once each program's control completed.
func monServiceExchanges(t *testing.T, ctx context.Context, control string, admin *control.Client, listener *mon.Listener,
	input map[string]string, fsid [16]byte, monPeers *[]monSession) {
	var dump struct {
		Epoch uint32 `json:"epoch"`
	}
	if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "osd dump", "format": "json"}), &dump); err != nil || dump.Epoch == 0 {
		t.Fatal("native OSDMap epoch", err)
	}
	// Pin the bytes to the same epoch advertised in both version and map
	// replies. The fixture retains only this full map, even in a busy suite.
	osdmap := adminCommand(t, ctx, admin, map[string]any{"prefix": "osd getmap", "epoch": dump.Epoch})
	request := func(kind, id string) <-chan error {
		in := map[string]string{}
		for k, v := range input {
			in[k] = v
		}
		in["id"] = id
		data, err := json.Marshal(in)
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() {
			done <- testcluster.RequestControlInput(ctx, control, "mon-role-peer", "mon-role-peer-completed",
				[]testcluster.ControlInput{{Name: "mon-role-peer-input.json", Data: data, Private: true}}, kind)
		}()
		return done
	}
	if err := <-request("monmap", input["id"]); err != nil {
		t.Fatal("control mon-role-peer monmap", err)
	}
	var built monServicePlan
	raw, err := os.ReadFile(filepath.Join(control, "mon-role-peer-monmap.json"))
	if err != nil || json.Unmarshal(raw, &built) != nil {
		t.Fatal("fixture MonMap", err)
	}
	monmap, err := base64.StdEncoding.DecodeString(built.MonMap)
	if err != nil || len(monmap) == 0 {
		t.Fatal("fixture MonMap encoding", err)
	}
	for _, peer := range []struct{ kind, id, entity string }{
		{"client", input["id"], "client." + input["id"]},
		{"osd", "7", "osd.7"},
		{"mds", input["id"], "mds." + input["id"]},
		{"mgr", input["id"], "mgr." + input["id"]},
	} {
		fake := &fakeMon{plan: &built, monmap: monmap, osdmap: osdmap, osdEpoch: dump.Epoch, fsid: fsid, received: map[string]int{}}
		done := request(peer.kind, peer.id)
		serving, stop := context.WithCancel(ctx)
		var wg sync.WaitGroup
		var sessions []mon.PeerIdentity
		accepting := make(chan struct{})
		go func() {
			defer close(accepting)
			for {
				p, err := listener.Accept(serving)
				if err != nil {
					return
				}
				id := p.Identity()
				if id.Entity == "mon." {
					*monPeers = append(*monPeers, monSession{peer: p, source: "accepted during the " + peer.kind + " exchange", accepted: time.Now()})
					continue
				}
				sessions = append(sessions, id)
				wg.Add(1)
				go func() {
					defer wg.Done()
					defer cleanuptest.Close(p)
					fake.serve(serving, t, p)
				}()
			}
		}()
		err := <-done
		stop()
		<-accepting
		wg.Wait()
		if err != nil {
			t.Fatalf("control mon-role-peer %s: %v", peer.kind, err)
		}
		type step struct {
			Program string   `json:"program"`
			Tail    []string `json:"log_tail"`
			Exit    *int     `json:"exit"`
			Timeout *float64 `json:"timeout"`
		}
		var receipt struct {
			Observed []string `json:"observed"`
			Steps    []step   `json:"steps"`
			KV       []string `json:"kv_log"`
			Tail     []string `json:"log_tail"`
		}
		raw, err := os.ReadFile(filepath.Join(control, "mon-role-peer-"+peer.kind+".json"))
		if err != nil || json.Unmarshal(raw, &receipt) != nil {
			t.Fatalf("stock %s receipt: %v", peer.kind, err)
		}
		var entities []string
		for _, s := range sessions {
			entities = append(entities, fmt.Sprintf("%s (type %d, features %#x)", s.Entity, s.EntityType, s.Features))
		}
		fake.mu.Lock()
		var steps []string
		for _, s := range receipt.Steps {
			if len(s.Tail) > 0 {
				t.Logf("stock %s %s diagnostics: %v", peer.kind, s.Program, s.Tail)
			}
			switch {
			case s.Exit != nil:
				steps = append(steps, fmt.Sprintf("%s exit %d", s.Program, *s.Exit))
			case s.Timeout != nil:
				steps = append(steps, fmt.Sprintf("%s ran to its %gs bound", s.Program, *s.Timeout))
			}
		}
		t.Logf("stock %s at the fake MON: sessions %v; received %v; refused %v; steps %v", peer.kind, entities, fake.received, fake.refused, steps)
		refused := len(fake.refused)
		fake.mu.Unlock()
		if len(sessions) == 0 || slices.ContainsFunc(sessions, func(s mon.PeerIdentity) bool { return s.Entity != peer.entity || s.Generation == 0 }) || refused != 0 {
			t.Fatalf("stock %s: sessions %v, %d undecoded messages; listener refusals %+v; log %v", peer.kind, entities, refused,
				listener.State().Recent, receipt.Tail)
		}
		t.Logf("stock %s observed %v", peer.kind, receipt.Observed)
		for _, event := range map[string][]string{"osd": {"log_ack"}, "mds": {"mdsmap"}, "mgr": {"fsmap", "servicemap", "digest", "log"}}[peer.kind] {
			if !slices.Contains(receipt.Observed, event) {
				t.Errorf("stock %s missing %s", peer.kind, event)
			}
		}
		switch peer.kind {
		case "client":
			for _, request := range []any{mon.GetMapRequest{}, mon.PingRequest{}, cephcommand.MgrCommandRequest{}, cephmon.MonPoolOp{}, cephmon.MonGetPoolStats{}, cephmon.MonStatfs{}, cephmon.MonCommandRequest{}} {
				if fake.seen(monKind(request)) == 0 {
					t.Errorf("missing stock %T", request)
				}
			}
			if fake.seen("subscribe monmap") == 0 || len(receipt.Steps) != 3 || slices.ContainsFunc(receipt.Steps, func(s step) bool {
				return s.Exit == nil || *s.Exit != 0
			}) {
				t.Fatalf("stock client: received %v, steps %v; log %v", fake.received, steps, receipt.Tail)
			}
		case "osd":
			if fake.seen(monKind(cephosd.OSDBoot{})) == 0 || fake.seen(monKind(cephmon.LogBatch{})) == 0 || fake.seen(monKind(cephmon.MonAuth{})) == 0 || fake.seen(monKind(cephmon.MonGetVersionRequest{})) == 0 || fake.seen(monKind(cephmon.MonSubscribe{})) == 0 {
				t.Fatalf("stock OSD: received %v; log %v", fake.received, receipt.Tail)
			}
		case "mds":
			if fake.seen(monKind(cephmds.Beacon{})) == 0 {
				t.Fatalf("stock MDS: received %v; log %v", fake.received, receipt.Tail)
			}
		case "mgr":
			if len(receipt.Steps) != 1 || receipt.Steps[0].Timeout == nil {
				t.Fatalf("stock MGR stopped during startup: %v, log %q", steps, receipt.Tail)
			}
			want := []string{"full update on mgr/", " set mgr/go/a = 1", " set mgr/go/b = ", "incremental update on mgr/", " rm mgr/go/a", " set mgr/go/c = 2"}
			for _, line := range receipt.KV {
				if strings.HasSuffix(line, "mgr ms_dispatch2 "+want[0]) {
					want = want[1:]
					if len(want) == 0 {
						break
					}
				}
			}
			if len(want) != 0 {
				t.Fatalf("missing MGR updates %q, dispatch %q, tail %q", want, receipt.KV, receipt.Tail)
			}
			t.Logf("stock MGR applied %q", receipt.KV)
			if fake.seen(monKind(mon.MgrBeacon{})) == 0 || fake.seen(monKind(cephmgr.MonMgrReport{})) == 0 {
				t.Fatalf("stock MGR: received %v; log %v", fake.received, receipt.Tail)
			}
		}
	}
}

// monSession is a MON session the test holds: dialed by the test or
// accepted at its listener from a stock MON.
type monSession struct {
	peer     *mon.Peer
	source   string
	accepted time.Time
}

// monPostJoin reports whether v is a message a stock MON sends to a member
// only once the member is in its MonMap: MMonProbe OP_PROBE from
// Monitor::bootstrap, which a MonMap change triggers through
// Paxos::do_refresh and MonmapMonitor::update_from_paxos; MMonElection
// from Elector::propose_to_peers and later election rounds; MMonPing PING
// from Elector::send_peer_ping. Each goes to the other ranks of the MonMap
// (Monitor::send_mon_message), never to an address outside it.
func monPostJoin(v any, fsid [16]byte) bool {
	switch m := v.(type) {
	case cephmon.MonProbe:
		return m.FSID == fsid && m.Op == monproto.MonProbeOpProbe
	case cephmon.MonElection:
		return m.FSID == fsid
	case cephmon.MonPing:
		return m.Op == monproto.MonPingOpPing
	}
	return false
}

// monJoin sends MMonJoin for name at the Go listener's address through a
// MON-peer session, polls until the stock quorum committed it, requires a
// stock MON's first MON-to-MON message to the new member, and removes the
// member again so the fixture's quorum is what it was.
//
// A stock MON reaches the new member through the connection its messenger
// already holds for the member's address vector, when it has one
// (AsyncMessenger::connect_to, _lookup_conn): the connection the test
// dialed (it presented the listener's addresses) or one the MON opened to
// the listener earlier and the test retained. A MON whose connection the
// test closed reconnects to the listener with the old session, is answered
// with a full reset, and discards what it had queued
// (ProtocolV2::handle_session_reset, reset_session); Monitor sends nothing
// again on a remote reset (ms_handle_remote_reset), so its newly accepted
// session can stay idle. The message is therefore observed on every held
// MON session and on every one the listener accepts meanwhile; each
// session's identity, acceptance and messages are logged.
func monJoin(t *testing.T, ctx context.Context, admin *control.Client, peer *mon.Peer, listener *mon.Listener,
	held []monSession, fsid [16]byte, name string, address ceph.Address, stockRanks map[uint64]string) {
	deadline, stop := context.WithTimeout(ctx, 2*time.Minute)
	defer stop()
	type observed struct {
		session monSession
		message mon.InboundMessage
		at      time.Duration
	}
	var mu sync.Mutex
	var timeline []string
	note := func(format string, args ...any) {
		mu.Lock()
		timeline = append(timeline, fmt.Sprintf(format, args...))
		mu.Unlock()
	}
	start := time.Now()
	counts := func(when string) {
		state := listener.State()
		note("listener %s: accepted %d, continued %d, refused %d, failed %d", when, state.Accepted, state.Continued, state.Refused, state.Failed)
	}
	counts("before MMonJoin")
	found := make(chan observed, 1)
	var observers sync.WaitGroup
	observe := func(s monSession) {
		id := s.peer.Identity()
		note("%s: %s rank %d generation %d dialed %v at %v", s.source, id.Entity, id.PresentedID, id.Generation, id.Dialed, s.accepted.Sub(start).Round(time.Millisecond))
		observers.Add(1)
		go func() {
			defer observers.Done()
			for {
				m, err := s.peer.Next(deadline)
				at := time.Since(start).Round(time.Millisecond)
				if err != nil {
					if deadline.Err() == nil {
						note("%s rank %d: ended at %v: %v", s.source, id.PresentedID, at, err)
					}
					return
				}
				current := s.peer.Identity()
				note("%s rank %d: type %d (%T) generation %d at %v", s.source, current.PresentedID, m.Type, m.Decoded, m.Generation, at)
				_, stock := stockRanks[current.PresentedID]
				if m.DecodeErr == nil && current.Entity == "mon." && stock && monPostJoin(m.Decoded, fsid) {
					select {
					case found <- observed{session: s, message: m, at: at}:
					default:
					}
				}
			}
		}()
	}
	for _, s := range append([]monSession{{peer: peer, source: "dialed", accepted: start}}, held...) {
		observe(s)
	}
	accepting := make(chan struct{})
	var accepted []*mon.Peer
	go func() {
		defer close(accepting)
		for {
			p, err := listener.Accept(deadline)
			if err != nil {
				return
			}
			if p.Identity().Entity != "mon." {
				_ = p.Close()
				continue
			}
			accepted = append(accepted, p)
			observe(monSession{peer: p, source: "accepted after MMonJoin", accepted: time.Now()})
		}
	}()
	defer func() {
		stop()
		<-accepting
		observers.Wait()
		counts("at the end")
		for _, p := range accepted {
			_ = p.Close()
		}
		mu.Lock()
		for _, line := range timeline {
			t.Logf("MON sessions around MMonJoin: %s", line)
		}
		mu.Unlock()
	}()

	monSend(t, ctx, peer, peer.Identity().Generation, 0, cephmon.MonJoin{FSID: fsid, Name: name,
		Addresses: []ceph.Address{{Type: address.Type, Nonce: address.Nonce, Endpoint: address.Endpoint}}})
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 2*time.Minute)
		defer stop()
		for {
			result, err := admin.MonCommand(cleanup, ceph.Command{JSON: []byte(`{"prefix":"mon rm","name":"` + name + `"}`)})
			if err == nil && (result.Code == 0 || result.Code == -cephENOENT) {
				t.Logf("mon rm %s: code %d", name, result.Code)
				return
			}
			if cleanup.Err() != nil {
				t.Errorf("mon rm %s: %v %+v", name, err, result)
				return
			}
			time.Sleep(time.Second)
		}
	}()
	joined := false
	for !joined {
		var dump struct {
			Mons []nativeMonEntry `json:"mons"`
		}
		result, err := admin.MonCommand(deadline, ceph.Command{JSON: []byte(`{"prefix":"mon dump","format":"json"}`)})
		if err == nil && result.Code == 0 && json.Unmarshal(result.Data, &dump) == nil {
			joined = slices.ContainsFunc(dump.Mons, func(m nativeMonEntry) bool { return m.Name == name })
		}
		if !joined {
			if deadline.Err() != nil {
				t.Fatal("MMonJoin was not committed to the stock MonMap")
			}
			time.Sleep(time.Second)
		}
	}
	t.Logf("MMonJoin: the stock quorum committed mon.%s at %s", name, address.Endpoint)
	note("MMonJoin committed by %v", time.Since(start).Round(time.Millisecond))
	var o observed
	select {
	case o = <-found:
	case <-deadline.Done():
		t.Fatalf("stock MON to the joined member: no MMonProbe, MMonElection or MMonPing on any held or accepted MON session: %v", deadline.Err())
	}
	rank := o.session.peer.Identity().PresentedID
	switch v := o.message.Decoded.(type) {
	case cephmon.MonProbe:
		t.Logf("stock mon.%s (rank %d) to the joined member on the %s session at %v: MMonProbe op %d from mon.%s, quorum %v", stockRanks[rank], rank, o.session.source, o.at, v.Op, v.Name, v.Quorum)
	case cephmon.MonElection:
		t.Logf("stock mon.%s (rank %d) to the joined member on the %s session at %v: MMonElection op %d, epoch %d, monmap %d bytes", stockRanks[rank], rank, o.session.source, o.at, v.Op, v.Epoch, len(v.MonMap))
	case cephmon.MonPing:
		t.Logf("stock mon.%s (rank %d) to the joined member on the %s session at %v: MMonPing op %d", stockRanks[rank], rank, o.session.source, o.at, v.Op)
	}
}
