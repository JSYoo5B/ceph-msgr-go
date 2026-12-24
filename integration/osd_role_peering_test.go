package integration_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/osd"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// osdRolePeeringAdmitted asks the fixture whether this run admits the
// osd-role-peering capability.
func osdRolePeeringAdmitted(t *testing.T, ctx context.Context, controlDir string) bool {
	t.Helper()
	if err := testcluster.RequestControl(ctx, controlDir, "osd-role-peering-admission", "osd-role-peering-admission-completed", "osd-role-peering"); err != nil {
		t.Fatal("OSD role peering admission:", err)
	}
	data, err := os.ReadFile(filepath.Join(controlDir, "osd-role-peering-admission.json"))
	var answer struct {
		Label    string `json:"label"`
		Admitted bool   `json:"admitted"`
	}
	if err != nil || json.Unmarshal(data, &answer) != nil || answer.Label != "osd-role-peering" {
		t.Fatal("OSD role peering admission receipt:", err, string(data))
	}
	return answer.Admitted
}

// osdPeeringResult is the osdpeering oracle's receipt
// (tools/osd_pool_mode_osdpeering_oracle.py).
type osdPeeringResult struct {
	Peering struct {
		PGInfo        string `json:"pg_info"`
		PastIntervals string `json:"past_intervals"`
		Writes        []struct {
			Code      int `json:"code"`
			ElapsedMS int `json:"elapsed_ms"`
		} `json:"writes"`
		ReadCode int    `json:"read_code"`
		Read     string `json:"read"`
	} `json:"osd_peering"`
}

// emptyPGInfo is the native default pg_info_t with its pg_t set to pg: an
// ENCODE_START(34, 26) header (u8, u8, u32 length) followed by the pg_t
// (u8 version 1, u64 pool, u32 seed, i32 -1). The default spg_t shard is
// NO_SHARD, a replicated PG's.
func emptyPGInfo(template []byte, pg ceph.PGID) ([]byte, error) {
	if len(template) < 23 || template[0] != 34 || template[1] != 26 || template[6] != 1 ||
		int(binary.LittleEndian.Uint32(template[2:6])) != len(template)-6 || binary.LittleEndian.Uint32(template[19:23]) != 0xffffffff {
		return nil, errors.New("native pg_info_t template is not a pg_info_t 34/26 with a pg_t 1")
	}
	info := slices.Clone(template)
	binary.LittleEndian.PutUint64(info[7:15], pg.Pool)
	binary.LittleEndian.PutUint32(info[15:19], pg.Seed)
	return info, nil
}

func TestEmptyPGInfoSetsOnlyThePG(t *testing.T) {
	tail := make([]byte, 23+53)
	copy(tail[23:], []byte{255, 4, 3, 33, 0, 0, 0})
	tail[63] = 1
	ec, err := replicaInfo(tail, 2)
	if err != nil || ec[23] != 2 || tail[23] != 255 || !bytes.Equal(ec[24:], tail[24:]) {
		t.Fatal(ec, err)
	}
	for _, bad := range [][]byte{nil, tail[:75], append(tail, 0)} {
		if _, err := replicaInfo(bad, 2); err == nil {
			t.Fatal("accepted malformed PG info tail")
		}
	}

	template := append([]byte{34, 26, 22, 0, 0, 0, 1}, make([]byte, 12)...)
	template = append(template, 0xff, 0xff, 0xff, 0xff, 9, 9, 9, 9, 9)
	info, err := emptyPGInfo(template, ceph.PGID{Pool: 5, Seed: 3})
	if err != nil || binary.LittleEndian.Uint64(info[7:]) != 5 || binary.LittleEndian.Uint32(info[15:]) != 3 || !bytes.Equal(info[19:], template[19:]) || !bytes.Equal(info[:7], template[:7]) {
		t.Fatal(info, err)
	}
	for _, bad := range [][]byte{template[:20], append([]byte{33}, template[1:]...), append(slices.Clone(template[:6]), append([]byte{2}, template[7:]...)...)} {
		if _, err := emptyPGInfo(bad, ceph.PGID{}); err == nil {
			t.Fatal("accepted", bad)
		}
	}
}

// peeringReplica answers a stock primary as the replica of its PG does,
// with what this test can supply: an empty PG (OSD::handle_pg_query_nopg),
// the activation acknowledgement (PeeringState::ReplicaActive::react
// ActivateCommitted), lease acknowledgements (react MLease) and a committed
// reply to every replicated write (ReplicatedBackend::repop_commit). It
// keeps no object data: the primary serves the reads.
type peeringReplica struct {
	shares  chan *osd.ClusterMessage
	t       *testing.T
	ctx     context.Context
	maps    *osdMapStore
	id      int32
	info    []byte
	past    []byte
	hold    []byte
	holdFor time.Duration

	mu          sync.Mutex
	failures    []string
	peers       []osd.ClusterIdentity
	handles     []*osd.ClusterPeer
	notifies    int
	activated   int
	leases      int
	repops      []peeringRepOp
	raw         []uint16
	sends       []presence.Send
	broke       bool
	floor       uint32
	activeEpoch uint32
	ec          []cephosd.OSDECSubOpWrite
	activePeer  *osd.ClusterPeer
	generation  uint64
}

type peeringRepOp struct {
	TID        uint64
	Generation uint64
	ReqID      cephosd.OSDReqID
	Version    ceph.EVersion
	Held       bool
}

func (r *peeringReplica) fail(format string, args ...any) {
	r.mu.Lock()
	r.failures = append(r.failures, fmt.Sprintf(format, args...))
	r.mu.Unlock()
}

func (r *peeringReplica) sent(s presence.Send, err error, what string) {
	if err != nil {
		r.fail("%s: %v", what, err)
		return
	}
	r.mu.Lock()
	r.sends = append(r.sends, s)
	r.mu.Unlock()
}

func (r *peeringReplica) serve(c *osd.Cluster) {
	for {
		p, err := c.Accept(r.ctx)
		if err != nil {
			return
		}
		r.mu.Lock()
		r.peers = append(r.peers, p.Identity())
		r.handles = append(r.handles, p)
		r.mu.Unlock()
		go r.peer(p)
	}
}

func (r *peeringReplica) epoch(at uint32) uint32 { return max(r.maps.newest(), at) }

// pg_info_t 34/26 ends in the shard, an empty hobject_t 4/3,
// bitwise flag, interval, empty partial-write map and epoch.
// Determined from Ceph v20.2.4 osd/osd_types.cc and common/hobject.cc.
func replicaInfo(info []byte, shard int8) ([]byte, error) {
	if shard < 0 {
		return info, nil
	}
	i := len(info) - 1 - 39 - 13
	if i < 23 || !bytes.Equal(info[i+1:i+7], []byte{4, 3, 33, 0, 0, 0}) || info[i+40] != 1 || binary.LittleEndian.Uint32(info[i+45:]) != 0 {
		return nil, errors.New("unexpected EC pg_info_t tail")
	}
	out := slices.Clone(info)
	out[i] = byte(shard)
	return out, nil
}

func primaryShard(shard int8) int8 {
	if shard < 0 {
		return -1
	}
	return 0
}

// replicaMessageEpoch covers every request this consumer answers.
// A zero value for unrelated traffic keeps it visible in the transcript.
func replicaMessageEpoch(m *osd.ClusterMessage) uint32 {
	switch {
	case m.Query != nil:
		return m.Query.Query.EpochSent
	case m.Log != nil:
		return m.Log.Epoch
	case m.Info != nil:
		return m.Info.EpochSent
	case m.Lease != nil:
		return m.Lease.Epoch
	case m.RepOp != nil:
		return m.RepOp.MapEpoch
	case m.UpdateLogMissing != nil:
		return m.UpdateLogMissing.MapEpoch
	case m.ECWrite != nil:
		return m.ECWrite.MapEpoch
	}
	return 0
}

func (r *peeringReplica) stale(m *osd.ClusterMessage) bool {
	epoch := replicaMessageEpoch(m)
	return epoch != 0 && epoch < r.floor
}

func TestPeeringReplicaInterval(t *testing.T) {
	r := peeringReplica{floor: 43}
	for _, epoch := range []uint32{42, 43, 44} {
		for _, m := range []*osd.ClusterMessage{
			{Query: &cephosd.OSDPGQuery2{Query: cephosd.PGQuery{EpochSent: epoch}}},
			{Log: &cephosd.OSDPGLog{Epoch: epoch}},
			{Info: &cephosd.OSDPGInfo2{EpochSent: epoch}},
			{Lease: &cephosd.OSDPGLease{Epoch: epoch}},
			{RepOp: &cephosd.OSDRepOp{MapEpoch: epoch}},
			{UpdateLogMissing: &cephosd.OSDPGUpdateLogMissing{MapEpoch: epoch}},
			{ECWrite: &cephosd.OSDECSubOpWrite{MapEpoch: epoch}},
		} {
			if r.stale(m) != (epoch == 42) {
				t.Fatalf("wrong decision for epoch %d: %+v", epoch, m)
			}
		}
	}
}

func (r *peeringReplica) peer(p *osd.ClusterPeer) {
	self := ceph.PGShard{OSD: r.id, Shard: -1}
	for {
		m, err := p.Next(r.ctx)
		if err != nil {
			if r.ctx.Err() == nil && !errors.Is(err, messenger.ErrClosed) {
				r.fail("cluster peer ended: %v", err)
			}
			return
		}
		epoch := replicaMessageEpoch(m)
		if r.floor != 0 {
			r.t.Logf("generation %d seq %d type %d epoch %d floor %d", m.Generation, m.Sequence, m.Type, epoch, r.floor)
			if r.stale(m) {
				continue
			}
		}
		switch {
		case m.OSDMap != nil:
			if r.shares != nil {
				select {
				case r.shares <- m:
				default:
					r.fail("map queue full")
				}
			}
		case m.ECWrite != nil:
			w := m.ECWrite
			r.mu.Lock()
			r.ec = append(r.ec, *w)
			r.mu.Unlock()
			send, err := m.ReplyECWrite(r.ctx, ceph.PGShard{OSD: r.id, Shard: w.PG.Shard}, r.epoch(w.MapEpoch), cephosd.ECSubWriteReply{Committed: true, Applied: true})
			r.sent(send, err, "EC commit")
		case m.Query != nil:
			q := m.Query
			if q.Query.Type != cephosd.PGQueryInfo {
				r.fail("query type %d for %+v: this replica has no log to answer with", q.Query.Type, q.PG)
				continue
			}
			info, err := emptyPGInfo(r.info, q.PG.PG)
			if err == nil {
				info, err = replicaInfo(info, q.PG.Shard)
			}
			if err != nil {
				r.fail("%v", err)
				continue
			}
			s, err := m.ReplyQueryNotify(r.ctx, osd.QueryNotifyResponse{EpochSent: r.epoch(q.Query.EpochSent), Info: info, PastIntervals: r.past, PGFeatures: 1}) // PG_FEATURE_CLASSIC_ALL
			r.sent(s, err, "notify")
			r.mu.Lock()
			r.notifies++
			r.mu.Unlock()
		case m.Log != nil, m.Info != nil && m.Info.Lease != nil:
			// Activation: the primary's MOSDPGLog, or its MOSDPGInfo2 when
			// the logs already match, each with the lease.
			var (
				pg    cephosd.SPGID
				info  []byte
				lease *cephosd.PGLease
				epoch uint32
			)
			if m.Log != nil {
				spg, err := osd.PGLogSPG(*m.Log)
				if err != nil {
					r.fail("activation log: %v", err)
					continue
				}
				pg, info, lease, epoch = cephosd.SPGID{PG: spg.PG, Shard: m.Log.From}, m.Log.Info, m.Log.Lease, m.Log.Epoch
			} else {
				// The primary addresses its info to this shard; the
				// acknowledgement names the primary's shard.
				pg, info, lease, epoch = cephosd.SPGID{PG: m.Info.PG.PG, Shard: primaryShard(m.Info.PG.Shard)}, m.Info.Info, m.Info.Lease, m.Info.EpochSent
			}
			if pg.Shard >= 0 {
				var err error
				info, err = replicaInfo(info, 2)
				if err != nil {
					r.fail("%v", err)
					continue
				}
			}
			out := cephosd.OSDPGInfo2{PG: pg, Info: info}
			out.EpochSent = r.epoch(epoch)
			out.MinEpoch = out.EpochSent
			if lease != nil {
				out.LeaseAck = &cephosd.PGLeaseAck{ReadableUntilUB: lease.ReadableUntilUB}
			}
			s, err := p.Send(r.ctx, m.Generation, osd.ClusterOutbound{Info: &out})
			r.sent(s, err, "activation info")
			r.mu.Lock()
			r.activated++
			r.activeEpoch = epoch
			r.activePeer = p
			r.generation = m.Generation
			r.mu.Unlock()
		case m.Lease != nil:
			s, err := m.AckLease(r.ctx, r.epoch(m.Lease.Epoch), primaryShard(m.Lease.PG.Shard), cephosd.PGLeaseAck{ReadableUntilUB: m.Lease.Lease.ReadableUntilUB})
			r.sent(s, err, "lease ack")
			r.mu.Lock()
			r.leases++
			r.mu.Unlock()
		case m.RepOp != nil:
			op := m.RepOp
			held := len(r.hold) != 0 && (bytes.Contains(op.Middle, r.hold) || bytes.Contains(op.Data, r.hold))
			r.mu.Lock()
			r.repops = append(r.repops, peeringRepOp{TID: op.TID, Generation: m.Generation, ReqID: op.ReqID, Version: op.Version, Held: held})
			r.mu.Unlock()
			if held {
				// Withhold the commit, and break the transport meanwhile:
				// the session resumes and the reply is written after it.
				p.Break()
				r.mu.Lock()
				r.broke = true
				r.mu.Unlock()
				select {
				case <-time.After(r.holdFor):
				case <-r.ctx.Done():
					return
				}
			}
			s, err := m.ReplyRepOp(r.ctx, osd.RepOpResponse{From: self, Result: 0, MapEpoch: r.epoch(op.MapEpoch), AckType: cephosd.OSDFlagOnDisk, LastCompleteOnDisk: op.Version})
			r.sent(s, err, "repop reply")
		case m.UpdateLogMissing != nil:
			s, err := m.ReplyUpdateLogMissing(r.ctx, -1, ceph.EVersion{})
			r.sent(s, err, "log-missing reply")
		default:
			r.mu.Lock()
			r.raw = append(r.raw, m.Type)
			r.mu.Unlock()
		}
	}
}

// TestCephOSDRolePeeringIntegration runs a Go OSD role as the replica of a
// stock primary: a size-2 replicated pool whose one PG an explicit pg_upmap
// places on osd.0 and the Go OSD (in the default root with the minimum
// positive CRUSH weight on BlueStore and zero on memstore). The
// stock osd.0 dials the Go OSD's cluster address (lossless_peer), queries
// its empty PG, activates it, keeps its read lease, and replicates stock
// librados writes to it; the Go consumer answers through the library's
// reply API. It checks the PG reaches active+clean with up and acting
// [0, Go], that each write completes only after the Go MOSDRepOpReply (one
// reply is withheld for a bounded time, during which the Go side breaks the
// transport and the session resumes without delivering any MOSDRepOp
// twice), and that a read returns the last write. On BlueStore, the test also
// replaces the Go daemon and marks it down and up, restarts the stock
// primary, injects a previous-interval reply and checks the stock discard
// log. A separate k=2,m=1 PG places the Go daemon on parity shard 2.
// The extra stock daemon required by this topology is outside that PG.
//
// On memstore the Go replica checks received map epochs with ceph-dencoder.
// The stock primary reports its older epoch before a Go share, logs the
// sender and applied range, and reports the resulting epoch.
//
//spec:live OSD daemon peering and replication messages
//scenario:row osd-role.aes256k.ip4.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-osdrolepeering key=aes256k service=aes256k family=4 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 capabilities=osd-role-peering
//scenario:row osd-role.aes.ip4.crc.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-osdrolepeering key=aes service=aes mode=crc family=4 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 capabilities=osd-role-peering
//scenario:row osd-role.aes256k.ip4.container.osd-store-bluestore.osd-replicas-3.osd-profile-legacy-v6.t-osdrolepeering key=aes256k service=aes256k family=4 stress= runtime=container osd=1 osd_store=bluestore osd_replicas=3 osd_profile=legacy-v6 capabilities=osd-peering-faults
//scenario:row osd-role.aes.ip4.crc.container.osd-store-bluestore.osd-replicas-3.osd-profile-legacy-v6.t-osdrolepeering key=aes service=aes mode=crc family=4 stress= runtime=container osd=1 osd_store=bluestore osd_replicas=3 osd_profile=legacy-v6 capabilities=osd-peering-faults
//scenario:covers Messenger/CephX
//scenario:covers Daemon-to-daemon
//fixture:isolated boots and purges an extra OSD identity, adds it to the default CRUSH root and upmaps a size-2 pool to it
func TestCephOSDRolePeeringIntegration(t *testing.T) {
	runOSDReplica(t, requireOSDReplicaFixture(t), nil)
}

type osdReplicaFixture struct {
	controlDir string
	base       control.Options
}

// Check admission on the parent. The native result gate treats a skipped
// subtest as a missing observation even in a broad fixture run.
func requireOSDReplicaFixture(t *testing.T) osdReplicaFixture {
	t.Helper()
	controlDir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if controlDir == "" || nativeProfile().OSD != "1" {
		t.Skip("requires a disposable OSD fixture")
	}
	if testcluster.HostRelay() {
		t.Skip("requires the container runtime: stock daemons cannot dial a listener of a host-native test")
	}
	requireUsableFixture(t, controlDir)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	if !osdRolePeeringAdmitted(t, ctx, controlDir) {
		t.Skip("booting an extra Go OSD requires an isolated peering scenario")
	}
	return osdReplicaFixture{controlDir: controlDir, base: integrationOptions(t)}
}

// runOSDReplica shares identity creation, boot and purge. A heartbeat
// probe ends after boot, before any pool or placement changes.
func runOSDReplica(t *testing.T, fixture osdReplicaFixture, probe *osdHeartbeatProbe) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	controlDir, base := fixture.controlDir, fixture.base
	base.EnableOSD = true
	admin, err := control.Dial(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(admin)
	ttl := runningServiceTicketTTL(t, ctx, admin)
	before := osdRoleDump(t, ctx, admin)
	fsid := parseUUID(t, before.FSID)
	stockX, ok := before.xinfo(0)
	if stock, up := before.osd(0); !up || stock.Up != 1 || !ok || stockX.Features == 0 {
		t.Fatal("the stock osd.0 is not up with features in the native map")
	}
	var pgInfo, past []byte
	if probe == nil {
		var templates osdPeeringResult
		nativePoolResult(t, ctx, "osdpeering", map[string]any{"action": "templates"}, &templates)
		pgInfo, err = base64.StdEncoding.DecodeString(templates.Peering.PGInfo)
		if err != nil {
			t.Fatal(err)
		}
		past, err = base64.StdEncoding.DecodeString(templates.Peering.PastIntervals)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := emptyPGInfo(pgInfo, ceph.PGID{}); err != nil {
			t.Fatal(err)
		}
	} else if probe.want != messenger.CompressionNone {
		defer osdRoleConfig(t, ctx, admin, "osd.0", "ms_osd_compression_algorithm", probe.algorithm())()
		defer osdRoleConfig(t, ctx, admin, "osd.0", "ms_osd_compress_mode", "force")()
		waitOSDCompressionForce(t, ctx, probe.algorithm())
	}
	// Names this test owns.
	var suffix [4]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		t.Fatal(err)
	}
	tag := fmt.Sprintf("%x", suffix)
	rule, pool := "ceph-msgr-go-rule-"+tag, "ceph-msgr-peering-"+tag

	var cleanups []func(context.Context) error
	defer func() {
		for i := len(cleanups) - 1; i >= 0; i-- {
			cleanup, stop := context.WithTimeout(context.Background(), 90*time.Second)
			if err := cleanups[i](cleanup); err != nil {
				t.Error("cleanup:", err)
			}
			stop()
		}
	}()
	mon := func(ctx context.Context, command map[string]any) error {
		encoded, err := json.Marshal(command)
		if err != nil {
			return err
		}
		result, err := admin.MonCommand(ctx, ceph.Command{JSON: encoded})
		if err == nil && result.Code != 0 {
			err = fmt.Errorf("code %d %q", result.Code, result.Message)
		}
		if err != nil {
			return fmt.Errorf("%v: %w", command["prefix"], err)
		}
		return nil
	}

	// The identity.
	uuid := randomUUID(t)
	var created struct {
		ID int `json:"osdid"`
	}
	if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "osd new", "uuid": uuid, "format": "json"}), &created); err != nil || created.ID <= 0 {
		t.Fatal("osd new", err, created)
	}
	id := created.ID
	entity := "osd." + strconv.Itoa(id)
	t.Logf("created %s with UUID %s", entity, uuid)
	cleanups = append(cleanups, func(ctx context.Context) error {
		if dump := osdRoleDump(t, ctx, admin); func() bool { e, ok := dump.osd(id); return ok && e.Up == 1 }() {
			if err := mon(ctx, map[string]any{"prefix": "osd down", "ids": []string{strconv.Itoa(id)}}); err != nil {
				return err
			}
		}
		if err := mon(ctx, map[string]any{"prefix": "osd purge-actual", "id": id, "yes_i_really_mean_it": true}); err != nil {
			return err
		}
		if _, ok := osdRoleDump(t, ctx, admin).osd(id); ok {
			return fmt.Errorf("%s is still in the native map after purge", entity)
		}
		return nil
	})
	var keyring []struct {
		Key string `json:"key"`
	}
	if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "auth get-or-create", "entity": entity,
		"caps": []string{"mon", "allow profile osd", "mgr", "allow profile osd", "osd", "allow *"}, "format": "json"}), &keyring); err != nil || len(keyring) != 1 {
		t.Fatal("OSD credential", err)
	}
	key, err := ceph.ParseKey(keyring[0].Key)
	if err != nil {
		t.Fatal(err)
	}

	// Listeners on the host address the fixture reaches.
	var localMu sync.Mutex
	var hostAddress netip.Addr
	dial := func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		conn, err := base.DialContext(ctx, network, endpoint)
		if err == nil {
			if tcp, ok := conn.LocalAddr().(*net.TCPAddr); ok {
				localMu.Lock()
				if !hostAddress.IsValid() {
					hostAddress = tcp.AddrPort().Addr().Unmap()
				}
				localMu.Unlock()
			}
		}
		return conn, err
	}
	monConn, err := dial(ctx, "tcp", base.Monitors[0])
	if err != nil {
		t.Fatal("reach a MON", err)
	}
	_ = monConn.Close()
	localMu.Lock()
	address := hostAddress
	localMu.Unlock()
	var nonceBytes [4]byte
	if _, err := rand.Read(nonceBytes[:]); err != nil {
		t.Fatal(err)
	}
	nonce := binary.LittleEndian.Uint32(nonceBytes[:])&0x3fffffff | 1
	bind := func(name string) (net.Listener, ceph.Address) {
		l, err := net.Listen("tcp4", net.JoinHostPort(address.String(), "0"))
		if err != nil {
			t.Fatal(name, err)
		}
		return l, ceph.Address{Type: 2, Nonce: nonce, Endpoint: netip.AddrPortFrom(address, uint16(l.Addr().(*net.TCPAddr).Port))}
	}
	hold := []byte("ceph-msgr-peering-held-" + tag)
	var authorized []osd.ClusterIdentity
	var authMu sync.Mutex
	var heartbeatEpoch atomic.Uint32
	faults := nativeProfile().OSDReplicas == "3"
	boot := func(floor uint32) (*peeringReplica, *osd.Cluster, func()) {
		nonce += 2
		publicListener, public := bind("public")
		t.Cleanup(func() { cleanuptest.Close(publicListener) })
		clusterListener, cluster := bind("cluster")
		t.Cleanup(func() { cleanuptest.Close(clusterListener) })
		backListener, back := bind("heartbeat back")
		t.Cleanup(func() { cleanuptest.Close(backListener) })
		frontListener, front := bind("heartbeat front")
		t.Cleanup(func() { cleanuptest.Close(frontListener) })
		t.Logf("Go endpoints: public %v cluster %v back %v front %v", public, cluster, back, front)

		options := osd.Options{
			Monitors: base.Monitors, Identity: entity, Key: key, ConnectionMode: base.ConnectionMode,
			ExpectedFSID: testcluster.DaemonFSID(base.ExpectedFSID), Hostname: "go-osd-role", PublicAddresses: []ceph.Address{public},
			ServiceTicketTTL: ttl, DialContext: dial,
		}
		if probe != nil {
			options.Compression = []messenger.Compression{probe.offer()}
			backListener = heartbeatTapListener{backListener, &probe.accept}
			clusterListener = heartbeatTapListener{clusterListener, &probe.clusterAccept}
			options.DialContext = probe.dial.dialer(dial)
			frontListener = heartbeatTapListener{frontListener, &probe.accept}
		}
		daemon, err := osd.Dial(ctx, options)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { cleanuptest.Close(daemon) })
		if _, err := daemon.WaitRotatingKeys(ctx, 0); err != nil {
			t.Fatal("rotating OSD secrets", err)
		}
		store := &osdMapStore{changed: make(chan struct{}), fsid: fsid, full: map[uint32][]byte{}, inc: map[uint32][]byte{}}
		drainCtx, stopDrain := context.WithCancel(ctx)
		t.Cleanup(stopDrain)
		go store.drain(drainCtx, daemon)
		monitor, err := daemon.Monitor(ctx)
		if err != nil {
			t.Fatal("MON session", err)
		}
		if err := monitor.Subscribe(ctx, []cephmon.SubscribeItem{{What: "osdmap", Start: 1}}); err != nil {
			t.Fatal(err)
		}
		required := before.Epoch
		if floor != 0 {
			required = floor - 1
		}
		store.until(t, time.Minute, "the current OSDMap", func() bool { return store.top >= required })

		// Heartbeat listeners answer osd.0's pings.
		start := time.Now()
		advertised := map[osd.HeartbeatChannel]ceph.Address{osd.HeartbeatBack: back, osd.HeartbeatFront: front}
		for channel, bound := range map[osd.HeartbeatChannel]net.Listener{osd.HeartbeatBack: backListener, osd.HeartbeatFront: frontListener} {
			l, err := daemon.ListenHeartbeat(osd.HeartbeatListenerOptions{
				Listener: bound, Channel: channel, Addresses: []ceph.Address{advertised[channel]}, ConnectionMode: base.ConnectionMode,
				Authorize: func(_ context.Context, peer osd.HeartbeatIdentity) error {
					if !peer.IdentityBound || (peer.Entity != "osd.0" && (!faults || peer.Entity != "osd.1" && peer.Entity != "osd.2")) {
						return errors.New("only stock heartbeat peers are expected")
					}
					return nil
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			server := &heartbeatServer{channel: channel, changed: make(chan struct{}), epoch: func() uint32 {
				if held := heartbeatEpoch.Load(); held != 0 {
					return held
				}
				return store.newest()
			}, fsid: fsid, upFrom: func() uint32 { return 0 }, start: start}
			if probe != nil {
				probe.servers[channel] = server
			}
			go server.serve(ctx, l)
		}
		// The public messenger admits nobody: the Go OSD is never primary.
		publicPeers, err := daemon.ListenPeers(osd.PeerListenerOptions{
			Listener: publicListener, Addresses: []ceph.Address{public}, ConnectionMode: base.ConnectionMode,
			Authorize: func(context.Context, osd.PeerIdentity) error { return errors.New("no public peer is expected") },
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { cleanuptest.Close(publicPeers) })

		// The cluster messenger: the replica.
		replica := &peeringReplica{t: t, floor: floor, ctx: drainCtx, maps: store, id: int32(id), info: pgInfo, past: past, hold: hold, holdFor: 3 * time.Second}

		clusterPeers, err := daemon.Cluster(osd.ClusterOptions{
			Listener: clusterListener, Addresses: []ceph.Address{cluster}, ConnectionMode: base.ConnectionMode,
			Authorize: func(_ context.Context, peer osd.ClusterIdentity) error {
				authMu.Lock()
				authorized = append(authorized, peer)
				authMu.Unlock()
				// Dialed peers prove the service secret, not an entity ticket.
				if probe != nil && peer.Dialed && peer.PeerID == 0 {
					stock, ok := before.osd(0)
					if ok && sameOSDAddresses(stock.Cluster.Addrvec, peer.Addresses) {
						return nil
					}
				}
				if peer.Dialed || peer.Entity != "osd.0" || !peer.IdentityBound || peer.PeerID != 0 {
					return errors.New("only the stock primary is expected")
				}
				return nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { cleanuptest.Close(clusterPeers) })
		if !faults && probe == nil {
			replica.shares = make(chan *osd.ClusterMessage, 64)
		}
		go replica.serve(clusterPeers)

		// Boot.
		held := store.newest()
		if err := monitor.SendBoot(ctx, cephosd.OSDBoot{PaxosVersion: uint64(held), Superblock: encodeTestSuperblock(fsid, parseUUID(t, uuid), int32(id), held),
			HBBackAddrs: []ceph.Address{back}, ClusterAddrs: []ceph.Address{cluster}, HBFrontAddrs: []ceph.Address{front},
			Metadata: map[string]string{"hostname": "go-osd-role", "osd_objectstore": "memstore"}, OSDFeatures: stockX.Features}); err != nil {
			t.Fatal("boot", err)
		}
		osdRoleUntil(t, ctx, admin, time.Minute, entity+" up", func(d nativeOSDRoleDump) bool { e, ok := d.osd(id); return ok && e.Up == 1 && e.In == 1 })
		if probe != nil {
			probe.verifyCluster(t, ctx, admin, clusterPeers, fsid)
			probe.verify(t, ctx, admin, daemon, id, fsid, ceph.Address{Type: 2, Nonce: nonce, Endpoint: netip.AddrPortFrom(address, 0)})
		}
		return replica, clusterPeers, func() { stopDrain(); cleanuptest.Close(clusterPeers); cleanuptest.Close(daemon) }
	}
	replica, clusterPeers, shutdown := boot(0)
	if probe != nil {
		shutdown()
		return
	}

	// Add the Go OSD to the default CRUSH root with a weight of zero on
	// memstore or one CRUSH unit on BlueStore and use pg_upmap to place
	// the replicated PG on osd.0 (primary) and the Go OSD (replica).
	weight := json.RawMessage("0.0")
	if faults {
		// OSDMap::check_pg_upmaps cancels a mapping to a zero-weight
		// device when the raw set can fill the PG. Use one CRUSH unit.
		weight = json.RawMessage("0.0000152587890625")
	}
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd crush add", "id": id, "weight": weight, "args": []string{"root=default"}})
	cleanups = append(cleanups, func(ctx context.Context) error {
		return mon(ctx, map[string]any{"prefix": "osd crush remove", "name": entity})
	})
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd crush rule create-replicated", "name": rule, "root": "default", "type": "osd"})
	cleanups = append(cleanups, func(ctx context.Context) error {
		return mon(ctx, map[string]any{"prefix": "osd crush rule rm", "name": rule})
	})
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd pool create", "pool": pool, "pg_num": 1, "pgp_num": 1, "pool_type": "replicated",
		"rule": rule, "size": 2, "autoscale_mode": "off"})
	deleteConfig := osdRoleConfig(t, ctx, admin, "mon", "mon_allow_pool_delete", "true")
	cleanups = append(cleanups, func(context.Context) error { deleteConfig(); return nil })
	cleanups = append(cleanups, func(ctx context.Context) error {
		return mon(ctx, map[string]any{"prefix": "osd pool rm", "pool": pool, "pool2": pool, "yes_i_really_really_mean_it": true})
	})
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd pool application enable", "pool": pool, "app": "rados"})
	lookup := func(pool string) int64 {
		var pools []struct {
			ID   int64  `json:"pool_id"`
			Name string `json:"pool_name"`
		}
		if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "osd pool ls", "detail": "detail", "format": "json"}), &pools); err != nil {
			t.Fatal("osd pool ls", err)
		}
		poolID := int64(-1)
		for _, p := range pools {
			if p.Name == pool {
				poolID = p.ID
			}
		}
		if poolID < 0 {
			t.Fatal("pool", pool, "not listed")
		}
		return poolID
	}
	poolID := lookup(pool)
	pgid := fmt.Sprintf("%d.0", poolID)
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd pg-upmap", "pgid": pgid, "id": []int{0, id}})

	// Peering to active+clean, as the MGR's PG statistics report it.
	type pgStat struct {
		PGID   string `json:"pgid"`
		State  string `json:"state"`
		Up     []int  `json:"up"`
		Acting []int  `json:"acting"`
	}
	waitPG := func(pool, pgid string, acting []int, floor uint32) {
		var last []pgStat
		for deadline := time.Now().Add(3 * time.Minute); ; {
			result, err := admin.MgrCommand(ctx, ceph.Command{JSON: []byte(fmt.Sprintf(`{"prefix":"pg ls-by-pool","poolstr":%q,"format":"json"}`, pool))})
			var listed struct {
				Stats []pgStat `json:"pg_stats"`
			}
			if err == nil && result.Code == 0 && json.Unmarshal(result.Data, &listed) == nil {
				last = listed.Stats
				replica.mu.Lock()
				active := replica.activeEpoch
				replica.mu.Unlock()
				if active >= floor && len(last) == 1 && last[0].PGID == pgid && last[0].State == "active+clean" && slices.Equal(last[0].Up, acting) && slices.Equal(last[0].Acting, acting) {
					break
				}
			}
			if !pollAgainOrFail(t, ctx, deadline, time.Second, "PG peering") {
				// The primary's own account of the peering state.
				primary := int32(0)
				query := nativeOSDCommand(t, ctx, osdCommandNativeInput{OSD: &primary, Command: fmt.Sprintf(`{"prefix":"query","pgid":%q}`, pgid), Timeout: 5})
				recovery := query.Data
				if i := bytes.Index(recovery, []byte(`"recovery_state"`)); i >= 0 {
					recovery = recovery[i:]
				}
				authMu.Lock()
				replica.mu.Lock()
				defer replica.mu.Unlock()
				defer authMu.Unlock()
				t.Fatalf("PG of %s: %+v (%v); replica: notifies %d activations %d leases %d failures %q raw %v; authorized %+v; cluster %+v; osd.0 query %d: %.4000s",
					pool, last, err, replica.notifies, replica.activated, replica.leases, replica.failures, replica.raw, authorized, clusterPeers.State(), query.Code, recovery)
			}
		}
		t.Logf("PG %s active+clean, up and acting %v", last[0].PGID, acting)
	}
	pair := []int{0, id}
	waitPG(pool, pgid, pair, 1)
	if !faults {
		checkClusterMaps(t, ctx, admin, controlDir, pool, replica, &heartbeatEpoch)
	}

	if faults {
		old := osdRoleDump(t, ctx, admin)
		// Hold a synthetic previous-interval reply in the consumer. A new
		// peer cannot reuse the old generation's session-bound reply handle.
		stale := cephosd.OSDRepOpReply{PG: cephosd.SPGID{PG: ceph.PGID{Pool: uint64(poolID)}, Shard: -1}, MapEpoch: old.Epoch, MinEpoch: old.Epoch, From: ceph.PGShard{OSD: int32(id), Shard: -1}, AckType: cephosd.OSDFlagOnDisk, TID: 77}
		shutdown()
		adminCommand(t, ctx, admin, map[string]any{"prefix": "osd down", "ids": []string{strconv.Itoa(id)}})
		down := osdRoleUntil(t, ctx, admin, time.Minute, "Go down", func(d nativeOSDRoleDump) bool { e, ok := d.osd(id); return ok && e.Up == 0 })
		replica, clusterPeers, _ = boot(down.Epoch + 1)
		waitPG(pool, pgid, pair, down.Epoch+1)
		primary := func(action string) int {
			if err := testcluster.RequestControl(ctx, controlDir, "peering-primary", "peering-primary-completed", action, strconv.Itoa(id), strconv.FormatInt(poolID, 10)); err != nil {
				t.Fatal(err)
			}
			if action == "restart" {
				return 0
			}
			data, err := os.ReadFile(filepath.Join(controlDir, "peering-discards"))
			if err != nil {
				t.Fatal(err)
			}
			n, err := strconv.Atoi(string(data))
			if err != nil {
				t.Fatal(err)
			}
			return n
		}
		// Install the debug setting before the daemon reads its startup
		// configuration. No retry of a message with an uncertain result.
		quiet := osdRoleConfig(t, ctx, admin, "osd.0", "debug_osd", "20")
		defer quiet()
		primary("restart")
		up := osdRoleUntil(t, ctx, admin, 2*time.Minute, "stock reboot", func(d nativeOSDRoleDump) bool { e, ok := d.osd(0); return ok && e.Up == 1 && e.UpFrom > down.Epoch })
		stock, _ := up.osd(0)
		waitPG(pool, pgid, pair, stock.UpFrom)

		count := primary("discard")
		replica.mu.Lock()
		peer, gen := replica.activePeer, replica.generation
		replica.mu.Unlock()

		send, err := peer.Send(ctx, gen, osd.ClusterOutbound{RepOpReply: &stale})
		if err != nil {
			t.Fatal(err)
		}
		check, stop := context.WithTimeout(ctx, 20*time.Second)
		defer stop()
		if err := send.Result(check); err != nil {
			t.Fatal(err)
		}
		for deadline := time.Now().Add(30 * time.Second); primary("discard") <= count; {
			if !pollAgainOrFail(t, ctx, deadline, time.Second, "old reply discard") {
				t.Fatal("no old reply discard")
			}
		}
		quiet()
		t.Logf("old epoch %d discarded after down %d and stock restart %d", old.Epoch, down.Epoch, stock.UpFrom)
	}

	replica.mu.Lock()
	writing := replica.activePeer
	generation := replica.generation
	replica.mu.Unlock()
	beforeWrite, priorLink := clusterPeers.State(), writing.State()
	// Stock writes: the second one's reply is withheld for 3 s with a
	// transport break meanwhile.
	data := []string{"first write from stock librados " + tag, "second write " + string(hold)}
	var io osdPeeringResult
	nativePoolResult(t, ctx, "osdpeering", map[string]any{"action": "io", "pool": pool, "object": "ceph-msgr-object-" + tag, "data": data}, &io)
	r := io.Peering
	t.Logf("oracle: %+v", r)
	if len(r.Writes) != 2 || r.Writes[0].Code != 0 || r.Writes[1].Code != 0 || r.ReadCode != len(data[1]) || r.Read != data[1] {
		t.Fatalf("stock writes and read: %+v", r)
	}
	if r.Writes[1].ElapsedMS < int(replica.holdFor/time.Millisecond) {
		t.Fatalf("the write completed in %d ms, before the withheld MOSDRepOpReply", r.Writes[1].ElapsedMS)
	}

	replica.mu.Lock()
	failures, repops, peers, handles := slices.Clone(replica.failures), slices.Clone(replica.repops), slices.Clone(replica.peers), slices.Clone(replica.handles)
	notifies, activated, leases, broke, sends, raw := replica.notifies, replica.activated, replica.leases, replica.broke, slices.Clone(replica.sends), slices.Clone(replica.raw)
	replica.mu.Unlock()
	if len(failures) != 0 {
		t.Fatal("replica failures:", failures)
	}
	if len(peers) == 0 || !faults && len(peers) != 1 {
		t.Fatalf("cluster peers %+v", peers)
	}
	for _, peer := range peers {
		if peer.Entity != "osd.0" || peer.Dialed || peer.Features&(1<<16) == 0 {
			t.Fatalf("unexpected peer %+v", peer)
		}
	}
	if notifies == 0 || activated == 0 || !broke {
		t.Fatalf("replica: notifies %d activations %d leases %d break %v", notifies, activated, leases, broke)
	}
	// Each write is one MOSDRepOp, delivered once, the held one included.
	tids := map[uint64]bool{}
	heldOps := 0
	for _, op := range repops {
		if tids[op.TID] {
			t.Fatalf("MOSDRepOp TID %d delivered twice: %+v", op.TID, repops)
		}
		tids[op.TID] = true
		if op.Held {
			heldOps++
		}
		if op.Generation != generation || op.ReqID.NameType != 8 {
			t.Fatalf("MOSDRepOp %+v", op)
		}
	}
	if len(repops) != 2 || heldOps != 1 {
		t.Fatalf("MOSDRepOps %+v", repops)
	}
	// The break while the reply was withheld: the session continued (no new
	// session, no reset). Either side may reconnect first, as both are
	// lossless peers: the stock primary (an accepted continuation) when it
	// has a message to send, or the Go replica when its withheld reply is
	// queued (a resumption of its link).
	state, link := clusterPeers.State(), handles[len(handles)-1].State()
	if handles[len(handles)-1] != writing || state.Accepted != beforeWrite.Accepted || link.Resets != priorLink.Resets || link.Closed || state.Continued == beforeWrite.Continued && link.Resumes == priorLink.Resumes ||
		!faults && (state.Accepted != 1 || state.Peers != 1 || link.Resets != 0 || generation != 1) {
		t.Fatalf("cluster sessions after the break: %+v; link %+v", state, link)
	}
	t.Logf("after the break: %d accepted continuations, %d resumptions of the Go link", state.Continued, link.Resumes)
	for _, s := range sends {
		check, stop := context.WithTimeout(ctx, 30*time.Second)
		err := s.Result(check)
		stop()
		if err != nil {
			t.Fatalf("a reply of the Go replica (generation %d) was not acknowledged: %v", s.Generation(), err)
		}
	}
	authMu.Lock()
	t.Logf("cluster: authorized %d sessions, %d notifies, %d activations, %d lease acks, %d MOSDRepOps, other types %v, state %+v",
		len(authorized), notifies, activated, leases, len(repops), raw, clusterPeers.State())
	authMu.Unlock()

	if !faults {
		return
	}
	// Only the two stock data shards serve the read. The Go consumer
	// acknowledges parity without claiming to implement storage.
	ecPool := "ceph-msgr-ec-" + tag
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd erasure-code-profile set", "name": ecPool, "profile": []string{"k=2", "m=1", "crush-failure-domain=osd"}})
	cleanups = append(cleanups, func(ctx context.Context) error {
		return mon(ctx, map[string]any{"prefix": "osd erasure-code-profile rm", "name": ecPool})
	})
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd crush rule create-erasure", "name": ecPool, "profile": ecPool})
	cleanups = append(cleanups, func(ctx context.Context) error {
		return mon(ctx, map[string]any{"prefix": "osd crush rule rm", "name": ecPool})
	})
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd pool create", "pool": ecPool, "pool_type": "erasure", "erasure_code_profile": ecPool, "rule": ecPool, "pg_num": 1, "pgp_num": 1, "autoscale_mode": "off"})
	cleanups = append(cleanups, func(ctx context.Context) error {
		return mon(ctx, map[string]any{"prefix": "osd pool rm", "pool": ecPool, "pool2": ecPool, "yes_i_really_really_mean_it": true})
	})
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd pool application enable", "pool": ecPool, "app": "rados"})
	ecID := lookup(ecPool)
	ecPG := fmt.Sprintf("%d.0", ecID)
	acting := []int{0, 1, id}
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd pg-upmap", "pgid": ecPG, "id": acting})
	waitPG(ecPool, ecPG, acting, 1)
	payload := "EC parity " + tag
	var result osdPeeringResult
	nativePoolResult(t, ctx, "osdpeering", map[string]any{"action": "io", "pool": ecPool, "object": "parity", "data": []string{payload}}, &result)
	got := result.Peering
	if len(got.Writes) != 1 || got.Writes[0].Code != 0 || got.ReadCode != len(payload) || got.Read != payload {
		t.Fatalf("EC I/O: %+v", got)
	}
	replica.mu.Lock()
	defer replica.mu.Unlock()
	if len(replica.failures) != 0 {
		t.Fatal(replica.failures)
	}
	seen := map[uint64]bool{}
	// One client request may generate distinct sub-operations with
	// the same reqid. Deduplicate by the backend TID. For the short
	// first stripe the second data shard is zero, so the parity bytes
	// contain the original payload.
	clientWrites := 0
	for _, w := range replica.ec {
		t.Logf("EC PG %+v from %+v TID %d req %+v rest %d data %d", w.PG, w.Op.From, w.Op.TID, w.Op.ReqID, len(w.Op.Rest), len(w.Data))
		if w.PG != (cephosd.SPGID{PG: ceph.PGID{Pool: uint64(ecID)}, Shard: 2}) || w.Op.From != (ceph.PGShard{OSD: 0, Shard: 0}) || w.Op.TID == 0 || seen[w.Op.TID] || len(w.Op.Rest) == 0 {
			t.Errorf("invalid or duplicate EC sub-operation %d", w.Op.TID)
		}
		seen[w.Op.TID] = true
		if w.Op.ReqID.NameType == 8 && w.Op.ReqID.TID != 0 && bytes.Contains(w.Data, []byte(payload)) {
			clientWrites++
		}
	}
	if clientWrites != 1 {
		t.Fatalf("got %d EC client writes with the expected parity", clientWrites)
	}
}
