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
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	client "github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func primaryAdmitted(t *testing.T, ctx context.Context, controlDir string) bool {
	t.Helper()
	if err := testcluster.RequestControl(ctx, controlDir, "osd-primary-admission", "osd-primary-admission-completed", "osd-primary"); err != nil {
		t.Fatal("OSD primary admission:", err)
	}
	data, err := os.ReadFile(filepath.Join(controlDir, "osd-primary-admission.json"))
	var answer struct {
		Label    string `json:"label"`
		Admitted bool   `json:"admitted"`
	}
	if err != nil || json.Unmarshal(data, &answer) != nil || answer.Label != "osd-primary" {
		t.Fatal("OSD primary admission receipt:", err, string(data))
	}
	return answer.Admitted
}

// TestCephOSDRolePrimaryIntegration boots an isolated Go OSD as primary.
//
// The private root places only the Go OSD. A stock MON clears the
// creating flag, commits a pending merge and adds stock replicas to the
// acting sets. Each stock peer must answer a query, acknowledge activation
// and acknowledge a lease before the primary takes a librados write.
// The fixture requires the matching stock commits before replying.
// A private BlueStore copy supplies the replicated bytes. EC reads of
// data and parity reconstruct a full stripe without the primary's copy.
// A final read loses its replica after the socket write and before reply.
// The consumer handles only empty PGs and first writes, without durable
// primary storage, object metadata management or general log reconciliation.
//
//spec:live OSD daemon control and heartbeat
//spec:live OSD daemon client operation traffic
//spec:live OSD daemon peering and replication messages
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=3 capabilities=osd-primary
//scenario:covers Messenger/CephX
//scenario:covers CLIENT to OSD
//scenario:covers Daemon-to-daemon
func TestCephOSDRolePrimaryIntegration(t *testing.T) {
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
	if !primaryAdmitted(t, ctx, controlDir) {
		t.Skip("requires the isolated primary scenario")
	}
	base := integrationOptions(t)

	admin, err := control.Dial(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(admin)
	// Names this test owns.
	var suffix [4]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		t.Fatal(err)
	}
	tag := fmt.Sprintf("%x", suffix)
	rule, pool := "ceph-msgr-go-rule-"+tag, "ceph-msgr-primary-"+tag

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
	t.Log("created", entity)
	cleanups = append(cleanups, func(ctx context.Context) error {
		if e, ok := osdRoleDump(t, ctx, admin).osd(id); ok && e.Up == 1 {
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
	monitor, publicPeers, clusterPeers, before := bootPrimary(t, ctx, base, admin, entity, id, uuid)
	root := "go-" + tag
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd crush add-bucket", "name": root, "type": "root"})
	cleanups = append(cleanups, func(ctx context.Context) error {
		return mon(ctx, map[string]any{"prefix": "osd crush remove", "name": root})
	})
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd crush add", "id": id, "weight": json.RawMessage("1.0"), "args": []string{"root=" + root}})
	cleanups = append(cleanups, func(ctx context.Context) error {
		return mon(ctx, map[string]any{"prefix": "osd crush remove", "name": entity})
	})
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd crush rule create-replicated", "name": rule, "root": root, "type": "osd"})
	cleanups = append(cleanups, func(ctx context.Context) error {
		return mon(ctx, map[string]any{"prefix": "osd crush rule rm", "name": rule})
	})
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd pool create", "pool": pool, "pg_num": 2, "pgp_num": 1, "pool_type": "replicated",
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

	pg := ceph.PGID{Pool: uint64(poolID)}
	primaryMerge(t, ctx, admin, monitor, pool, poolID)
	var templates osdPeeringResult
	nativePoolResult(t, ctx, "osdpeering", map[string]any{"action": "templates"}, &templates)
	template, err := base64.StdEncoding.DecodeString(templates.Peering.PGInfo)
	if err != nil {
		t.Fatal(err)
	}
	past, err := base64.StdEncoding.DecodeString(templates.Peering.PastIntervals)
	if err != nil {
		t.Fatal(err)
	}
	acting := []int32{int32(id), 0}
	place := func(pool string, pg ceph.PGID, acting []int32) uint32 {
		epoch := osdRoleDump(t, ctx, admin).Epoch
		if err := monitor.SendPGTemp(ctx, cephosd.OSDPGTemp{MapEpoch: epoch, PaxosVersion: uint64(epoch), PGTemp: []cephosd.PGTempEntry{{PG: pg, OSDs: acting}}}); err != nil {
			t.Fatal(err)
		}
		for deadline := time.Now().Add(15 * time.Second); ; {
			p, err := recoveryObjectPlacement(ctx, admin, pool, "primary-write")
			if err != nil {
				t.Fatal(err)
			}
			if slices.Equal(p.Acting, acting) && !slices.Equal(p.Up, p.Acting) && p.Epoch > epoch && p.Primary == acting[0] {
				epoch = p.Epoch
				t.Log(p)
				break
			}
			if time.Now().After(deadline) {
				t.Fatal(p)
			}
			time.Sleep(200 * time.Millisecond)
		}
		return epoch
	}
	epoch := place(pool, pg, acting)
	stock, _ := before.osd(0)
	addrs := nativeOSDAddresses(t, stock.Cluster.Addrvec)
	peer, err := clusterPeers.Dial(ctx, addrs)
	if err != nil {
		t.Fatal(err, clusterPeers.State())
	}
	primaryActivate(t, ctx, peer, pg, -1, -1, epoch, template, past)
	payload := make([]byte, 8192)
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}
	primaryWrite(t, ctx, admin, publicPeers, pool, acting, payload, func(op *osd.ClientOp, p recoveryPlacement) {
		req := primaryRequestID(op)
		obj := cephosd.HObject{Name: op.Object, Snap: cephosd.NoSnap, Hash: p.Hash, Pool: p.PoolID}
		head := primaryHead(obj)
		spg := cephosd.SPGID{PG: pg, Shard: -1}
		v := ceph.EVersion{Epoch: p.Epoch, Version: 1}
		none := template[59:98] // default hobject_t in the native pg_info_t
		rep := cephosd.OSDRepOp{
			TID: 17, MapEpoch: p.Epoch, MinEpoch: epoch, ReqID: req, PG: spg, Object: obj,
			AcksWanted: cephosd.OSDFlagAck | cephosd.OSDFlagOnDisk, Version: v,
			LogEntries: primaryLog(head, req, v), PGStats: primaryStats(template),
			NewTempObject: none, DiscardTempObject: none, From: ceph.PGShard{OSD: int32(id), Shard: -1},
			Data: primaryTransaction(head, spg, op.Operations[0].Payload, nil),
		}
		gen := peer.Identity().Generation
		if _, err := peer.Send(ctx, gen, osd.ClusterOutbound{RepOp: &rep}); err != nil {
			t.Fatal(err)
		}
		wait, stop := context.WithTimeout(ctx, 15*time.Second)
		defer stop()
		for {
			m, err := peer.Next(wait)
			if err != nil {
				t.Fatal(err, peer.State())
			}
			r := m.RepOpReply
			if r == nil {
				continue
			}
			if m.Generation != gen || r.MinEpoch != rep.MinEpoch || r.MapEpoch < epoch ||
				r.TID != rep.TID || r.ReqID != req || r.PG != spg ||
				r.From != (ceph.PGShard{OSD: 0, Shard: -1}) || r.Result != 0 ||
				r.AckType&cephosd.OSDFlagOnDisk == 0 {
				t.Fatal(r)
			}
			t.Log("replica commit", r)
			break
		}
	})
	if err := testcluster.RequestControl(ctx, controlDir, "primary-read", "primary-read-completed", strconv.FormatInt(poolID, 10)); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(controlDir, "primary-read.bin"))
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatal("stock readback", len(got), err)
	}
	t.Log("offline replica readback", len(got))
	ecPool := "ceph-msgr-ec-" + tag
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd erasure-code-profile set", "name": ecPool, "profile": []string{"k=2", "m=1", "crush-failure-domain=osd", "crush-root=" + root, "stripe_unit=4096"}})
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
	ecPG := ceph.PGID{Pool: uint64(ecID)}
	epoch = osdRoleDump(t, ctx, admin).Epoch
	if err := monitor.SendPGCreated(ctx, cephosd.OSDPGCreated{PG: ecPG, PaxosVersion: uint64(epoch)}); err != nil {
		t.Fatal(err)
	}
	acting = []int32{int32(id), 1, 2}
	epoch = place(ecPool, ecPG, acting)
	var replicas []*osd.ClusterPeer
	for i := 1; i <= 2; i++ {
		entry, _ := before.osd(i)
		r, err := clusterPeers.Dial(ctx, nativeOSDAddresses(t, entry.Cluster.Addrvec))
		if err != nil {
			t.Fatal(err)
		}
		primaryActivate(t, ctx, r, ecPG, 0, int8(i), epoch, template, past)
		replicas = append(replicas, r)
	}
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}
	primaryWrite(t, ctx, admin, publicPeers, ecPool, acting, payload, func(op *osd.ClientOp, p recoveryPlacement) {
		primaryStripe(t, ctx, replicas, op, p, epoch, primaryStats(template))
	})
	placement, err := recoveryObjectPlacement(ctx, admin, ecPool, "primary-write")
	if err != nil || !slices.Equal(placement.Acting, acting) {
		t.Fatal(placement, err)
	}
	primaryReadStripe(t, ctx, replicas, placement, epoch, payload)
	primaryLoss(t, ctx, admin, replicas[1], placement, epoch)
}

func primaryActivate(t *testing.T, ctx context.Context, peer *osd.ClusterPeer, pg ceph.PGID, from, to int8, epoch uint32, template, past []byte) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	info, err := emptyPGInfo(template, pg)
	if err != nil {
		t.Fatal(err)
	}
	info, err = replicaInfo(info, from)
	if err != nil {
		t.Fatal(err)
	}
	le := binary.LittleEndian
	// pg_info_t 34/26 has three versions and a legacy hobject after
	// pg_t. Skip the variable pg_stat_t to reach pg_history_t, 10/4 or, on
	// Umbrella, 11/4 with more fields at the end.
	if len(info) < 104 || int(binary.LittleEndian.Uint32(info[100:])) > len(info)-104 || !bytes.Equal(info[59:65], []byte{4, 3, 33, 0, 0, 0}) {
		t.Fatal("unexpected empty PG prefix")
	}
	start := 98 + len(primaryStats(info))
	if start+106+8 > len(info) || !bytes.Equal(info[start:start+6], []byte{10, 4, 100, 0, 0, 0}) && !bytes.Equal(info[start:start+6], []byte{11, 4, 148, 0, 0, 0}) {
		t.Fatal("unexpected PG history")
	}
	history := info[start : start+6+int(le.Uint32(info[start+2:]))]
	// Set creation, interval, up-set and primary epochs for this fresh PG.
	for _, i := range []int{6, 22, 26, 30, 94} {
		le.PutUint32(history[i:], epoch)
	}
	le.PutUint32(info[start+len(history)+4:], epoch)
	le.PutUint32(info[len(info)-12:], epoch)
	spg := cephosd.SPGID{PG: pg, Shard: to}
	send := func(m osd.ClusterOutbound) {
		if _, err := peer.Send(ctx, peer.Identity().Generation, m); err != nil {
			t.Fatal(err)
		}
	}
	send(osd.ClusterOutbound{Query: &cephosd.OSDPGQuery2{PG: spg, Query: cephosd.PGQuery{Type: cephosd.PGQueryInfo, History: history, EpochSent: epoch, To: to, From: from}}})
	for {
		m, err := peer.Next(ctx)
		if err != nil {
			t.Fatal(err, peer.State())
		}

		if m.Notify != nil && m.Notify.PG.PG == pg && m.Notify.Notify.From == to && m.Notify.Notify.To == from && m.Notify.Notify.QueryEpoch == epoch {
			break
		}
	}
	send(osd.ClusterOutbound{Log: &cephosd.OSDPGLog{Epoch: epoch, QueryEpoch: epoch, To: to, From: from, Info: info, Log: append([]byte{7, 3, 56, 0, 0, 0}, make([]byte, 56)...), Missing: []byte{5, 2, 5, 0, 0, 0, 0, 0, 0, 0, 0}, PastIntervals: past}})
	for {
		m, err := peer.Next(ctx)
		if err != nil {
			t.Fatal(err, peer.State())
		}

		if m.Info != nil && m.Info.PG.PG == pg {
			if m.Info.PG.Shard != from || m.Info.EpochSent < epoch {
				t.Fatal("wrong activation", m.Info.PG, m.Info.EpochSent)
			}
			t.Log("activated", spg, m.Info.EpochSent)
			break
		}
	}
	send(osd.ClusterOutbound{Lease: &cephosd.OSDPGLease{PG: spg, Epoch: epoch, Lease: cephosd.PGLease{Interval: cephosd.Span{Seconds: 1}}}})
	for {
		m, err := peer.Next(ctx)
		if err != nil {
			t.Fatal("lease", err)
		}
		if a := m.LeaseAck; a != nil && a.PG == (cephosd.SPGID{PG: pg, Shard: from}) && a.Epoch >= epoch {
			return
		}
	}
}

func primaryStats(info []byte) []byte {
	return info[98 : 104+int(binary.LittleEndian.Uint32(info[100:]))]
}

func primaryRequestID(op *osd.ClientOp) cephosd.OSDReqID {
	r := op.EffectiveReqID
	return cephosd.OSDReqID{NameType: r.NameType, NameNum: int64(r.NameNum), TID: r.TID, Inc: r.Inc}
}

func primaryWrite(t *testing.T, ctx context.Context, admin *control.Client, l *osd.PeerListener, pool string, acting []int32, payload []byte, commit func(*osd.ClientOp, recoveryPlacement)) {
	ctx, cancel := context.WithTimeout(ctx, 35*time.Second)
	defer cancel()
	p, err := recoveryObjectPlacement(ctx, admin, pool, "primary-write")
	if err != nil || p.Primary != acting[0] || !slices.Equal(p.Acting, acting) {
		t.Fatal(p, err)
	}
	done := make(chan error, 1)
	go func() {
		var result struct {
			Code *int `json:"primary_write"`
		}
		_, err := readNativePoolResult(ctx, "primarywrite", map[string]any{"pool": pool, "data": payload}, &result)
		if err == nil && result.Code == nil {
			err = errors.New("missing native write result")
		}
		if err == nil && *result.Code != 0 {
			err = fmt.Errorf("native write code %d", *result.Code)
		}
		done <- err
		cancel()
	}()
	s, err := l.Accept(ctx)
	if err != nil {
		select {
		case e := <-done:
			t.Fatal("native client", e, err)
		default:
			t.Fatal(err)
		}
	}
	defer cleanuptest.Close(s)
	m, err := s.Next(ctx)
	if err != nil {
		select {
		case e := <-done:
			t.Fatal(e, err)
		default:
			t.Fatal(err)
		}
	}
	op := m.ClientOp
	if op == nil || op.Version != 9 || op.PG.Pool != uint64(p.PoolID) || op.PG.Seed != 0 ||
		op.Hash != p.Hash || op.Object != p.Object || op.Locator.Pool != p.PoolID ||
		len(op.Operations) != 1 || op.Operations[0].Code != ceph.OSDOpWriteFull ||
		!bytes.Equal(op.Operations[0].Payload, payload) {
		t.Fatal("unexpected client operation")
	}
	commit(op, p)
	o := op.Operations[0]
	flags := uint64(op.Flags)&^(cephosd.FlagAck|cephosd.FlagOnDisk|cephosd.FlagOnNVRAM) | cephosd.FlagAck | cephosd.FlagOnDisk
	v := client.Version{Epoch: p.Epoch, Version: 1}
	reply := osd.ClientOpReply{
		Object: op.Object, PG: op.PG, Flags: flags, MapEpoch: p.Epoch,
		ReplayVersion: v, BadReplayVersion: v, UserVersion: 1, RetryAttempt: op.RetryAttempt,
		Operations: []cephosd.ReplyOperation{{Code: o.Code, Flags: o.Flags, Union: o.Union}},
	}
	if err := op.Reply(ctx, reply); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	t.Log("librados write completed", p.PGID, op.Version, len(payload))
}

// The first data chunk belongs to the fixture. The second and the XOR
// parity go to stock daemons. Read both back over the shard protocol.
func primaryStripe(t *testing.T, ctx context.Context, peers []*osd.ClusterPeer, op *osd.ClientOp, p recoveryPlacement, epoch uint32, stats []byte) {
	ctx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	in := op.Operations[0].Payload
	parity := make([]byte, 4096)
	for i := range parity {
		parity[i] = in[i] ^ in[i+4096]
	}
	head := primaryHead(cephosd.HObject{Name: p.Object, Pool: p.PoolID, Hash: p.Hash, Snap: cephosd.NoSnap})
	pg := ceph.PGID{Pool: uint64(p.PoolID)}
	from := ceph.PGShard{OSD: p.Primary, Shard: 0}
	req := primaryRequestID(op)
	v := ceph.EVersion{Epoch: p.Epoch, Version: 1}
	log := primaryLog(head, req, v)
	generations := make([]uint64, len(peers))
	hashes := primaryHashes(in[:4096], in[4096:], parity)
	for i, data := range [][]byte{in[4096:], parity} {
		spg := cephosd.SPGID{PG: pg, Shard: int8(i + 1)}
		tx := primaryTransaction(head, spg, data, hashes)
		w := cephosd.OSDECSubOpWrite{PG: spg, MapEpoch: p.Epoch, MinEpoch: epoch, Op: cephosd.ECSubWrite{Version: 4, From: from, TID: 21, ReqID: req, Rest: primaryECWrite(head, stats, tx, log, v)}}
		generations[i] = peers[i].Identity().Generation
		if _, err := peers[i].Send(ctx, generations[i], osd.ClusterOutbound{ECWrite: &w}); err != nil {
			t.Fatal(err)
		}
	}
	for i, r := range peers {
		for {
			m, err := r.Next(ctx)
			if err != nil {
				t.Fatal("write", i, err, r.State())
			}
			a := m.ECWriteReply
			if a == nil {
				continue
			}
			if m.Generation != generations[i] || a.MinEpoch != epoch || a.MapEpoch < epoch ||
				a.PG != (cephosd.SPGID{PG: pg, Shard: 0}) || a.Op.From != (ceph.PGShard{OSD: p.Acting[i+1], Shard: int8(i + 1)}) ||
				a.Op.TID != 21 || !a.Op.Committed {
				t.Fatal(a)
			}
			t.Log("EC commit", a)
			break
		}
	}
}

func primaryReadStripe(t *testing.T, ctx context.Context, peers []*osd.ClusterPeer, p recoveryPlacement, epoch uint32, in []byte) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	head := primaryHead(cephosd.HObject{Name: p.Object, Pool: p.PoolID, Hash: p.Hash, Snap: cephosd.NoSnap})
	pg := ceph.PGID{Pool: uint64(p.PoolID)}
	from := ceph.PGShard{OSD: p.Primary, Shard: 0}
	var chunks [][]byte
	for i, r := range peers {
		read := cephosd.OSDECSubOpRead{PG: cephosd.SPGID{PG: pg, Shard: int8(i + 1)}, MapEpoch: p.Epoch, MinEpoch: epoch, Op: cephosd.ECSubRead{Version: 3, From: from, TID: 22, Rest: primaryECRead(head, 4096)}}
		generation := r.Identity().Generation
		if _, err := r.Send(ctx, generation, osd.ClusterOutbound{ECRead: &read}); err != nil {
			t.Fatal(err)
		}
		for {
			m, err := r.Next(ctx)
			if err != nil {
				t.Fatal("read", i, err, r.State())
			}
			a := m.ECReadReply
			if a == nil {
				continue
			}
			result := primaryECResult(head, 4096)
			if a.Op.Version == 3 { // Umbrella appends three OMAP maps, empty for a version 3 read
				result = append(result, make([]byte, 12)...)
			}
			if m.Generation != generation || a.MinEpoch != epoch || a.MapEpoch < epoch ||
				a.PG != (cephosd.SPGID{PG: pg, Shard: 0}) || a.Op.From != (ceph.PGShard{OSD: p.Acting[i+1], Shard: int8(i + 1)}) ||
				a.Op.TID != 22 || a.Op.Version != 2 && a.Op.Version != 3 || !bytes.Equal(a.Op.Rest, result) || len(a.Data) != 4096 {
				t.Fatalf("read %+v bytes %d", a.Op, len(a.Data))
			}
			t.Log("EC read reply structure version", a.Op.Version)
			chunks = append(chunks, a.Data)
			break
		}
	}
	restored := make([]byte, 8192)
	for i, b := range chunks[0] {
		restored[i] = b ^ chunks[1][i]
		restored[4096+i] = b
	}
	if !bytes.Equal(restored, in) {
		t.Fatal("stripe mismatch")
	}
	t.Log("reconstructed from stock shards", len(restored))
}

// Hold the replica before submission so no reply can race the loss.
// Wait for an actual write to the socket, then remove the replica from
// the up set. Closing the old link cannot establish a read result.
func primaryLoss(t *testing.T, ctx context.Context, admin *control.Client, r *osd.ClusterPeer, p recoveryPlacement, epoch uint32) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	lease := pauseDaemon(t, ctx, os.Getenv("CEPH_MSGR_CONTROL_DIR"), "osd", "2", leaseUntil(ctx))
	head := primaryHead(cephosd.HObject{Name: p.Object, Pool: p.PoolID, Hash: p.Hash, Snap: cephosd.NoSnap})
	read := cephosd.OSDECSubOpRead{PG: cephosd.SPGID{PG: ceph.PGID{Pool: uint64(p.PoolID)}, Shard: 2}, MapEpoch: p.Epoch, MinEpoch: epoch, Op: cephosd.ECSubRead{Version: 3, From: ceph.PGShard{OSD: p.Primary, Shard: 0}, TID: 23, Rest: primaryECRead(head, 4096)}}
	gen := r.Identity().Generation
	sent, err := r.Send(ctx, gen, osd.ClusterOutbound{ECRead: &read})
	if err != nil {
		t.Fatal(err)
	}
	for {
		state, err := sent.State()
		if state == messenger.SendWritten {
			break
		}
		if state != messenger.SendQueued || ctx.Err() != nil {
			t.Fatal(state, err, ctx.Err())
		}
		time.Sleep(10 * time.Millisecond)
	}
	adminCommand(t, ctx, admin, map[string]any{"prefix": "osd down", "ids": []string{"2"}})
	d := osdRoleDump(t, ctx, admin)
	if entry, ok := d.osd(2); !ok || entry.Up != 0 || d.Epoch <= p.Epoch {
		t.Fatal("replica still up")
	}
	cleanuptest.Close(r)
	if _, err := resumeDaemon(ctx, lease); err != nil {
		t.Fatal(err)
	}
	written, more := sent.WrittenIn()
	if state, err := sent.State(); state != messenger.SendUncertain || err == nil || sent.AcknowledgedIn() != 0 || more != 0 || !slices.Equal(written, []uint64{gen}) {
		t.Fatal(state, err, written)
	}
	t.Log("replica lost before read reply", d.Epoch)
}

func bootPrimary(t *testing.T, ctx context.Context, base control.Options, admin *control.Client, entity string, id int, uuid string) (*osd.MonitorSession, *osd.PeerListener, *osd.Cluster, nativeOSDRoleDump) {
	ttl := runningServiceTicketTTL(t, ctx, admin)
	before := osdRoleDump(t, ctx, admin)
	fsid := parseUUID(t, before.FSID)
	stockX, ok := before.xinfo(0)
	if stock, up := before.osd(0); !up || stock.Up != 1 || !ok || stockX.Features == 0 {
		t.Fatal("the stock osd.0 is not up with features in the native map")
	}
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
	conn, err := base.DialContext(ctx, "tcp", base.Monitors[0])
	if err != nil {
		t.Fatal("reach MON", err)
	}
	local, ok := conn.LocalAddr().(*net.TCPAddr)
	cleanuptest.Close(conn)
	if !ok {
		t.Fatal("missing local TCP address")
	}
	address := local.AddrPort().Addr().Unmap()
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
		t.Cleanup(func() { cleanuptest.Close(l) })
		return l, ceph.Address{Type: 2, Nonce: nonce, Endpoint: netip.AddrPortFrom(address, uint16(l.Addr().(*net.TCPAddr).Port))}
	}
	publicListener, public := bind("public")
	clusterListener, cluster := bind("cluster")
	backListener, back := bind("heartbeat back")
	frontListener, front := bind("heartbeat front")
	options := osd.Options{
		Monitors: base.Monitors, Identity: entity, Key: key, ConnectionMode: base.ConnectionMode,
		ExpectedFSID: testcluster.DaemonFSID(base.ExpectedFSID), Hostname: "go-osd-role", PublicAddresses: []ceph.Address{public},
		ServiceTicketTTL: ttl, DialContext: base.DialContext,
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
	store.until(t, time.Minute, "the current OSDMap", func() bool { return store.top >= required })

	start := time.Now()
	advertised := map[osd.HeartbeatChannel]ceph.Address{osd.HeartbeatBack: back, osd.HeartbeatFront: front}
	for channel, bound := range map[osd.HeartbeatChannel]net.Listener{osd.HeartbeatBack: backListener, osd.HeartbeatFront: frontListener} {
		l, err := daemon.ListenHeartbeat(osd.HeartbeatListenerOptions{
			Listener: bound, Channel: channel, Addresses: []ceph.Address{advertised[channel]}, ConnectionMode: base.ConnectionMode,
			Authorize: func(_ context.Context, peer osd.HeartbeatIdentity) error {
				if !peer.IdentityBound || (peer.Entity != "osd.0" && (peer.Entity != "osd.1" && peer.Entity != "osd.2")) {
					return errors.New("only stock heartbeat peers are expected")
				}
				return nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		go (&heartbeatServer{channel: channel, changed: make(chan struct{}), epoch: store.newest, fsid: fsid, upFrom: func() uint32 { return 0 }, start: start}).serve(ctx, l)
	}
	publicPeers, err := daemon.ListenPeers(osd.PeerListenerOptions{Listener: publicListener, Addresses: []ceph.Address{public}, ConnectionMode: base.ConnectionMode, Authorize: func(_ context.Context, peer osd.PeerIdentity) error {
		if peer.Entity != "client.test" {
			return errors.New("unexpected client")
		}
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cleanuptest.Close(publicPeers) })
	clusterPeers, err := daemon.Cluster(osd.ClusterOptions{Listener: clusterListener, Addresses: []ceph.Address{cluster}, ConnectionMode: base.ConnectionMode, Authorize: func(_ context.Context, peer osd.ClusterIdentity) error {
		entry, ok := before.osd(int(peer.PeerID))
		if (!peer.Dialed && !peer.IdentityBound) || peer.PeerID > 2 || !ok || !sameOSDAddresses(entry.Cluster.Addrvec, peer.Addresses) {
			return errors.New("unexpected replica")
		}
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cleanuptest.Close(clusterPeers) })

	// Boot.
	held := store.newest()
	if err := monitor.SendBoot(ctx, cephosd.OSDBoot{PaxosVersion: uint64(held), Superblock: encodeTestSuperblock(fsid, parseUUID(t, uuid), int32(id), held),
		HBBackAddrs: []ceph.Address{back}, ClusterAddrs: []ceph.Address{cluster}, HBFrontAddrs: []ceph.Address{front},
		Metadata: map[string]string{"hostname": "go-osd-role", "osd_objectstore": "memstore"}, OSDFeatures: stockX.Features}); err != nil {
		t.Fatal("boot", err)
	}
	osdRoleUntil(t, ctx, admin, time.Minute, entity+" up", func(d nativeOSDRoleDump) bool { e, ok := d.osd(id); return ok && e.Up == 1 && e.In == 1 })

	return monitor, publicPeers, clusterPeers, before
}

// Only the Go OSD belongs to the root, so no other primary can report
// creation or readiness while the two empty PGs merge.
func primaryMerge(t *testing.T, ctx context.Context, admin *control.Client, monitor *osd.MonitorSession, pool string, poolID int64) {
	pg := ceph.PGID{Pool: uint64(poolID)}
	readMap := func(check func(string, int, int) bool) uint32 {
		deadline := time.Now().Add(25 * time.Second)
		for {
			var d struct {
				Epoch uint32
				Pools []struct {
					Pool    int64
					Flags   string `json:"flags_names"`
					Num     int    `json:"pg_num"`
					Pending int    `json:"pg_num_pending"`
				}
			}
			if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "osd dump", "format": "json"}), &d); err != nil {
				t.Fatal(err)
			}
			for _, p := range d.Pools {
				if p.Pool == poolID && check(p.Flags, p.Num, p.Pending) {
					t.Log(d.Epoch, p)
					return d.Epoch
				}
			}
			if time.Now().After(deadline) {
				t.Fatal("pool transition missing", poolID, d.Pools)
			}
			time.Sleep(300 * time.Millisecond)
		}
	}
	epoch := readMap(func(f string, n, p int) bool { return strings.Contains(f, "creating") && n == 2 })
	for i := uint32(0); i < 2; i++ {
		pg.Seed = i
		if err := monitor.SendPGCreated(ctx, cephosd.OSDPGCreated{PG: pg, PaxosVersion: uint64(epoch)}); err != nil {
			t.Fatal(err)
		}
	}
	readMap(func(f string, n, p int) bool { return !strings.Contains(f, "creating") })
	for _, v := range []string{"pg_num", "pgp_num_actual", "pg_num_actual"} {
		adminCommand(t, ctx, admin, map[string]any{"prefix": "osd pool set", "pool": pool, "var": v, "val": "1"})
	}
	epoch = readMap(func(f string, n, p int) bool { return n == 2 && p == 1 })
	if err := monitor.SendPGReadyToMerge(ctx, cephosd.OSDPGReadyToMerge{PG: pg, PaxosVersion: uint64(epoch), Ready: true, LastEpochStarted: epoch, LastEpochClean: epoch}); err != nil {
		t.Fatal(err)
	}
	readMap(func(f string, n, p int) bool { return n == 1 })
}
