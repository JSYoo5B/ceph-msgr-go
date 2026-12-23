package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

type mdsNativeRun struct {
	t         *testing.T
	ctx       context.Context
	dir       string
	admin     *control.Client
	fs        mgrPeerMDSReceipt
	stock     nativeMDSInfo
	daemon    *mds.Daemon
	addresses []ceph.Address
	targets   map[int32]osd.Target
}

func runMDSNative(t *testing.T, wrap func(net.Conn) net.Conn, test func(*mdsNativeRun)) {
	dir := testControlForMDSRole(t)
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()
	base := integrationOptions(t)
	opts := base
	opts.EnableOSD = true
	if nativeProfile().OSDProfile == "replicated-pg-v8" {
		opts.OSDProfile = replicatedPGFixtureOSDProfile(t)
	}
	local := make(chan netip.Addr, 1)
	opts.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, err := base.DialContext(ctx, network, address)
		if err == nil {
			select {
			case local <- conn.LocalAddr().(*net.TCPAddr).AddrPort().Addr().Unmap():
			default:
			}
		}
		return conn, err
	}
	admin, err := control.Dial(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(admin)
	fs, err := mgrPeerMDS(ctx, dir, "role-start", "start")
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 6*time.Minute)
		defer stop()
		r, e := mgrPeerMDS(cleanup, dir, "role-finish", "finish")
		if e != nil || r.Error != "" || !r.Cleanup.Confirmed {
			t.Errorf("filesystem cleanup %v %+v", e, r)
		}
	}()
	if err != nil || fs.Error != "" || len(fs.MDS) != 1 {
		t.Fatal("filesystem", err, fs)
	}
	stock, id, ok := fsDump(t, ctx, dir, "role-stock").find(fs.MDS[0].GID)
	if !ok || id != fs.FSCID || stock.State != "up:active" || stock.Rank != 0 {
		t.Fatal("stock active", stock)
	}
	entity := fmt.Sprintf("mds.gonative%d", time.Now().UnixNano())
	var keys []struct{ Key string }
	data := adminCommand(t, ctx, admin, map[string]any{"prefix": "auth get-or-create", "entity": entity, "caps": []string{"mon", "allow profile mds", "osd", "allow rwx", "mds", "allow", "mgr", "allow profile mds"}, "format": "json"})
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		adminCommand(t, cleanup, admin, map[string]any{"prefix": "auth rm", "entity": entity})
	}()
	if json.Unmarshal(data, &keys) != nil || len(keys) != 1 {
		t.Fatal("MDS credential")
	}
	key, err := ceph.ParseKey(keys[0].Key)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp4", net.JoinHostPort((<-local).String(), "0"))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(listener)
	addresses := []ceph.Address{{Type: 2, Nonce: uint32(time.Now().UnixNano())&0x7fffffff | 1, Endpoint: listener.Addr().(*net.TCPAddr).AddrPort()}}
	options := mds.Options{Monitors: base.Monitors, Identity: entity, Key: key, ConnectionMode: base.ConnectionMode, ExpectedFSID: testcluster.DaemonFSID(base.ExpectedFSID), ServiceTicketTTL: runningServiceTicketTTL(t, ctx, admin), Addresses: addresses, DialContext: base.DialContext}
	if wrap != nil {
		options.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
			conn, err := base.DialContext(ctx, network, address)
			if err != nil {
				return nil, err
			}
			return wrap(conn), nil
		}
	}
	d, err := mds.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(d)
	var dump struct{ OSDs []nativeOSDEntry }
	if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "osd dump", "format": "json"}), &dump); err != nil {
		t.Fatal(err)
	}
	targets := map[int32]osd.Target{}
	for _, o := range dump.OSDs {
		for _, a := range o.Addrs.Addrvec {
			if a.Type == "v2" {
				id := int32(o.OSD)
				targets[id] = osd.Target{ID: id, Address: fmt.Sprintf("v2:%s/%d", a.Addr, a.Nonce)}
			}
		}
	}
	test(&mdsNativeRun{t, ctx, dir, admin, fs, stock, d, addresses, targets})
}

func (r *mdsNativeRun) open(id int32) *mds.ObjectSession {
	target, ok := r.targets[id]
	if !ok {
		r.t.Fatal("unknown primary", id)
	}
	s, err := r.daemon.OpenOSD(r.ctx, target)
	if err != nil {
		r.t.Fatal(err)
	}
	return s
}

func (r *mdsNativeRun) history(id int32) func(...string) string {
	t, ctx := r.t, r.ctx
	conn, err := osd.Open(ctx, r.admin, r.targets[id])
	if err != nil {
		t.Fatal(err)
	}
	command := func(cmd string) []byte {
		reply, err := conn.Command(ctx, ceph.Command{JSON: []byte(cmd)})
		if err != nil || reply.Code != 0 {
			t.Fatal("history", err, reply.Code)
		}
		return reply.Data
	}
	command(`{"prefix":"config set","var":"osd_op_history_size","val":["1000"]}`)

	return func(parts ...string) string {
		if len(parts) == 0 {
			defer cleanuptest.Close(conn)
			command(`{"prefix":"config unset","var":"osd_op_history_size"}`)
			return ""
		}
		for i := 0; i < 60; i++ {
			var history struct {
				Ops []struct{ Description string }
			}
			if err := json.Unmarshal(command(`{"prefix":"dump_historic_ops"}`), &history); err != nil {
				t.Fatal(err)
			}
			for _, op := range history.Ops {
				match := true
				for _, part := range parts {
					match = match && strings.Contains(op.Description, part)
				}
				if match {
					t.Log(op.Description)
					return op.Description
				}
			}
			time.Sleep(250 * time.Millisecond)
		}
		t.Fatal("missing OSD trace", parts)
		return ""
	}
}

// TestCephMDSRoleReplayIntegration follows the stock rank zero journal header
// and first segment on the fresh filesystem, then reads again after takeover.
// The consumer retires the follower session before using the rank name.
// The journal object numbers follow Tentacle v20.2.4 src/mds/mdstypes.h
// and src/mds/MDLog.cc. No replay or rank readiness is simulated.
//
//spec:live MDS daemon MON/MGR control
//spec:live MDS daemon object traffic
//scenario:row mds-role.aes256k.ip4.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-mdsrolereplay key=aes256k service=aes256k family=4 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 capabilities=mds-role-control,mgr-daemon-control,mgr-peer-mds
//scenario:covers Messenger/CephX
//scenario:covers Daemon-to-daemon
//fixture:isolated fails the active and follower on an owned filesystem
func TestCephMDSRoleReplayIntegration(t *testing.T) {
	runMDSNative(t, nil, func(r *mdsNativeRun) {
		ctx, d, dir, stock := r.ctx, r.daemon, r.dir, r.stock
		history := r.history(0)
		defer history()
		adminCommand(t, ctx, r.admin, map[string]any{"prefix": "fs set", "fs_name": r.fs.Filesystem, "var": "allow_standby_replay", "val": "true"})
		gid := d.Identity().GlobalID
		b := cephmds.Beacon{FSID: r.admin.Snapshot().FSID, GlobalID: gid, Name: d.Identity().Name, FS: r.fs.Filesystem, MDSFeatures: stock.Features,
			Compat:  cephmds.CompatSet{Compatible: nativeFeatureSet(t, stock.Compat.Compat), ReadOnlyCompatible: nativeFeatureSet(t, stock.Compat.ROCompat), Incompatible: nativeFeatureSet(t, stock.Compat.Incompat)},
			SysInfo: map[string]string{"hostname": "gotest", "ceph_version": "ceph version 20.2.4 (gotest) tentacle (stable)", "addr": r.addresses[0].Endpoint.String()}}
		c := &mdsRoleConsumer{mdsRankConsumer: mdsRankConsumer{t: t, daemon: d, base: b, state: mdsStateBoot}, replies: map[uint64]uint64{}, commands: map[uint64]cephmon.MonCommandReply{}, output: map[uint64][]byte{}}
		run, cancel := context.WithCancel(ctx)
		defer cancel()
		go c.run(run)
		go c.beacons(run)
		phase := func(label string, state int32, name uint64) (*mds.ObjectSession, osd.Request) {
			observe, stop := context.WithTimeout(ctx, 90*time.Second)
			defer stop()
			dump := awaitFSDump(t, observe, dir, label, func(f nativeFSDump) bool {
				own, id, ok := f.find(gid)
				return ok && id == r.fs.FSCID && own.Rank == 0 && own.State == "up:"+label
			})
			own, _, _ := dump.find(gid)
			active, _, present := dump.find(stock.GID)
			if state == cephmds.StateStandbyReplay && (!present || active.State != "up:active" || active.Rank != own.Rank) {
				t.Fatal("missing followed rank", active)
			}
			if state == mdsStateReplay && present {
				t.Fatal("failed rank still present", active)
			}
			c.until(t, observe, label, func() bool {
				self, null := c.lastSelf()
				return !null && self != nil && self.GID == gid && self.State == state && self.Rank == 0 && self.Incarnation == own.Incarnation && c.state == state
			})
			seq := c.beat(observe, nil)
			if seq == 0 {
				t.Fatal("beacon send", label)
			}
			c.until(t, observe, "beacon reply", func() bool { return c.replies[seq] != 0 })
			if err := d.SetMessengerName(name); err != nil {
				t.Fatal(err)
			}
			s := r.open(0)
			if s.MessengerName() != name {
				t.Fatal("session name", s.MessengerName())
			}
			t.Logf("FSMap %d gid %d %s beacon %d name %d incarnation %d generation %d", dump.Epoch, gid, label, seq, name, own.Incarnation, s.Generation())
			var req osd.Request
			for _, object := range []string{"200.00000000", "200.00000001", "200.00000000"} {
				p, err := recoveryObjectPlacement(ctx, r.admin, r.fs.Filesystem+"-meta", object)
				if err != nil || p.Primary != 0 {
					t.Fatal(err, p)
				}
				req = osd.Request{MapEpoch: p.Epoch, ClientIncarnation: uint32(own.Incarnation), Object: osd.Object{Pool: p.PoolID, Hash: p.Hash, Name: object}, Operations: []osd.Operation{{Code: osd.Read, Length: 4096}}}
				reply, err := s.Request(ctx, req)
				if err != nil || len(reply.Operations) != 1 || len(reply.Operations[0].Data) == 0 {
					t.Fatal("journal", object, err)
				}
				history(fmt.Sprintf("osd_op(mds.%d.%d:%d ", name, own.Incarnation, reply.Submission.Transaction), object, "read")
			}
			return s, req
		}
		old, req := phase("standby-replay", cephmds.StateStandbyReplay, gid)
		fail := func(id uint64) {
			if result := mdsRole(t, ctx, dir, fmt.Sprintf("fail-%d", id), "fail", strconv.FormatUint(id, 10)); result.Error != "" {
				t.Fatal(result.Error)
			}
		}
		fail(stock.GID)
		if err := old.Close(); err != nil {
			t.Fatal(err)
		}
		next, promoted := phase("replay", mdsStateReplay, 0)
		defer cleanuptest.Close(next)
		if promoted.ClientIncarnation <= req.ClientIncarnation {
			t.Fatal("takeover incarnation", req.ClientIncarnation, promoted.ClientIncarnation)
		}
		if next.Generation() <= old.Generation() {
			t.Fatal("generation did not advance")
		}
		if _, err := old.Request(ctx, req); !errors.Is(err, messenger.ErrNotSent) || !errors.Is(err, mds.ErrPeerExpired) {
			t.Fatal("retired follower", err)
		}
		t.Log("retired follower refused with ErrPeerExpired and ErrNotSent")
		fail(gid)
		cancel()
		if result := mdsRole(t, ctx, dir, "role-restore", "restore"); result.Error != "" {
			t.Fatal(result.Error)
		}
	})
}
