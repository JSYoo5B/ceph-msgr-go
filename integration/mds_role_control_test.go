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
	"math"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/mds"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// MDS daemon states (MDSMap::DaemonState, include/ceph_fs.h).
const (
	mdsStateBoot     = -4
	mdsStateStandby  = -5
	mdsStateCreating = -6
	mdsStateStarting = -7
	mdsStateReplay   = 8
	mdsStateResolve  = 9
	mdsStateRejoin   = 11
)

// mdsRoleReceipt is the public receipt of the fixture control mds-role
// (fixture.mdsRoleTell).
type mdsRoleReceipt struct {
	Label    string          `json:"label"`
	Admitted bool            `json:"admitted"`
	Action   string          `json:"action"`
	Output   json.RawMessage `json:"output"`
	Tell     *struct {
		Return int    `json:"ret"`
		Status string `json:"outs"`
		Output string `json:"outb"`
	} `json:"tell"`
	Active  []string        `json:"active"`
	Objects json.RawMessage `json:"objects"`
	Error   string          `json:"error"`
}

func mdsRole(t *testing.T, ctx context.Context, controlDir, label string, args ...string) mdsRoleReceipt {
	t.Helper()
	if err := testcluster.RequestControl(ctx, controlDir, "mds-role", "mds-role-completed", append([]string{label}, args...)...); err != nil {
		t.Fatal("MDS role control", label, err)
	}
	data, err := os.ReadFile(filepath.Join(controlDir, "mds-role.json"))
	var receipt mdsRoleReceipt
	if err != nil || json.Unmarshal(data, &receipt) != nil || receipt.Label != label || receipt.Action != args[0] {
		t.Fatal("MDS role receipt", label, err, string(data))
	}
	return receipt
}

// nativeMDSInfo is one daemon entry of a native `fs dump --format json`.
type nativeMDSInfo struct {
	GID           uint64 `json:"gid"`
	Name          string `json:"name"`
	Rank          int32  `json:"rank"`
	Incarnation   int32  `json:"incarnation"`
	State         string `json:"state"`
	StateSeq      uint64 `json:"state_seq"`
	ExportTargets []int  `json:"export_targets"`
	Features      uint64 `json:"features"`
	Addrs         struct {
		Addrvec []nativeMgrAddress `json:"addrvec"`
	} `json:"addrs"`
	Compat struct {
		Compat   map[string]string `json:"compat"`
		ROCompat map[string]string `json:"ro_compat"`
		Incompat map[string]string `json:"incompat"`
	} `json:"compat"`
}

type nativeFSDump struct {
	Epoch       uint32          `json:"epoch"`
	Standbys    []nativeMDSInfo `json:"standbys"`
	Filesystems []struct {
		ID     int64 `json:"id"`
		MDSMap struct {
			Epoch uint32                   `json:"epoch"`
			Info  map[string]nativeMDSInfo `json:"info"`
		} `json:"mdsmap"`
	} `json:"filesystems"`
}

// find returns the entry of gid, its filesystem (0: a standby) and whether
// it is present.
func (d nativeFSDump) find(gid uint64) (nativeMDSInfo, int64, bool) {
	for _, s := range d.Standbys {
		if s.GID == gid {
			return s, 0, true
		}
	}
	for _, fs := range d.Filesystems {
		if info, ok := fs.MDSMap.Info["gid_"+strconv.FormatUint(gid, 10)]; ok {
			return info, fs.ID, true
		}
	}
	return nativeMDSInfo{}, 0, false
}

func fsDump(t *testing.T, ctx context.Context, controlDir, label string) nativeFSDump {
	t.Helper()
	receipt := mdsRole(t, ctx, controlDir, label, "fs-dump")
	var dump nativeFSDump
	if receipt.Error != "" || json.Unmarshal(receipt.Output, &dump) != nil || dump.Epoch == 0 {
		t.Fatal("native fs dump", label, receipt.Error, string(receipt.Output))
	}
	return dump
}

// awaitFSDump repeats native fs dumps until ok holds.
func awaitFSDump(t *testing.T, ctx context.Context, controlDir, label string, ok func(nativeFSDump) bool) nativeFSDump {
	t.Helper()
	for attempt := 1; ; attempt++ {
		dump := fsDump(t, ctx, controlDir, fmt.Sprintf("%s-%d", label, attempt))
		if ok(dump) {
			return dump
		}
		select {
		case <-ctx.Done():
			t.Fatalf("native FSMap did not reach %s: %+v", label, dump)
		case <-time.After(time.Second):
		}
	}
}

// nativeFeatureSet converts a native CompatSet feature map ("feature_<id>":
// name) into the beacon form.
func nativeFeatureSet(t *testing.T, m map[string]string) cephmds.FeatureSet {
	t.Helper()
	set := cephmds.FeatureSet{Names: []cephmds.NamedFeature{}}
	for key, name := range m {
		id, err := strconv.ParseUint(strings.TrimPrefix(key, "feature_"), 10, 6)
		if err != nil || !strings.HasPrefix(key, "feature_") || id == 0 {
			t.Fatal("native compat feature", key)
		}
		set.Mask |= 1 << id
		set.Names = append(set.Names, cephmds.NamedFeature{ID: id, Name: name})
	}
	slices.SortFunc(set.Names, func(a, b cephmds.NamedFeature) int { return int(a.ID) - int(b.ID) })
	return set
}

// mdsRoleConsumer is the test's metadata-server stand-in above the
// library: it reads every inbound message of the current MON session,
// sends a beacon every second in the state it chooses, and records what
// arrived. It decides nothing the MON did not publish.
type mdsRoleConsumer struct {
	mdsRankConsumer
	replies  map[uint64]uint64 // beacon reply seq -> MON session generation
	maps     []mds.RoleMap
	snaps    []cephmds.RemoveSnaps
	version  *cephmon.MapVersion
	commands map[uint64]cephmon.MonCommandReply
	output   map[uint64][]byte
	mgr      *presence.ManagerMap
}

func (c *mdsRoleConsumer) record(m mds.ControlMessage) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case m.MDSMap != nil:
		c.maps = append(c.maps, *m.MDSMap)
		if !m.MDSMap.NullEpoch && m.MDSMap.Update.Epoch > c.epoch {
			c.epoch = m.MDSMap.Update.Epoch
		}
		if self := m.MDSMap.Self; self != nil && self.State != c.state && self.State != mdsStateBoot {
			// The consumer follows the state the MON published.
			c.state = self.State
		}
	case m.BeaconReply != nil:
		c.replies[m.BeaconReply.Seq] = m.Generation
	case m.RemoveSnaps != nil:
		c.snaps = append(c.snaps, *m.RemoveSnaps)
	case m.MapVersion != nil && m.Transaction == 78:
		c.version = m.MapVersion
	case m.CommandReply != nil:
		c.commands[m.Transaction] = *m.CommandReply
		c.output[m.Transaction] = m.Data
	case m.MgrMap != nil:
		mgr := *m.MgrMap
		c.mgr = &mgr
	}
}

func (c *mdsRoleConsumer) run(ctx context.Context) { c.consume(ctx, true, c.record) }
func (c *mdsRoleConsumer) until(t *testing.T, ctx context.Context, what string, ok func() bool) {
	t.Helper()
	for {
		c.mu.Lock()
		done, errs := ok(), slices.Clone(c.errors)
		c.mu.Unlock()
		if len(errs) != 0 {
			t.Fatal("MDS role consumer", errs)
		}
		if done {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("MDS role consumer did not observe", what)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (c *mdsRoleConsumer) sendCaplessBeacon(ctx context.Context) (uint64, error) {
	seq := c.beat(ctx, nil)
	if seq == 0 {
		return 0, errors.New("capless boot beacon not sent")
	}
	return seq, nil
}

func TestCaplessBeaconNeedsSession(t *testing.T) {
	var c mdsRoleConsumer
	if _, err := c.sendCaplessBeacon(t.Context()); err == nil {
		t.Fatal("accepted an unsent beacon")
	}
}

// lastSelf is the own entry of the newest MDSMap the daemon received.
func (c *mdsRoleConsumer) lastSelf() (*cephmds.Daemon, bool) {
	if len(c.maps) == 0 {
		return nil, false
	}
	m := c.maps[len(c.maps)-1]
	return m.Self, m.NullEpoch
}

// TestCephMDSRoleControlIntegration runs a Go MDS daemon
// (mds.Dial) as a consumer above the library beside the owned
// filesystem of mgr-peer-mds, whose one stock MDS is active, and observes
// it through the stock MON, MGR and libcephfs (fixture control mds-role).
//
// Positive path: an mds.<unique name> key with the stock MDS caps
// authenticates as the MDS entity type; its boot beacon, which carries
// sys_info and the stock MDS's own CompatSet and mds_features read from
// `fs dump`, makes it a standby in the native `fs dump`, with the address
// vector of its MDS messenger; the MON answers its standby beacons with
// MMDSBeacon replies of the same seq, and delivers the null MDSMap holding
// the daemon's own standby entry. The MGR's status module reports the
// ceph_version the boot sys_info gave (`fs status`), a MGR session opens
// and is configured. The report send succeeds and the session stays open
// for three seconds. Report processing is unverified. The command
// `ceph tell mds.<name> session ls`
// through libcephfs reaches the messenger on a CLIENT session as
// client.admin and gets the consumer's reply. MRemoveSnaps for a pool that
// does not exist is answered with the same snaps, and a MON command reply
// arrives with its TID. Two fs dumps bracket the newest fsmap version
// returned on the query TID and the oldest retained version is positive.
// Renewal: the daemon renews its tickets in session and refreshes the
// rotating MDS secrets while it stays a standby. Connection loss: the
// test closes the daemon's MON connection; the daemon reconnects under the
// same global ID and its beacons are answered on the new session.
//
// Rank identity: `ceph mds fail` of the stock active makes the MON assign
// rank 0 to the Go GID; the daemon receives the filesystem's MDSMap with
// that rank and state up:replay, as published; the consumer then mirrors
// that state in its beacons (the library decides none of it), and its
// MMDSLoadTargets appear as the entry's export_targets. `ceph mds fail` of
// the Go GID removes it; its next non-boot beacon from a now unknown GID is
// answered with the null MDSMap of the largest epoch. The stock MDS takes
// rank 0 back (control restore) before the filesystem is removed.
//
// Negative cases: a wrong key for the principal is refused by the MON; a
// key without mds caps authenticates but its boot beacon is ignored (no
// reply, absent from `fs dump`); a beacon with another FSID is ignored.
//
// Pinned sources: ceph/ceph/blob/v20.2.4/src/mon/MDSMonitor.cc
// (preprocess_beacon, prepare_beacon, check_sub, preprocess_offload_targets),
// ceph/ceph/blob/v20.2.4/src/mon/OSDMonitor.cc (preprocess_remove_snaps),
// ceph/ceph/blob/v20.2.4/src/mds/Beacon.cc,
// ceph/ceph/blob/v20.2.4/src/mgr/DaemonServer.cc (handle_open),
// ceph/ceph/blob/v20.2.4/src/client/Client.cc (mds_command).
//
//spec:live MDS daemon MON/MGR control
//mixed:cluster ceph=21.2.2 peers_ceph=20.2.6 osd=1 capabilities=mds-role-control,mgr-daemon-control,mgr-peer-mds
//ceph:cluster osd=1 capabilities=mds-role-control,mgr-daemon-control,mgr-peer-mds
//ceph:cluster ip_family=6 osd=1 capabilities=mds-role-control,mgr-daemon-control,mgr-peer-mds
//scenario:covers Messenger/CephX
//scenario:covers Daemon-to-daemon
func TestCephMDSRoleControlIntegration(t *testing.T) {
	controlDir := stockFixture(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	answer, err := mgrPeerMDS(ctx, controlDir, "mds-role-mds-admission", "admission")
	if err != nil {
		t.Fatal("MDS admission", err)
	}
	if !answer.Admitted {
		t.Skip("an owned MDS requires this test alone with fixture capability mgr-peer-mds")
	}
	if !mdsRole(t, ctx, controlDir, "mds-role-admission", "admission").Admitted {
		t.Skip("the Go MDS daemon requires this test alone with fixture capability mds-role-control")
	}
	base := integrationOptions(t)
	var localMu sync.Mutex
	var local netip.Addr
	adminOptions := base
	adminOptions.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		conn, err := base.DialContext(ctx, network, endpoint)
		if err == nil {
			if tcp, ok := conn.LocalAddr().(*net.TCPAddr); ok {
				localMu.Lock()
				local = tcp.AddrPort().Addr().Unmap()
				localMu.Unlock()
			}
		}
		return conn, err
	}
	admin, err := control.Dial(ctx, adminOptions)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(admin)
	ttl := runningServiceTicketTTL(t, ctx, admin)

	started, err := mgrPeerMDS(ctx, controlDir, "mds-role-start", "start")
	finished := false
	defer func() {
		if finished {
			return
		}
		cleanup, stop := context.WithTimeout(context.Background(), 6*time.Minute)
		defer stop()
		receipt, err := mgrPeerMDS(cleanup, controlDir, "mds-role-finish-deferred", "finish")
		if err != nil || receipt.Error != "" || !receipt.Cleanup.Confirmed {
			t.Errorf("owned filesystem cleanup: %v %+v", err, receipt)
		}
	}()
	if err != nil || started.Error != "" || len(started.MDS) != 1 || started.FSCID == 0 {
		t.Fatalf("owned filesystem with one MDS: %v %+v", err, started)
	}
	stockGID := started.MDS[0].GID
	stock, _, ok := fsDump(t, ctx, controlDir, "mds-role-stock").find(stockGID)
	if !ok {
		t.Fatal("the stock MDS is not in the native FSMap")
	}
	t.Logf("owned filesystem %s (fscid %d), stock mds.%s GID %d %s, features %#x", started.Filesystem, started.FSCID, stock.Name, stockGID, stock.State, stock.Features)

	// Credentials: the stock MDS caps, one without mds caps, and a wrong
	// key for the first principal.
	name := fmt.Sprintf("gomds%d", time.Now().UnixNano()%1_000_000)
	capless := name + "x"
	keys := map[string]ceph.Key{}
	for entity, caps := range map[string][]string{
		"mds." + name:    {"mon", "allow profile mds", "osd", "allow rwx", "mds", "allow", "mgr", "allow profile mds"},
		"mds." + capless: {"mon", "allow r", "osd", "allow r", "mds", "allow", "mgr", "allow profile mds"},
	} {
		if keys[entity], err = testcluster.CreateKey(ctx, admin, base.ConnectionMode, entity, caps...); err != nil {
			t.Fatal("MDS credential", entity, err)
		}
		defer func() {
			cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
			defer stop()
			adminCommand(t, cleanup, admin, map[string]any{"prefix": "auth rm", "entity": entity})
		}()
	}

	// The MDS messenger's endpoint is the daemon's address vector.
	localMu.Lock()
	host := local
	localMu.Unlock()
	bound, err := net.Listen("tcp", net.JoinHostPort(host.String(), "0"))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(bound)
	var nonce [4]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		t.Fatal(err)
	}
	addresses := []ceph.Address{{Type: 2, Nonce: binary.LittleEndian.Uint32(nonce[:])&0x7fffffff | 1, Endpoint: bound.Addr().(*net.TCPAddr).AddrPort()}}
	var connsMu sync.Mutex
	var conns []net.Conn
	options := func(entity string) mds.Options {
		return mds.Options{
			Monitors: base.Monitors, Identity: entity, Key: keys[entity], ConnectionMode: base.ConnectionMode,
			ExpectedFSID: testcluster.DaemonFSID(base.ExpectedFSID), ServiceTicketTTL: ttl, Addresses: addresses,
			DialContext: func(ctx context.Context, network, endpoint string) (net.Conn, error) {
				conn, err := base.DialContext(ctx, network, endpoint)
				if err == nil {
					connsMu.Lock()
					conns = append(conns, conn)
					connsMu.Unlock()
				}
				return conn, err
			},
		}
	}

	mdsPhase(t, "reject_wrong_key", func() {
		// A wrong key is refused explicitly by the MON.
		wrong := make([]byte, 44)
		binary.LittleEndian.PutUint16(wrong, 2)
		binary.LittleEndian.PutUint16(wrong[10:], 32)
		if _, err := rand.Read(wrong[12:]); err != nil {
			t.Fatal(err)
		}
		wrongOptions := options("mds." + name)
		if wrongOptions.Key, err = ceph.ParseKey(base64.StdEncoding.EncodeToString(wrong)); err != nil {
			t.Fatal(err)
		}
		if d, err := mds.Dial(ctx, wrongOptions); err == nil {
			_ = d.Close()
			t.Fatal("wrong MDS key admitted")
		} else if rejection := (*ceph.AuthenticationError)(nil); !errors.As(err, &rejection) {
			t.Fatal("wrong MDS key was not an explicit MON refusal", err)
		} else {
			t.Logf("wrong key for mds.%s: MON refused method %d with code %d", name, rejection.Method, rejection.Code)
		}
	})
	fsid := admin.Snapshot().FSID
	var fsidBytes [16]byte
	if raw, err := hexUUID(fsid.String()); err != nil {
		t.Fatal(err)
	} else {
		fsidBytes = raw
	}
	version := mdsSysInfo(t, "")["ceph_version"]
	beaconBase := func(n string) cephmds.Beacon {
		return cephmds.Beacon{FSID: fsidBytes, Name: n, MDSFeatures: stock.Features,
			Compat:  cephmds.CompatSet{Compatible: nativeFeatureSet(t, stock.Compat.Compat), ReadOnlyCompatible: nativeFeatureSet(t, stock.Compat.ROCompat), Incompatible: nativeFeatureSet(t, stock.Compat.Incompat)},
			SysInfo: mdsSysInfo(t, addresses[0].Endpoint.String())}
	}

	mdsPhase(t, "ignore_capless_beacon", func() {
		// A key without mds caps authenticates, and its boot beacon is ignored.
		func() {
			d, err := mds.Dial(ctx, options("mds."+capless))
			if err != nil {
				t.Fatal("capless MDS key", err)
			}
			c := &mdsRoleConsumer{mdsRankConsumer: mdsRankConsumer{t: t, daemon: d, base: beaconBase(capless), state: mdsStateBoot}, replies: map[uint64]uint64{}, commands: map[uint64]cephmon.MonCommandReply{}, output: map[uint64][]byte{}}
			c.base.GlobalID = d.Identity().GlobalID
			run, stop := context.WithCancel(ctx)
			defer cleanuptest.Close(d)
			defer stop()
			go c.run(run)
			c.until(t, run, "a capless MON session", func() bool { return c.handle != nil })
			seq, err := c.sendCaplessBeacon(run)
			if err != nil {
				t.Fatal(err)
			}
			sleepUntil(t, run, time.Now().Add(8*time.Second))
			c.mu.Lock()
			replies, maps := len(c.replies), slices.ContainsFunc(c.maps, func(m mds.RoleMap) bool { return m.Self != nil })
			errs := slices.Clone(c.errors)
			c.mu.Unlock()
			if len(errs) != 0 {
				t.Fatal("capless beacon observation", errs)
			}
			dump := fsDump(t, ctx, controlDir, "mds-role-capless")
			if _, _, present := dump.find(d.Identity().GlobalID); replies != 0 || maps || present {
				t.Fatalf("a beacon without mds caps was not ignored: %d replies, own map entry %t, in fs dump %t", replies, maps, present)
			}
			t.Logf("mds.%s (GID %d, no mds caps): boot beacon seq %d unanswered, absent from FSMap epoch %d", capless, d.Identity().GlobalID, seq, dump.Epoch)
		}()
	})
	daemon, err := mds.Dial(ctx, options("mds."+name))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(daemon)
	identity := daemon.Identity()
	if identity.Entity != "mds."+name || identity.Name != name || identity.GlobalID == 0 || identity.FSID != fsid {
		t.Fatal("daemon identity", identity, fsid)
	}
	state := daemon.State()
	var services []string
	for _, ticket := range state.Tickets {
		services = append(services, ticket.Service)
	}
	if !slices.Equal(services, []string{"auth", "mon", "osd", "mds", "mgr"}) || state.MessengerName != mds.RankNone {
		t.Fatal("native MDS ticket set or messenger name", services, state.MessengerName)
	}
	gid := identity.GlobalID
	t.Logf("mds.%s admitted as MDS(-1), GID %d, MON features %#x", name, gid, state.Monitor.Features)
	keysBefore, err := daemon.WaitRotatingKeys(ctx, 0)
	if err != nil {
		t.Fatal("rotating MDS secrets", err)
	}

	// MDS messenger: `ceph tell mds.<name>` from libcephfs arrives on a
	// CLIENT session.
	var tellsMu sync.Mutex
	var tells []string
	messenger, err := daemon.Serve(mds.MessengerOptions{Listener: bound, ConnectionMode: base.ConnectionMode, HandshakeTimeout: 10 * time.Second,
		AuthorizeClient: func(_ context.Context, id mds.ClientIdentity) error {
			if !strings.HasPrefix(id.Entity, "client.") {
				return errors.New("only clients are expected")
			}
			return nil
		}})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(messenger)
	go func() {
		for {
			client, err := messenger.AcceptClient(ctx)
			if err != nil {
				return
			}
			go func() {
				for {
					in, err := client.Next(ctx)
					if err != nil {
						return
					}
					if in.Command != nil {
						tellsMu.Lock()
						tells = append(tells, fmt.Sprintf("%s %d %v", in.Identity.Entity, in.Generation, in.Command.Command))
						tellsMu.Unlock()
						_, _ = in.Command.Reply(ctx, 0, "", []byte("[]"))
					}
				}
			}()
		}
	}()

	consumer := &mdsRoleConsumer{mdsRankConsumer: mdsRankConsumer{t: t, daemon: daemon, base: beaconBase(name), state: mdsStateBoot}, replies: map[uint64]uint64{}, commands: map[uint64]cephmon.MonCommandReply{}, output: map[uint64][]byte{}}
	consumer.base.GlobalID = gid
	run, stopRun := context.WithCancel(ctx)
	defer stopRun()
	go consumer.run(run)
	go consumer.beacons(run)

	var dump nativeFSDump
	mdsPhase(t, "become_standby", func() {
		// Boot to standby, seen by the MON and by the daemon.
		dump = awaitFSDump(t, ctx, controlDir, "mds-role-standby", func(d nativeFSDump) bool {
			info, fs, ok := d.find(gid)
			return ok && fs == 0 && info.State == "up:standby"
		})
		info, _, _ := dump.find(gid)
		if info.Name != name || !sameNativeAddresses(info.Addrs.Addrvec, addresses) {
			t.Fatalf("native standby entry %+v, want the messenger address %v", info, addresses)
		}
		t.Logf("FSMap epoch %d: mds.%s GID %d up:standby at %v", dump.Epoch, name, gid, info.Addrs.Addrvec)
		consumer.until(t, ctx, "its standby entry", func() bool {
			self, null := consumer.lastSelf()
			return self != nil && !null && self.GID == gid && self.State == mdsStateStandby && self.Rank == -1
		})
		// The consumer now beacons in the standby state the MON published.
		standbySeq := consumer.beat(ctx, nil)
		if standbySeq == 0 {
			t.Fatal("standby beacon not sent")
		}
		consumer.until(t, ctx, "the reply to a standby beacon", func() bool { _, ok := consumer.replies[standbySeq]; return ok })
		t.Logf("standby beacon seq %d answered with the same seq", standbySeq)
	})
	mdsPhase(t, "ignore_foreign_fsid", func() {
		// A beacon with another FSID is ignored.
		consumer.mu.Lock()
		consumer.paused = true
		consumer.mu.Unlock()
		foreign := consumer.beat(ctx, func(b *cephmds.Beacon) { b.FSID[0] ^= 0xff })
		if foreign == 0 {
			t.Fatal("foreign-FSID beacon not sent")
		}
		after := consumer.beat(ctx, nil)
		consumer.until(t, ctx, "a reply after the foreign-FSID beacon", func() bool { _, ok := consumer.replies[after]; return ok })
		consumer.mu.Lock()
		_, answered := consumer.replies[foreign]
		consumer.paused = false
		consumer.mu.Unlock()
		if answered {
			t.Fatal("the MON answered a beacon with another FSID")
		}
		t.Logf("beacon seq %d with another FSID ignored; seq %d answered", foreign, after)
	})
	mdsPhase(t, "publish_metadata", func() {
		// The MGR loaded the boot sys_info as this daemon's metadata.
		for attempt := 1; ; attempt++ {
			status := mdsRole(t, ctx, controlDir, fmt.Sprintf("mds-role-status-%d", attempt), "fs-status")
			if status.Error == "" && bytes.Contains(status.Output, []byte(version)) && bytes.Contains(status.Output, []byte(name)) {
				t.Logf("fs status reports mds.%s with %q", name, version)
				break
			}
			if attempt == 30 {
				t.Fatalf("fs status never reported the daemon's metadata: %s %s", status.Error, status.Output)
			}
			time.Sleep(2 * time.Second)
		}
	})
	// MGR session: open until configured, then a report.
	consumer.until(t, ctx, "an available MgrMap", func() bool { return consumer.mgr != nil && consumer.mgr.Available })
	consumer.mu.Lock()
	mgrMap := *consumer.mgr
	consumer.mu.Unlock()
	var mgr mds.ManagerSession
	for attempt := 1; mgr == nil; attempt++ {
		s, err := daemon.DialManager(ctx, presence.ManagerDial{GlobalID: mgrMap.ActiveGlobalID, Addresses: mgrMap.ActiveAddresses})
		if err != nil {
			t.Fatal("MGR session", err)
		}
		if err := s.SendOpen(ctx, presence.ManagerOpen{}); err != nil {
			t.Fatal("MMgrOpen", err)
		}
		next, stop := context.WithTimeout(ctx, 10*time.Second)
		m, err := s.Next(next)
		stop()
		switch {
		case err == nil && m.MgrConfigure != nil:
			t.Logf("mgr.%s configured MGR session %d (attempt %d): period %v", mgrMap.ActiveName, s.Generation(), attempt, m.MgrConfigure.StatsPeriod)
			mgr = s
		case attempt < 10:
			t.Logf("MGR session %d attempt %d ended before MMgrConfigure (%v); a stock MGR closes a daemon whose metadata it has not loaded", s.Generation(), attempt, err)
			_ = s.Close()
			time.Sleep(2 * time.Second)
		default:
			t.Fatal("the MGR never configured the MDS session", m.Type, err)
		}
	}
	defer cleanuptest.Close(mgr)
	mdsPhase(t, "report_to_manager", func() {
		packed := func(values ...uint64) []byte {
			e, p := wire.Encoder{}, wire.Encoder{}
			for _, v := range values {
				p.U64(v)
			}
			e.Struct(1, 1, p.Data)
			return e.Data
		}
		if err := mgr.SendReport(ctx, cephmgr.MgrDaemonReport{DaemonName: name, Declare: []cephmgr.MgrPerfCounterType{{Path: "mds.gotest", Description: "test counter", Type: 2, Priority: 5}}, Packed: packed(7)}); err != nil {
			t.Fatal("MMgrReport", err)
		}
		time.Sleep(3 * time.Second)
		select {
		case <-mgr.Done():
			t.Fatal("the MGR closed the session after the report", mgr.Err())
		default:
		}
	})
	mdsPhase(t, "receive_tell", func() {
		// `ceph tell mds.<name>` through libcephfs.
		tell := mdsRole(t, ctx, controlDir, "mds-role-tell", "tell", name)
		tellsMu.Lock()
		received := slices.Clone(tells)
		tellsMu.Unlock()
		if tell.Error != "" || tell.Tell == nil || tell.Tell.Return != 0 || tell.Tell.Output != "[]" || len(received) != 1 || !strings.Contains(received[0], "session ls") || !strings.HasPrefix(received[0], "client.admin ") {
			t.Fatalf("tell through libcephfs: %+v %+v, messenger received %v", tell, tell.Tell, received)
		}
		t.Logf("libcephfs mds_command reached the messenger: %s", received[0])
	})
	var h *mds.MonitorSession
	mdsPhase(t, "query_monitor", func() {
		// MRemoveSnaps for a pool that does not exist, and a MON command.
		consumer.mu.Lock()
		h = consumer.handle
		consumer.mu.Unlock()
		snaps := cephmds.RemoveSnaps{Snaps: map[int32][]uint64{math.MaxInt32 - 7: {9, 4}}}
		if err := h.SendRemoveSnaps(ctx, snaps); err != nil {
			t.Fatal(err)
		}
		if err := h.SendCommand(ctx, 77, []string{`{"prefix":"fsid"}`}, nil); err != nil {
			t.Fatal(err)
		}
		low := fsDump(t, ctx, controlDir, "mds-role-version-before").Epoch
		if err := h.QueryMapVersion(ctx, 78, "fsmap"); err != nil {
			t.Fatal(err)
		}
		consumer.until(t, ctx, "the MRemoveSnaps, version and command replies", func() bool {
			_, command := consumer.commands[77]
			return len(consumer.snaps) != 0 && command && consumer.version != nil
		})
		consumer.mu.Lock()
		fsVersion := *consumer.version
		snapReply, commandReply, commandOutput := consumer.snaps[0], consumer.commands[77], string(consumer.output[77])
		consumer.mu.Unlock()
		checkDaemonRange(t, "fsmap", fsVersion, low, fsDump(t, ctx, controlDir, "mds-role-version-after").Epoch)
		if !slices.Equal(snapReply.Snaps[math.MaxInt32-7], []uint64{9, 4}) || len(snapReply.Snaps) != 1 || commandReply.Result != 0 || !strings.Contains(commandOutput, fsid.String()) {
			t.Fatalf("MON replies: snaps %+v, command %+v %q", snapReply, commandReply, commandOutput)
		}
	})
	mdsPhase(t, "renew_tickets", func() {
		// Renewal: tickets renewed in session and rotating secrets refreshed
		// while the daemon stays a standby.
		renewed := time.Now().Add(3*ttl + time.Minute)
		for daemon.State().Renewals == 0 {
			if !pollAgain(renewed, time.Second) {
				break
			}
		}
		keysAfter, err := daemon.WaitRotatingKeys(ctx, keysBefore.Generation)
		if s := daemon.State(); err != nil || s.Renewals == 0 || s.Err != nil {
			t.Fatal("ticket renewal or rotating refresh", s.Renewals, err, s.Err)
		}
		beforeRenewal := consumer.beat(ctx, nil)
		consumer.until(t, ctx, "a beacon reply after renewal", func() bool { _, ok := consumer.replies[beforeRenewal]; return ok })
		t.Logf("renewals %d, rotating generation %d -> %d (max version %d)", daemon.State().Renewals, keysBefore.Generation, keysAfter.Generation, keysAfter.MaxVersion)
	})
	mdsPhase(t, "replace_monitor_connection", func() {
		// Connection loss: close the MON connection under the daemon.
		firstSession := daemon.State().Monitor.Generation
		connsMu.Lock()
		for _, conn := range conns {
			_ = conn.Close()
		}
		connsMu.Unlock()
		consumer.until(t, ctx, "a reply on the replacement MON session", func() bool {
			for _, generation := range consumer.replies {
				if generation > firstSession {
					return true
				}
			}
			return false
		})
		if daemon.Identity().GlobalID != gid || daemon.State().Err != nil {
			t.Fatal("reconnection changed the daemon", daemon.Identity(), daemon.State().Err)
		}
		awaitFSDump(t, ctx, controlDir, "mds-role-reconnected", func(d nativeFSDump) bool {
			info, fs, ok := d.find(gid)
			return ok && fs == 0 && info.State == "up:standby"
		})
		t.Logf("MON session %d replaced by %d under GID %d; still up:standby", firstSession, daemon.State().Monitor.Generation, gid)
	})
	mdsPhase(t, "take_rank_zero", func() {
		// Rank identity: the MON assigns rank 0 to the Go GID.
		if r := mdsRole(t, ctx, controlDir, "mds-role-fail-stock", "fail", strconv.FormatUint(stockGID, 10)); r.Error != "" {
			t.Fatal("fail the stock MDS", r.Error)
		}
		var ranked mds.RoleMap
		consumer.until(t, ctx, "rank 0", func() bool {
			for _, m := range consumer.maps {
				if m.Self != nil && m.Self.GID == gid && m.Self.Rank == 0 {
					ranked = m
					return true
				}
			}
			return false
		})
		if ranked.Self.State != mdsStateReplay || ranked.Update.Map.Name != started.Filesystem || ranked.NullEpoch {
			t.Fatalf("rank assignment %+v in %q epoch %d", *ranked.Self, ranked.Update.Map.Name, ranked.Update.Epoch)
		}
		t.Logf("MDSMap %s epoch %d: GID %d rank %d state %d incarnation %d", ranked.Update.Map.Name, ranked.Update.Epoch, gid, ranked.Self.Rank, ranked.Self.State, ranked.Self.Incarnation)
		if err := daemon.SetMessengerName(0); err != nil {
			t.Fatal(err)
		}
		consumer.mu.Lock()
		h = consumer.handle
		consumer.mu.Unlock()
		if err := h.SendLoadTargets(ctx, cephmds.LoadTargets{GlobalID: gid, Targets: []int32{0}}); err != nil {
			t.Fatal(err)
		}
		dump = awaitFSDump(t, ctx, controlDir, "mds-role-ranked", func(d nativeFSDump) bool {
			info, fs, ok := d.find(gid)
			return ok && fs == started.FSCID && info.Rank == 0 && info.State == "up:replay" && slices.Equal(info.ExportTargets, []int{0})
		})
		t.Logf("FSMap epoch %d: GID %d rank 0 up:replay in filesystem %d, export_targets [0]", dump.Epoch, gid, started.FSCID)
	})
	mdsPhase(t, "restore_stock_rank", func() {
		// The Go GID is failed; a non-boot beacon from it is then answered with
		// the null map.
		if r := mdsRole(t, ctx, controlDir, "mds-role-fail-go", "fail", strconv.FormatUint(gid, 10)); r.Error != "" {
			t.Fatal("fail the Go MDS", r.Error)
		}
		consumer.until(t, ctx, "the null MDSMap of the largest epoch", func() bool {
			return slices.ContainsFunc(consumer.maps, func(m mds.RoleMap) bool {
				return m.NullEpoch && m.Update.Epoch == math.MaxUint32 && m.Self == nil
			})
		})
		t.Log("the MON answered the failed GID's beacon with the null MDSMap")
		stopRun()
		if restored := mdsRole(t, ctx, controlDir, "mds-role-restore", "restore"); restored.Error != "" {
			t.Fatal("the stock MDS did not take rank 0 back", restored.Error)
		} else {
			t.Logf("stock MDS active again: %v", restored.Active)
		}
		if s := daemon.State(); s.Err != nil {
			t.Fatal("daemon ended", s.Err)
		}
		_ = daemon.Close()

		finish, err := mgrPeerMDS(ctx, controlDir, "mds-role-finish", "finish")
		finished = true
		if err != nil || finish.Error != "" || !finish.Cleanup.Confirmed {
			t.Fatalf("owned filesystem cleanup: %v %+v", err, finish)
		}
		t.Logf("cleanup: filesystem and pools removed, pool deletion %q, %d MDS container(s) gone", finish.Cleanup.PoolDeletionAfter, finish.Cleanup.Containers)
	})
}

// hexUUID parses the canonical FSID text into its 16 bytes.
func hexUUID(s string) ([16]byte, error) {
	var out [16]byte
	clean := strings.ReplaceAll(s, "-", "")
	if len(clean) != 32 {
		return out, fmt.Errorf("invalid FSID %q", s)
	}
	for i := range out {
		v, err := strconv.ParseUint(clean[2*i:2*i+2], 16, 8)
		if err != nil {
			return out, err
		}
		out[i] = byte(v)
	}
	return out, nil
}

// The consumer advertises the version of the stock rank whose feature set
// it uses. That rank starts after the initial fixture inventory.
func mdsSysInfo(t testing.TB, address string) map[string]string {
	t.Helper()
	r := testcluster.ReleaseOf(t, "mds")
	return map[string]string{"hostname": "gotest", "ceph_version": "ceph version " + r.Version + " (gotest) " + r.Family + " (stable)", "ceph_version_short": r.Version, "ceph_release": r.Family, "addr": address}
}
