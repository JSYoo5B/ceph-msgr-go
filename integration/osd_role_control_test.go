package integration_test

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/cephmsgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/internal/wire"
)

// osdRoleAdmitted asks the fixture whether this run admits the
// osd-role-control capability (integration/fixture/osd_role_control.go).
func osdRoleAdmitted(t *testing.T, ctx context.Context, control string) bool {
	t.Helper()
	if err := testcluster.RequestControl(ctx, control, "osd-role-admission", "osd-role-admission-completed", "osd-role"); err != nil {
		t.Fatal("OSD role admission:", err)
	}
	data, err := os.ReadFile(filepath.Join(control, "osd-role-admission.json"))
	var answer struct {
		Label    string `json:"label"`
		Admitted bool   `json:"admitted"`
	}
	if err != nil || json.Unmarshal(data, &answer) != nil || answer.Label != "osd-role" {
		t.Fatal("OSD role admission receipt:", err, string(data))
	}
	return answer.Admitted
}

// nativeOSDRoleEntry is one OSD of the native `osd dump --format json`.
type nativeOSDRoleEntry struct {
	OSD     int                                  `json:"osd"`
	UUID    string                               `json:"uuid"`
	Up      int                                  `json:"up"`
	UpFrom  uint32                               `json:"up_from"`
	UpThru  uint32                               `json:"up_thru"`
	DownAt  uint32                               `json:"down_at"`
	Public  struct{ Addrvec []nativeMgrAddress } `json:"public_addrs"`
	Cluster struct{ Addrvec []nativeMgrAddress } `json:"cluster_addrs"`
	HBBack  struct{ Addrvec []nativeMgrAddress } `json:"heartbeat_back_addrs"`
	HBFront struct{ Addrvec []nativeMgrAddress } `json:"heartbeat_front_addrs"`
}

type nativeOSDRoleDump struct {
	Epoch uint32               `json:"epoch"`
	FSID  string               `json:"fsid"`
	OSDs  []nativeOSDRoleEntry `json:"osds"`
	XInfo []struct {
		OSD      int    `json:"osd"`
		Features uint64 `json:"features"`
	} `json:"osd_xinfo"`
}

func osdRoleDump(t *testing.T, ctx context.Context, admin *cephmsgr.Client) nativeOSDRoleDump {
	t.Helper()
	var dump nativeOSDRoleDump
	if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "osd dump", "format": "json"}), &dump); err != nil {
		t.Fatal("native osd dump", err)
	}
	return dump
}

func (d nativeOSDRoleDump) osd(id int) (nativeOSDRoleEntry, bool) {
	i := slices.IndexFunc(d.OSDs, func(e nativeOSDRoleEntry) bool { return e.OSD == id })
	if i < 0 {
		return nativeOSDRoleEntry{}, false
	}
	return d.OSDs[i], true
}

// osdRoleUntil polls the native OSD map once per second until ok holds or
// the bound passes.
func osdRoleUntil(t *testing.T, ctx context.Context, admin *cephmsgr.Client, bound time.Duration, what string, ok func(nativeOSDRoleDump) bool) nativeOSDRoleDump {
	t.Helper()
	deadline := time.Now().Add(bound)
	for {
		dump := osdRoleDump(t, ctx, admin)
		if ok(dump) {
			return dump
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: not seen within %v (native map epoch %d)", what, bound, dump.Epoch)
		}
		select {
		case <-ctx.Done():
			t.Fatal(what, ctx.Err())
		case <-time.After(time.Second):
		}
	}
}

func nativeOSDAddresses(t *testing.T, native []nativeMgrAddress) []cephmsgr.OSDAddress {
	t.Helper()
	var out []cephmsgr.OSDAddress
	for _, a := range native {
		endpoint, err := netip.ParseAddrPort(a.Addr)
		kind := map[string]uint32{"v1": 1, "v2": 2}[a.Type]
		if err != nil || kind == 0 {
			t.Fatal("native address", a, err)
		}
		out = append(out, cephmsgr.OSDAddress{Type: kind, Nonce: a.Nonce, Endpoint: endpoint})
	}
	return out
}

func sameOSDAddresses(native []nativeMgrAddress, addresses []cephmsgr.OSDAddress) bool {
	if len(native) != len(addresses) {
		return false
	}
	for i, a := range addresses {
		kind := map[uint32]string{1: "v1", 2: "v2"}[a.Type]
		if native[i].Type != kind || native[i].Addr != a.Endpoint.String() || native[i].Nonce != a.Nonce {
			return false
		}
	}
	return true
}

// encodeTestSuperblock is the consumer's OSDSuperblock 11/5
// (ceph/ceph/blob/v20.2.4/src/osd/osd_types.cc OSDSuperblock::encode) for a
// fresh OSD: empty compat sets and map ranges.
func encodeTestSuperblock(fsid, osdFSID [16]byte, whoami int32, epoch uint32) []byte {
	e := wire.Encoder{}
	e.Raw(fsid[:])
	e.U32(uint32(whoami))
	e.U32(epoch)
	e.U32(0) // oldest_map
	e.U32(0) // newest_map
	e.U64(0) // weight, a double
	for range 3 {
		e.U64(1) // FeatureSet mask
		e.U32(0) // no names
	}
	e.U32(0) // clean_thru
	e.U32(0) // mounted
	e.Raw(osdFSID[:])
	e.U32(0) // last_epoch_marked_full
	e.U32(0) // pool_last_epoch_marked_full
	e.U32(0) // purged_snaps_last
	e.U32(0)
	e.U32(0) // last_purged_snaps_scrub
	e.U32(0) // cluster_osdmap_trim_lower_bound
	e.U32(0) // mapc
	out := wire.Encoder{}
	out.Struct(11, 5, e.Data)
	return out.Data
}

func parseUUID(t *testing.T, text string) [16]byte {
	t.Helper()
	var out [16]byte
	clean := ""
	for _, r := range text {
		if r != '-' {
			clean += string(r)
		}
	}
	raw, err := hex.DecodeString(clean)
	if err != nil || len(raw) != 16 {
		t.Fatal("UUID", text, err)
	}
	copy(out[:], raw)
	return out
}

// heartbeatServer answers every PING on the accepted sessions of one
// channel with PING_REPLY, as a stock OSD does, and records what it saw.
type heartbeatServer struct {
	mu       sync.Mutex
	channel  cephmsgr.OSDHeartbeatChannel
	sessions []cephmsgr.OSDHeartbeatIdentity
	pings    int
	ended    []error
	changed  chan struct{}
	epoch    func() uint32
	fsid     [16]byte
	upFrom   func() uint32
	start    time.Time
}

func (h *heartbeatServer) signal() { close(h.changed); h.changed = make(chan struct{}) } // mu held

func (h *heartbeatServer) serve(ctx context.Context, l *cephmsgr.OSDHeartbeatListener) {
	for {
		s, err := l.Accept(ctx)
		if err != nil {
			return
		}
		h.mu.Lock()
		h.sessions = append(h.sessions, s.Identity())
		h.signal()
		h.mu.Unlock()
		go func() {
			for {
				m, err := s.Next(ctx)
				if err != nil {
					h.mu.Lock()
					h.ended = append(h.ended, err)
					h.signal()
					h.mu.Unlock()
					return
				}
				if m.Ping == nil || m.Ping.Op != cephmsgr.OSDPingOpPing {
					continue
				}
				reply := cephmsgr.OSDPing{FSID: h.fsid, MapEpoch: h.epoch(), Op: cephmsgr.OSDPingOpReply, PingStamp: m.Ping.PingStamp,
					UpFrom: h.upFrom(), MonoPingStamp: m.Ping.MonoPingStamp, MonoSendStamp: cephmsgr.OSDPingSpan{Seconds: int32(time.Since(h.start) / time.Second), Nanoseconds: int32(time.Since(h.start) % time.Second)},
					DeltaUB: &cephmsgr.OSDPingSpan{}, Padding: cephmsgr.OSDHeartbeatPadding(2000)}
				if err := s.SendPing(ctx, reply); err != nil {
					continue
				}
				h.mu.Lock()
				h.pings++
				h.signal()
				h.mu.Unlock()
			}
		}()
	}
}

// until returns once ok holds under h.mu or the bound passes.
func (h *heartbeatServer) until(t *testing.T, bound time.Duration, what string, ok func() bool) {
	t.Helper()
	timer := time.NewTimer(bound)
	defer timer.Stop()
	for {
		h.mu.Lock()
		done, changed := ok(), h.changed
		h.mu.Unlock()
		if done {
			return
		}
		select {
		case <-changed:
		case <-timer.C:
			t.Fatalf("%s channel: %s not seen within %v", h.channel, what, bound)
		}
	}
}

// monitorLog drains the OSD role's MON session handles, keeping the newest
// OSDMap epoch, the latest MgrMap and the MOSDMarkMeDown echoes.
type monitorLog struct {
	mu      sync.Mutex
	changed chan struct{}
	newest  uint32
	mgr     *cephmsgr.ManagerMap
	echoes  []cephmsgr.OSDMarkMeDown
	types   map[uint16]int
}

func (l *monitorLog) drain(ctx context.Context, daemon *cephmsgr.OSDDaemon) {
	for {
		m, err := daemon.Monitor(ctx)
		if err != nil {
			return
		}
		for {
			in, err := m.Next(ctx)
			if err != nil {
				break
			}
			l.mu.Lock()
			l.types[in.Type]++
			if in.OSDMap != nil && in.OSDMap.NewestMap > l.newest {
				l.newest = in.OSDMap.NewestMap
			}
			if in.MgrMap != nil {
				l.mgr = in.MgrMap
			}
			if in.MarkMeDown != nil {
				l.echoes = append(l.echoes, *in.MarkMeDown)
			}
			close(l.changed)
			l.changed = make(chan struct{})
			l.mu.Unlock()
		}
		if ctx.Err() != nil {
			return
		}
	}
}

func (l *monitorLog) until(t *testing.T, bound time.Duration, what string, ok func() bool) {
	t.Helper()
	timer := time.NewTimer(bound)
	defer timer.Stop()
	for {
		l.mu.Lock()
		done, changed := ok(), l.changed
		l.mu.Unlock()
		if done {
			return
		}
		select {
		case <-changed:
		case <-timer.C:
			t.Fatalf("MON session: %s not seen within %v", what, bound)
		}
	}
}

func (l *monitorLog) epoch() uint32 { l.mu.Lock(); defer l.mu.Unlock(); return l.newest }

// pingOSD sends one PING on s and returns the following messages until one
// answers stamp, bounded by bound.
func pingOSD(t *testing.T, ctx context.Context, s *cephmsgr.OSDHeartbeatSession, ping cephmsgr.OSDPing, follow int) []cephmsgr.OSDPing {
	t.Helper()
	if err := s.SendPing(ctx, ping); err != nil {
		t.Fatal("ping", err)
	}
	var out []cephmsgr.OSDPing
	for len(out) < follow {
		wait, cancel := context.WithTimeout(ctx, 30*time.Second)
		m, err := s.Next(wait)
		cancel()
		if err != nil {
			t.Fatalf("after ping %v: %v (received %v)", ping.PingStamp, err, out)
		}
		if m.Ping != nil {
			out = append(out, *m.Ping)
		}
	}
	return out
}

// TestCephOSDRoleControlIntegration runs a Go OSD daemon (DialOSDDaemon) for
// an extra OSD identity on the disposable one-OSD fixture and correlates
// every step with the native cluster and the stock osd.0 and MGR.
//
// Identity and boot. The test creates osd.<id> with `osd new` (a fresh
// UUID) and an osd.<id> key with the stock OSD caps (mon and mgr "allow
// profile osd", osd "allow *"), and binds four listeners on the host
// address the fixture's daemons reach: public and cluster endpoints, which
// accept and drop connections, and back and front heartbeat listeners
// (ListenHeartbeat). The daemon authenticates as osd.<id>, presents the
// public address vector, subscribes to osdmap, mgrmap and osd_pg_creates and
// receives MOSDMap 4/3 batches, decoded. Its MOSDBoot carries a superblock
// for the cluster FSID and the OSD's UUID, the cluster and heartbeat
// address vectors, the epoch it holds as Paxos version and osd.0's own
// feature bits; the native map must then show osd.<id> up with exactly the
// four Go address vectors (the public one taken from the session, as
// preprocess_boot takes it). MOSDAlive with the held epoch must raise the
// native up_thru to it.
//
// Heartbeat with the stock osd.0. Once osd.<id> is up, the stock osd.0
// selects it as a heartbeat peer and connects to the advertised back and
// front addresses: each listener must publish a session whose CLIENT_IDENT
// numeric name is 0, whose ticket is osd.0's (IdentityBound), and whose
// target and local endpoint are that listener's own advertised address,
// so the back session arrived at hb_back_addrs and the front one at
// hb_front_addrs; the test answers every PING with PING_REPLY. In the
// other direction the daemon dials osd.0's native heartbeat_back_addrs and
// heartbeat_front_addrs with its OSD service authorizer, which osd.0's
// native verifier admits; a PING on each is answered by PING_REPLY that
// echoes its stamps. On the back session a PING with another FSID followed
// by a good one yields the reply to the good one first, so osd.0 dropped
// the first (handle_osd_ping's FSID check).
//
// MGR. Before boot an MMgrOpen on a MGR session to the active MGR of the
// subscribed MgrMap is answered with MMgrConfigure and the session is then
// ended by the MGR, which has no metadata for the OSD
// (DaemonServer::handle_open). After boot an open is answered the same way
// and the session stays up while an MMgrReport without counters is sent.
//
// Down, expiry and cleanup. MOSDMarkMeDown with request_ack is echoed back,
// decoded, and the native map shows osd.<id> down; osd.0 then drops its
// heartbeat sessions, which both listeners report as ended sessions, and
// a PING carrying an epoch before the down epoch is answered with
// PING_REPLY and YOU_DIED. Closing the daemon closes its listeners and
// sessions; the identity is purged and must be gone from the native map.
//
// Not verified here: MOSDFailure, MOSDBeacon, MOSDFull, MOSDPGTemp and
// the other control messages beyond their native codec vectors
// (internal/msgr/testdata/osd-role-native-provenance.json), MPGStats, the
// MON's boot refusals, a separate cluster network (the fixture runs one
// network, so back and front are told apart by endpoint, not network),
// IPv6, and service ticket expiry on a live heartbeat session.
//
// Pinned sources: ceph/ceph/blob/v20.2.4/src/mon/OSDMonitor.cc
// (preprocess_boot, prepare_alive, preprocess_mark_me_down),
// ceph/ceph/blob/v20.2.4/src/osd/OSD.cc (handle_osd_ping,
// maybe_update_heartbeat_peers), ceph/ceph/blob/v20.2.4/src/mgr/DaemonServer.cc
// (handle_open).
//
//scenario:row osd-role.aes256k.ip4.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-osdrolecontrol key=aes256k service=aes256k family=4 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 capabilities=osd-role-control
//scenario:row osd-role.aes.ip4.crc.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-osdrolecontrol key=aes service=aes mode=crc family=4 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 capabilities=osd-role-control
//scenario:covers Messenger/CephX
//scenario:covers Daemon-to-daemon
//fixture:isolated creates, boots, marks down and purges an extra OSD identity that the stock osd.0 heartbeats
func TestCephOSDRoleControlIntegration(t *testing.T) {
	control := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if control == "" || os.Getenv("CEPH_MSGR_TEST_OSD") != "1" {
		t.Skip("requires the disposable one-OSD fixture")
	}
	requireUsableFixture(t, control)
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()
	if !osdRoleAdmitted(t, ctx, control) {
		t.Skip("creating and booting an extra OSD identity requires this test alone with fixture capability osd-role-control")
	}
	base := integrationOptions(t)
	admin, err := cephmsgr.Dial(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	ttl := runningServiceTicketTTL(t, ctx, admin)
	before := osdRoleDump(t, ctx, admin)
	fsid := parseUUID(t, before.FSID)
	stock, ok := before.osd(0)
	if !ok || stock.Up != 1 {
		t.Fatal("the stock osd.0 is not up", before.OSDs)
	}
	xinfo := slices.IndexFunc(before.XInfo, func(x struct {
		OSD      int    `json:"osd"`
		Features uint64 `json:"features"`
	}) bool {
		return x.OSD == 0
	})
	if xinfo < 0 || before.XInfo[xinfo].Features == 0 {
		t.Fatal("osd.0 features are not in the native map")
	}
	osdFeatures := before.XInfo[xinfo].Features

	// The identity.
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		t.Fatal(err)
	}
	raw[6], raw[8] = raw[6]&0x0f|0x40, raw[8]&0x3f|0x80
	uuid := fmt.Sprintf("%x-%x-%x-%x-%x", raw[0:4], raw[4:6], raw[6:8], raw[8:10], raw[10:16])
	var created struct {
		ID int `json:"osdid"`
	}
	if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "osd new", "uuid": uuid, "format": "json"}), &created); err != nil || created.ID <= 0 {
		t.Fatal("osd new", err, created)
	}
	id := created.ID
	entity := "osd." + strconv.Itoa(id)
	t.Logf("created %s with UUID %s", entity, uuid)
	purged := false
	purge := func() {
		if purged {
			return
		}
		purged = true
		cleanup, stop := context.WithTimeout(context.Background(), 90*time.Second)
		defer stop()
		if dump := osdRoleDump(t, cleanup, admin); func() bool { e, ok := dump.osd(id); return ok && e.Up == 1 }() {
			adminCommand(t, cleanup, admin, map[string]any{"prefix": "osd down", "ids": []string{strconv.Itoa(id)}})
		}
		// `osd purge` is a MGR command that forwards the MON's hidden
		// `osd purge-actual` (mon/MonCommands.h); the fixture's admin
		// session talks to the MON.
		adminCommand(t, cleanup, admin, map[string]any{"prefix": "osd purge-actual", "id": id, "yes_i_really_mean_it": true})
		if _, ok := osdRoleDump(t, cleanup, admin).osd(id); ok {
			t.Errorf("%s is still in the native map after purge", entity)
		}
	}
	defer purge()
	var keyring []struct {
		Key string `json:"key"`
	}
	if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "auth get-or-create", "entity": entity, "caps": []string{"mon", "allow profile osd", "mgr", "allow profile osd", "osd", "allow *"}, "format": "json"}), &keyring); err != nil || len(keyring) != 1 {
		t.Fatal("OSD credential", err)
	}
	key, err := cephmsgr.ParseKey(keyring[0].Key)
	if err != nil {
		t.Fatal(err)
	}

	// The host address the fixture reaches, from the MON connection.
	var localMu sync.Mutex
	var host netip.Addr
	dial := func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		conn, err := base.DialContext(ctx, network, endpoint)
		if err == nil {
			if tcp, ok := conn.LocalAddr().(*net.TCPAddr); ok {
				localMu.Lock()
				if !host.IsValid() {
					host = tcp.AddrPort().Addr().Unmap()
				}
				localMu.Unlock()
			}
		}
		return conn, err
	}
	probe, err := dial(ctx, "tcp", base.Monitors[0])
	if err != nil {
		t.Fatal("reach a MON", err)
	}
	probe.Close()
	localMu.Lock()
	address := host
	localMu.Unlock()
	var nonceBytes [4]byte
	if _, err := rand.Read(nonceBytes[:]); err != nil {
		t.Fatal(err)
	}
	nonce := binary.LittleEndian.Uint32(nonceBytes[:])&0x7fffffff | 1
	bind := func(name string) (net.Listener, cephmsgr.OSDAddress) {
		l, err := net.Listen("tcp4", net.JoinHostPort(address.String(), "0"))
		if err != nil {
			t.Fatal(name, err)
		}
		return l, cephmsgr.OSDAddress{Type: 2, Nonce: nonce, Endpoint: netip.AddrPortFrom(address, uint16(l.Addr().(*net.TCPAddr).Port))}
	}
	var dropped sync.WaitGroup
	dropAll := func(l net.Listener) {
		dropped.Add(1)
		go func() {
			defer dropped.Done()
			for {
				conn, err := l.Accept()
				if err != nil {
					return
				}
				conn.Close()
			}
		}()
	}
	publicListener, public := bind("public")
	defer publicListener.Close()
	dropAll(publicListener)
	clusterListener, cluster := bind("cluster")
	defer clusterListener.Close()
	dropAll(clusterListener)
	backListener, back := bind("heartbeat back")
	frontListener, front := bind("heartbeat front")
	t.Logf("Go endpoints: public %v cluster %v back %v front %v", public, cluster, back, front)

	daemon, err := cephmsgr.DialOSDDaemon(ctx, cephmsgr.OSDDaemonOptions{
		Monitors: base.Monitors, Identity: entity, Key: key, ConnectionMode: base.ConnectionMode,
		ExpectedFSID: base.ExpectedFSID, Hostname: "go-osd-role", PublicAddresses: []cephmsgr.OSDAddress{public},
		ServiceTicketTTL: ttl, DialContext: dial,
	})
	if err != nil {
		backListener.Close()
		frontListener.Close()
		t.Fatal(err)
	}
	closed := false
	closeDaemon := func() {
		if !closed {
			closed = true
			daemon.Close()
		}
	}
	defer closeDaemon()
	if got := daemon.Identity(); got.Entity != entity || got.ID != int32(id) || got.FSID != before.FSID {
		t.Fatal("daemon identity", got)
	}
	if _, err := daemon.WaitRotatingKeys(ctx, 0); err != nil {
		t.Fatal("rotating OSD secrets", err)
	}
	log := &monitorLog{changed: make(chan struct{}), types: map[uint16]int{}}
	drainCtx, stopDrain := context.WithCancel(ctx)
	defer stopDrain()
	go log.drain(drainCtx, daemon)
	monitor, err := daemon.Monitor(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := monitor.Subscribe(ctx, []cephmsgr.MonSubscribeItem{{What: "osdmap", Start: 1}, {What: "mgrmap"}, {What: "osd_pg_creates"}}); err != nil {
		t.Fatal(err)
	}
	log.until(t, time.Minute, "an OSDMap and a MgrMap", func() bool { return log.newest >= before.Epoch && log.mgr != nil && log.mgr.Available })
	log.mu.Lock()
	types := maps.Clone(log.types)
	log.mu.Unlock()
	t.Logf("MON session generation %d features %#x; OSDMap epoch %d; message types %v", monitor.Generation(), monitor.Features(), log.epoch(), types)

	// Heartbeat listeners.
	start := time.Now()
	var upFromValue uint32
	var upMu sync.Mutex
	upFromCached := func() uint32 { upMu.Lock(); defer upMu.Unlock(); return upFromValue }
	servers := map[cephmsgr.OSDHeartbeatChannel]*heartbeatServer{}
	listeners := map[cephmsgr.OSDHeartbeatChannel]*cephmsgr.OSDHeartbeatListener{}
	for channel, bound := range map[cephmsgr.OSDHeartbeatChannel]struct {
		l net.Listener
		a cephmsgr.OSDAddress
	}{cephmsgr.OSDHeartbeatBack: {backListener, back}, cephmsgr.OSDHeartbeatFront: {frontListener, front}} {
		l, err := daemon.ListenHeartbeat(cephmsgr.OSDHeartbeatListenerOptions{
			Listener: bound.l, Channel: channel, Addresses: []cephmsgr.OSDAddress{bound.a}, ConnectionMode: base.ConnectionMode,
			Authorize: func(_ context.Context, peer cephmsgr.OSDHeartbeatIdentity) error {
				if peer.Entity != "osd.0" || peer.PeerID != 0 || !peer.IdentityBound {
					return errors.New("only the stock osd.0 is expected")
				}
				return nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		listeners[channel] = l
		h := &heartbeatServer{channel: channel, changed: make(chan struct{}), epoch: log.epoch, fsid: fsid, upFrom: upFromCached, start: start}
		servers[channel] = h
		go h.serve(ctx, l)
	}

	// The MGR before boot: configure, then the MGR ends the session.
	log.mu.Lock()
	mgrMap := *log.mgr
	log.mu.Unlock()
	early, err := daemon.DialManager(ctx, mgrMap.ActiveGlobalID, mgrMap.ActiveAddresses)
	if err != nil {
		t.Fatal("MGR session before boot", err)
	}
	if err := early.SendOpen(ctx, nil, nil); err != nil {
		t.Fatal(err)
	}
	wait, stop := context.WithTimeout(ctx, 30*time.Second)
	first, err := early.Next(wait)
	if err != nil || first.MgrConfigure == nil {
		stop()
		t.Fatal("MGR answer to an open before boot", first, err)
	}
	if _, err := early.Next(wait); !errors.Is(err, cephmsgr.ErrOSDPeerExpired) {
		stop()
		t.Fatal("MGR kept an OSD session without metadata", err)
	}
	stop()
	t.Logf("MGR %d before boot: MMgrConfigure (stats period %v), then the session ended", mgrMap.ActiveGlobalID, first.MgrConfigure.StatsPeriod)

	// Boot.
	held := log.epoch()
	boot := cephmsgr.OSDBoot{PaxosVersion: uint64(held), Superblock: encodeTestSuperblock(fsid, parseUUID(t, uuid), int32(id), held),
		HBBackAddrs: []cephmsgr.OSDAddress{back}, ClusterAddrs: []cephmsgr.OSDAddress{cluster}, HBFrontAddrs: []cephmsgr.OSDAddress{front},
		Metadata: map[string]string{"hostname": "go-osd-role", "osd_objectstore": "memstore"}, OSDFeatures: osdFeatures}
	if err := monitor.SendBoot(ctx, boot); err != nil {
		t.Fatal("boot", err)
	}
	up := osdRoleUntil(t, ctx, admin, 90*time.Second, entity+" up", func(d nativeOSDRoleDump) bool { e, ok := d.osd(id); return ok && e.Up == 1 })
	self, _ := up.osd(id)
	if self.UUID != uuid || !sameOSDAddresses(self.Public.Addrvec, []cephmsgr.OSDAddress{public}) || !sameOSDAddresses(self.Cluster.Addrvec, []cephmsgr.OSDAddress{cluster}) ||
		!sameOSDAddresses(self.HBBack.Addrvec, []cephmsgr.OSDAddress{back}) || !sameOSDAddresses(self.HBFront.Addrvec, []cephmsgr.OSDAddress{front}) {
		t.Fatalf("native map entry of %s: %+v", entity, self)
	}
	upMu.Lock()
	upFromValue = self.UpFrom
	upMu.Unlock()
	log.until(t, time.Minute, "the OSDMap that has the OSD up", func() bool { return log.newest >= self.UpFrom })
	t.Logf("%s up from epoch %d with the Go address vectors; the session holds epoch %d", entity, self.UpFrom, log.epoch())
	if err := monitor.SendAlive(ctx, cephmsgr.OSDAlive{PaxosVersion: uint64(log.epoch()), Want: log.epoch()}); err != nil {
		t.Fatal("alive", err)
	}
	want := log.epoch()
	osdRoleUntil(t, ctx, admin, 60*time.Second, entity+" up_thru", func(d nativeOSDRoleDump) bool { e, _ := d.osd(id); return e.UpThru >= want })

	// The stock osd.0 heartbeats the Go endpoints.
	for channel, h := range servers {
		advertised := map[cephmsgr.OSDHeartbeatChannel]cephmsgr.OSDAddress{cephmsgr.OSDHeartbeatBack: back, cephmsgr.OSDHeartbeatFront: front}[channel]
		h.until(t, 2*time.Minute, "a session from osd.0 answered", func() bool { return len(h.sessions) > 0 && h.pings > 0 })
		h.mu.Lock()
		s := h.sessions[0]
		h.mu.Unlock()
		if s.PeerID != 0 || !s.IdentityBound || s.Entity != "osd.0" || s.Channel != channel || s.Target != advertised || s.Local != advertised.Endpoint || s.PeerFlags != 1 {
			t.Fatalf("%s session from osd.0: %+v", channel, s)
		}
		t.Logf("%s: osd.0 (ticket %s secret %d, caps %q) connected to %v from %v; CLIENT_IDENT addrs %v supported %#x, negotiated %#x",
			channel, s.Entity, s.SecretID, s.Caps.Text, s.Target, s.Remote, s.Addresses, s.PeerSupported, s.Features)
	}

	// The Go daemon heartbeats osd.0.
	stockNow, _ := osdRoleDump(t, ctx, admin).osd(0)
	dialed := map[cephmsgr.OSDHeartbeatChannel]*cephmsgr.OSDHeartbeatSession{}
	presented := []cephmsgr.OSDAddress{{Type: 2, Nonce: nonce, Endpoint: netip.AddrPortFrom(address, 0)}}
	for channel, native := range map[cephmsgr.OSDHeartbeatChannel][]nativeMgrAddress{cephmsgr.OSDHeartbeatBack: stockNow.HBBack.Addrvec, cephmsgr.OSDHeartbeatFront: stockNow.HBFront.Addrvec} {
		addresses := nativeOSDAddresses(t, native)
		target := addresses[slices.IndexFunc(addresses, func(a cephmsgr.OSDAddress) bool { return a.Type == 2 })]
		s, err := daemon.DialHeartbeat(ctx, channel, 0, target, presented)
		if err != nil {
			t.Fatalf("%s heartbeat to osd.0 at %v: %v", channel, target, err)
		}
		dialed[channel] = s
		stamp := cephmsgr.UTime{Seconds: uint32(time.Now().Unix()), Nanoseconds: uint32(channel)}
		ping := cephmsgr.OSDPing{FSID: fsid, MapEpoch: log.epoch(), Op: cephmsgr.OSDPingOpPing, PingStamp: stamp, UpFrom: self.UpFrom,
			MonoPingStamp: cephmsgr.OSDPingSpan{Seconds: 1}, MonoSendStamp: cephmsgr.OSDPingSpan{Seconds: 1}, DeltaUB: &cephmsgr.OSDPingSpan{}, Padding: cephmsgr.OSDHeartbeatPadding(2000)}
		if channel == cephmsgr.OSDHeartbeatBack {
			bad := ping
			bad.FSID[0] ^= 0xff
			bad.PingStamp.Nanoseconds = 99
			if err := s.SendPing(ctx, bad); err != nil {
				t.Fatal(err)
			}
		}
		replies := pingOSD(t, ctx, s, ping, 1)
		if r := replies[0]; r.Op != cephmsgr.OSDPingOpReply || r.PingStamp != stamp || r.MonoPingStamp != ping.MonoPingStamp || r.FSID != fsid || r.UpFrom != stockNow.UpFrom {
			t.Fatalf("%s reply from osd.0: %+v", channel, r)
		}
		id := s.Identity()
		t.Logf("%s: Go dialed osd.0 at %v from %v; PING_REPLY epoch %d up_from %d padding %d", channel, id.Remote, id.Local, replies[0].MapEpoch, replies[0].UpFrom, replies[0].Padding)
	}

	// The MGR after boot keeps the session.
	var mgrSession *cephmsgr.OSDManagerSession
	for attempt := 1; mgrSession == nil; attempt++ {
		log.mu.Lock()
		mgrMap = *log.mgr
		log.mu.Unlock()
		s, err := daemon.DialManager(ctx, mgrMap.ActiveGlobalID, mgrMap.ActiveAddresses)
		if err != nil {
			t.Fatal("MGR session after boot", err)
		}
		if err := s.SendOpen(ctx, nil, nil); err != nil {
			t.Fatal(err)
		}
		wait, stop := context.WithTimeout(ctx, 30*time.Second)
		answer, err := s.Next(wait)
		stop()
		if err != nil || answer.MgrConfigure == nil {
			t.Fatal("MGR answer after boot", answer, err)
		}
		// No counters: the packed buffer is the empty 1/1 envelope.
		if err := s.SendReport(ctx, cephmsgr.MgrDaemonReport{DaemonName: strconv.Itoa(id), Packed: []byte{1, 1, 0, 0, 0, 0}}); err != nil && !errors.Is(err, cephmsgr.ErrOSDPeerExpired) {
			t.Fatal(err)
		}
		select {
		case <-s.Done():
			t.Logf("MGR session attempt %d ended: %v", attempt, s.Err())
			if attempt == 10 {
				t.Fatal("the MGR never kept the OSD session")
			}
			time.Sleep(2 * time.Second)
		case <-time.After(5 * time.Second):
			mgrSession = s
			t.Logf("MGR %d kept the session of attempt %d (generation %d, features %#x)", mgrMap.ActiveGlobalID, attempt, s.Generation(), s.Features())
		}
	}

	// Down: the echo, the native map, osd.0 drops its sessions, YOU_DIED.
	downEpoch := log.epoch()
	if err := monitor.SendMarkMeDown(ctx, cephmsgr.OSDMarkMeDown{PaxosVersion: uint64(downEpoch), FSID: fsid, TargetOSD: int32(id), TargetAddrs: []cephmsgr.OSDAddress{public}, Epoch: downEpoch, RequestAck: true}); err != nil {
		t.Fatal("mark me down", err)
	}
	log.until(t, time.Minute, "the MOSDMarkMeDown acknowledgement", func() bool { return len(log.echoes) > 0 })
	log.mu.Lock()
	echo := log.echoes[0]
	log.mu.Unlock()
	// The echo itself requests no acknowledgement (OSDMonitor.cc
	// C_AckMarkedDown).
	if echo.TargetOSD != int32(id) || echo.FSID != fsid || echo.Epoch != downEpoch || echo.RequestAck {
		t.Fatalf("acknowledgement %+v", echo)
	}
	downDump := osdRoleUntil(t, ctx, admin, 60*time.Second, entity+" down", func(d nativeOSDRoleDump) bool { e, _ := d.osd(id); return e.Up == 0 && e.DownAt > 0 })
	down, _ := downDump.osd(id)
	t.Logf("%s marked down at epoch %d", entity, down.DownAt)
	for channel, h := range servers {
		h.until(t, 2*time.Minute, "osd.0 dropping its session", func() bool { return len(h.ended) > 0 })
		h.mu.Lock()
		cause := h.ended[0]
		h.mu.Unlock()
		if !errors.Is(cause, cephmsgr.ErrOSDPeerExpired) {
			t.Fatalf("%s session end: %v", channel, cause)
		}
		t.Logf("%s: osd.0 ended its session (%v)", channel, cause)
	}
	s := dialed[cephmsgr.OSDHeartbeatFront]
	stamp := cephmsgr.UTime{Seconds: uint32(time.Now().Unix()), Nanoseconds: 7}
	got := pingOSD(t, ctx, s, cephmsgr.OSDPing{FSID: fsid, MapEpoch: down.DownAt - 1, Op: cephmsgr.OSDPingOpPing, PingStamp: stamp, UpFrom: self.UpFrom,
		DeltaUB: &cephmsgr.OSDPingSpan{}, Padding: cephmsgr.OSDHeartbeatPadding(2000)}, 2)
	if got[0].Op != cephmsgr.OSDPingOpReply || got[1].Op != cephmsgr.OSDPingOpYouDied || got[1].PingStamp != stamp {
		t.Fatalf("osd.0 answer to a ping before the down epoch: %+v", got)
	}
	t.Logf("osd.0 answered a ping at epoch %d with PING_REPLY and YOU_DIED (epoch %d)", down.DownAt-1, got[1].MapEpoch)

	// Cleanup: the daemon's Close ends everything it owns.
	closeDaemon()
	for channel, l := range listeners {
		if state := l.State(); !state.Closed {
			t.Fatalf("%s listener outlived the daemon: %+v", channel, state)
		}
	}
	for channel, s := range dialed {
		select {
		case <-s.Done():
		default:
			t.Fatalf("%s heartbeat session outlived the daemon", channel)
		}
	}
	select {
	case <-mgrSession.Done():
	default:
		t.Fatal("MGR session outlived the daemon")
	}
	publicListener.Close()
	clusterListener.Close()
	dropped.Wait()
	purge()
	result, err := admin.MonCommand(ctx, cephmsgr.Command{JSON: []byte(`{"prefix":"auth get","entity":"` + entity + `"}`)})
	// MonCommand returns a nonzero code also as its error; the key must be
	// gone (ENOENT).
	if result.Code != -2 {
		t.Fatalf("%s key after the purge: code %d %v", entity, result.Code, err)
	}
}
