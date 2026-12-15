package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// vipReceipt is the receipt of one mgr-vip request
// (integration/fixture/mgr_vip.go, which documents every field).
type vipReceipt struct {
	Label      string `json:"label"`
	Action     string `json:"action"`
	Admitted   bool   `json:"admitted"`
	VIP        string `json:"vip"`
	Port       uint16 `json:"port"`
	Subnet     string `json:"subnet"`
	Allocated  []string
	Namespaces []vipNamespace `json:"namespaces"`
	Config     []struct {
		Section string `json:"section"`
		Value   string `json:"value"`
	} `json:"config"`
	Processes []vipProcess `json:"processes"`
	History   []struct {
		Epoch       uint32             `json:"epoch"`
		Available   bool               `json:"available"`
		ActiveName  string             `json:"active_name"`
		ActiveGID   uint64             `json:"active_gid"`
		ActiveAddrs []nativeMgrAddress `json:"active_addrs"`
		Standbys    []struct {
			Name string `json:"name"`
			GID  uint64 `json:"gid"`
		} `json:"standbys"`
	} `json:"history"`
	MgrClient []vipClientLine `json:"mgr_client"`
	Helpers   []struct {
		Manager string `json:"manager"`
		ID      string `json:"id"`
	} `json:"helpers"`
	Problems []string `json:"problems"`
}

type vipNamespace struct {
	Manager     string   `json:"manager"`
	ContainerID string   `json:"container_id"`
	StartedAt   string   `json:"started_at"`
	HelperID    string   `json:"helper_id"`
	Interface   string   `json:"interface"`
	Primary     string   `json:"primary"`
	HoldsVIP    bool     `json:"holds_vip"`
	Addresses   []string `json:"addresses"`
}

type vipSocket struct {
	Local  string `json:"local"`
	Remote string `json:"remote"`
}

type vipProcess struct {
	Daemon      string      `json:"daemon"`
	PID         int         `json:"pid"`
	Start       string      `json:"start"`
	Listening   []string    `json:"listening"`
	Established []vipSocket `json:"established"`
}

type vipClientLine struct {
	Line    int    `json:"line"`
	Time    string `json:"time"`
	Process int    `json:"process"`
	Kind    string `json:"kind"`
	Text    string `json:"text"`
}

func (l vipClientLine) stamp() (time.Time, error) {
	return time.Parse("2006-01-02T15:04:05.999999-0700", l.Time)
}

func mgrVIP(t *testing.T, ctx context.Context, controlDir, action, label string, args ...string) vipReceipt {
	t.Helper()
	if err := testcluster.RequestControl(ctx, controlDir, "mgr-vip", "mgr-vip-completed", append([]string{action, label}, args...)...); err != nil {
		t.Fatal("MGR VIP", action, label, err)
	}
	data, err := os.ReadFile(filepath.Join(controlDir, "mgr-vip.json"))
	var r vipReceipt
	if err != nil || json.Unmarshal(data, &r) != nil || r.Label != label || r.Action != action {
		t.Fatal("MGR VIP receipt", action, label, err)
	}
	return r
}

// holder returns the one MGR whose namespace holds the VIP, or "" when no
// namespace or more than one does.
func (r vipReceipt) holder() string {
	var holders []string
	for _, ns := range r.Namespaces {
		if ns.HoldsVIP {
			holders = append(holders, ns.Manager)
		}
	}
	if len(holders) != 1 {
		return ""
	}
	return holders[0]
}

func (r vipReceipt) process(daemon string) (vipProcess, bool) {
	var found []vipProcess
	for _, p := range r.Processes {
		if p.Daemon == daemon {
			found = append(found, p)
		}
	}
	if len(found) != 1 {
		return vipProcess{}, false
	}
	return found[0], true
}

// vipSocketJoin is one TCP connection seen from both ends: osd.0's
// ceph-osd socket to VIP:port and the MGR's ceph-mgr socket accepted on
// VIP:port from the same OSD address and port.
type vipSocketJoin struct {
	OSD, MGR vipProcess
	Socket   vipSocket
}

// joinVIPSockets requires the MGR process to listen on vip and finds an
// osd.0 connection to vip that the MGR process holds as the same 4-tuple.
// A socket belongs to a process only when its inode is one of that
// process's descriptors (the fixture filters), so the namespace alone does
// not attribute it.
func joinVIPSockets(r vipReceipt, mgr, vip string) (vipSocketJoin, error) {
	m, ok := r.process("mgr." + mgr)
	if !ok {
		return vipSocketJoin{}, fmt.Errorf("mgr.%s has not exactly one ceph-mgr process", mgr)
	}
	o, ok := r.process("osd.0")
	if !ok {
		return vipSocketJoin{}, fmt.Errorf("osd.0 has not exactly one ceph-osd process")
	}
	if !slices.Contains(m.Listening, vip) {
		return vipSocketJoin{}, fmt.Errorf("mgr.%s ceph-mgr (pid %d) does not listen on %s: %v", mgr, m.PID, vip, m.Listening)
	}
	for _, s := range o.Established {
		if s.Remote != vip {
			continue
		}
		for _, accepted := range m.Established {
			if accepted.Local == vip && accepted.Remote == s.Local {
				return vipSocketJoin{OSD: o, MGR: m, Socket: s}, nil
			}
		}
	}
	return vipSocketJoin{}, fmt.Errorf("no osd.0 connection to %s is held by mgr.%s: osd.0 %v, mgr.%s %v", vip, mgr, o.Established, mgr, m.Established)
}

// vipTrigger classifies what made osd.0's MgrClient start its first session
// with the endpoint after since: the nearest preceding map ("Active mgr is
// now" naming the endpoint) or reset of the current session. A deferred
// connect (retry_wait) is skipped over. It returns "undetermined" when
// neither precedes the session.
func vipTrigger(lines []vipClientLine, since time.Time, endpoint string) (string, vipClientLine) {
	var recent []vipClientLine
	for _, l := range lines {
		if at, err := l.stamp(); err == nil && !at.Before(since) {
			recent = append(recent, l)
		}
	}
	for i, l := range recent {
		if l.Kind != "session" || !strings.Contains(l.Text, endpoint) {
			continue
		}
		for j := i - 1; j >= 0; j-- {
			switch p := recent[j]; {
			case p.Kind == "reset":
				return "reset", l
			case p.Kind == "active" && strings.Contains(p.Text, endpoint):
				return "map", l
			}
		}
		return "undetermined", l
	}
	return "no session", vipClientLine{}
}

// TestCephMgrVIPIntegration asks whether a stock MGR publishes a VIP it
// owns in the MgrMap, and whether a stock OSD's authenticated reports
// follow the VIP to a replacement MGR (#140), on the disposable one-OSD,
// two-MGR container fixture, IPv4, msgr2 only.
//
// Source (pinned ceph/ceph/blob/v20.2.4/src/mgr/DaemonServer.cc and
// MgrStandby.cc): a stock MGR binds its daemon server only when MON
// promotes it, to the address pick_addresses takes from public_addr, with
// no separate advertised vector, and its beacon publishes the bound vector.
// So distinct bind and advertised addresses do not exist on this path; the
// VIP can only be the bound address. public_addr is a startup option, so it
// is set before the MGR container starts, and the VIP is made local to the
// MGR's namespace while that MGR is a standby, before its daemon server
// binds. The fixture control mgr-vip does both, through
// override.SetConfig of the named MGR's public_addr (VIP and a fixed port)
// and a NET_ADMIN helper that joins the MGR container's namespace.
//
// Positive control: the standby MGR restarts with public_addr = VIP:port,
// takes the VIP while standby (exclusively: the other namespace does not
// hold it, and its own ceph-mgr process does not listen on it yet), and
// the active MGR is failed out. Required: the native MgrMap names that MGR
// and GID with exactly one msgr2 address VIP:port; that ceph-mgr process
// listens on VIP:port; osd.0's ceph-osd socket to VIP:port is the same
// 4-tuple the ceph-mgr process accepted (both read from /proc inside the
// containers, attributed by descriptor inode); and osd.0 completed a fresh
// session identified by that GID whose MMgrOpen and MMgrReport the MGR
// received (healthyPair over both daemons' debug_ms 5 logs).
//
// Transfer, after the control: the other MGR restarts with the same
// public_addr, the VIP is removed from the active MGR's namespace and
// assigned to the replacement's, and the active MGR is failed out. The same
// evidence is required for the replacement, at the same VIP:port with a new
// nonce and GID. Every MgrMap epoch in between and osd.0's MgrClient lines
// (debug_mgrc 4: map version, active vector, reset, new session) are
// logged, and the trigger of the reconnection is classified when the order
// allows. No gratuitous ARP is sent, so osd.0's neighbour entry for the VIP
// still names the old MGR's interface until the kernel resolves it again;
// the time the replacement took to receive the report is logged.
//
// Terminal checks, each apart: the public_addr entries are restored and
// none remains, neither namespace holds the VIP, no helper container
// remains; then both MGRs restart with their default address and a stock
// MGR is active outside the VIP. The cluster's teardown follows.
//
//spec:reference MGR acceptor
//scenario:row mgr-vip.aes256k.ip4.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-mgrvip key=aes256k service=aes256k family=4 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 capabilities=mgr-daemon-control,mgr-vip
//scenario:covers Daemon-to-daemon
//fixture:isolated moves a VIP between the stock MGR namespaces, overrides their public_addr and restarts the MGRs
func TestCephMgrVIPIntegration(t *testing.T) {
	controlDir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if controlDir == "" || os.Getenv("CEPH_MSGR_TEST_MGR_COUNT") != "2" || os.Getenv("CEPH_MSGR_TEST_OSD") != "1" {
		t.Skip("requires the disposable one-OSD two-MGR fixture")
	}
	requireUsableFixture(t, controlDir)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	if _, admitted := mgrDaemonDump(t, ctx, controlDir, "vip-admission"); !admitted {
		t.Skip("moving the stock MGRs requires this test alone with fixture capability mgr-daemon-control")
	}
	plan := mgrVIP(t, ctx, controlDir, "plan", "plan")
	if !plan.Admitted {
		t.Skip("moving a VIP requires this test alone with fixture capability mgr-vip")
	}
	if len(plan.Allocated) != 0 {
		t.Fatalf("VIP %s is allocated to a fixture endpoint", plan.VIP)
	}
	vip := netip.AddrPortFrom(netip.MustParseAddr(plan.VIP), plan.Port).String()
	t.Logf("VIP %s in fixture subnet %s, not allocated to any endpoint", vip, plan.Subnet)

	base := integrationOptions(t)
	admin, err := control.Dial(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(admin)
	var osdMap struct {
		OSDs []nativeOSDEntry `json:"osds"`
	}
	if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "osd dump", "format": "json"}), &osdMap); err != nil {
		t.Fatal(err)
	}
	index := slices.IndexFunc(osdMap.OSDs, func(o nativeOSDEntry) bool { return o.OSD == 0 })
	if index < 0 {
		t.Fatal("osd.0 is not in the native OSDMap")
	}
	osdEndpoint := v2Endpoint(t, osdMap.OSDs[index].Addrs.Addrvec)

	set := func(who, option, value string) {
		adminCommand(t, ctx, admin, map[string]any{"prefix": "config set", "who": who, "name": option, "value": value})
	}
	remove := func(ctx context.Context, who, option string) {
		adminCommand(t, ctx, admin, map[string]any{"prefix": "config rm", "who": who, "name": option})
	}
	set("osd.0", "debug_ms", "5/5")
	set("osd.0", "debug_mgrc", "4/4")
	set("mgr", "debug_ms", "5/5")
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), time.Minute)
		defer stop()
		remove(cleanup, "osd.0", "debug_ms")
		remove(cleanup, "osd.0", "debug_mgrc")
		remove(cleanup, "mgr", "debug_ms")
	}()
	time.Sleep(3 * time.Second)

	// within bounds one native map condition.
	within := func(label string, limit time.Duration, ok func(nativeMgrDump) bool) nativeMgrDump {
		t.Helper()
		bounded, stop := context.WithTimeout(ctx, limit)
		defer stop()
		return waitMgrDump(t, bounded, controlDir, label, ok)
	}
	registered := func(d nativeMgrDump, name string) uint64 {
		if d.ActiveName == name {
			return d.ActiveGID
		}
		for _, s := range d.Standbys {
			if s.Name == name {
				return s.GID
			}
		}
		return 0
	}

	stopped := map[string]bool{}
	terminal := false
	defer func() {
		if terminal {
			return
		}
		cleanup, stop := context.WithTimeout(context.Background(), 3*time.Minute)
		defer stop()
		td := mgrVIP(t, cleanup, controlDir, "teardown", "fallback-teardown")
		if len(td.Problems) != 0 {
			t.Error("VIP fallback teardown:", td.Problems)
		}
		for name, down := range stopped {
			if down {
				if err := testcluster.ControlDaemon(cleanup, controlDir, "start", "mgr", name); err != nil {
					t.Error("restart stock MGR", name, err)
				}
			}
		}
	}()

	// fresh restarts a standby MGR's container, with between the stop and
	// the start the public_addr change, and returns its new GID.
	fresh := func(label, name string, between func()) uint64 {
		t.Helper()
		old := registered(within(label+"-registered", 2*time.Minute, func(d nativeMgrDump) bool { return d.Available && d.ActiveName != name && registered(d, name) != 0 }), name)
		if err := testcluster.ControlDaemon(ctx, controlDir, "stop", "mgr", name); err != nil {
			t.Fatal("stop MGR", name, err)
		}
		stopped[name] = true
		adminCommand(t, ctx, admin, map[string]any{"prefix": "mgr fail", "who": name})
		within(label+"-gone", 2*time.Minute, func(d nativeMgrDump) bool { return registered(d, name) == 0 })
		between()
		if err := testcluster.ControlDaemon(ctx, controlDir, "start", "mgr", name); err != nil {
			t.Fatal("start MGR", name, err)
		}
		stopped[name] = false
		d := within(label+"-standby", 2*time.Minute, func(d nativeMgrDump) bool { return d.standby(registered(d, name), name) && registered(d, name) != old })
		gid := registered(d, name)
		t.Logf("%s: mgr.%s restarted as standby GID %d (was %d) at MgrMap epoch %d", label, name, gid, old, d.Epoch)
		return gid
	}
	withPublicAddr := func(label, name string) func() {
		return func() {
			r := mgrVIP(t, ctx, controlDir, "config", label, name, "set")
			if !slices.ContainsFunc(r.Config, func(e struct {
				Section string `json:"section"`
				Value   string `json:"value"`
			}) bool {
				return e.Section == "mgr."+name && strings.Contains(e.Value, vip)
			}) {
				t.Fatalf("%s: mgr.%s public_addr entry not stored: %+v", label, name, r.Config)
			}
			t.Logf("%s: stored MGR public_addr entries %+v", label, r.Config)
		}
	}
	// own moves the VIP to name and requires exclusive ownership and that
	// name's ceph-mgr process does not listen on it yet.
	own := func(label, name string) {
		t.Helper()
		r := mgrVIP(t, ctx, controlDir, "assign", label, name)
		if r.holder() != name {
			t.Fatalf("%s: VIP not held by mgr.%s alone: %+v", label, name, r.Namespaces)
		}
		o := mgrVIP(t, ctx, controlDir, "observe", label+"-observe")
		p, ok := o.process("mgr." + name)
		if !ok || slices.Contains(p.Listening, vip) || o.holder() != name {
			t.Fatalf("%s: mgr.%s must hold the VIP alone with no listener on it before promotion: %+v %+v", label, name, p, o.Namespaces)
		}
		for _, ns := range r.Namespaces {
			t.Logf("%s: mgr.%s container %.12s started %s helper %.12s %s primary %s holds VIP %t", label, ns.Manager, ns.ContainerID, ns.StartedAt, ns.HelperID, ns.Interface, ns.Primary, ns.HoldsVIP)
		}
	}
	// proof requires the active MGR (name, gid) at VIP:port to hold osd.0's
	// connection and to receive its MMgrOpen and MMgrReport.
	proof := func(label, name string, active nativeMgrDump, since time.Time) {
		t.Helper()
		if len(active.ActiveAddrs.Addrvec) != 1 || active.ActiveAddrs.Addrvec[0].Type != "v2" || active.ActiveAddrs.Addrvec[0].Addr != vip {
			t.Fatalf("%s: MgrMap epoch %d active address vector %+v is not exactly v2 %s", label, active.Epoch, active.ActiveAddrs.Addrvec, vip)
		}
		endpoint := v2Endpoint(t, active.ActiveAddrs.Addrvec)
		deadline := time.Now().Add(3 * time.Minute)
		var join vipSocketJoin
		for attempt := 1; ; attempt++ {
			o := mgrVIP(t, ctx, controlDir, "observe", fmt.Sprintf("%s-sockets-%d", label, attempt))
			var err error
			if join, err = joinVIPSockets(o, name, vip); err == nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: %v", label, err)
			}
			time.Sleep(2 * time.Second)
		}
		var pair pairSession
		for attempt := 1; ; attempt++ {
			osdLog := mgrHandshakeLog(t, ctx, controlDir, fmt.Sprintf("%s-osd-%d", label, attempt), "osd", "0", endpoint)
			mgrLog := mgrHandshakeLog(t, ctx, controlDir, fmt.Sprintf("%s-mgr-%d", label, attempt), "mgr", name, osdEndpoint)
			var err error
			if pair, err = healthyPair(osdLog, mgrLog, since, active.ActiveGID); err == nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: no authenticated osd.0 report to %s GID %d: %v", label, endpoint, active.ActiveGID, err)
			}
			time.Sleep(3 * time.Second)
		}
		var received time.Time
		for _, e := range pair.MGREvents {
			if e.Kind == "message_received" && e.Message == "mgrreport" {
				received = e.at(t)
				break
			}
		}
		t.Logf("%s: MgrMap epoch %d active mgr.%s GID %d at %s; mgr.%s ceph-mgr pid %d listens on %v; osd.0 ceph-osd pid %d socket %s -> %s is the connection mgr.%s accepted; osd.0 connection %s identified GID %d and mgr.%s connection %s received its MMgrOpen and MMgrReport %.3fs after the change",
			label, active.Epoch, name, active.ActiveGID, endpoint, name, join.MGR.PID, join.MGR.Listening, join.OSD.PID, join.Socket.Local, join.Socket.Remote, name, pair.OSDConn, active.ActiveGID, name, pair.MGRConn, received.Sub(since).Seconds())
	}

	// 1. Positive control.
	before := within("control-before", 2*time.Minute, func(d nativeMgrDump) bool { return d.Available && len(d.Standbys) > 0 })
	first, target := before.ActiveName, before.Standbys[0].Name
	t.Logf("start: MgrMap epoch %d active mgr.%s GID %d at %v, standby mgr.%s", before.Epoch, first, before.ActiveGID, before.ActiveAddrs.Addrvec, target)
	targetGID := fresh("control-restart", target, withPublicAddr("control-config", target))
	own("control-assign", target)
	since := time.Now().Truncate(time.Millisecond)
	adminCommand(t, ctx, admin, map[string]any{"prefix": "mgr fail", "who": first})
	control1 := within("control-active", 2*time.Minute, func(d nativeMgrDump) bool { return d.Available && d.ActiveName == target })
	if control1.ActiveGID != targetGID {
		t.Fatalf("control: mgr.%s became active as GID %d, not the restarted standby GID %d", target, control1.ActiveGID, targetGID)
	}
	proof("control", target, control1, since)

	// 2. Transfer to the other MGR.
	replacement := first
	replacementGID := fresh("transfer-restart", replacement, withPublicAddr("transfer-config", replacement))
	held := within("transfer-before", 2*time.Minute, func(d nativeMgrDump) bool { return d.Available && d.ActiveGID == control1.ActiveGID })
	if r := mgrVIP(t, ctx, controlDir, "remove", "transfer-remove", target); r.holder() != "" || slices.ContainsFunc(r.Namespaces, func(ns vipNamespace) bool { return ns.HoldsVIP }) {
		t.Fatalf("transfer: the VIP is still held after its removal from mgr.%s: %+v", target, r.Namespaces)
	}
	own("transfer-assign", replacement)
	o := mgrVIP(t, ctx, controlDir, "observe", "transfer-old-listener")
	if p, ok := o.process("mgr." + target); ok {
		t.Logf("transfer: after the move, mgr.%s ceph-mgr pid %d listens on %v and holds %v", target, p.PID, p.Listening, p.Established)
	}
	since = time.Now().Truncate(time.Millisecond)
	adminCommand(t, ctx, admin, map[string]any{"prefix": "mgr fail", "who": target})
	transfer := within("transfer-active", 2*time.Minute, func(d nativeMgrDump) bool { return d.Available && d.ActiveName == replacement })
	if transfer.ActiveGID != replacementGID {
		t.Fatalf("transfer: mgr.%s became active as GID %d, not the restarted standby GID %d", replacement, transfer.ActiveGID, replacementGID)
	}
	if transfer.ActiveAddrs.Addrvec[0].Nonce == control1.ActiveAddrs.Addrvec[0].Nonce {
		t.Fatalf("transfer: the replacement published the control's nonce %d", transfer.ActiveAddrs.Addrvec[0].Nonce)
	}
	proof("transfer", replacement, transfer, since)
	history := mgrVIP(t, ctx, controlDir, "history", "transfer-history", fmt.Sprint(held.Epoch), fmt.Sprint(transfer.Epoch))
	for _, m := range history.History {
		t.Logf("transfer: MgrMap epoch %d available %t active %s GID %d addrs %+v standbys %+v", m.Epoch, m.Available, m.ActiveName, m.ActiveGID, m.ActiveAddrs, m.Standbys)
	}
	clientLog := mgrVIP(t, ctx, controlDir, "mgrc", "transfer-mgrc")
	endpoint := v2Endpoint(t, transfer.ActiveAddrs.Addrvec)
	for _, l := range clientLog.MgrClient {
		if at, err := l.stamp(); err == nil && !at.Before(since) && l.Process == clientLog.MgrClient[len(clientLog.MgrClient)-1].Process {
			t.Logf("transfer: osd.0 MgrClient %s p%d %s %s", l.Time, l.Process, l.Kind, l.Text)
		}
	}
	trigger, session := vipTrigger(clientLog.MgrClient, since, endpoint)
	t.Logf("transfer: osd.0 started its session with %s at %s; trigger: %s", endpoint, session.Time, trigger)

	// 3. Terminal checks, then the MGRs return to their default address.
	td := mgrVIP(t, ctx, controlDir, "teardown", "terminal")
	terminal = true
	t.Logf("terminal: MGR public_addr entries %+v; namespaces %+v; helpers %+v", td.Config, td.Namespaces, td.Helpers)
	if len(td.Config) != 0 {
		t.Error("terminal: MGR public_addr entries remain", td.Config)
	}
	if len(td.Namespaces) != 2 || slices.ContainsFunc(td.Namespaces, func(ns vipNamespace) bool { return ns.HoldsVIP }) {
		t.Error("terminal: VIP removal not confirmed in both namespaces", td.Namespaces)
	}
	if len(td.Helpers) != 0 {
		t.Error("terminal: VIP helpers remain", td.Helpers)
	}
	if len(td.Problems) != 0 {
		t.Error("terminal:", td.Problems)
	}
	fresh("restore-standby", target, func() {})
	adminCommand(t, ctx, admin, map[string]any{"prefix": "mgr fail", "who": replacement})
	fresh("restore-replacement", replacement, func() {})
	restored := within("restore-active", 2*time.Minute, func(d nativeMgrDump) bool {
		return d.Available && len(d.Standbys) == 1 && len(d.ActiveAddrs.Addrvec) > 0 && !slices.ContainsFunc(d.ActiveAddrs.Addrvec, func(a nativeMgrAddress) bool { return strings.HasPrefix(a.Addr, plan.VIP+":") })
	})
	t.Logf("terminal: MgrMap epoch %d active mgr.%s GID %d at %+v, standby %+v", restored.Epoch, restored.ActiveName, restored.ActiveGID, restored.ActiveAddrs.Addrvec, restored.Standbys)
}

func TestVIPSocketJoinNeedsBothEndsOfOneConnection(t *testing.T) {
	vip := "10.9.255.253:6900"
	receipt := func(listen bool, accepted string) vipReceipt {
		mgr := vipProcess{Daemon: "mgr.b", PID: 7, Established: []vipSocket{{vip, accepted}}}
		if listen {
			mgr.Listening = []string{vip}
		}
		return vipReceipt{Processes: []vipProcess{mgr, {Daemon: "osd.0", PID: 9, Established: []vipSocket{{"10.9.0.5:40000", vip}}}}}
	}
	if _, err := joinVIPSockets(receipt(true, "10.9.0.5:40000"), "b", vip); err != nil {
		t.Fatal(err)
	}
	if _, err := joinVIPSockets(receipt(false, "10.9.0.5:40000"), "b", vip); err == nil {
		t.Error("joined without a listener of the MGR process")
	}
	if _, err := joinVIPSockets(receipt(true, "10.9.0.5:40001"), "b", vip); err == nil {
		t.Error("joined an OSD socket the MGR process does not hold")
	}
	if _, err := joinVIPSockets(receipt(true, "10.9.0.5:40000"), "a", vip); err == nil {
		t.Error("attributed the connection to the other MGR")
	}
}

func TestVIPTriggerOrdersMapAndReset(t *testing.T) {
	since := time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
	line := func(sec int, kind, text string) vipClientLine {
		return vipClientLine{Time: since.Add(time.Duration(sec) * time.Second).Format("2006-01-02T15:04:05.000000-0700"), Kind: kind, Text: text}
	}
	endpoint := "10.9.255.253:6900/22"
	if got, _ := vipTrigger([]vipClientLine{line(1, "map", "12"), line(1, "active", "[v2:"+endpoint+"]"), line(1, "session", "[v2:"+endpoint+"]")}, since, endpoint); got != "map" {
		t.Error("map before the session:", got)
	}
	if got, _ := vipTrigger([]vipClientLine{line(1, "active", "[v2:10.9.255.253:6900/11]"), line(2, "reset", "0x1"), line(2, "retry_wait", "x"), line(3, "session", "[v2:"+endpoint+"]")}, since, endpoint); got != "reset" {
		t.Error("reset before the session:", got)
	}
	if got, _ := vipTrigger([]vipClientLine{line(-1, "active", "[v2:"+endpoint+"]"), line(1, "session", "[v2:"+endpoint+"]")}, since, endpoint); got != "undetermined" {
		t.Error("a map before since counted:", got)
	}
	if got, _ := vipTrigger([]vipClientLine{line(1, "session", "[v2:10.9.255.253:6900/11]")}, since, endpoint); got != "no session" {
		t.Error("a session with another nonce counted:", got)
	}
}
