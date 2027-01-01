package integration_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// statefulIdentListener is a test-only fault injection for a CRC-mode Go
// MGR listener: the first SERVER_IDENT written on any accepted connection
// is rewritten to claim a stateful session (lossy flag cleared, a nonzero
// cookie), with its CRC recomputed. A stock connector adopts the lossy bit
// of the SERVER_IDENT it receives (ProtocolV2::handle_server_ident), so its
// next reconnection resumes with SESSION_RECONNECT, which the lossy Go
// acceptor answers with SESSION_RESET. SERVER_IDENT follows AUTH_SIGNATURE,
// so the rewrite touches no signed transcript. Secure frames are encrypted
// and cannot be rewritten; a secure stream fails here instead.
type statefulIdentListener struct {
	net.Listener
	cookie    uint64
	claimed   atomic.Bool
	rewritten atomic.Bool
}

func (l *statefulIdentListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &identRewriteConn{Conn: conn, listener: l}, nil
}

type identRewriteConn struct {
	net.Conn
	listener    *statefulIdentListener
	mu          sync.Mutex
	pending     []byte
	banner      bool
	passthrough bool
	err         error
}

func (c *identRewriteConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.passthrough {
		return c.Conn.Write(p)
	}
	if c.err != nil {
		return 0, c.err
	}
	if len(c.pending)+len(p) > 1<<20 {
		c.err = errors.New("SERVER_IDENT rewrite exceeds its pending-byte bound")
		return 0, c.err
	}
	c.pending = append(c.pending, p...)
	if c.err = c.forward(); c.err != nil {
		return 0, c.err
	}
	return len(p), nil
}

// forward writes every complete banner or frame pending, rewriting the
// listener's first SERVER_IDENT, and passes everything after a
// SERVER_IDENT through unparsed.
func (c *identRewriteConn) forward() error {
	if !c.banner {
		if len(c.pending) < 10 {
			return nil
		}
		n := 10 + int(binary.LittleEndian.Uint16(c.pending[8:10]))
		if len(c.pending) < n {
			return nil
		}
		if err := transport.WriteFull(c.Conn, c.pending[:n]); err != nil {
			return err
		}
		c.pending, c.banner = c.pending[n:], true
	}
	for len(c.pending) > 0 && !c.passthrough {
		input := bytes.NewReader(c.pending)
		frame, err := transport.NewReader(input, 1<<20).Read()
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("SERVER_IDENT rewrite: %w", err)
		}
		consumed := len(c.pending) - input.Len()
		out := c.pending[:consumed]
		if frame.Tag == transport.ServerIdent {
			c.passthrough = true
			if seg := frame.Segments[0]; len(frame.Segments) == 1 && len(seg) >= 16 && c.listener.claimed.CompareAndSwap(false, true) {
				seg = bytes.Clone(seg)
				binary.LittleEndian.PutUint64(seg[len(seg)-16:], 0) // flags: not CEPH_MSG_CONNECT_LOSSY
				binary.LittleEndian.PutUint64(seg[len(seg)-8:], c.listener.cookie)
				var rewritten bytes.Buffer
				if err := transport.NewWriter(&rewritten, 1<<20).Write(transport.Frame{Tag: frame.Tag, Segments: [][]byte{seg}, Alignment: frame.Alignment}); err != nil {
					return err
				}
				out = rewritten.Bytes()
				c.listener.rewritten.Store(true)
			}
		}
		if err := transport.WriteFull(c.Conn, out); err != nil {
			return err
		}
		c.pending = c.pending[consumed:]
	}
	if c.passthrough && len(c.pending) > 0 {
		if err := transport.WriteFull(c.Conn, c.pending); err != nil {
			return err
		}
		c.pending = nil
	}
	return nil
}

// v2Endpoint is the "<ip>:<port>/<nonce>" of an address vector's msgr2
// entry.
func v2Endpoint(t *testing.T, addrvec []nativeMgrAddress) string {
	t.Helper()
	for _, a := range addrvec {
		if a.Type == "v2" {
			return fmt.Sprintf("%s/%d", a.Addr, a.Nonce)
		}
	}
	t.Fatal("no msgr2 entry in", addrvec)
	return ""
}

// resumeKinds lists the log forms this observer recognizes. The live
// control demonstrates reconnect_sent and reset_received. A clean trace
// excludes recognized forms only, not other wording or unlogged frames.
var resumeKinds = []string{"reconnect_sent", "reconnect_received", "reset_received", "reset_sent", "retry_sent", "retry_received", "retry_global_sent", "retry_global_received", "reconnect_ok_sent", "reconnect_existing"}

// pairSession is one healthy post-fault session of the stock pair: the
// osd.0 connection, the MGR connection that served it, and their events.
type pairSession struct {
	OSDConn, MGRConn     string
	OSDEvents, MGREvents []handshakeEvent
}

// pairSpec is the identification a connector sends in a fresh session with
// a stock MGR: its CLIENT_IDENT flags and whether its cookie is zero. A
// stock OSD's MGR client is lossy (no cookie); a MON's MGR client messenger
// keeps the default lossless policy and sends a cookie (pinned
// ceph_mon.cc: no policy is set on mgr_msgr), which the MGR's lossy_client
// policy for MON peers answers with a lossy SERVER_IDENT without a cookie.
type pairSpec struct {
	Who          string
	ClientFlags  string
	ClientCookie bool
}

var (
	osdPairSpec = pairSpec{Who: "osd.0", ClientFlags: "1"}
	monPairSpec = pairSpec{Who: "mon", ClientFlags: "0", ClientCookie: true}
)

func (s pairSpec) cookie(label string) bool {
	if s.ClientCookie {
		return label != "" && label != "0"
	}
	return label == "0"
}

// healthyPair is freshPair of osd.0.
func healthyPair(osd, manager handshakeLog, since time.Time, gid uint64) (pairSession, error) {
	return freshPair(osd, manager, since, gid, osdPairSpec)
}

// freshPair finds, from since on, a fresh lossy session of the connector with
// the MGR (gid) and its delivery evidence, each side within one session of
// one connection lifetime in that daemon's latest process (lifetimes,
// sessions): pointers are reused, message sequences restart with every
// lossy session and a global sequence restarts with every process. On the
// connector's session (endpoint 0 is the MGR): CLIENT_IDENT (spec's flags
// and cookie), SERVER_IDENT from gid (flags 1, cookie 0), READY lossy with
// no server cookie, then write attempts of MMgrOpen and MMgrReport. Those are
// attempts only (write_message logs before _try_send), so one MGR session
// must show the same exchange, a received CLIENT_IDENT with the OSD's
// global_seq and a sent SERVER_IDENT with the global_seq the OSD received,
// and the receipt of that MMgrOpen and MMgrReport by sequence. The error
// names how far the best candidate got.
func freshPair(osd, manager handshakeLog, since time.Time, gid uint64, spec pairSpec) (pairSession, error) {
	latest := func(l handshakeLog) int {
		if len(l.Processes) == 0 {
			return 0
		}
		return l.Processes[len(l.Processes)-1].Process
	}
	recent := func(process int, endpoint bool) func(handshakeEvent) bool {
		return func(e handshakeEvent) bool {
			at, err := e.stamp()
			return err == nil && !at.Before(since) && e.Process == process && (!endpoint || e.Endpoint == 0)
		}
	}
	if len(manager.Processes) == 0 {
		return pairSession{}, fmt.Errorf("%s log has no daemon start banner", manager.Daemon)
	}
	current := latest(manager)
	osdLifetimes := osd.lifetimes(recent(latest(osd), true))
	mgrLifetimes := manager.lifetimes(recent(current, false))
	want := fmt.Sprint(gid)
	best := fmt.Errorf("%s logged no fresh CLIENT_IDENT to the MGR since %s", spec.Who, since.UTC().Format(time.RFC3339Nano))
	for _, lifetime := range osdLifetimes {
		for _, session := range lifetime.sessions() {
			var clientSeq, serverSeq, openSeq, reportSeq string
			step := 0
			for _, e := range session {
				switch {
				case step == 0 && e.Kind == "client_ident_sent" && e.Flags == spec.ClientFlags && spec.cookie(e.Cookie):
					step, clientSeq = 1, e.GlobalSeq
				case step == 1 && e.Kind == "server_ident_received" && e.GID == want && e.Flags == "1" && e.Cookie == "0":
					step, serverSeq = 2, e.GlobalSeq
				case step == 2 && e.Kind == "ready" && e.Lossy == "1" && e.ServerCookie == "0":
					step = 3
				case step == 3 && e.Kind == "message_write_attempt" && e.Message == "mgropen":
					step, openSeq = 4, e.Seq
				case step == 4 && e.Kind == "message_write_attempt" && e.Message == "mgrreport":
					step, reportSeq = 5, e.Seq
				}
				if step == 5 {
					break
				}
			}
			if step < 5 {
				if step > 0 {
					best = fmt.Errorf("%s connection %s stopped at step %d of 5 (ident, server ident, ready, open and report attempts)", spec.Who, lifetime.Conn, step)
				}
				continue
			}
			best = fmt.Errorf("%s connection %s attempted MMgrOpen and MMgrReport, but %s process %d logged no matching session", spec.Who, lifetime.Conn, manager.Daemon, current)
			for _, served := range mgrLifetimes {
				for _, receipt := range served.sessions() {
					got := 0
					for _, e := range receipt {
						switch {
						case got == 0 && e.Kind == "client_ident_received" && e.GlobalSeq == clientSeq && e.Flags == spec.ClientFlags && spec.cookie(e.Cookie):
							got = 1
						case got == 1 && e.Kind == "server_ident_sent" && e.GID == want && e.GlobalSeq == serverSeq && e.Flags == "1" && e.Cookie == "0":
							got = 2
						case got == 2 && e.Kind == "message_received" && e.Message == "mgropen" && e.Seq == openSeq:
							got = 3
						case got == 3 && e.Kind == "message_received" && e.Message == "mgrreport" && e.Seq == reportSeq:
							return pairSession{OSDConn: lifetime.Conn, MGRConn: served.Conn, OSDEvents: session, MGREvents: receipt}, nil
						}
					}
					if got > 0 {
						best = fmt.Errorf("%s connection %s attempted MMgrOpen seq %s and MMgrReport seq %s, but %s connection %s stopped at receipt step %d of 4 (ident, server ident, open, report) within its session", spec.Who, lifetime.Conn, openSeq, reportSeq, manager.Daemon, served.Conn, got)
					}
				}
			}
		}
	}
	return pairSession{}, best
}

// injectedCut returns the first socket failure injected at or after
// activated on a connection to endpoint 0 whose fault followed it within
// the same connection lifetime, with that connection. A lossy fault
// without an injected failure, an injection before activation, and a fault
// of a later lifetime of a reused pointer do not count.
func injectedCut(l handshakeLog, activated time.Time) (time.Time, string, bool) {
	for _, lifetime := range l.lifetimes(func(e handshakeEvent) bool { return e.Endpoint == 0 }) {
		for i, e := range lifetime.Events {
			at, err := e.stamp()
			if e.Kind != "socket_failure_injected" || err != nil || at.Before(activated) {
				continue
			}
			for _, f := range lifetime.Events[i+1:] {
				if f.Kind == "fault_lossy" || f.Kind == "fault_backoff" {
					return at, e.Conn, true
				}
			}
		}
	}
	return time.Time{}, "", false
}

// TestCephMgrPeerResetIntegration checks for logged SESSION_RESET events on a stock OSD or MON while its MgrClient reconnects, on a disposable one-OSD,
// two-MGR fixture.
//
// Source prediction (pinned ProtocolV2.cc): a connector sends
// SESSION_RECONNECT only when it holds a nonzero server cookie
// (start_session_connect), and SESSION_RESET is accepted only in answer to
// it (handle_session_reset requires SESSION_RECONNECTING). A server sets a
// cookie only when its policy is not lossy (send_server_ident), and the
// connector adopts the SERVER_IDENT lossy bit. The stock MGR gives OSD
// peers Policy::stateless_server (src/mgr/DaemonServer.cc), so an OSD's
// MGR sessions never carry a cookie, and every reconnection is a fresh
// CLIENT_IDENT exchange on a new or retried connection. The same holds for
// MON and MDS peers: the stock MGR gives MON peers Policy::lossy_client and
// MDS peers Policy::stateless_server, both lossy, so no MGR SERVER_IDENT
// carries a cookie. A MON's MGR client messenger (src/ceph_mon.cc mgr_msgr)
// keeps the default lossless Policy and sends a client cookie; it adopts the
// lossy bit of the MGR's SERVER_IDENT. An MDS's messenger is lossy_client
// by default (src/ceph_mds.cc).
//
// Observation: osd.0's and the stock MGRs' own debug_ms 5 container logs,
// read by the fixture control mgr-handshake-log, which keeps the events of
// connections to the exact msgr2 endpoint and nonce in log order, with the
// decoded reset bit, timestamps, process generations, connection pointers
// and cookie labels (zero, nonzero, equality). Three faults are bracketed
// by native `mgr dump` samples (epoch, active name, GID, address vector):
//
//   - transport cut, unchanged listener: osd.0's ms_inject_socket_failures,
//     set and cleared through its admin socket, shuts one of its sockets;
//     the cell requires the injection marker on a connection to the active
//     MGR, logged after the injection was requested and followed by a fault
//     of that connection (injectedCut; a lossy fault alone does not
//     qualify), and an unchanged MgrMap
//   - active-GID change: `mgr fail` of the active MGR promotes the standby
//   - restarted listener: with the standby stopped and failed out, the
//     active MGR container restarts; MON drops its old GID and promotes the
//     new process (new nonce)
//
// For each, a healthy post-fault session is required (freshPair), each
// side matched within one session of one connection lifetime of its
// daemon's latest process (pointers are reused and sequences restart):
// on osd.0, CLIENT_IDENT (lossy, cookie 0), SERVER_IDENT from the
// expected GID (lossy, cookie 0), READY and write attempts of MMgrOpen and
// MMgrReport; on the MGR's log, the same session by both global sequences
// and the receipt of that MMgrOpen and MMgrReport by sequence. The OSD's
// write marker precedes _try_send, so the MGR's receipt is the delivery
// evidence. Neither log may show any resume event (resumeKinds) for the
// pair across the whole run, also among events of connections whose peer
// the log never named: one of those makes the verdict inconclusive.
//
// MON peer: after the active-GID change and the restarted listener, the
// MGR client messenger of the session's first MON (its own debug_ms 5 log)
// must complete a fresh session with the new active MGR in the same way,
// except that its CLIENT_IDENT is not lossy and carries a cookie; the
// MGR's log, read for that messenger's address from the MON's CLIENT_IDENT,
// must show the same exchange and the receipt of the MON's MMgrOpen and
// MMgrReport. Neither log may show a resume event for the MON pair either.
//
// Reset-observer positive control (CRC rows): the stock MGRs stop, a Go mgr.Daemon
// becomes active, and statefulIdentListener rewrites its first SERVER_IDENT
// so that osd.0 holds a stateful session with a nonzero server cookie.
// Closing that session must make the same OSD connection lifetime log
// fault_reconnect, a SESSION_RECONNECT carrying that cookie, a decoded
// SESSION_RESET full=1 (written by the Go acceptor, messenger
// Accept), reset_session, and a fresh CLIENT_IDENT and SERVER_IDENT, after
// which the Go listener admits the session. This is a native reset
// specimen decoded by a stock receiver; it does not claim that a stock MGR
// ever sends one.
//
// The secure row runs the stock cells only: this rewrite needs CRC framing,
// and the secure specimen, which must decrypt the session with the Go
// daemon's rotating secrets, is daemon/mgr's
// TestCephMgrSecureResetSpecimenIntegration.
// MDS peers of a MGR are TestCephMgrMDSPeerResetIntegration's, on the same
// fixture with an owned filesystem. Not covered natively: the stock MGR's
// own MON sessions.
//
// Pinned sources: ceph/ceph/blob/v20.2.4/src/msg/async/ProtocolV2.cc,
// ceph/ceph/blob/v20.2.4/src/msg/async/AsyncConnection.cc (socket failure
// injection), ceph/ceph/blob/v20.2.4/src/mgr/DaemonServer.cc,
// ceph/ceph/blob/v20.2.4/src/mgr/MgrClient.cc,
// ceph/ceph/blob/v20.2.4/src/mon/MgrMonitor.cc (active restart),
// ceph/ceph/blob/v20.2.4/src/ceph_mon.cc, ceph/ceph/blob/v20.2.4/src/ceph_mds.cc
// and ceph/ceph/blob/v20.2.4/src/msg/Policy.h (peer policies).
//
//spec:live MGR acceptor
//spec:reference MGR acceptor
//ceph:cluster key_type=aes connection_mode=crc osd=1 capabilities=mgr-daemon-control
//ceph:cluster osd=1 capabilities=mgr-daemon-control
//ceph:cluster key_type=aes connection_mode=crc ip_family=6 osd=1 capabilities=mgr-daemon-control
//scenario:covers Messenger/CephX
//scenario:covers Daemon-to-daemon
func TestCephMgrPeerResetIntegration(t *testing.T) {
	controlDir := stockFixture(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	if _, admitted := mgrDaemonDump(t, ctx, controlDir, "reset-admission"); !admitted {
		t.Skip("failing over the stock MGRs requires this test alone with fixture capability mgr-daemon-control")
	}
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
	t.Logf("osd.0 public msgr2 endpoint %s", osdEndpoint)

	set := func(who, option, value string) {
		adminCommand(t, ctx, admin, map[string]any{"prefix": "config set", "who": who, "name": option, "value": value})
	}
	remove := func(ctx context.Context, who, option string) {
		adminCommand(t, ctx, admin, map[string]any{"prefix": "config rm", "who": who, "name": option})
	}
	// One MON's MGR client is observed as well; every MON connects to the
	// active MGR (Monitor::mgr_client).
	members := admin.Snapshot().Monitor.Members
	if len(members) == 0 {
		t.Fatal("no MON in the session's MonMap")
	}
	monName := members[0].Name
	set("osd.0", "debug_ms", "5/5")
	set("mgr", "debug_ms", "5/5")
	set("mon."+monName, "debug_ms", "5/5")
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), time.Minute)
		defer stop()
		osdInject(t, cleanup, controlDir, "cleanup", 0)
		defer remove(cleanup, "osd.0", "debug_ms")
		defer remove(cleanup, "mgr", "debug_ms")
		defer remove(cleanup, "mon."+monName, "debug_ms")
	}()
	// The MON pushes the options to the running daemons.
	waitDaemonConfig(t, ctx, admin, "osd.0", "debug_ms", "5/5")
	waitManagerLogging(t, ctx, admin, controlDir)
	waitDaemonConfig(t, ctx, admin, "mon."+monName, "debug_ms", "5/5")

	stopped := map[string]bool{}
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 2*time.Minute)
		defer stop()
		for name, down := range stopped {
			if down {
				if err := testcluster.ControlDaemon(cleanup, controlDir, "start", "mgr", name); err != nil {
					t.Error("restart stock MGR", name, err)
				}
			}
		}
	}()

	pairEndpoints := []string{}
	mgrNames := []string{}
	monEndpoints := []string{}
	// cell runs one fault and requires the fresh post-fault handshake on both
	// logs. fault returns the native map the OSD must reconnect to and the
	// time the fault began, from which the fresh handshake is required. With
	// mon, the MON's MGR client must also complete a fresh session with the
	// MGR the fault made active.
	cell := func(label string, mon bool, fault func(before nativeMgrDump) (nativeMgrDump, time.Time)) {
		t.Helper()
		before := waitMgrDump(t, ctx, controlDir, label+"-before", func(d nativeMgrDump) bool { return d.Available && d.ActiveGID != 0 })
		after, since := fault(before)
		endpoint := v2Endpoint(t, after.ActiveAddrs.Addrvec)
		if !slices.Contains(pairEndpoints, endpoint) {
			pairEndpoints = append(pairEndpoints, endpoint)
		}
		if !slices.Contains(mgrNames, after.ActiveName) {
			mgrNames = append(mgrNames, after.ActiveName)
		}
		t.Logf("%s: MgrMap epoch %d active %s/%d at %s -> epoch %d active %s/%d at %s", label,
			before.Epoch, before.ActiveName, before.ActiveGID, v2Endpoint(t, before.ActiveAddrs.Addrvec), after.Epoch, after.ActiveName, after.ActiveGID, endpoint)
		deadline := time.Now().Add(3 * time.Minute)
		var pair pairSession
		for attempt := 1; ; attempt++ {
			osdLog := mgrHandshakeLog(t, ctx, controlDir, fmt.Sprintf("%s-osd-%d", label, attempt), "osd", "0", endpoint)
			mgrLog := mgrHandshakeLog(t, ctx, controlDir, fmt.Sprintf("%s-mgr-%d", label, attempt), "mgr", after.ActiveName, osdEndpoint)
			var err error
			if pair, err = healthyPair(osdLog, mgrLog, since, after.ActiveGID); err == nil {
				break
			}
			if !pollAgain(deadline, 3*time.Second) {
				t.Fatalf("%s: no healthy osd.0 session with %s/%d after the fault: %v; osd.0 %v; mgr.%s %v", label, endpoint, after.ActiveGID, err, osdLog.Events, after.ActiveName, mgrLog.Events)
			}
		}
		for _, e := range pair.OSDEvents {
			t.Logf("%s osd.0 %v", label, e)
		}
		for _, e := range pair.MGREvents {
			if e.Kind != "message_received" || e.Message == "mgropen" || e.Message == "mgrreport" {
				t.Logf("%s mgr.%s %v", label, after.ActiveName, e)
			}
		}
		t.Logf("%s: osd.0 connection %s and mgr.%s connection %s completed a fresh lossy exchange (both cookies 0) and the MGR received the OSD's MMgrOpen and MMgrReport", label, pair.OSDConn, after.ActiveName, pair.MGRConn)
		if !mon {
			return
		}
		var monEndpoint string
		for attempt := 1; ; attempt++ {
			monLog := mgrHandshakeLog(t, ctx, controlDir, fmt.Sprintf("%s-mon-%d", label, attempt), "mon", monName, endpoint)
			var err error
			if own, ok := monClientEndpoint(monLog, since); !ok {
				err = fmt.Errorf("mon.%s logged no CLIENT_IDENT to the MGR since the fault", monName)
			} else {
				monEndpoint = own
				mgrLog := mgrHandshakeLog(t, ctx, controlDir, fmt.Sprintf("%s-mgr-mon-%d", label, attempt), "mgr", after.ActiveName, own)
				if pair, err = freshPair(monLog, mgrLog, since, after.ActiveGID, monPairSpec); err == nil {
					break
				}
			}
			if !pollAgain(deadline, 3*time.Second) {
				t.Fatalf("%s: no fresh mon.%s session with %s/%d after the fault: %v; mon.%s %v", label, monName, endpoint, after.ActiveGID, err, monName, monLog.Events)
			}
		}
		if !slices.Contains(monEndpoints, monEndpoint) {
			monEndpoints = append(monEndpoints, monEndpoint)
		}
		for _, e := range pair.OSDEvents {
			t.Logf("%s mon.%s %v", label, monName, e)
		}
		for _, e := range pair.MGREvents {
			if e.Kind != "message_received" || e.Message == "mgropen" || e.Message == "mgrreport" {
				t.Logf("%s mgr.%s %v", label, after.ActiveName, e)
			}
		}
		t.Logf("%s: mon.%s MGR client %s (connection %s) and mgr.%s connection %s completed a fresh exchange: CLIENT_IDENT not lossy with a client cookie, SERVER_IDENT lossy without a cookie, READY lossy, and the MGR received the MON's MMgrOpen and MMgrReport", label, monName, monEndpoint, pair.OSDConn, after.ActiveName, pair.MGRConn)
	}

	// 1. Transport cut with an unchanged listener.
	cell("transport-cut", false, func(before nativeMgrDump) (nativeMgrDump, time.Time) {
		endpoint := v2Endpoint(t, before.ActiveAddrs.Addrvec)
		// The injection cannot act before the admin-socket request is
		// sent; the host and container clocks are the same clock.
		activated := time.Now().Truncate(time.Millisecond)
		osdInject(t, ctx, controlDir, "transport-cut-on", 10)
		var cut time.Time
		for deadline := time.Now().Add(3 * time.Minute); ; {
			log := mgrHandshakeLog(t, ctx, controlDir, "transport-cut-inject", "osd", "0", endpoint)
			if at, conn, ok := injectedCut(log, activated); ok {
				cut = at
				t.Logf("transport-cut: socket failure injected on osd.0 connection %s to %s at %s, then a fault on that connection", conn, endpoint, at.UTC().Format(time.RFC3339Nano))
				break
			}
			if !pollAgain(deadline, 2*time.Second) {
				t.Fatal("transport-cut: no injected socket failure followed by a fault on the osd.0 connection to", endpoint, log.Events)
			}
		}
		osdInject(t, ctx, controlDir, "transport-cut-off", 0)
		after, _ := mgrDaemonDump(t, ctx, controlDir, "transport-cut-after")
		if after.ActiveGID != before.ActiveGID || !sameAddrvec(after.ActiveAddrs.Addrvec, before.ActiveAddrs.Addrvec) {
			t.Fatalf("transport-cut changed the MgrMap: %+v -> %+v", before, after)
		}
		return after, cut
	})

	// 2. Active-GID change: the standby takes over.
	cell("active-change", true, func(before nativeMgrDump) (nativeMgrDump, time.Time) {
		if len(before.Standbys) == 0 {
			before = waitMgrDump(t, ctx, controlDir, "active-change-standby", func(d nativeMgrDump) bool { return d.Available && len(d.Standbys) > 0 })
		}
		since := time.Now().Truncate(time.Millisecond)
		adminCommand(t, ctx, admin, map[string]any{"prefix": "mgr fail", "who": before.ActiveName})
		return waitMgrDump(t, ctx, controlDir, "active-change-after", func(d nativeMgrDump) bool {
			return d.Available && d.ActiveGID != before.ActiveGID && d.ActiveName != before.ActiveName
		}), since
	})

	// 3. Restarted listener: the active MGR container restarts while the
	// other MGR is stopped and failed out, so MON promotes the restarted
	// process.
	cell("listener-restart", true, func(before nativeMgrDump) (nativeMgrDump, time.Time) {
		other := waitMgrDump(t, ctx, controlDir, "listener-restart-standby", func(d nativeMgrDump) bool {
			return d.Available && d.ActiveGID == before.ActiveGID && len(d.Standbys) > 0
		}).Standbys[0].Name
		if err := testcluster.ControlDaemon(ctx, controlDir, "stop", "mgr", other); err != nil {
			t.Fatal("stop standby MGR", other, err)
		}
		stopped[other] = true
		adminCommand(t, ctx, admin, map[string]any{"prefix": "mgr fail", "who": other})
		waitMgrDump(t, ctx, controlDir, "listener-restart-alone", func(d nativeMgrDump) bool { return len(d.Standbys) == 0 })
		if err := testcluster.ControlDaemon(ctx, controlDir, "stop", "mgr", before.ActiveName); err != nil {
			t.Fatal("stop active MGR", before.ActiveName, err)
		}
		stopped[before.ActiveName] = true
		since := time.Now().Truncate(time.Millisecond)
		if err := testcluster.ControlDaemon(ctx, controlDir, "start", "mgr", before.ActiveName); err != nil {
			t.Fatal("start active MGR", before.ActiveName, err)
		}
		stopped[before.ActiveName] = false
		after := waitMgrDump(t, ctx, controlDir, "listener-restart-after", func(d nativeMgrDump) bool {
			return d.Available && d.ActiveName == before.ActiveName && d.ActiveGID != before.ActiveGID
		})
		if err := testcluster.ControlDaemon(ctx, controlDir, "start", "mgr", other); err != nil {
			t.Fatal("restart standby MGR", other, err)
		}
		stopped[other] = false
		return after, since
	})

	// No resume event anywhere in either log of the stock pair, and none
	// on a connection whose peer the log never named.
	osdLog := mgrHandshakeLog(t, ctx, controlDir, "stock-osd-all", "osd", "0", pairEndpoints...)
	unnamed := osdLog.absent(t, "stock pair", resumeKinds...)
	idents := len(osdLog.kinds("client_ident_sent"))
	for _, name := range mgrNames {
		mgrLog := mgrHandshakeLog(t, ctx, controlDir, "stock-mgr-all-"+name, "mgr", name, append([]string{osdEndpoint}, monEndpoints...)...)
		n := mgrLog.absent(t, "stock pairs", resumeKinds...)
		t.Logf("mgr.%s: %d processes, %d identification exchanges with osd.0 and mon.%s, no recognized resume event; %d events on connections that never named a peer, none of a resume kind", name, len(mgrLog.Processes), len(mgrLog.kinds("client_ident_received")), monName, n)
	}
	t.Logf("stock pair: osd.0 attempted %d CLIENT_IDENTs to MGR endpoints %v and had no recognized reconnect, reset or retry log entry; %d unattributed osd.0 events, none of a resume kind", idents, pairEndpoints, unnamed)
	monLog := mgrHandshakeLog(t, ctx, controlDir, "stock-mon-all", "mon", monName, pairEndpoints...)
	monUnnamed := monLog.absent(t, "stock MON pair", resumeKinds...)
	t.Logf("stock MON pair: mon.%s's MGR client %v attempted %d CLIENT_IDENTs to MGR endpoints %v and had no recognized reconnect, reset or retry log entry; %d unattributed mon.%s events, none of a resume kind", monName, monEndpoints, len(monLog.kinds("client_ident_sent")), pairEndpoints, monUnnamed, monName)

	if base.ConnectionMode != messenger.CRCMode {
		t.Log("reset specimen: not run in secure mode; statefulIdentListener rewrites CRC frames, and the secure specimen is daemon/mgr's TestCephMgrSecureResetSpecimenIntegration")
		return
	}
	resetSpecimen(t, ctx, controlDir, admin, base)
}

// monClientEndpoint returns, as mgrHandshakeLog takes it, the address a
// MON's MGR client messenger sent in its first CLIENT_IDENT to the MGR
// (endpoint 0) at or after since, in the MON's latest process: that
// messenger is not bound, and its address has type ANY, which Ceph prints
// without a type prefix ("any:<ip>:<port>/<nonce>" here); a msgr2 entry is
// taken as "<ip>:<port>/<nonce>".
func monClientEndpoint(l handshakeLog, since time.Time) (string, bool) {
	process := 0
	if len(l.Processes) > 0 {
		process = l.Processes[len(l.Processes)-1].Process
	}
	for _, e := range l.Events {
		at, err := e.stamp()
		if err != nil || at.Before(since) || e.Process != process || e.Endpoint != 0 || e.Kind != "client_ident_sent" {
			continue
		}
		entries := []string{e.Addrs}
		if strings.Contains(e.Addrs, ",") {
			// Several entries print in brackets; a bare IPv6 entry starts
			// with its own bracket.
			entries = strings.Split(strings.TrimSuffix(strings.TrimPrefix(e.Addrs, "["), "]"), ",")
		}
		for _, a := range entries {
			if entry, ok := strings.CutPrefix(a, "v2:"); ok {
				return entry, true
			}
			if !strings.Contains(a, "v1:") && strings.Contains(a, "/") {
				return "any:" + a, true
			}
		}
	}
	return "", false
}

func sameAddrvec(a, b []nativeMgrAddress) bool { return slices.Equal(a, b) }

// osdInject sets osd.0's ms_inject_socket_failures through its admin socket
// (control mgr-osd-inject). A MON config change is not used: the OSD would
// learn it over its MON session, which the injection itself keeps cutting,
// and a first run left the injection on for the rest of the test that way.
func osdInject(t *testing.T, ctx context.Context, controlDir, label string, period int) {
	t.Helper()
	if err := testcluster.RequestControl(ctx, controlDir, "mgr-osd-inject", "mgr-osd-inject-completed", label, strconv.Itoa(period)); err != nil {
		t.Fatal("osd.0 socket failure injection", label, err)
	}
	data, err := os.ReadFile(filepath.Join(controlDir, "mgr-osd-inject.json"))
	var receipt struct {
		Label    string `json:"label"`
		Admitted bool   `json:"admitted"`
		Code     int    `json:"code"`
		Output   string `json:"output"`
	}
	if err != nil || json.Unmarshal(data, &receipt) != nil || receipt.Label != label || !receipt.Admitted || receipt.Code != 0 {
		t.Fatalf("osd.0 socket failure injection %s: %+v %v", label, receipt, err)
	}
}

// specimenStepCount is the number of steps specimenSteps requires.
const specimenStepCount = 7

// specimenSteps follows the reset specimen on osd.0's log within the one
// connection lifetime that holds claimed, the stateful READY (matched by
// process, pointer and log line, since a pointer is reused and labels are
// per receipt), from cut on: fault_reconnect, SESSION_RECONNECT carrying
// the claimed server cookie with no client cookie, a decoded SESSION_RESET
// full=1, reset_session, the fresh CLIENT_IDENT with clientSeq (the Go
// listener's record of the session it admitted), SERVER_IDENT from gid
// with serverSeq (that session's generation), lossy and without a cookie,
// and READY lossy. It returns the steps reached and the lifetime's events
// from cut on, write attempts left out.
func specimenSteps(l handshakeLog, claimed handshakeEvent, cut time.Time, clientSeq, serverSeq string, gid uint64) (int, []handshakeEvent) {
	var lifetime []handshakeEvent
	for _, t := range l.lifetimes(func(e handshakeEvent) bool { return e.Process == claimed.Process && e.Conn == claimed.Conn }) {
		if slices.ContainsFunc(t.Events, func(e handshakeEvent) bool { return e.Line == claimed.Line && e.Kind == "ready" }) {
			lifetime = t.Events
		}
	}
	at := slices.IndexFunc(lifetime, func(e handshakeEvent) bool { return e.Line == claimed.Line })
	if at < 0 || lifetime[at].Lossy != "0" || lifetime[at].ServerCookie == "0" {
		return 0, nil
	}
	serverCookie := lifetime[at].ServerCookie
	var sequence []handshakeEvent
	for _, e := range lifetime[at:] {
		if when, err := e.stamp(); err == nil && !when.Before(cut) && e.Kind != "message_write_attempt" {
			sequence = append(sequence, e)
		}
	}
	want := []func(handshakeEvent) bool{
		func(e handshakeEvent) bool { return e.Kind == "fault_reconnect" },
		func(e handshakeEvent) bool {
			return e.Kind == "reconnect_sent" && e.PeerCookie == serverCookie && e.Cookie == "0"
		},
		func(e handshakeEvent) bool { return e.Kind == "reset_received" && e.Full == "1" },
		func(e handshakeEvent) bool { return e.Kind == "reset_session" },
		func(e handshakeEvent) bool { return e.Kind == "client_ident_sent" && e.GlobalSeq == clientSeq },
		func(e handshakeEvent) bool {
			return e.Kind == "server_ident_received" && e.GID == fmt.Sprint(gid) && e.Flags == "1" && e.Cookie == "0" && e.GlobalSeq == serverSeq
		},
		func(e handshakeEvent) bool { return e.Kind == "ready" && e.Lossy == "1" },
	}
	step := 0
	for _, e := range sequence {
		if step < len(want) && want[step](e) {
			step++
		}
	}
	return step, sequence
}

// resetSpecimen is the reset observer's native positive control: a stock
// OSD decoding a SESSION_RESET on its connection to a Go MGR acceptor.
func resetSpecimen(t *testing.T, ctx context.Context, controlDir string, admin *control.Client, base control.Options) {
	ttl := runningServiceTicketTTL(t, ctx, admin)
	name := fmt.Sprintf("gorst%d", time.Now().UnixNano()%1_000_000)
	entity := "mgr." + name
	var local testcluster.ManagerHost
	base.DialContext = local.Capture(base.DialContext)
	daemonOpts, removeKey := scopedManagerOptions(t, ctx, admin, base, entity, ttl)
	defer removeKey()
	daemon, err := mgr.Dial(ctx, daemonOpts)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(daemon)
	gid := daemon.Identity().GlobalID
	if _, err := daemon.WaitRotatingKeys(ctx, 0); err != nil {
		t.Fatal("rotating MGR secrets", err)
	}
	// Dual-stack: the advertised host is the address family of the MON
	// session (IPv4 or IPv6 rows).
	bound, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	var cookie [8]byte
	if _, err := rand.Read(cookie[:]); err != nil {
		t.Fatal(err)
	}
	rewrite := &statefulIdentListener{Listener: bound, cookie: binary.LittleEndian.Uint64(cookie[:]) | 1}
	advertised := []ceph.Address{local.Advertise(t, bound)}
	listener, err := daemon.Listen(presence.ListenerOptions{
		Listener: rewrite, Addresses: advertised, ConnectionMode: base.ConnectionMode, HandshakeTimeout: 5 * time.Second,
		Authorize: func(_ context.Context, id presence.PeerIdentity) error {
			if id.Entity != "osd.0" {
				return errors.New("only osd.0 is expected")
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(listener)

	beacons := startBeaconLoop(daemon, mgr.Beacon{Metadata: map[string]string{"gotest": "standby"}})
	defer func() {
		if err := beacons.close(); err != nil {
			t.Error("beacon loop", err)
		}
	}()
	standby := nextMgrEvent(t, ctx, daemon, "standby", func(e mgr.MapEvent) bool { return e.Role == mgr.RoleStandby })
	// Every stock MGR (MGR_COUNT=2) must be in the map, so that stopping
	// them leaves only this daemon for MON to select.
	stock := waitMgrDump(t, ctx, controlDir, "specimen-standby", func(d nativeMgrDump) bool {
		return d.Epoch >= standby.Map.Epoch && d.standby(gid, name) && d.Available && len(d.Standbys) == 2
	})
	managers := stockManagers(stock, gid)
	defer managers.Restart(t, controlDir)
	managers.Stop(t, ctx, controlDir, admin)
	nextMgrEvent(t, ctx, daemon, "selection", func(e mgr.MapEvent) bool { return e.Role == mgr.RoleActive })
	beacons.set(mgr.Beacon{Available: true, Addresses: advertised, Metadata: map[string]string{"gotest": "reset-specimen"}})
	waitMgrDump(t, ctx, controlDir, "specimen-available", func(d nativeMgrDump) bool {
		return d.ActiveGID == gid && d.Available && sameNativeAddresses(d.ActiveAddrs.Addrvec, advertised)
	})
	var osdMap struct {
		OSDs []nativeOSDEntry `json:"osds"`
	}
	if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "osd dump", "format": "json"}), &osdMap); err != nil {
		t.Fatal(err)
	}
	osdAddrs := osdMap.OSDs[slices.IndexFunc(osdMap.OSDs, func(o nativeOSDEntry) bool { return o.OSD == 0 })].Addrs.Addrvec

	// The session whose SERVER_IDENT claimed a stateful session.
	peer, _ := acceptOSD(t, ctx, listener, "stateful-claim", gid, advertised[0], base.ConnectionMode, osdAddrs)
	if !rewrite.rewritten.Load() {
		t.Fatal("the first admitted session's SERVER_IDENT was not rewritten")
	}
	endpoint := fmt.Sprintf("%s/%d", advertised[0].Endpoint, advertised[0].Nonce)
	var claimed handshakeEvent
	for deadline := time.Now().Add(time.Minute); ; {
		log := mgrHandshakeLog(t, ctx, controlDir, "specimen-claim", "osd", "0", endpoint)
		if i := slices.IndexFunc(log.Events, func(e handshakeEvent) bool { return e.Kind == "ready" && e.Lossy == "0" && e.ServerCookie != "0" }); i >= 0 {
			claimed = log.Events[i]
			break
		}
		if !pollAgain(deadline, time.Second) {
			t.Fatal("osd.0 did not log a stateful READY session with the rewritten SERVER_IDENT:", log.Events)
		}
	}
	t.Logf("osd.0 connection %s holds a stateful session: %v", claimed.Conn, claimed)
	select {
	case <-peer.Done():
		t.Logf("the stateful session ended before the test closed it: %v", peer.Err())
	default:
	}
	cut := time.Now().Add(-time.Second)
	_ = peer.Close()

	// The OSD resumes; the Go acceptor answers SESSION_RESET; the OSD then
	// identifies afresh, with its own cookie since it is no longer lossy.
	wait, stop := context.WithTimeout(ctx, 90*time.Second)
	resumed, err := listener.Accept(wait)
	stop()
	if err != nil {
		t.Fatalf("no session after the reset: %v (listener %+v)", err, listener.State())
	}
	id := resumed.Identity()
	if id.Entity != "osd.0" || id.Generation <= peer.Identity().Generation {
		t.Fatalf("session after the reset: %+v", id)
	}
	t.Logf("Go listener admitted session %d after the reset: CLIENT_IDENT flags %d, cookie nonzero %v", id.Generation, id.PeerFlags, id.PeerCookie != 0)
	log := mgrHandshakeLog(t, ctx, controlDir, "specimen-reset", "osd", "0", endpoint)
	step, sequence := specimenSteps(log, claimed, cut, fmt.Sprint(id.PeerGlobalSeq), fmt.Sprint(id.Generation), gid)
	for _, e := range sequence {
		t.Logf("specimen osd.0 %v (prefix cookies %s/%s)", e, e.ClientCookie, e.ServerCookie)
	}
	if step != specimenStepCount {
		t.Fatalf("osd.0 connection %s: reset specimen stopped at step %d of %d within the claimed lifetime; no decoded SESSION_RESET full=1 in that order: %v", claimed.Conn, step, specimenStepCount, sequence)
	}
	t.Logf("reset specimen: osd.0 connection %s resumed with the claimed server cookie, decoded SESSION_RESET full=1 from the Go acceptor, reset its session and identified afresh", claimed.Conn)

	_ = resumed.Close()
	_ = listener.Close()
	if err := beacons.close(); err != nil {
		t.Fatal("beacon loop", err)
	}
	_ = daemon.Close()
	restoreStockManagers(t, controlDir, admin, &managers, "specimen-restored", testManagerIdentity{name, gid})
}
