package integration_test

import (
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
)

// TestStatefulIdentRewriteChangesOnlyTheFirstServerIdent drives
// statefulIdentListener's connection wrapper with fragmented writes: the
// banner and every other frame pass byte for byte, the first SERVER_IDENT
// of the listener loses its lossy flag and gains the cookie, and a later
// connection's SERVER_IDENT is unchanged.
func TestStatefulIdentRewriteChangesOnlyTheFirstServerIdent(t *testing.T) {
	ident := make([]byte, 40)
	binary.LittleEndian.PutUint64(ident[24:], 1) // lossy
	var stream bytes.Buffer
	stream.Write(transport.Banner{Supported: transport.Revision1, Required: transport.Revision1}.Encode())
	w := transport.NewWriter(&stream, 1<<20)
	for _, f := range []transport.Frame{{Tag: transport.Hello, Segments: [][]byte{{1, 2, 3}}}, {Tag: transport.ServerIdent, Segments: [][]byte{ident}}, {Tag: transport.Message, Segments: [][]byte{{9}, nil, {7, 7}}}} {
		if err := w.Write(f); err != nil {
			t.Fatal(err)
		}
	}
	original := stream.Bytes()
	listener := &statefulIdentListener{cookie: 0x1122334455667789}
	run := func() []byte {
		var out bytes.Buffer
		conn := &identRewriteConn{Conn: writeOnlyConn{&out}, listener: listener}
		for rest := original; len(rest) > 0; {
			n := min(7, len(rest))
			if _, err := conn.Write(rest[:n]); err != nil {
				t.Fatal(err)
			}
			rest = rest[n:]
		}
		return out.Bytes()
	}
	first := run()
	if !listener.rewritten.Load() || len(first) != len(original) {
		t.Fatal("first SERVER_IDENT not rewritten", len(first), len(original))
	}
	r := bytes.NewReader(first[26:])
	reader := transport.NewReader(r, 1<<20)
	hello, _ := reader.Read()
	server, err := reader.Read()
	message, _ := reader.Read()
	if err != nil || hello.Tag != transport.Hello || server.Tag != transport.ServerIdent || message.Tag != transport.Message || len(message.Segments) != 3 {
		t.Fatal("rewritten stream", hello.Tag, server.Tag, message.Tag, err)
	}
	if flags, cookie := binary.LittleEndian.Uint64(server.Segments[0][24:]), binary.LittleEndian.Uint64(server.Segments[0][32:]); flags != 0 || cookie != listener.cookie {
		t.Fatalf("flags %d cookie %#x", flags, cookie)
	}
	if !bytes.Equal(first[:26], original[:26]) {
		t.Fatal("banner changed")
	}
	if second := run(); !bytes.Equal(second, original) {
		t.Fatal("a later connection's SERVER_IDENT was rewritten")
	}
}

// TestHealthyPairNeedsTheMgrReceiptOfOpenAndReport: OSD write attempts
// followed by an injected failure and a lossy fault, with no MGR receipt,
// are not a healthy pair; neither is a receipt of another sequence or on
// another MGR session. Only the MGR's receipt of the attempted MMgrOpen and
// MMgrReport makes the session healthy.
func TestHealthyPairNeedsTheMgrReceiptOfOpenAndReport(t *testing.T) {
	since := time.Date(2026, 11, 20, 0, 0, 0, 0, time.UTC)
	lost := []handshakeEvent{
		{Time: "2026-11-20T00:00:01.005+0000", Conn: "0xa", Kind: "socket_failure_injected"},
		{Time: "2026-11-20T00:00:01.005+0000", Conn: "0xa", Kind: "fault_lossy"},
	}
	osd, manager := pairLogs(lost, nil, false)
	if _, err := healthyPair(osd, manager, since, 4167); err == nil || !strings.Contains(err.Error(), "receipt step 2 of 4") {
		t.Fatal("a report lost after its write attempt was accepted as healthy:", err)
	}
	osd, manager = pairLogs(nil, []handshakeEvent{
		{Time: "2026-11-20T00:00:01.005+0000", Process: 1, Conn: "0xb", Kind: "message_received", Message: "mgropen", Seq: "1"},
		{Time: "2026-11-20T00:00:01.006+0000", Process: 1, Conn: "0xb", Kind: "message_received", Message: "mgrreport", Seq: "7"},
	}, false)
	if _, err := healthyPair(osd, manager, since, 4167); err == nil {
		t.Fatal("a report of another sequence was accepted")
	}
	osd, manager = pairLogs(nil, nil, true)
	manager.Events[0].GlobalSeq = "13" // another session's CLIENT_IDENT
	if _, err := healthyPair(osd, manager, since, 4167); err == nil {
		t.Fatal("a receipt on another MGR session was accepted")
	}
	osd, manager = pairLogs(nil, nil, true)
	pair, err := healthyPair(osd, manager, since, 4167)
	if err != nil || pair.OSDConn != "0xa" || pair.MGRConn != "0xb" {
		t.Fatal("received open and report", pair, err)
	}
	if _, err := healthyPair(osd, manager, since.Add(time.Hour), 4167); err == nil {
		t.Fatal("a session before since was accepted")
	}
}

// TestInjectedCutNeedsTheInjectionMarker: a lossy fault without an injected
// socket failure, an injection logged before the injection was requested,
// and an injection on a connection that then logs no fault do not set the
// transport cut.
func TestInjectedCutNeedsTheInjectionMarker(t *testing.T) {
	activated := time.Date(2026, 11, 20, 0, 0, 1, 0, time.UTC)
	log := func(events ...handshakeEvent) handshakeLog { return handshakeLog{Daemon: "osd.0", Events: events} }
	fault := handshakeEvent{Time: "2026-11-20T00:00:02.000+0000", Conn: "0xa", Kind: "fault_lossy"}
	if _, _, ok := injectedCut(log(fault), activated); ok {
		t.Fatal("a generic lossy fault set the cut")
	}
	early := handshakeEvent{Time: "2026-11-20T00:00:00.500+0000", Conn: "0xa", Kind: "socket_failure_injected"}
	if _, _, ok := injectedCut(log(early, fault), activated); ok {
		t.Fatal("an injection before activation set the cut")
	}
	injected := handshakeEvent{Time: "2026-11-20T00:00:01.500+0000", Conn: "0xa", Kind: "socket_failure_injected"}
	other := handshakeEvent{Time: "2026-11-20T00:00:02.000+0000", Conn: "0xb", Kind: "fault_lossy"}
	if _, _, ok := injectedCut(log(injected, other), activated); ok {
		t.Fatal("a fault of another connection was correlated with the injection")
	}
	at, conn, ok := injectedCut(log(early, injected, fault), activated)
	if !ok || conn != "0xa" || !at.Equal(time.Date(2026, 11, 20, 0, 0, 1, 500_000_000, time.UTC)) {
		t.Fatal("injected cut", at, conn, ok)
	}
}

// TestHealthyPairKeepsEachMatchWithinOneSession covers the reused-pointer
// shapes on both sides: a MGR pointer that stops,
// is accepted again for another session and receives a new open seq 1 and
// report seq 2; an OSD pointer whose report attempt belongs to a later
// lifetime or to a retried identification; and a receipt only in an
// earlier MGR process. Each must be rejected; the single-session receipt
// is still accepted.
func TestHealthyPairKeepsEachMatchWithinOneSession(t *testing.T) {
	since := time.Date(2026, 11, 20, 0, 0, 0, 0, time.UTC)
	received := func(at, conn, msg, seq string) handshakeEvent {
		return ev(at, 1, conn, "message_received", func(e *handshakeEvent) { e.Message, e.Seq = msg, seq })
	}
	// Reviewer's case: old open seq 1 on 0xb, stop, accept, another
	// session's idents (13/41), then that session's open and report.
	osd, manager := pairLogs(nil, []handshakeEvent{
		received("01.005", "0xb", "mgropen", "1"),
		ev("01.006", 1, "0xb", "stop", nil),
		ev("01.007", 1, "0xb", "accept", nil),
		ev("01.008", 1, "0xb", "client_ident_received", func(e *handshakeEvent) { e.Flags, e.Cookie, e.GlobalSeq = "1", "0", "13" }),
		ev("01.009", 1, "0xb", "server_ident_sent", func(e *handshakeEvent) { e.GID, e.Flags, e.Cookie, e.GlobalSeq = "4167", "1", "0", "41" }),
		received("01.010", "0xb", "mgropen", "1"),
		received("01.011", "0xb", "mgrreport", "2"),
	}, false)
	if _, err := healthyPair(osd, manager, since, 4167); err == nil {
		t.Error("accepted a report from a new MGR connection lifetime with different global sequences")
	}
	// The same, with the second session on one accepted lifetime (a new
	// identification exchange, no stop in between).
	osd, manager = pairLogs(nil, []handshakeEvent{
		received("01.005", "0xb", "mgropen", "1"),
		ev("01.008", 1, "0xb", "client_ident_received", func(e *handshakeEvent) { e.Flags, e.Cookie, e.GlobalSeq = "1", "0", "13" }),
		received("01.011", "0xb", "mgrreport", "2"),
	}, false)
	if _, err := healthyPair(osd, manager, since, 4167); err == nil {
		t.Error("accepted a report from a later identification exchange of the MGR connection")
	}
	// OSD side: the report attempt belongs to a later lifetime of 0xa.
	osd, manager = pairLogs(nil, nil, true)
	osd.Events = append(osd.Events[:4],
		ev("01.004", 0, "0xa", "stop", nil),
		ev("01.005", 0, "0xa", "connect", nil),
		ev("01.006", 0, "0xa", "message_write_attempt", func(e *handshakeEvent) { e.Message, e.Seq = "mgrreport", "2" }))
	for i := range osd.Events {
		osd.Events[i].Endpoint = 0
	}
	if _, err := healthyPair(osd, manager, since, 4167); err == nil {
		t.Error("accepted an OSD report attempt from a later lifetime of the pointer")
	}
	// OSD side: a lossy retry identifies again before the report.
	osd, manager = pairLogs(nil, nil, true)
	osd.Events = append(osd.Events[:4],
		ev("01.005", 0, "0xa", "client_ident_sent", func(e *handshakeEvent) { e.Flags, e.Cookie, e.GlobalSeq = "1", "0", "14" }),
		ev("01.006", 0, "0xa", "message_write_attempt", func(e *handshakeEvent) { e.Message, e.Seq = "mgrreport", "2" }))
	if _, err := healthyPair(osd, manager, since, 4167); err == nil {
		t.Error("accepted an OSD report attempt from a retried identification")
	}
	// MGR side: the receipt is only in an earlier process; the latest
	// process restarted global sequences and has no receipt.
	osd, manager = pairLogs(nil, nil, true)
	manager.Processes = append(manager.Processes, handshakeProcess{Process: 2})
	if _, err := healthyPair(osd, manager, since, 4167); err == nil {
		t.Error("accepted a receipt from an earlier MGR process")
	}
	osd, manager = pairLogs(nil, nil, true)
	if _, err := healthyPair(osd, manager, since, 4167); err != nil {
		t.Error("single-session receipt rejected:", err)
	}
}

// TestInjectedCutStaysWithinTheInjectedLifetime: an injection on a lifetime
// that stops without a fault does not borrow the fault of a reused
// pointer's next lifetime.
func TestInjectedCutStaysWithinTheInjectedLifetime(t *testing.T) {
	activated := time.Date(2026, 11, 20, 0, 0, 1, 0, time.UTC)
	mgrEndpoint := func(e *handshakeEvent) { e.Endpoint = 0 }
	l := handshakeLog{Events: []handshakeEvent{
		ev("01.500", 0, "0xa", "socket_failure_injected", mgrEndpoint),
		ev("01.501", 0, "0xa", "stop", mgrEndpoint),
		ev("01.600", 0, "0xa", "connect", mgrEndpoint),
		ev("01.700", 0, "0xa", "fault_lossy", mgrEndpoint),
	}}
	if _, _, ok := injectedCut(l, activated); ok {
		t.Error("an injection borrowed the fault of a reused pointer's next lifetime")
	}
	l.Events = []handshakeEvent{l.Events[0], ev("01.501", 0, "0xa", "fault_lossy", mgrEndpoint), ev("01.502", 0, "0xa", "stop", mgrEndpoint)}
	if _, conn, ok := injectedCut(l, activated); !ok || conn != "0xa" {
		t.Error("native order (injection, lossy fault, stop) rejected")
	}
}

// TestSpecimenStepsStayWithinTheClaimedLifetime: the specimen's reconnect,
// reset and fresh identification must follow the stateful READY on the
// same lifetime; a reused pointer's later events do not complete it.
func TestSpecimenStepsStayWithinTheClaimedLifetime(t *testing.T) {
	cut := time.Date(2026, 11, 20, 0, 0, 1, 0, time.UTC)
	claimed := ev("01.000", 2, "0xa", "ready", func(e *handshakeEvent) { e.Line, e.Lossy, e.ServerCookie = 10, "0", "k1" })
	rest := []handshakeEvent{
		ev("01.100", 2, "0xa", "fault_reconnect", nil),
		ev("01.101", 2, "0xa", "reconnect_sent", func(e *handshakeEvent) { e.Cookie, e.PeerCookie = "0", "k1" }),
		ev("01.102", 2, "0xa", "reset_received", func(e *handshakeEvent) { e.Full = "1" }),
		ev("01.103", 2, "0xa", "reset_session", nil),
		ev("01.104", 2, "0xa", "client_ident_sent", func(e *handshakeEvent) { e.GlobalSeq = "63" }),
		ev("01.105", 2, "0xa", "server_ident_received", func(e *handshakeEvent) { e.GID, e.Flags, e.Cookie, e.GlobalSeq = "4788", "1", "0", "2" }),
		ev("01.106", 2, "0xa", "ready", func(e *handshakeEvent) { e.Lossy = "1" }),
	}
	one := handshakeLog{Events: append([]handshakeEvent{claimed}, rest...)}
	if step, _ := specimenSteps(one, claimed, cut, "63", "2", 4788); step != specimenStepCount {
		t.Error("specimen in one lifetime stopped at step", step)
	}
	reused := handshakeLog{Events: append([]handshakeEvent{claimed, ev("01.050", 2, "0xa", "stop", nil), ev("01.060", 2, "0xa", "connect", nil)}, rest...)}
	if step, _ := specimenSteps(reused, claimed, cut, "63", "2", 4788); step == specimenStepCount {
		t.Error("specimen completed by a reused pointer's next lifetime")
	}
}

// TestIdentExchangeStaysWithinOneSession: the acceptor test's CLIENT_IDENT
// and SERVER_IDENT must be one session of osd.0's latest process.
func TestIdentExchangeStaysWithinOneSession(t *testing.T) {
	client := ev("01.000", 2, "0xa", "client_ident_sent", func(e *handshakeEvent) { e.GlobalSeq = "12" })
	server := ev("01.001", 2, "0xa", "server_ident_received", func(e *handshakeEvent) { e.GlobalSeq = "3" })
	l := handshakeLog{Processes: []handshakeProcess{{Process: 1}, {Process: 2}}, Events: []handshakeEvent{client, server}}
	if _, _, ok := identExchange(l, "12", "3"); !ok {
		t.Error("one session rejected")
	}
	l.Events = []handshakeEvent{client, ev("01.000", 2, "0xa", "stop", nil), ev("01.000", 2, "0xa", "connect", nil), server}
	if _, _, ok := identExchange(l, "12", "3"); ok {
		t.Error("paired across a reused pointer's lifetimes")
	}
	l.Events = []handshakeEvent{client, ev("01.000", 2, "0xa", "client_ident_sent", func(e *handshakeEvent) { e.GlobalSeq = "13" }), server}
	if _, _, ok := identExchange(l, "12", "3"); ok {
		t.Error("paired across a retried identification")
	}
	old := client
	old.Process = 1
	oldServer := server
	oldServer.Process = 1
	l.Events = []handshakeEvent{old, oldServer}
	if _, _, ok := identExchange(l, "12", "3"); ok {
		t.Error("paired in an earlier OSD process whose global sequences restarted")
	}
}

// TestFreshPairKeepsTheConnectorIdentification: a MON's MGR client sends a
// CLIENT_IDENT that is not lossy and carries a cookie, a stock OSD's is
// lossy without one. Each connector's session is accepted only with its
// own spec, the MGR side must show the same flags and cookie presence, and
// the MON must still adopt the lossy SERVER_IDENT (READY lossy) and get no
// server cookie.
func TestFreshPairKeepsTheConnectorIdentification(t *testing.T) {
	since := time.Date(2026, 11, 20, 0, 0, 0, 0, time.UTC)
	monLogs := func() (handshakeLog, handshakeLog) {
		connector, manager := pairLogs(nil, nil, true)
		connector.Daemon = "mon.a"
		connector.Events[0].Flags, connector.Events[0].Cookie = "0", "k1"
		manager.Events[0].Flags, manager.Events[0].Cookie = "0", "k2"
		return connector, manager
	}
	osd, manager := pairLogs(nil, nil, true)
	if _, err := freshPair(osd, manager, since, 4167, osdPairSpec); err != nil {
		t.Error("OSD session rejected with the OSD spec:", err)
	}
	if _, err := freshPair(osd, manager, since, 4167, monPairSpec); err == nil {
		t.Error("a lossy CLIENT_IDENT without a cookie was accepted as the MON's")
	}
	mon, manager := monLogs()
	if _, err := freshPair(mon, manager, since, 4167, monPairSpec); err != nil {
		t.Error("MON session rejected with the MON spec:", err)
	}
	if _, err := freshPair(mon, manager, since, 4167, osdPairSpec); err == nil {
		t.Error("a CLIENT_IDENT with a cookie was accepted as the OSD's")
	}
	mon, manager = monLogs()
	manager.Events[0].Flags = "1"
	if _, err := freshPair(mon, manager, since, 4167, monPairSpec); err == nil {
		t.Error("an MGR-side identification with other flags was accepted")
	}
	mon, manager = monLogs()
	mon.Events[2].Lossy = "0"
	if _, err := freshPair(mon, manager, since, 4167, monPairSpec); err == nil {
		t.Error("a MON session that did not adopt the lossy SERVER_IDENT was accepted")
	}
	mon, manager = monLogs()
	mon.Events[1].Cookie = "k3"
	if _, err := freshPair(mon, manager, since, 4167, monPairSpec); err == nil {
		t.Error("a SERVER_IDENT with a cookie was accepted")
	}
}

// TestMonClientEndpointReadsTheUnboundAddress: the MON's MGR client
// messenger sends an address of type ANY, which Ceph prints bare; a msgr2
// entry is taken as it is; an identification before since or of an
// earlier process is not used.
func TestMonClientEndpointReadsTheUnboundAddress(t *testing.T) {
	since := time.Date(2026, 11, 20, 0, 0, 1, 0, time.UTC)
	sent := func(at string, process int, addrs string) handshakeEvent {
		return ev(at, process, "0xa", "client_ident_sent", func(e *handshakeEvent) { e.Addrs = addrs })
	}
	l := handshakeLog{Processes: []handshakeProcess{{Process: 1}, {Process: 2}}, Events: []handshakeEvent{
		sent("00.500", 2, "192.0.2.9:0/111"),
		sent("01.500", 1, "192.0.2.9:0/222"),
		sent("01.600", 2, "192.0.2.2:0/1988698092"),
	}}
	if got, ok := monClientEndpoint(l, since); !ok || got != "any:192.0.2.2:0/1988698092" {
		t.Error("type ANY address", got, ok)
	}
	l.Events = []handshakeEvent{sent("01.600", 2, "[v2:192.0.2.2:6800/5,v1:192.0.2.2:6789/5]")}
	if got, ok := monClientEndpoint(l, since); !ok || got != "192.0.2.2:6800/5" {
		t.Error("msgr2 entry", got, ok)
	}
	l.Events = []handshakeEvent{sent("01.600", 2, "[2001:db8::2]:0/1988")}
	if got, ok := monClientEndpoint(l, since); !ok || got != "any:[2001:db8::2]:0/1988" {
		t.Error("type ANY IPv6 address", got, ok)
	}
	l.Events = []handshakeEvent{sent("00.600", 2, "192.0.2.2:0/1")}
	if _, ok := monClientEndpoint(l, since); ok {
		t.Error("an identification before since was used")
	}
}

type writeOnlyConn struct{ io.Writer }

func (c writeOnlyConn) Read([]byte) (int, error)         { return 0, io.EOF }
func (c writeOnlyConn) Close() error                     { return nil }
func (c writeOnlyConn) LocalAddr() net.Addr              { return nil }
func (c writeOnlyConn) RemoteAddr() net.Addr             { return nil }
func (c writeOnlyConn) SetDeadline(time.Time) error      { return nil }
func (c writeOnlyConn) SetReadDeadline(time.Time) error  { return nil }
func (c writeOnlyConn) SetWriteDeadline(time.Time) error { return nil }

// pairLogs are synthetic receipts shaped like a fresh lossy osd.0 to MGR
// session: the OSD's ident exchange, READY and write attempts of MMgrOpen
// seq 1 and MMgrReport seq 2, and on the MGR the matching session. extra
// events follow on each side.
func pairLogs(osdExtra, mgrExtra []handshakeEvent, mgrReceives bool) (handshakeLog, handshakeLog) {
	osd := handshakeLog{Daemon: "osd.0", Events: []handshakeEvent{
		{Time: "2026-11-20T00:00:01.000+0000", Conn: "0xa", Kind: "client_ident_sent", Flags: "1", Cookie: "0", GlobalSeq: "12"},
		{Time: "2026-11-20T00:00:01.001+0000", Conn: "0xa", Kind: "server_ident_received", GID: "4167", Flags: "1", Cookie: "0", GlobalSeq: "40"},
		{Time: "2026-11-20T00:00:01.002+0000", Conn: "0xa", Kind: "ready", Lossy: "1", ServerCookie: "0"},
		{Time: "2026-11-20T00:00:01.003+0000", Conn: "0xa", Kind: "message_write_attempt", Message: "mgropen", Seq: "1"},
		{Time: "2026-11-20T00:00:01.004+0000", Conn: "0xa", Kind: "message_write_attempt", Message: "mgrreport", Seq: "2"},
	}}
	manager := handshakeLog{Daemon: "mgr.a", Processes: []handshakeProcess{{Process: 1}}, Events: []handshakeEvent{
		{Time: "2026-11-20T00:00:01.000+0000", Process: 1, Conn: "0xb", Kind: "client_ident_received", Flags: "1", Cookie: "0", GlobalSeq: "12"},
		{Time: "2026-11-20T00:00:01.001+0000", Process: 1, Conn: "0xb", Kind: "server_ident_sent", GID: "4167", Flags: "1", Cookie: "0", GlobalSeq: "40"},
	}}
	if mgrReceives {
		manager.Events = append(manager.Events,
			handshakeEvent{Time: "2026-11-20T00:00:01.005+0000", Process: 1, Conn: "0xb", Kind: "message_received", Message: "mgropen", Seq: "1"},
			handshakeEvent{Time: "2026-11-20T00:00:01.006+0000", Process: 1, Conn: "0xb", Kind: "message_received", Message: "mgrreport", Seq: "2"})
	}
	osd.Events = append(osd.Events, osdExtra...)
	manager.Events = append(manager.Events, mgrExtra...)
	return osd, manager
}

// ev is a synthetic handshake event at second.millis of 2026-11-20T00:00.
func ev(at string, process int, conn, kind string, set func(*handshakeEvent)) handshakeEvent {
	e := handshakeEvent{Time: "2026-11-20T00:00:" + at + "+0000", Process: process, Conn: conn, Kind: kind}
	if set != nil {
		set(&e)
	}
	return e
}
