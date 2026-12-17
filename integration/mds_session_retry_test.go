package integration_test

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// mdsRetryHighSeq is the global sequence the test raises the resumed session
// to before the stale resume: NewInstance starts every instance below 1<<62,
// so a second instance's next sequence is below it.
const mdsRetryHighSeq = uint64(3) << 61

// mdsRetryLog is the receipt of the fixture control mds-fresh-messenger-log
// (integration/fixture/mds_fresh_messenger_log.go).
type mdsRetryLog struct {
	Label    string `json:"label"`
	Action   string `json:"action"`
	Admitted bool   `json:"admitted"`
	MDS      string `json:"mds"`
	GID      uint64 `json:"gid"`
	Debug    *struct {
		GID       uint64 `json:"gid"`
		Requested string `json:"requested"`
		Prior     string `json:"prior"`
		Applied   string `json:"applied"`
		Restored  string `json:"restored"`
		State     string `json:"state"`
	} `json:"debug"`
	Log   *handshakeLog `json:"log"`
	Error string        `json:"error"`
}

func requestMDSRetryLog(ctx context.Context, dir, label, action string, endpoint ...string) (mdsRetryLog, error) {
	var receipt mdsRetryLog
	args := append([]string{label, action}, endpoint...)
	if err := testcluster.RequestControl(ctx, dir, "mds-fresh-messenger-log", "mds-fresh-messenger-log-completed", args...); err != nil {
		return receipt, err
	}
	data, err := os.ReadFile(filepath.Join(dir, "mds-fresh-messenger-log.json"))
	if err != nil {
		return receipt, err
	}
	if err := json.Unmarshal(data, &receipt); err != nil {
		return receipt, err
	}
	if receipt.Label != label || receipt.Action != action || !receipt.Admitted {
		return receipt, fmt.Errorf("MDS Messenger log receipt %q/%q admitted=%v differs from request %q/%q", receipt.Label, receipt.Action, receipt.Admitted, label, action)
	}
	if receipt.Error != "" {
		return receipt, errors.New(receipt.Error)
	}
	return receipt, nil
}

// mdsRetryAttempt is one resume of the test as the MDS must have handled
// it: the SESSION_RECONNECT sequences it received and the answer it chose
// before the reconnect was accepted. Retry is "", "retry_sent" or
// "retry_global_sent"; FirstGlobal 0 stands for a stale sequence below the
// session's previous one, which the second instance takes.
type mdsRetryAttempt struct {
	FirstGlobal, FirstConnect uint64
	Retry                     string
	Global, Connect           uint64
}

// mdsRetryVerdict compares the MDS's own handshake events for the client
// address with the fresh identification at fresh and the attempts in order:
// the identification, then for each attempt its received SESSION_RECONNECT,
// the retry it answered (if any) and the resent SESSION_RECONNECT, the reuse
// of the existing connection and SESSION_RECONNECT_OK. No other resume
// outcome (SESSION_RESET, another retry) may appear, and none may sit among
// the events whose connection never named a peer.
func mdsRetryVerdict(log handshakeLog, fresh uint64, attempts []mdsRetryAttempt) error {
	outcomes := []string{"client_ident_received", "reconnect_received", "reset_sent", "retry_sent", "retry_global_sent", "reconnect_existing", "reconnect_ok_sent"}
	for _, e := range log.Unattributed {
		for _, kind := range outcomes {
			if e.Kind == kind {
				return fmt.Errorf("inconclusive: %s on a connection whose peer the MDS never named: %v", kind, e)
			}
		}
	}
	got := log.kinds(outcomes...)
	if len(log.Processes) != 1 {
		return fmt.Errorf("the MDS log has %d daemon start banners, not one", len(log.Processes))
	}
	type step struct {
		kind            string
		global, connect uint64
		stale           bool // global below the previously accepted one
	}
	want := []step{{kind: "client_ident_received", global: fresh}}
	for _, a := range attempts {
		want = append(want, step{kind: "reconnect_received", global: a.FirstGlobal, connect: a.FirstConnect, stale: a.FirstGlobal == 0})
		if a.Retry != "" {
			want = append(want, step{kind: a.Retry}, step{kind: "reconnect_received", global: a.Global, connect: a.Connect})
		}
		want = append(want, step{kind: "reconnect_existing"}, step{kind: "reconnect_ok_sent"})
	}
	if len(got) != len(want) {
		return fmt.Errorf("the MDS logged %d identification and resume events for the client, want %d: %v", len(got), len(want), got)
	}
	accepted := uint64(0)
	for i, w := range want {
		e := got[i]
		if e.Kind != w.kind {
			return fmt.Errorf("MDS event %d is %s, want %s: %v", i, e.Kind, w.kind, got)
		}
		if w.kind != "client_ident_received" && w.kind != "reconnect_received" {
			continue
		}
		global, err := strconv.ParseUint(e.GlobalSeq, 10, 64)
		if err != nil {
			return fmt.Errorf("MDS event %d global sequence %q: %w", i, e.GlobalSeq, err)
		}
		switch {
		case w.stale && global >= accepted:
			return fmt.Errorf("MDS event %d received global sequence %d, want one below the accepted %d", i, global, accepted)
		case !w.stale && global != w.global:
			return fmt.Errorf("MDS event %d received global sequence %d, want %d", i, global, w.global)
		}
		if w.kind == "reconnect_received" && e.ConnectSeq != strconv.FormatUint(w.connect, 10) {
			return fmt.Errorf("MDS event %d received connect sequence %s, want %d", i, e.ConnectSeq, w.connect)
		}
		if !w.stale {
			accepted = max(accepted, global)
		}
	}
	return nil
}

// TestCephMDSSessionRetryIntegration provokes, from a stock MDS of the pinned
// release, the two resume answers it gives a client deterministically and
// requires the internal stateful handshake (policy.HandshakeResumeCephFS)
// to follow each to SESSION_RECONNECT_OK and an acknowledged keepalive.
// One client instance identifies afresh (policy.HandshakeFreshCephFS),
// closes the connection and resumes twice, so the MDS's existing connection
// holds connect sequence 2. A resume from the first, stale state sends
// connect sequence 1: the MDS answers SESSION_RETRY with its 2 and the
// client must accept 3. The session is then resumed with its global
// sequence raised to mdsRetryHighSeq, and a second client instance, whose
// sequence starts below 1<<62, resumes the same session identity: the MDS
// answers SESSION_RETRY_GLOBAL with mdsRetryHighSeq+1 and the client must
// accept exactly mdsRetryHighSeq+2 (pinned ceph/ceph/blob/v20.2.4/src/msg/
// async/ProtocolV2.cc handle_reconnect, stale global_seq and stale
// connect_seq branches; src/ceph_mds.cc gives CLIENT peers the
// stateful_server policy). Each answer is also read from the MDS's own
// debug_ms 5 log (fixture control mds-fresh-messenger-log), never through
// the Go library: the received sequences of every SESSION_RECONNECT, the
// answer and the reuse of the existing connection, with no SESSION_RESET.
//
// Not established: the WAIT answer and the RETRY_GLOBAL of a racing replace.
// A pinned MDS answers SESSION_RECONNECT with WAIT only for a connect
// sequence race lost to an existing connection of a non-server policy, and a
// CLIENT_IDENT with WAIT only for a connection race lost the same way or
// while the existing connection is being replaced. CLIENT peers of an MDS have
// a server policy, so only the replacing window remains: it lasts from
// reuse_connection to the existing connection's ready() on another worker
// thread and is a timing race, not a state a test can set.
//
//scenario:row mds-session-retry.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-1.osd-profile-replicated-pg-reply-v8.t-mdssessionretry key=aes service=aes mode=crc family=4 stress= runtime=host osd=1 osd_store=bluestore osd_replicas=1 osd_profile=replicated-pg-reply-v8 mds_fresh=1 capabilities=mds-session-retry
//scenario:row mds-session-retry.aes256k.ip6.container.osd-store-memstore.osd-replicas-1.osd-profile-replicated-pg-reply-v8.t-mdssessionretry key=aes256k service=aes256k family=6 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=replicated-pg-reply-v8 mds_fresh=1 capabilities=mds-session-retry
//scenario:covers CLIENT to MDS/CephFS
//fixture:shareable Messenger resumes only, no CephFS session; one MDS debug_ms window restored with checked readback in t.Cleanup
func TestCephMDSSessionRetryIntegration(t *testing.T) {
	if os.Getenv("CEPH_MSGR_TEST_MDS_FRESH") != "1" {
		t.Skip("set CEPH_MSGR_TEST_MDS_FRESH=1 for owned native MDS session resume answers")
	}
	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if dir == "" {
		t.Fatal("MDS session retry acceptance requires the disposable fixture controller")
	}
	wantClientKey, err := mdsFreshExpectedKeyType(os.Getenv("CEPH_MSGR_TEST_KEY_TYPE"))
	if err != nil {
		t.Fatal("select dedicated client key profile", err)
	}
	mode, err := mdsFreshConnectionMode(os.Getenv("CEPH_MSGR_TEST_CONNECTION_MODE"))
	if err != nil {
		t.Fatal("select MDS connection mode", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	var oracle nativeMDSFresh
	if err := readMDSFreshJSON(filepath.Join(dir, "mds-fresh-oracle.json"), &oracle); err != nil {
		t.Fatal("read owned MDS fresh oracle", err)
	}
	identity := os.Getenv("CEPH_MSGR_MDS_FRESH_IDENTITY")
	token, tokenErr := hex.DecodeString(oracle.Token)
	if oracle.Source != mdsFreshSource || tokenErr != nil || len(token) != 16 || identity != "client.mds-fresh-"+oracle.Token || oracle.ClientIdentity != identity || oracle.MDS.GID == 0 || oracle.MDS.Rank != 0 || oracle.MDS.State != "up:active" || oracle.MDS.Name == "" || oracle.MDS.Nonce == 0 {
		t.Fatal("owned active-rank MDS oracle identity or provenance differs")
	}
	endpoint, err := netip.ParseAddrPort(oracle.MDS.Endpoint)
	if err != nil || endpoint.Port() == 0 || endpoint.Addr().Zone() != "" {
		t.Fatal("MDS oracle requires a numeric unscoped endpoint")
	}
	target := ceph.Address{Type: 2, Nonce: oracle.MDS.Nonce, Endpoint: endpoint}
	keyBytes, err := os.ReadFile(os.Getenv("CEPH_MSGR_MDS_FRESH_KEY_FILE"))
	if err != nil {
		t.Fatal("read dedicated MDS fresh credential", err)
	}
	key, err := cephx.ParseKey(strings.TrimSpace(string(keyBytes)))
	if err != nil || key.Type() != wantClientKey {
		t.Fatal("dedicated client key differs from the selected profile", err)
	}
	auth, err := cephx.NewClient(identity, key, ceph.EntityTypeAuth|ceph.EntityTypeMgr|ceph.EntityTypeMDS)
	if err != nil {
		t.Fatal(err)
	}
	dial := testcluster.Dialer()
	monEndpoint := testcluster.PeerEndpoint("mon.a")
	monAddress, err := netip.ParseAddrPort(monEndpoint)
	if err != nil || monAddress.Port() == 0 {
		t.Fatal("fixture MON address is not numeric")
	}
	monConn, err := dial(ctx, "tcp", monEndpoint)
	if err != nil {
		t.Fatal("dial fixture MON", err)
	}
	mon, err := policy.Handshake(ctx, monConn, policy.DialOptions{Target: ceph.Address{Type: 2, Endpoint: monAddress},
		Role:    1,
		Profile: policy.Profile{MonPG: isReplicatedPGFixtureProfile()},
		Auth:    policy.MonAuth{Client: auth},
		Mode:    mode,
		Limit:   mdsFreshLimit,
		Timeout: 10 * time.Second})
	if err != nil {
		t.Fatal("authenticate dedicated identity with MON", err)
	}
	defer cleanuptest.Close(mon.Conn)
	authorizer, err := auth.Authorizer(ceph.EntityTypeMDS)
	if err != nil {
		t.Fatal("obtain MDS service ticket", err)
	}
	mdsAuth := policy.ServiceAuth{Authorizer: authorizer}

	// The window is restored even when the test fails, before the fixture
	// may hand the MDS to a later test.
	t.Cleanup(func() {
		restore, stop := context.WithTimeout(context.Background(), 3*time.Minute)
		defer stop()
		receipt, err := requestMDSRetryLog(restore, dir, "restore", "debug-off")
		if err != nil || receipt.Debug == nil || receipt.Debug.State != "restored-verified" || receipt.Debug.Restored != receipt.Debug.Prior {
			t.Error("restore the MDS debug_ms window", err, receipt.Debug)
		}
	})
	opened, err := requestMDSRetryLog(ctx, dir, "open", "debug-on")
	if err != nil || opened.Debug == nil || opened.Debug.Applied != "5/5" || opened.Debug.GID != oracle.MDS.GID || opened.MDS != oracle.MDS.Name {
		t.Fatal("open the MDS debug_ms window", err, opened.Debug)
	}

	keepalive := func(label string, tr *messenger.Transport) {
		t.Helper()
		var evidence mdsFreshEvidence
		err := mdsFreshKeepalive(ctx, tr, &evidence)
		_ = tr.Conn.Close()
		if err != nil || !evidence.ACKVerified {
			t.Fatal(label, "keepalive on the MDS connection", err)
		}
	}
	fresh := func(label string, instance *messenger.Instance) *messenger.Transport {
		t.Helper()
		conn, err := dial(ctx, "tcp", target.Endpoint.String())
		if err != nil {
			t.Fatal(label, "dial the owned MDS", err)
		}
		tr, err := policy.HandshakeFreshCephFS(ctx, conn, policy.DialOptions{Target: target,
			Instance: instance,
			Auth:     mdsAuth,
			Mode:     mode,
			Limit:    mdsFreshLimit,
			Timeout:  10 * time.Second}, oracle.MDS.Rank)
		if err != nil {
			t.Fatal(label, "fresh stateful MDS identification", err)
		}
		if tr.GlobalID != auth.GlobalID || tr.Resume.ConnectSeq != 0 || tr.Resume.ServerCookie == 0 || len(tr.Resume.Addresses) != 1 || tr.Resume.Addresses[0].Nonce != instance.Nonce() {
			t.Fatal(label, "fresh stateful identity differs", tr.Resume)
		}
		keepalive(label, tr)
		return tr
	}
	resume := func(label string, state messenger.ResumeState) messenger.ResumeState {
		t.Helper()
		conn, err := dial(ctx, "tcp", target.Endpoint.String())
		if err != nil {
			t.Fatal(label, "dial the owned MDS", err)
		}
		tr, err := policy.HandshakeResumeCephFS(ctx, conn, policy.DialOptions{Target: target,
			Auth:    mdsAuth,
			Mode:    mode,
			Limit:   mdsFreshLimit,
			Timeout: 10 * time.Second}, state)
		if err != nil {
			t.Fatal(label, "resume the stateful MDS session", err)
		}
		// No message was ever sent in either direction.
		if tr.PeerSequence != 0 || tr.GlobalID != auth.GlobalID {
			t.Fatal(label, "resumed MDS session reports peer sequence", tr.PeerSequence, "global ID", tr.GlobalID)
		}
		keepalive(label, tr)
		return tr.Resume
	}

	first, err := messenger.NewInstance()
	if err != nil {
		t.Fatal(err)
	}
	s0 := fresh("fresh", first).Resume
	s1 := resume("resume 1", s0)
	s2 := resume("resume 2", s1)
	if s1.ConnectSeq != 1 || s2.ConnectSeq != 2 || s1.GlobalSeq <= s0.GlobalSeq || s2.GlobalSeq <= s1.GlobalSeq {
		t.Fatal("ordinary resumes did not advance the sequences", s0, s1, s2)
	}
	// The MDS holds connect sequence 2; the stale state sends 1.
	retried := resume("stale connect sequence", s0)
	if retried.ConnectSeq != 3 || retried.GlobalSeq <= s2.GlobalSeq {
		t.Fatalf("after the MDS's SESSION_RETRY with its connect sequence 2 the client resumed with connect sequence %d, want 3", retried.ConnectSeq)
	}
	raise := retried
	raise.GlobalSeq = mdsRetryHighSeq
	raised := resume("raised global sequence", raise)
	if raised.GlobalSeq != mdsRetryHighSeq+1 || raised.ConnectSeq != 4 {
		t.Fatal("raised resume sequences differ", raised)
	}
	// A second instance resumes the same session identity from below.
	second, err := messenger.NewInstance()
	if err != nil {
		t.Fatal(err)
	}
	if second.Nonce() == first.Nonce() {
		t.Fatal("two instances sampled one nonce")
	}
	stale := fresh("second instance", second).Resume
	stale.Addresses, stale.ClientCookie, stale.ServerCookie = raised.Addresses, raised.ClientCookie, raised.ServerCookie
	stale.GlobalSeq, stale.ConnectSeq, stale.InSeq, stale.Features, stale.GlobalID = 0, raised.ConnectSeq, raised.InSeq, raised.Features, raised.GlobalID
	global := resume("stale global sequence", stale)
	if global.GlobalSeq != mdsRetryHighSeq+2 || global.ConnectSeq != 5 {
		t.Fatalf("after the MDS's SESSION_RETRY_GLOBAL with its global sequence %d the client resumed with global sequence %d and connect sequence %d, want %d and 5", mdsRetryHighSeq+1, global.GlobalSeq, global.ConnectSeq, mdsRetryHighSeq+2)
	}

	client := s0.Addresses[0]
	scanned, err := requestMDSRetryLog(ctx, dir, "scan", "scan", fmt.Sprintf("%s/%d", client.Endpoint, client.Nonce))
	if err != nil || scanned.Log == nil {
		t.Fatal("read the MDS Messenger log", err)
	}
	attempts := []mdsRetryAttempt{
		{FirstGlobal: s1.GlobalSeq, FirstConnect: 1},
		{FirstGlobal: s2.GlobalSeq, FirstConnect: 2},
		{FirstGlobal: retried.GlobalSeq, FirstConnect: 1, Retry: "retry_sent", Global: retried.GlobalSeq, Connect: 3},
		{FirstGlobal: raised.GlobalSeq, FirstConnect: 4},
		{FirstGlobal: 0, FirstConnect: 5, Retry: "retry_global_sent", Global: global.GlobalSeq, Connect: 5},
	}
	// The MDS's decisions are the evidence of this test: log them either way.
	t.Logf("client: fresh gs=%d; resumes cs/gs %d/%d, %d/%d, retry %d/%d, raised %d/%d, retry-global %d/%d", s0.GlobalSeq, s1.ConnectSeq, s1.GlobalSeq, s2.ConnectSeq, s2.GlobalSeq, retried.ConnectSeq, retried.GlobalSeq, raised.ConnectSeq, raised.GlobalSeq, global.ConnectSeq, global.GlobalSeq)
	for _, e := range scanned.Log.kinds("client_ident_received", "reconnect_received", "reset_sent", "retry_sent", "retry_global_sent", "reconnect_existing", "reconnect_ok_sent") {
		t.Log("MDS:", e)
	}
	if err := mdsRetryVerdict(*scanned.Log, s0.GlobalSeq, attempts); err != nil {
		t.Fatal("MDS log of the resumes", err)
	}
}

// TestMDSRetryVerdictReadsTheDaemonDecisions checks the log verdict of
// TestCephMDSSessionRetryIntegration on synthetic events: the expected
// sequence passes, and a missing retry, a reset, a non-stale first global
// sequence, a wrong connect sequence and an unattributed outcome fail.
func TestMDSRetryVerdictReadsTheDaemonDecisions(t *testing.T) {
	ev := func(kind string, global, connect uint64) handshakeEvent {
		e := handshakeEvent{Kind: kind}
		if kind == "client_ident_received" || kind == "reconnect_received" {
			e.GlobalSeq = strconv.FormatUint(global, 10)
		}
		if kind == "reconnect_received" {
			e.ConnectSeq = strconv.FormatUint(connect, 10)
		}
		return e
	}
	attempts := []mdsRetryAttempt{
		{FirstGlobal: 11, FirstConnect: 1},
		{FirstGlobal: 12, FirstConnect: 1, Retry: "retry_sent", Global: 12, Connect: 3},
		{FirstGlobal: 0, FirstConnect: 4, Retry: "retry_global_sent", Global: 100, Connect: 4},
	}
	good := func() handshakeLog {
		return handshakeLog{Processes: []handshakeProcess{{Process: 1}}, Events: []handshakeEvent{
			ev("accept", 0, 0), ev("client_ident_received", 10, 0), ev("fault_standby", 0, 0),
			ev("reconnect_received", 11, 1), ev("reconnect_existing", 0, 0), ev("reconnect_ok_sent", 0, 0),
			ev("reconnect_received", 12, 1), ev("retry_sent", 0, 0), ev("reconnect_received", 12, 3), ev("reconnect_existing", 0, 0), ev("reconnect_ok_sent", 0, 0),
			ev("reconnect_received", 5, 4), ev("retry_global_sent", 0, 0), ev("reconnect_received", 100, 4), ev("reconnect_existing", 0, 0), ev("reconnect_ok_sent", 0, 0), ev("stop", 0, 0),
		}}
	}
	if err := mdsRetryVerdict(good(), 10, attempts); err != nil {
		t.Fatal("expected sequence refused:", err)
	}
	for name, edit := range map[string]func(*handshakeLog){
		"missing retry":        func(l *handshakeLog) { l.Events = append(l.Events[:7], l.Events[8:]...) },
		"reset instead":        func(l *handshakeLog) { l.Events[12].Kind = "reset_sent" },
		"global not stale":     func(l *handshakeLog) { l.Events[11].GlobalSeq = "12" },
		"wrong connect":        func(l *handshakeLog) { l.Events[8].ConnectSeq = "2" },
		"wrong fresh sequence": func(l *handshakeLog) { l.Events[1].GlobalSeq = "9" },
		"second process":       func(l *handshakeLog) { l.Processes = append(l.Processes, handshakeProcess{Process: 2}) },
		"unattributed outcome": func(l *handshakeLog) { l.Unattributed = []handshakeEvent{ev("retry_sent", 0, 0)} },
	} {
		l := good()
		edit(&l)
		if err := mdsRetryVerdict(l, 10, attempts); err == nil {
			t.Error(name, "was accepted")
		}
	}
}
