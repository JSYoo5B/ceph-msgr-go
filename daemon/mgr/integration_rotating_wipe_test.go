package mgr

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// wipeFingerprints computes HMAC-SHA256 over a random per-run probe
// with each held rotating key. The test compares the results in memory
// and never logs them.
func wipeFingerprints(d *Daemon, probe []byte) map[uint64][]byte {
	d.core.Lock()
	defer d.core.Unlock()
	held := d.core.StateLocked().RotatingKeys.Keys
	out := make(map[uint64][]byte, len(held))
	for _, held := range held {
		if key, ok := d.core.RotatingKeyLocked(held.ID); ok {
			out[held.ID] = key.Signature(probe)
		}
	}
	return out
}

// TestCephMgrDaemonRotatingWipeIntegration is the native auth-epoch
// invalidation cell of Daemon: one `auth wipe-rotating-service-keys`
// on a disposable one-OSD, two-MGR fixture whose service keys are never
// restored.
//
// A scoped mgr.<id> daemon becomes the MON-selected active MGR (the stock
// MGRs are stopped and failed out), publishes a rotating set and accepts
// the stock osd.0's authenticated session on a Go listener. A CLIENT MGR
// service ticket issued by the stock MON is retained with at least nine
// seconds of validity; an authorizer built from it is admitted by the
// listener before the wipe. The wipe is then submitted once through the
// admin connection; a failed or uncertain submission is never repeated.
// The independently read `mon dump` epoch and auth_epoch must advance, and
// the daemon's MON session must reach that auth epoch.
//
// Invalidation, joined from independent observations: a second authorizer
// of the retained pre-wipe ticket, presented as soon as the daemon holds
// the raised auth epoch and while the ticket is still valid, is refused as
// an authorizer whose secret ID is no longer held or whose ticket no held
// key decrypts, and the client sees the explicit -EACCES; the daemon
// counts one more
// invalidation and publishes a nonempty set carrying that invalidation
// count and the current MON session; that set's keys share no keyed
// fingerprint with the pre-wipe keys. Secret IDs and MaxVersion may repeat
// after a wipe (KeyServer::prepare_rotating_update rebuilds the MGR ring
// from version zero), so neither is used as replacement proof; they are
// logged with the fingerprint relation only.
//
// Fresh post-wipe handshakes: the admin connection's renewed MGR ticket,
// fetched after the post-wipe set was published, is admitted; closing the
// stock OSD's pre-wipe session makes osd.0 reconnect, and its first
// admitted session is verified against the post-wipe set, which shares no
// key with the pre-wipe one. Refusals of osd.0 in between are logged. The
// surviving pre-wipe OSD session is recorded but is neither observation.
//
// Not verified: stale-reply races (a deterministic synthetic control,
// TestMgrDaemonStaleRotatingReplyCannotRepublish), stock MGR peers after a
// wipe, CRC mode, IPv6, and restoration of the wiped service keys, which
// the cluster cannot undo.
//
// Pinned sources: ceph/ceph/blob/v20.2.4/src/mon/AuthMonitor.cc (wipe
// command, auth epoch bump), ceph/ceph/blob/v20.2.4/src/auth/cephx/CephxKeyServer.cc
// (prepare_rotating_update), ceph/ceph/blob/v20.2.4/src/mon/MonClient.cc
// (a daemon's reaction to a raised auth epoch),
// ceph/ceph/blob/v20.2.4/src/auth/cephx/CephxProtocol.cc (authorizer
// verification).
//
//spec:live MGR daemon MON channel
//ceph:cluster osd=1 capabilities=mgr-daemon-control
//scenario:covers Messenger/CephX
//scenario:covers Daemon-to-daemon
func TestCephMgrDaemonRotatingWipeIntegration(t *testing.T) {
	controlDir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if controlDir == "" || os.Getenv("CEPH_MSGR_TEST_MGR_COUNT") != "2" || os.Getenv("CEPH_MSGR_TEST_OSD") != "1" {
		t.Skip("requires the disposable one-OSD two-MGR fixture")
	}
	if testcluster.HostRelay() {
		t.Skip("requires the container runtime: stock daemons cannot dial a listener of a host-native test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	if _, admitted := managerDump(t, ctx, controlDir, "wipe-admission"); !admitted {
		t.Skip("the wipe cell requires this test alone with fixture capability mgr-daemon-control")
	}
	base := controltest.NativeOptions(t)
	admin, err := control.Dial(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(admin)

	// The service ticket TTL every MON runs with (daemon-local config get).
	var ttl time.Duration
	for _, member := range admin.Snapshot().Monitor.Members {
		result, err := admin.MonTellTo(ctx, member.Name, ceph.Command{JSON: []byte(`{"prefix":"config get","var":"auth_service_ticket_ttl","format":"json"}`)})
		var value struct {
			TTL string `json:"auth_service_ticket_ttl"`
		}
		if err != nil || result.Code != 0 || json.Unmarshal(result.Data, &value) != nil {
			t.Fatal("MON", member.Name, "running auth_service_ticket_ttl", err)
		}
		seconds, err := strconv.ParseFloat(value.TTL, 64)
		if err != nil || seconds < 1 || (ttl != 0 && time.Duration(seconds*float64(time.Second)) != ttl) {
			t.Fatal("MON", member.Name, "auth_service_ticket_ttl", value.TTL, ttl, err)
		}
		ttl = time.Duration(seconds * float64(time.Second))
	}
	if ttl == 0 {
		t.Fatal("no MON members")
	}

	name := fmt.Sprintf("gowipe%d", time.Now().UnixNano()%1_000_000)
	entity := "mgr." + name
	key, removeKey := testcluster.ManagerKey(t, ctx, admin, base.ConnectionMode, entity)
	defer removeKey()
	var local testcluster.ManagerHost
	daemon, err := Dial(ctx, Options{
		Monitors: base.Monitors, Identity: entity, Key: key, ConnectionMode: base.ConnectionMode,
		ExpectedFSID: testcluster.DaemonFSID(base.ExpectedFSID), ServiceTicketTTL: ttl,
		DialContext: local.Capture(base.DialContext),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(daemon)
	gid := daemon.Identity().GlobalID
	if _, err := daemon.WaitRotatingKeys(ctx, 0); err != nil {
		t.Fatal("rotating MGR secrets", err)
	}

	// The Go listener admits osd.0 and the admin connection's entity.
	bound, err := net.Listen("tcp4", ":0")
	if err != nil {
		t.Fatal(err)
	}
	advertised := []ceph.Address{local.Advertise(t, bound)}
	listener, err := daemon.Listen(presence.ListenerOptions{
		Listener: bound, Addresses: advertised, ConnectionMode: base.ConnectionMode, HandshakeTimeout: 5 * time.Second,
		Authorize: func(_ context.Context, id presence.PeerIdentity) error {
			if id.Entity != "osd.0" && id.Entity != base.Identity {
				return errors.New("unexpected peer")
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(listener)

	// Become the active MGR.
	_, managers, endBeacons := promoteManager(t, ctx, controlDir, admin, daemon, advertised, "rotating-wipe")
	defer managers.Restart(t, controlDir)
	defer func() { _ = endBeacons() }()
	stockNames := managers.Names

	acceptOSD := func(label string) *presence.Peer {
		t.Helper()
		wait, stop := context.WithTimeout(ctx, 90*time.Second)
		defer stop()
		peer, err := listener.Accept(wait)
		if err != nil {
			t.Fatalf("%s: no stock OSD session: %v (listener %+v)", label, err, listener.State())
		}
		if id := peer.Identity(); id.Entity != "osd.0" || id.MgrGlobalID != gid {
			t.Fatalf("%s: identity %+v", label, id)
		}
		go func() {
			for {
				if _, err := peer.Next(context.Background()); err != nil {
					return
				}
			}
		}()
		return peer
	}
	target := ceph.Address{Type: 2, Nonce: advertised[0].Nonce, Endpoint: advertised[0].Endpoint}
	// present opens a CLIENT session to the Go listener with authorizer and
	// returns the listener's record of it: the admitted identity, or the
	// refusal of the connection from the returned local address with the
	// client's own handshake error.
	present := func(label string, authorizer *cephx.Authorizer) (presence.PeerIdentity, *presence.ListenerRefusal, error) {
		t.Helper()
		before := listener.State()
		dial, stop := context.WithTimeout(ctx, 30*time.Second)
		defer stop()
		var localAddress netip.AddrPort
		options := *client.OptionsOf[control.Client, control.Options](admin)
		// A direct dial: the listener is local, and its record names this
		// connection's own local address.
		conn, err := (&net.Dialer{}).DialContext(dial, "tcp", advertised[0].Endpoint.String())
		if err != nil {
			t.Fatal(label, "dial", err)
		}
		localAddress = conn.LocalAddr().(*net.TCPAddr).AddrPort()
		localAddress = netip.AddrPortFrom(localAddress.Addr().Unmap(), localAddress.Port())
		transport, err := policy.Handshake(dial, conn, policy.DialOptions{Target: target,
			Role:    16,
			PeerID:  policy.PeerID(gid),
			Auth:    policy.ServiceAuth{Authorizer: authorizer},
			Mode:    connect.Mode(options.ConnectionMode),
			Limit:   options.MaxFrameSize,
			Timeout: options.ConnectTimeout})
		if err == nil {
			_ = transport.Conn.Close()
			for {
				state := listener.State()
				if state.Accepted > before.Accepted && state.LastAccepted.Remote == localAddress {
					// Take the published session; no OSD session is due
					// while this one is pending.
					peer, err := listener.Accept(dial)
					if err != nil || peer.Identity().Remote != localAddress {
						t.Fatal(label, "admitted session not published first", err)
					}
					_ = peer.Close()
					return state.LastAccepted, nil, nil
				}
				select {
				case <-dial.Done():
					t.Fatal(label, "admitted session not recorded", listener.State())
				case <-time.After(50 * time.Millisecond):
				}
			}
		}
		_ = conn.Close()
		after := before.Refused + before.Failed
		for {
			r, werr := listener.WaitRefusal(dial, after)
			if werr != nil {
				t.Fatalf("%s: handshake failed (%v) with no listener record: %v", label, err, werr)
			}
			if r.Remote == localAddress {
				return presence.PeerIdentity{}, &r, err
			}
			after = r.Sequence
		}
	}

	// 1. Before the wipe: a rotating set, the stock OSD's session and a
	// retained stock-MON-issued CLIENT MGR ticket that is admitted.
	osdBefore := acceptOSD("pre-wipe")
	t.Logf("pre-wipe: osd.0 session %d, ticket secret ID %d", osdBefore.Identity().Generation, osdBefore.Identity().SecretID)
	var retained *cephx.Client
	for deadline := time.Now().Add(time.Minute); ; {
		auth := client.Of(admin).SnapshotAuth()
		if ticket, ok := auth.Tickets[ceph.EntityTypeMgr]; ok && time.Until(ticket.Expires) >= 9*time.Second {
			retained = auth
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no MGR ticket with nine seconds of validity")
		}
		time.Sleep(100 * time.Millisecond)
	}
	retainedTicket := retained.Tickets[ceph.EntityTypeMgr]
	beforeUse, err := retained.Authorizer(ceph.EntityTypeMgr)
	if err != nil {
		t.Fatal(err)
	}
	afterUse, err := retained.Authorizer(ceph.EntityTypeMgr)
	if err != nil {
		t.Fatal(err)
	}
	if id, refusal, _ := present("pre-wipe retained ticket", beforeUse); refusal != nil || id.SecretID != retainedTicket.SecretID {
		t.Fatal("the retained pre-wipe ticket was not admitted before the wipe", refusal, id)
	}
	pre := daemon.State()
	probe := make([]byte, 32)
	if _, err := rand.Read(probe); err != nil {
		t.Fatal(err)
	}
	preFingerprints := wipeFingerprints(daemon, probe)
	if len(preFingerprints) == 0 || !slices.Contains(rotatingKeyIDs(pre.RotatingKeys), retainedTicket.SecretID) {
		t.Fatal("pre-wipe set", rotatingKeyIDs(pre.RotatingKeys), retainedTicket.SecretID)
	}
	t.Logf("pre-wipe: rotating IDs %v (max %d, generation %d, invalidations %d, MON session %d), MON auth epoch %d; retained CLIENT MGR ticket secret ID %d valid for %v",
		rotatingKeyIDs(pre.RotatingKeys), pre.RotatingKeys.MaxVersion, pre.RotatingKeys.Generation, pre.RotatingKeys.Invalidations, pre.RotatingKeys.MonitorGeneration, pre.Monitor.AuthEpoch, retainedTicket.SecretID, time.Until(retainedTicket.Expires).Round(time.Millisecond))

	type monDump struct {
		Epoch     uint32  `json:"epoch"`
		AuthEpoch *uint32 `json:"auth_epoch"`
	}
	readMap := func() monDump {
		t.Helper()
		var m monDump
		if err := json.Unmarshal(managerAdminCommand(t, ctx, admin, map[string]any{"prefix": "mon dump", "format": "json"}), &m); err != nil || m.Epoch == 0 || m.AuthEpoch == nil {
			t.Fatal("native mon dump", err)
		}
		return m
	}
	before := readMap()

	// 2. One wipe. Never repeated: an uncertain submission ends the test.
	// The MON replies after the commit; the daemon may see the raised auth
	// epoch first, and the retained ticket is presented as soon as it does.
	wipeAt := time.Now()
	type wipeResult struct {
		result ceph.Result
		err    error
	}
	submitted := make(chan wipeResult, 1)
	go func() {
		result, err := admin.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"auth wipe-rotating-service-keys"}`)})
		submitted <- wipeResult{result, err}
	}()
	var reply *wipeResult
	for daemon.State().Monitor.AuthEpoch <= pre.Monitor.AuthEpoch {
		select {
		case r := <-submitted:
			if r.err != nil || r.result.Code != 0 {
				t.Fatalf("wipe submitted once: code %d %q %v", r.result.Code, r.result.Message, r.err)
			}
			reply = &r
		case <-time.After(20 * time.Millisecond):
		}
		if time.Since(wipeAt) > time.Minute {
			t.Fatal("the daemon's MON session did not see a raised auth epoch", daemon.State().Monitor)
		}
	}
	seen := time.Since(wipeAt).Round(time.Millisecond)

	// 3. The retained pre-wipe ticket, still valid, is refused.
	if !time.Now().Before(retainedTicket.Expires) {
		t.Fatal("the retained ticket expired before it could be presented; a refusal would not be attributable to the wipe")
	}
	left := time.Until(retainedTicket.Expires).Round(time.Millisecond)
	// Only the authorizer refusals a replaced key set can cause qualify: the
	// secret ID is no longer held, or a held key of that ID does not
	// decrypt the ticket. Another authentication-stage end (a mode
	// refusal, a challenge mismatch, a timeout) is not this observation,
	// and the client must see the explicit -EACCES the listener wrote.
	var authorizer *cephx.AuthorizerError
	var rejection *ceph.AuthenticationError
	if id, refusal, clientErr := present("post-wipe retained ticket", afterUse); refusal == nil {
		t.Fatalf("pre-wipe MGR ticket (secret ID %d) admitted after the wipe: %+v", retainedTicket.SecretID, id)
	} else if !refusal.Refused || refusal.Stage != "authentication" || !errors.As(refusal.Err, &authorizer) ||
		(authorizer.Reason != cephx.RefusedUnknownSecret && authorizer.Reason != cephx.RefusedTicket) ||
		!errors.As(clientErr, &rejection) || rejection.Code != -cephEACCES {
		t.Fatalf("pre-wipe MGR ticket was not refused for its key: listener %+v, client %v", refusal, clientErr)
	} else {
		t.Logf("post-wipe: the daemon saw auth epoch %d %v after the wipe was sent; the retained ticket (secret ID %d, %v of validity left) was refused at %s: %s; the client saw method %d code %d", daemon.State().Monitor.AuthEpoch, seen, retainedTicket.SecretID, left, refusal.Stage, refusal.Reason, rejection.Method, rejection.Code)
	}
	if reply == nil {
		r := <-submitted
		if r.err != nil || r.result.Code != 0 {
			t.Fatalf("wipe submitted once: code %d %q %v", r.result.Code, r.result.Message, r.err)
		}
	}
	after := readMap()
	if after.Epoch <= before.Epoch || *after.AuthEpoch <= *before.AuthEpoch || daemon.State().Monitor.AuthEpoch != *after.AuthEpoch {
		t.Fatal("native MonMap and auth epochs", before, after, "daemon auth epoch", daemon.State().Monitor.AuthEpoch)
	}
	t.Logf("wipe committed in %v: native MonMap epoch %d -> %d, auth_epoch %d -> %d, equal to the daemon's", time.Since(wipeAt).Round(time.Millisecond), before.Epoch, after.Epoch, *before.AuthEpoch, *after.AuthEpoch)

	// 4. The invalidation and the post-wipe set.
	var post presence.RotatingKeys
	for {
		next, err := daemon.WaitRotatingKeys(ctx, pre.RotatingKeys.Generation)
		if err != nil {
			t.Fatal("post-wipe rotating set", err)
		}
		if next.Invalidations == pre.RotatingKeys.Invalidations+1 {
			post = next
			break
		}
		if next.Invalidations > pre.RotatingKeys.Invalidations+1 {
			t.Fatal("more than one invalidation for one wipe", next.Invalidations)
		}
		pre.RotatingKeys.Generation = next.Generation // an ordinary refresh before the invalidation
	}
	state := daemon.State()
	if len(post.Keys) == 0 || post.MonitorGeneration != state.Monitor.Generation || state.Monitor.AuthEpoch != *after.AuthEpoch || state.RotatingKeys.Invalidations != post.Invalidations {
		t.Fatalf("post-wipe set %+v, state %+v, native auth epoch %d", post, state.Monitor, *after.AuthEpoch)
	}
	postFingerprints := wipeFingerprints(daemon, probe)
	var repeated []uint64
	for id, fingerprint := range postFingerprints {
		for oldID, old := range preFingerprints {
			if bytes.Equal(fingerprint, old) {
				t.Fatalf("post-wipe key %d has the fingerprint of pre-wipe key %d", id, oldID)
			}
		}
		if _, ok := preFingerprints[id]; ok {
			repeated = append(repeated, id)
		}
	}
	slices.Sort(repeated)
	t.Logf("post-wipe: rotating IDs %v (max %d, generation %d, invalidations %d, MON session %d) published %v after the wipe; repeated IDs %v; no key fingerprint shared with the pre-wipe set; %d stale replies",
		rotatingKeyIDs(post), post.MaxVersion, post.Generation, post.Invalidations, post.MonitorGeneration, post.Received.Sub(wipeAt).Round(time.Millisecond), repeated, state.StaleRotatingReplies)

	// 5. Fresh post-wipe handshakes: the renewed CLIENT ticket and the stock
	// OSD's reconnection.
	var fresh *cephx.Client
	for deadline := time.Now().Add(2 * ttl); ; {
		auth := client.Of(admin).SnapshotAuth()
		if ticket, ok := auth.Tickets[ceph.EntityTypeMgr]; ok && !ticket.Expires.Before(post.Received.Add(ttl-time.Second)) {
			fresh = auth
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the admin connection holds no MGR ticket issued after the post-wipe set")
		}
		time.Sleep(100 * time.Millisecond)
	}
	freshUse, err := fresh.Authorizer(ceph.EntityTypeMgr)
	if err != nil {
		t.Fatal(err)
	}
	if id, refusal, _ := present("post-wipe fresh ticket", freshUse); refusal != nil {
		t.Fatalf("a MGR ticket issued after the wipe was refused: %+v", refusal)
	} else if !slices.Contains(rotatingKeyIDs(daemon.State().RotatingKeys), id.SecretID) {
		t.Fatal("fresh ticket secret ID", id.SecretID, rotatingKeyIDs(daemon.State().RotatingKeys))
	} else {
		t.Logf("post-wipe: the renewed CLIENT MGR ticket (secret ID %d) was admitted", id.SecretID)
	}
	select {
	case <-osdBefore.Done():
		t.Logf("the pre-wipe osd.0 session ended by itself: %v", osdBefore.Err())
	default:
		t.Logf("the pre-wipe osd.0 session %d survived the wipe (not an acceptance observation)", osdBefore.Identity().Generation)
	}
	refusalsBefore := listener.State()
	_ = osdBefore.Close()
	osdAfter := acceptOSD("post-wipe")
	held := daemon.State().RotatingKeys
	if id := osdAfter.Identity(); !slices.Contains(rotatingKeyIDs(held), id.SecretID) || held.Invalidations != post.Invalidations {
		t.Fatalf("post-wipe osd.0 session secret ID %d, held %v (invalidations %d)", id.SecretID, rotatingKeyIDs(held), held.Invalidations)
	}
	osdHost := osdAfter.Identity().Remote.Addr()
	for _, r := range listener.State().Recent {
		if r.Sequence > refusalsBefore.Refused+refusalsBefore.Failed && r.Remote.Addr() == osdHost {
			t.Logf("osd.0 attempt before its post-wipe admission: stage %s refused %v: %s", r.Stage, r.Refused, r.Reason)
		}
	}
	t.Logf("post-wipe: osd.0 session %d admitted with ticket secret ID %d from the post-wipe set %v", osdAfter.Identity().Generation, osdAfter.Identity().SecretID, rotatingKeyIDs(held))

	// Restore a stock active MGR; the wiped keys stay wiped.
	_ = osdAfter.Close()
	_ = listener.Close()
	if err := endBeacons(); err != nil {
		t.Fatal("beacon loop", err)
	}
	_ = daemon.Close()
	managers.Restart(t, controlDir)
	managerAdminCommand(t, ctx, admin, map[string]any{"prefix": "mgr fail", "who": name})
	back := waitManagerDump(t, ctx, controlDir, "wipe-restored", func(d nativeManagerDump) bool {
		return d.Available && d.ActiveGID != gid && slices.Contains(stockNames, d.ActiveName)
	})
	t.Logf("restored: stock %s/%d active at native epoch %d; %s", back.ActiveName, back.ActiveGID, back.Epoch, strings.Join(stockNames, ","))
}
