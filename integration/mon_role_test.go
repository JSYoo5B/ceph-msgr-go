package integration_test

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/mgrservice"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/mon"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/framelink"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	monproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// monRoleKeys is the test consumer's KeyServer: one throwaway key for
// client.<id>, osd.<id>, mds.<id> and mgr.<id>, fresh secrets of every
// service and a rotating set of three for each service. The stock cluster
// knows none of them.
type monRoleKeys struct {
	mu       sync.Mutex
	peerKey  ceph.Key
	ids      map[uint32]string
	services map[uint32]mon.ServiceSecret
	rotating map[uint32][]mon.RotatingSecret
	nextID   uint64
}

func (k *monRoleKeys) StartSession(e ceph.EntityName, id uint64) (uint64, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if id == 0 {
		k.nextID++
		id = k.nextID
	}
	return id, nil
}
func (k *monRoleKeys) Entity(e ceph.EntityName) (mon.EntitySecrets, bool) {
	if id, ok := k.ids[e.Type]; !ok || id != e.ID {
		return mon.EntitySecrets{}, false
	}
	return mon.EntitySecrets{Secret: k.peerKey}, true
}
func (k *monRoleKeys) UsedPendingKey(ceph.EntityName) {}
func (k *monRoleKeys) ServiceSecret(service uint32) (mon.ServiceSecret, bool) {
	s, ok := k.services[service]
	return s, ok
}
func (k *monRoleKeys) ServiceSecretByID(service uint32, id uint64) (ceph.Key, bool) {
	s, ok := k.services[service]
	return s.Secret, ok && s.ID == id
}
func (k *monRoleKeys) Caps(e ceph.EntityName, service uint32) (bool, string, bool) {
	_, known := k.Entity(e)
	return false, "allow *", known
}
func (k *monRoleKeys) Rotating(e ceph.EntityName) ([]mon.RotatingSecret, uint64, bool) {
	set, ok := k.rotating[e.Type]
	if _, known := k.Entity(e); !known || !ok {
		return nil, 0, false
	}
	return set, set[len(set)-1].ID, true
}

func monRoleKey(t *testing.T, kind uint16) (ceph.Key, string) {
	t.Helper()
	k, err := cephx.GenerateKey(kind)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := k.KeyringValue()
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := ceph.ParseKey(encoded)
	if err != nil {
		t.Fatal(err)
	}
	return parsed, encoded
}

// nativeMonEntry is one MON of the native `mon dump --format json`.
type nativeMonEntry struct {
	Name  string `json:"name"`
	Rank  uint64 `json:"rank"`
	Addrs struct {
		Addrvec []nativeMgrAddress `json:"addrvec"`
	} `json:"public_addrs"`
}

func msgr2Address(t *testing.T, addrs []nativeMgrAddress) ceph.Address {
	t.Helper()
	for _, a := range addrs {
		if a.Type != "v2" {
			continue
		}
		ap, err := netip.ParseAddrPort(a.Addr)
		if err != nil {
			t.Fatal(err)
		}
		return ceph.Address{Type: 2, Nonce: a.Nonce, Endpoint: ap}
	}
	t.Fatalf("no msgr2 address in %v", addrs)
	return ceph.Address{}
}

// monPong is the part of a stock MON's MPing answer (Monitor::handle_ping:
// an encoded JSON string) this test compares.
type monPong struct {
	Status *struct {
		Name  string `json:"name"`
		State string `json:"state"`
		Epoch uint64 `json:"election_epoch"`
		Rank  *int   `json:"rank"`
		Map   *struct {
			FSID string `json:"fsid"`
		} `json:"monmap"`
	} `json:"mon_status"`
}

// pingMon sends CEPH_MSG_PING in generation and returns the stock answer.
func pingMon(t *testing.T, ctx context.Context, peer *mon.Peer, generation uint64) (mon.InboundMessage, monPong) {
	t.Helper()
	sent, err := peer.Send(ctx, generation, presence.OutboundMessage{Type: ceph.PingMessage, Version: 1, CompatVersion: 1})
	if err != nil {
		t.Fatal("send MPing", err)
	}
	reply, err := peer.Next(ctx)
	if err != nil {
		t.Fatal("MPing answer", err)
	}
	if reply.Type != ceph.PingMessage {
		t.Fatalf("answer type %d, want MPing", reply.Type)
	}
	d := wire.NewDecoder(reply.Front)
	text := d.Bytes()
	var pong monPong
	if d.Done() != nil || json.Unmarshal(text, &pong) != nil || pong.Status == nil || pong.Status.Rank == nil || pong.Status.Map == nil {
		t.Fatalf("MPing answer payload is not the stock pong (%d bytes)", len(reply.Front))
	}
	if err := sent.Result(ctx); err != nil {
		t.Fatal("MPing send outcome", err)
	}
	if state, _ := sent.State(); state != messenger.SendAcknowledged {
		t.Fatalf("MPing send state %d after the answer, want acknowledged", state)
	}
	return reply, pong
}

// mgrRotatingSecret authenticates the scoped mgr.<id> to the stock MON and
// returns the MGR service secret the MON's KeyServer currently seals MGR
// tickets with: the second-oldest of the rotating set
// (KeyServerData::get_service_secret).
func mgrRotatingSecret(t *testing.T, ctx context.Context, dial func(context.Context, string, string) (net.Conn, error), monSession ceph.Address, entity, encoded string, mode messenger.ConnectionMode) cephx.RotatingKey {
	t.Helper()
	key, err := cephx.ParseKey(encoded)
	if err != nil {
		t.Fatal(err)
	}
	auth, err := cephx.NewMgrDaemon(entity, key)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := dial(ctx, "tcp", monSession.Endpoint.String())
	if err != nil {
		t.Fatal(err)
	}
	sessionMode := messenger.SecureMode
	if mode == messenger.CRCMode {
		sessionMode = messenger.CRCMode
	}
	tr, err := policy.Handshake(ctx, conn, policy.DialOptions{Target: ceph.Address{Type: 2, Nonce: monSession.Nonce, Endpoint: monSession.Endpoint},
		Role:    1,
		Auth:    policy.MonAuth{Client: auth},
		Mode:    sessionMode,
		Limit:   16 << 20,
		Timeout: 10 * time.Second})
	if err != nil {
		t.Fatal("scoped MGR authentication", err)
	}
	defer cleanuptest.Close(tr.Conn)
	request := monproto.AuthMessageRequest(cephx.RotatingRequest(), 0)
	request.Sequence = 1
	if err := framelink.Writer(tr).Write(transport.MessageFrame(request)); err != nil {
		t.Fatal(err)
	}
	if err := tr.Conn.SetReadDeadline(time.Now().Add(20 * time.Second)); err != nil {
		t.Fatal(err)
	}
	for {
		f, err := framelink.Reader(tr).Read()
		if err != nil {
			t.Fatal("rotating MGR secrets", err)
		}
		if f.Tag != transport.Message {
			continue
		}
		m, err := transport.DecodeMessage(f)
		if err != nil {
			t.Fatal(err)
		}
		if m.Type != ceph.AuthReplyMessage {
			continue
		}
		reply, err := monproto.DecodeAuthReply(m, 16<<20)
		if err != nil || reply.Result != 0 {
			t.Fatalf("rotating MGR secrets: result %d %v", reply.Result, err)
		}
		ring, err := cephx.DecodeRotatingReply(reply.ResultBL, auth.Key)
		if err != nil || len(ring.Keys) == 0 {
			t.Fatal("rotating MGR secrets", err)
		}
		if len(ring.Keys) > 1 {
			return ring.Keys[1]
		}
		return ring.Keys[0]
	}
}

// TestCephMonRoleIntegration runs the part-1 MON-role primitives against
// the stock daemons of a disposable fixture, in the row's key type and
// connection mode, with a Go mon.Endpoint whose listener is bound on this
// test's host address.
//
// MON peers: the endpoint, holding the stock mon. secret (`auth get mon.`)
// and presenting rank 7, dials each stock MON as mon. through the all-ones
// secret ID authorizer and the lossless MON-peer policy. The session is
// published only after SERVER_IDENT: entity mon., the stock rank as the
// unauthenticated presented ID, a nonzero generation, the row's mode. Each
// stock MON answers CEPH_MSG_PING (Monitor::handle_ping) with its own
// mon_status (name, rank, the fixture FSID), and the send is reported
// acknowledged once the answer arrived. After a forced transport break on
// mon.a's session, the next MPing is answered and the connection ended in
// a resumption (same generation) or a reset (a newer one) as the stock MON
// chose; the outcome is logged. An endpoint holding another mon. secret is
// refused by mon.a in the authentication stage.
//
// Peers at the Go listener (control mon-role-peer): the native `ceph` CLI
// as client.<id>, with a key only the test's key server knows, completes
// AUTH_MODE_MON (new global ID, ticket caps) and is published as a client
// session; its first message is delivered in the session's generation.
// The stock ceph-osd, ceph-mds and ceph-mgr programs, started against the
// listener with no_mon_config, accept the part-3 service-session masks the
// listener advertises and are served by the test's fake MON
// (monServiceExchanges). It names the MGR active but holds metadata
// commands open during initialization. The stock MGR log must show a full
// mgr/ update including an empty value, then a deletion and insertion.
// The fixture keeps module load expiration beyond the peer runtime bound.
//
// mon-mgrc: with the MGR service secret a scoped mgr.<id> receives from
// mon.a (CEPHX_GET_ROTATING_KEY), the endpoint's MON-to-MGR authorizer is
// accepted by the active stock MGR, whose SERVER_IDENT is lossy, and the
// session stays up. A report for mon.a must appear in health detail and
// disappear when stock reporting resumes. The MON proxies service dump
// and an unknown command without replacing stock metadata.
//
// A stock MON whose MON-peer session the endpoint closed may reconnect to
// the address the endpoint advertised (lossless_peer reconnects from both
// sides). The listener holds no session for it any more, so it is
// published as a new, accepted lossless MON session; the test logs it,
// keeps it open until the end and does not require it, because whether the
// stock MON still has a queued message decides whether it reconnects.
//
// Secure and CRC rows use IPv4 and IPv6. TestCephMonPeerSessionIntegration
// covers stock-first dialing, WAIT and partial reset separately on IPv4.
//
// Pinned sources: ceph/ceph/blob/v20.2.4/src/mon/Monitor.cc,
// ceph/ceph/blob/v20.2.4/src/msg/async/ProtocolV2.cc,
// ceph/ceph/blob/v20.2.4/src/ceph_osd.cc, ceph/ceph/blob/v20.2.4/src/ceph_mds.cc,
// ceph/ceph/blob/v20.2.4/src/mgr/DaemonServer.cc,
// ceph/ceph/blob/v20.2.4/src/auth/cephx/CephxKeyServer.cc.
//
//spec:live MON daemon role
//scenario:row mon-role.aes256k.ip4.container.t-monrole key=aes256k service=aes256k family=4 stress= runtime=container
//scenario:row mon-role.aes256k.ip4.container.ceph-umbrella.t-monrole key=aes256k service=aes256k family=4 stress= runtime=container ceph=umbrella
//scenario:row mon-role.aes256k.ip6.container.t-monrole key=aes256k service=aes256k family=6 stress= runtime=container
//scenario:row mon-role.aes.ip6.crc.container.t-monrole key=aes service=aes mode=crc family=6 stress= runtime=container
//scenario:row mon-role.aes.ip4.crc.container.t-monrole key=aes service=aes mode=crc family=4 stress= runtime=container
//scenario:covers Daemon-to-daemon
//scenario:covers Messenger/CephX
//fixture:isolated temporarily changes mon.a health metrics in the active MGR and creates a scoped MGR credential
func TestCephMonRoleIntegration(t *testing.T) {
	controlDir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if controlDir == "" {
		t.Skip("requires the disposable fixture")
	}
	if testcluster.HostRelay() {
		t.Skip("requires the container runtime: stock daemons cannot dial a listener of a host-native test")
	}
	requireUsableFixture(t, controlDir)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	base := integrationOptions(t)
	admin, err := control.Dial(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(admin)
	keyType := cephx.AES256K
	if nativeProfile().KeyType == "aes" {
		keyType = cephx.AES
	}

	var monKeyring []struct {
		Key string `json:"key"`
	}
	if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "auth get", "entity": "mon.", "format": "json"}), &monKeyring); err != nil || len(monKeyring) != 1 {
		t.Fatal("stock mon. secret", err)
	}
	monSecret, err := ceph.ParseKey(monKeyring[0].Key)
	if err != nil {
		t.Fatal(err)
	}
	var monMap struct {
		FSID string           `json:"fsid"`
		Mons []nativeMonEntry `json:"mons"`
	}
	if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "mon dump", "format": "json"}), &monMap); err != nil || len(monMap.Mons) == 0 {
		t.Fatal("native MonMap", err)
	}

	// This test's host address, as the stock daemons reach it.
	probe, err := base.DialContext(ctx, "tcp", msgr2Address(t, monMap.Mons[0].Addrs.Addrvec).Endpoint.String())
	if err != nil {
		t.Fatal(err)
	}
	host := probe.LocalAddr().(*net.TCPAddr).AddrPort().Addr().Unmap()
	_ = probe.Close()
	// Listen in the family of the address advertised to the stock peers.
	network := "tcp6"
	if host.Is4() {
		network = "tcp4"
	}
	bound, err := net.Listen(network, ":0")
	if err != nil {
		t.Fatal(err)
	}
	var nonce [4]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		t.Fatal(err)
	}
	advertised := ceph.Address{Type: 2, Nonce: binary.LittleEndian.Uint32(nonce[:])&0x7fffffff | 1,
		Endpoint: netip.AddrPortFrom(host, uint16(bound.Addr().(*net.TCPAddr).Port))}

	peerID := fmt.Sprintf("gomon%d", time.Now().UnixNano()%1_000_000)
	peerKey, peerEncoded := monRoleKey(t, keyType)
	keys := &monRoleKeys{peerKey: peerKey, nextID: 4100,
		ids:      map[uint32]string{8: peerID, ceph.EntityTypeOSD: "7", ceph.EntityTypeMDS: peerID, ceph.EntityTypeMgr: peerID},
		services: map[uint32]mon.ServiceSecret{}, rotating: map[uint32][]mon.RotatingSecret{}}
	for _, service := range []uint32{ceph.EntityTypeAuth, ceph.EntityTypeMon, ceph.EntityTypeOSD, ceph.EntityTypeMDS, ceph.EntityTypeMgr} {
		secret, _ := monRoleKey(t, keyType)
		keys.services[service] = mon.ServiceSecret{ID: 1, Secret: secret, TTL: time.Hour}
		// A daemon needs a rotating set of three whose middle secret has
		// not expired (RotatingSecrets::need_new_secrets).
		for id := uint64(1); id <= 3; id++ {
			rotating, _ := monRoleKey(t, keyType)
			keys.rotating[service] = append(keys.rotating[service], mon.RotatingSecret{ID: id, Secret: rotating, Expires: time.Now().Add(time.Duration(id) * time.Hour)})
		}
	}
	var authorizedMu sync.Mutex
	var authorized []mon.PeerIdentity
	// A full MMonSync chunk carries a store value whole however large it is
	// (Monitor::handle_sync_get_chunk and the store synchronizer admit one
	// value past mon_sync_max_payload_size), and a stock requester has no
	// frame bound. In the broad rows the audit record of
	// TestCephLargeMonitorReplyIntegration's 16 MiB command is such a value
	// (over the 16 MiB default), and the Paxos version committing it holds
	// it twice (about 32 MiB).
	options := mon.EndpointOptions{
		Rank: 7, Addresses: []ceph.Address{advertised}, ConnectionMode: base.ConnectionMode,
		MonSecret: func() (ceph.Key, bool) { return monSecret, true }, MonPeerCaps: mon.PeerCaps{Text: "allow *"},
		KeyServer: keys, Dial: base.DialContext, HandshakeTimeout: 10 * time.Second, MaxFrameSize: 64 << 20,
		Authorize: func(_ context.Context, id mon.PeerIdentity) error {
			authorizedMu.Lock()
			defer authorizedMu.Unlock()
			authorized = append(authorized, id)
			switch id.Entity {
			case "mon.", "client." + peerID, "osd.7", "mds." + peerID, "mgr." + peerID:
				return nil
			}
			return errors.New("unexpected peer")
		},
	}
	endpoint, err := mon.NewEndpoint(options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(endpoint)
	listener, err := endpoint.Listen(bound)
	if err != nil {
		t.Fatal(err)
	}

	fsid, err := parseFSID(monMap.FSID)
	if err != nil {
		t.Fatal(err)
	}

	// MON peers.
	var monA ceph.Address
	var quorumPeer *mon.Peer
	var leaderChecked, peonChecked bool
	for _, entry := range monMap.Mons {
		target := msgr2Address(t, entry.Addrs.Addrvec)
		if entry.Name == "a" {
			monA = target
		}
		peer, err := endpoint.DialMon(ctx, []ceph.Address{target})
		if err != nil {
			t.Fatalf("mon.%s: MON-peer session: %v", entry.Name, err)
		}
		id := peer.Identity()
		if !id.Lossless || !id.Dialed || id.Entity != "mon." || id.GlobalID != 0 || id.PresentedID != entry.Rank || id.Generation == 0 || id.ConnectionMode != base.ConnectionMode {
			t.Fatalf("mon.%s: identity %+v", entry.Name, id)
		}
		reply, pong := pingMon(t, ctx, peer, id.Generation)
		if pong.Status.Name != entry.Name || uint64(*pong.Status.Rank) != entry.Rank || pong.Status.Map.FSID != monMap.FSID || reply.Generation != id.Generation {
			t.Fatalf("mon.%s: pong %+v in generation %d", entry.Name, *pong.Status, reply.Generation)
		}
		t.Logf("mon.%s: MON-peer session generation %d, features %#x, mode %d; MPing answered by %s rank %d", entry.Name, id.Generation, id.Features, id.ConnectionMode, pong.Status.Name, *pong.Status.Rank)
		switch pong.Status.State {
		case "leader":
			verifyLeaderReports(t, ctx, peer, fsid, peerID, advertised)
			leaderChecked = true
		case "peon":
			if !peonChecked {
				verifyPeonReplies(t, ctx, peer, admin, fsid, peerID, pong.Status.Epoch)
				peonChecked = true
			}
		}
		if entry.Name != "a" {
			_ = peer.Close()
			continue
		}
		peer.Break()
		reply, pong = pingMon(t, ctx, peer, peer.Identity().Generation)
		snapshot := peer.State()
		resumes, resets := snapshot.Resumes, snapshot.Resets
		after := peer.Identity()
		if resumes+resets == 0 || pong.Status.Name != "a" || (resets == 0 && after.Generation != id.Generation) || (resets > 0 && after.Generation <= id.Generation) || reply.Generation != after.Generation {
			t.Fatalf("mon.a after a forced break: resumes %d resets %d, generation %d -> %d, answer in %d", resumes, resets, id.Generation, after.Generation, reply.Generation)
		}
		t.Logf("mon.a after a forced break: resumes %d, resets %d, generation %d -> %d", resumes, resets, id.Generation, after.Generation)
		monQuorumExchanges(t, ctx, peer, fsid, peerID)
		quorumPeer = peer
	}
	defer cleanuptest.Close(quorumPeer)
	if !leaderChecked || !peonChecked {
		t.Fatal("missing stock leader or peon")
	}
	// Every dialed session was admitted by Authorize before publication.
	authorizedMu.Lock()
	for _, entry := range monMap.Mons {
		found := false
		for _, a := range authorized {
			found = found || (a.Dialed && a.Lossless && a.Entity == "mon." && a.PresentedID == entry.Rank && a.Generation == 0)
		}
		if !found {
			authorizedMu.Unlock()
			t.Fatalf("mon.%s: the dialed session was not admitted through Authorize", entry.Name)
		}
	}
	authorizedMu.Unlock()
	wrongSecret, _ := monRoleKey(t, keyType)
	wrong := options
	wrong.Rank, wrong.MonSecret = 8, func() (ceph.Key, bool) { return wrongSecret, true }
	wrongEndpoint, err := mon.NewEndpoint(wrong)
	if err != nil {
		t.Fatal(err)
	}
	_, err = wrongEndpoint.DialMon(ctx, []ceph.Address{monA})
	_ = wrongEndpoint.Close()
	var refusal *ceph.AuthenticationError
	if !errors.As(err, &refusal) {
		t.Fatalf("mon.a with another mon. secret: %v", err)
	}
	t.Logf("mon.a refuses another mon. secret: %v", err)

	// Stock client, OSD, MDS and MGR at the Go listener, served by the
	// test's fake MON.
	var monPeers []monSession
	defer func() {
		for _, s := range monPeers {
			_ = s.peer.Close()
		}
	}()
	monServiceExchanges(t, ctx, controlDir, admin, listener, map[string]string{
		"address": fmt.Sprintf("v2:%s/%d", advertised.Endpoint, advertised.Nonce), "id": peerID, "key": peerEncoded, "fsid": monMap.FSID,
	}, fsid, &monPeers)

	// mon-mgrc.
	entity := "mgr." + peerID
	var created []struct {
		Key string `json:"key"`
	}
	if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "auth get-or-create", "entity": entity, "caps": []string{"mon", "allow profile mgr"}, "format": "json"}), &created); err != nil || len(created) != 1 {
		t.Fatal("scoped MGR credential", err)
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		adminCommand(t, cleanup, admin, map[string]any{"prefix": "auth rm", "entity": entity})
	}()
	rotating := mgrRotatingSecret(t, ctx, base.DialContext, monA, entity, created[0].Key, base.ConnectionMode)
	encoded, err := rotating.Key.KeyringValue()
	if err != nil {
		t.Fatal(err)
	}
	mgrSecret, err := ceph.ParseKey(encoded)
	if err != nil {
		t.Fatal(err)
	}
	var mgrMap nativeMgrDump
	if err := json.Unmarshal(adminCommand(t, ctx, admin, map[string]any{"prefix": "mgr dump", "format": "json"}), &mgrMap); err != nil || !mgrMap.Available {
		t.Fatal("native MgrMap", err)
	}
	mgrc, err := endpoint.DialManager(ctx, presence.ManagerDial{Addresses: []ceph.Address{msgr2Address(t, mgrMap.ActiveAddrs.Addrvec)}, GlobalID: mgrMap.ActiveGID,
		SecretID: rotating.ID, Secret: mgrSecret, Caps: presence.PeerCaps{Text: "allow *"}, TTL: time.Hour})
	if err != nil {
		t.Fatalf("mon-mgrc session to mgr.%s: %v", mgrMap.ActiveName, err)
	}
	select {
	case <-mgrc.Done():
		t.Fatalf("mgr.%s ended the mon-mgrc session: %v", mgrMap.ActiveName, mgrc.Err())
	case <-time.After(3 * time.Second):
	}
	t.Logf("mon-mgrc: mgr.%s (gid %d) accepted the MON-to-MGR authorizer under MGR secret ID %d, features %#x", mgrMap.ActiveName, mgrMap.ActiveGID, rotating.ID, mgrc.Features())
	verifyMonManager(t, ctx, admin, mgrc)

	// MMonJoin last: it changes the stock MonMap until monJoin removes the
	// member again.
	stockRanks := map[uint64]string{}
	for _, entry := range monMap.Mons {
		stockRanks[entry.Rank] = entry.Name
	}
	monJoin(t, ctx, admin, quorumPeer, listener, monPeers, fsid, peerID, advertised, stockRanks)

	authorizedMu.Lock()
	for _, a := range authorized {
		t.Logf("authorized: %s (type %d, generation %d)", a.Entity, a.EntityType, a.Generation)
	}
	authorizedMu.Unlock()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
}

// parseFSID reads a UUID in its canonical text form.
func parseFSID(text string) (fsid [16]byte, err error) {
	raw, err := hex.DecodeString(strings.ReplaceAll(text, "-", ""))
	if err != nil || len(raw) != 16 || len(text) != 36 {
		return fsid, fmt.Errorf("fsid %q: %v", text, err)
	}
	copy(fsid[:], raw)
	return fsid, nil
}

func verifyMonManager(t *testing.T, ctx context.Context, admin *control.Client, s *mon.MgrSession) {
	t.Helper()
	defer cleanuptest.Close(s)
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	if err := s.SendOpen(ctx, mon.MgrOpen{DaemonName: "a"}); err != nil {
		t.Fatal(err)
	}
	m, err := s.Next(ctx)
	cfg, ok := m.Decoded.(mgrservice.Configure)
	if err != nil || !ok || cfg.StatsPeriod <= 0 {
		t.Fatal("configure", m, err)
	}
	result, err := admin.MgrTell(ctx, ceph.Command{JSON: []byte(`{"prefix":"config get","var":"mgr_stats_period","format":"json"}`)})
	var running map[string]string
	if err != nil || result.Code != 0 || json.Unmarshal(result.Data, &running) != nil {
		t.Fatal("mgr_stats_period", result.Code, err)
	}
	secs, err := strconv.ParseFloat(running["mgr_stats_period"], 64)
	if err != nil || time.Duration(secs*float64(time.Second)) != cfg.StatsPeriod {
		t.Fatal("period", running, cfg.StatsPeriod, err)
	}
	var packed wire.Encoder
	packed.Struct(1, 1, make([]byte, 8))
	r := cephmgr.MgrDaemonReport{DaemonName: "a", Declare: []cephmgr.MgrPerfCounterType{{Path: "mon.go_probe", Type: 2}}, Packed: packed.Data, HealthMetrics: []cephmgr.MgrHealthMetric{{Value: 137<<32 | 73}}}
	health := func() string { return reportChecks(t, ctx, admin, "SLOW_OPS")["SLOW_OPS"].Summary }
	for {
		if err := s.SendReport(ctx, r); err != nil {
			t.Fatal(err)
		}
		r.Declare = nil
		time.Sleep(250 * time.Millisecond)
		if summary := health(); strings.Contains(summary, "73 slow ops, oldest one blocked for 137 sec") && strings.Contains(summary, "mon.a") {
			t.Log(summary)
			break
		}
	}
	for _, prefix := range []string{"service dump", "__unknown_mon_proxy__"} {
		raw, err := json.Marshal(map[string]string{"prefix": prefix, "format": "json"})
		if err != nil {
			t.Fatal(err)
		}
		res, err := s.Command(ctx, []string{string(raw)}, nil)
		var refused *ceph.CommandError
		if (prefix == "service dump" && (err != nil || res.Code != 0 || !json.Valid(res.Data))) || (prefix != "service dump" && (res.Code >= 0 || !errors.As(err, &refused) || refused.Code != res.Code)) {
			t.Fatal(prefix, res.Code, res.Message, err)
		}
		t.Logf("proxied %s code %d", prefix, res.Code)
	}
	_ = s.Close()
	for health() != "" {
		time.Sleep(time.Second)
	}
	t.Log("stock MON cleared SLOW_OPS")
}
