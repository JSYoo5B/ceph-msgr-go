package integration_test

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"net"
	"net/netip"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/cephmsgr"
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
	services map[uint32]cephmsgr.MonServiceSecret
	rotating map[uint32][]cephmsgr.MonRotatingSecret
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
func (k *monRoleKeys) Entity(e ceph.EntityName) (cephmsgr.MonEntitySecrets, bool) {
	if id, ok := k.ids[e.Type]; !ok || id != e.ID {
		return cephmsgr.MonEntitySecrets{}, false
	}
	return cephmsgr.MonEntitySecrets{Secret: k.peerKey}, true
}
func (k *monRoleKeys) UsedPendingKey(ceph.EntityName) {}
func (k *monRoleKeys) ServiceSecret(service uint32) (cephmsgr.MonServiceSecret, bool) {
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
func (k *monRoleKeys) Rotating(e ceph.EntityName) ([]cephmsgr.MonRotatingSecret, uint64, bool) {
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

func msgr2Address(t *testing.T, addrs []nativeMgrAddress) presence.ManagerAddress {
	t.Helper()
	for _, a := range addrs {
		if a.Type != "v2" {
			continue
		}
		ap, err := netip.ParseAddrPort(a.Addr)
		if err != nil {
			t.Fatal(err)
		}
		return presence.ManagerAddress{Type: 2, Nonce: a.Nonce, Endpoint: ap}
	}
	t.Fatalf("no msgr2 address in %v", addrs)
	return presence.ManagerAddress{}
}

// monPong is the part of a stock MON's MPing answer (Monitor::handle_ping:
// an encoded JSON string) this test compares.
type monPong struct {
	Status *struct {
		Name string `json:"name"`
		Rank *int   `json:"rank"`
		Map  *struct {
			FSID string `json:"fsid"`
		} `json:"monmap"`
	} `json:"mon_status"`
}

// pingMon sends CEPH_MSG_PING in generation and returns the stock answer.
func pingMon(t *testing.T, ctx context.Context, peer *cephmsgr.MonPeer, generation uint64) (cephmsgr.MonInboundMessage, monPong) {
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
	if state, _ := sent.State(); state != cephmsgr.MonSendAcknowledged {
		t.Fatalf("MPing send state %d after the answer, want acknowledged", state)
	}
	return reply, pong
}

// mgrRotatingSecret authenticates the scoped mgr.<id> to the stock MON and
// returns the MGR service secret the MON's KeyServer currently seals MGR
// tickets with: the second-oldest of the rotating set
// (KeyServerData::get_service_secret).
func mgrRotatingSecret(t *testing.T, ctx context.Context, dial func(context.Context, string, string) (net.Conn, error), monSession presence.ManagerAddress, entity, encoded string, mode messenger.ConnectionMode) cephx.RotatingKey {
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
	tr, err := policy.Handshake(ctx, conn, ceph.Address{Type: 2, Nonce: monSession.Nonce, Endpoint: monSession.Endpoint}, 1, 0, policy.MonAuth{Client: auth}, sessionMode, 16<<20, 10*time.Second)
	if err != nil {
		t.Fatal("scoped MGR authentication", err)
	}
	defer tr.Conn.Close()
	request := mon.AuthMessageRequest(cephx.RotatingRequest(), 0)
	request.Sequence = 1
	if err := tr.Writer.Write(transport.MessageFrame(request)); err != nil {
		t.Fatal(err)
	}
	if err := tr.Conn.SetReadDeadline(time.Now().Add(20 * time.Second)); err != nil {
		t.Fatal(err)
	}
	for {
		f, err := tr.Reader.Read()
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
		reply, err := mon.DecodeAuthReply(m, 16<<20)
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
// connection mode, with a Go MonEndpoint whose listener is bound on this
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
// The stock ceph-osd and ceph-mds daemons, started against the listener
// with no_mon_config so that their own daemon messengers connect, are
// refused and recorded under their authenticated entities: their policies
// require PGID64 (and OSDENC), which part 3 advertises.
//
// mon-mgrc: with the MGR service secret a scoped mgr.<id> receives from
// mon.a (CEPHX_GET_ROTATING_KEY), the endpoint's MON-to-MGR authorizer is
// accepted by the active stock MGR, whose SERVER_IDENT is lossy, and the
// session stays up.
//
// A stock MON whose MON-peer session the endpoint closed may reconnect to
// the address the endpoint advertised (lossless_peer reconnects from both
// sides). The listener holds no session for it any more, so it is
// published as a new, accepted lossless MON session; the test logs it,
// keeps it open until the end and does not require it, because whether the
// stock MON still has a queued message decides whether it reconnects.
//
// Not covered: a stock MON that dials the Go listener first (a stock MON
// dials only the members of its MonMap), the WAIT and race
// frames and a partial reset on a stock peer (frame vectors and synthetic
// tests cover them), and IPv6.
//
// Pinned sources: ceph/ceph/blob/v20.2.4/src/mon/Monitor.cc,
// ceph/ceph/blob/v20.2.4/src/msg/async/ProtocolV2.cc,
// ceph/ceph/blob/v20.2.4/src/ceph_osd.cc, ceph/ceph/blob/v20.2.4/src/ceph_mds.cc,
// ceph/ceph/blob/v20.2.4/src/mgr/DaemonServer.cc,
// ceph/ceph/blob/v20.2.4/src/auth/cephx/CephxKeyServer.cc.
//
//scenario:row mon-role.aes256k.ip4.container.t-monrole key=aes256k service=aes256k family=4 stress= runtime=container
//scenario:row mon-role.aes.ip4.crc.container.t-monrole key=aes service=aes mode=crc family=4 stress= runtime=container
//scenario:covers Daemon-to-daemon
//scenario:covers Messenger/CephX
//fixture:isolated holds MON-peer and mon-mgrc sessions on the stock daemons and creates a scoped MGR credential
func TestCephMonRoleIntegration(t *testing.T) {
	controlDir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if controlDir == "" {
		t.Skip("requires the disposable fixture")
	}
	requireUsableFixture(t, controlDir)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	base := integrationOptions(t)
	admin, err := control.Dial(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	keyType := cephx.AES256K
	if os.Getenv("CEPH_MSGR_TEST_KEY_TYPE") == "aes" {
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
	probe.Close()
	bound, err := net.Listen("tcp4", ":0")
	if err != nil {
		t.Fatal(err)
	}
	var nonce [4]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		t.Fatal(err)
	}
	advertised := presence.ManagerAddress{Type: 2, Nonce: binary.LittleEndian.Uint32(nonce[:])&0x7fffffff | 1,
		Endpoint: netip.AddrPortFrom(host, uint16(bound.Addr().(*net.TCPAddr).Port))}

	peerID := fmt.Sprintf("gomon%d", time.Now().UnixNano()%1_000_000)
	peerKey, peerEncoded := monRoleKey(t, keyType)
	keys := &monRoleKeys{peerKey: peerKey, nextID: 4100,
		ids:      map[uint32]string{8: peerID, ceph.EntityTypeOSD: "7", ceph.EntityTypeMDS: peerID, ceph.EntityTypeMgr: peerID},
		services: map[uint32]cephmsgr.MonServiceSecret{}, rotating: map[uint32][]cephmsgr.MonRotatingSecret{}}
	for _, service := range []uint32{ceph.EntityTypeAuth, ceph.EntityTypeMon, ceph.EntityTypeOSD, ceph.EntityTypeMDS, ceph.EntityTypeMgr} {
		secret, _ := monRoleKey(t, keyType)
		keys.services[service] = cephmsgr.MonServiceSecret{ID: 1, Secret: secret, TTL: time.Hour}
		// A daemon needs a rotating set of three whose middle secret has
		// not expired (RotatingSecrets::need_new_secrets).
		for id := uint64(1); id <= 3; id++ {
			rotating, _ := monRoleKey(t, keyType)
			keys.rotating[service] = append(keys.rotating[service], cephmsgr.MonRotatingSecret{ID: id, Secret: rotating, Expires: time.Now().Add(time.Duration(id) * time.Hour)})
		}
	}
	var authorizedMu sync.Mutex
	var authorized []cephmsgr.MonPeerIdentity
	// A full MMonSync chunk carries a store value whole however large it is
	// (Monitor::handle_sync_get_chunk and the store synchronizer admit one
	// value past mon_sync_max_payload_size), and a stock requester has no
	// frame bound. In the broad rows the audit record of
	// TestCephLargeMonitorReplyIntegration's 16 MiB command is such a value
	// (over the 16 MiB default), and the Paxos version committing it holds
	// it twice (about 32 MiB).
	options := cephmsgr.MonEndpointOptions{
		Rank: 7, Addresses: []presence.ManagerAddress{advertised}, ConnectionMode: base.ConnectionMode,
		MonSecret: func() (ceph.Key, bool) { return monSecret, true }, MonPeerCaps: cephmsgr.MonPeerCaps{AllowAll: true},
		KeyServer: keys, Dial: base.DialContext, HandshakeTimeout: 10 * time.Second, MaxFrameSize: 64 << 20,
		Authorize: func(_ context.Context, id cephmsgr.MonPeerIdentity) error {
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
	endpoint, err := cephmsgr.NewMonEndpoint(options)
	if err != nil {
		t.Fatal(err)
	}
	defer endpoint.Close()
	listener, err := endpoint.Listen(bound)
	if err != nil {
		t.Fatal(err)
	}

	fsid, err := parseFSID(monMap.FSID)
	if err != nil {
		t.Fatal(err)
	}

	// MON peers.
	var monA presence.ManagerAddress
	var quorumPeer *cephmsgr.MonPeer
	for _, mon := range monMap.Mons {
		target := msgr2Address(t, mon.Addrs.Addrvec)
		if mon.Name == "a" {
			monA = target
		}
		peer, err := endpoint.DialMon(ctx, []presence.ManagerAddress{target})
		if err != nil {
			t.Fatalf("mon.%s: MON-peer session: %v", mon.Name, err)
		}
		id := peer.Identity()
		if !id.Lossless || !id.Dialed || id.Entity != "mon." || id.GlobalID != 0 || id.PresentedID != mon.Rank || id.Generation == 0 || id.ConnectionMode != base.ConnectionMode {
			t.Fatalf("mon.%s: identity %+v", mon.Name, id)
		}
		reply, pong := pingMon(t, ctx, peer, id.Generation)
		if pong.Status.Name != mon.Name || uint64(*pong.Status.Rank) != mon.Rank || pong.Status.Map.FSID != monMap.FSID || reply.Generation != id.Generation {
			t.Fatalf("mon.%s: pong %+v in generation %d", mon.Name, *pong.Status, reply.Generation)
		}
		t.Logf("mon.%s: MON-peer session generation %d, features %#x, mode %d; MPing answered by %s rank %d", mon.Name, id.Generation, id.Features, id.ConnectionMode, pong.Status.Name, *pong.Status.Rank)
		if mon.Name != "a" {
			peer.Close()
			continue
		}
		peer.Break()
		reply, pong = pingMon(t, ctx, peer, peer.Identity().Generation)
		resumes, resets := peer.State()
		after := peer.Identity()
		if resumes+resets == 0 || pong.Status.Name != "a" || (resets == 0 && after.Generation != id.Generation) || (resets > 0 && after.Generation <= id.Generation) || reply.Generation != after.Generation {
			t.Fatalf("mon.a after a forced break: resumes %d resets %d, generation %d -> %d, answer in %d", resumes, resets, id.Generation, after.Generation, reply.Generation)
		}
		t.Logf("mon.a after a forced break: resumes %d, resets %d, generation %d -> %d", resumes, resets, id.Generation, after.Generation)
		monQuorumExchanges(t, ctx, peer, fsid, peerID)
		quorumPeer = peer
	}
	defer quorumPeer.Close()
	// Every dialed session was admitted by Authorize before publication.
	authorizedMu.Lock()
	for _, mon := range monMap.Mons {
		found := false
		for _, a := range authorized {
			found = found || (a.Dialed && a.Lossless && a.Entity == "mon." && a.PresentedID == mon.Rank && a.Generation == 0)
		}
		if !found {
			authorizedMu.Unlock()
			t.Fatalf("mon.%s: the dialed session was not admitted through Authorize", mon.Name)
		}
	}
	authorizedMu.Unlock()
	wrongSecret, _ := monRoleKey(t, keyType)
	wrong := options
	wrong.Rank, wrong.MonSecret = 8, func() (ceph.Key, bool) { return wrongSecret, true }
	wrongEndpoint, err := cephmsgr.NewMonEndpoint(wrong)
	if err != nil {
		t.Fatal(err)
	}
	_, err = wrongEndpoint.DialMon(ctx, []presence.ManagerAddress{monA})
	wrongEndpoint.Close()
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
			s.peer.Close()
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
	mgrc, err := endpoint.DialMgr(ctx, cephmsgr.MonMgrDial{Address: msgr2Address(t, mgrMap.ActiveAddrs.Addrvec), MgrGID: mgrMap.ActiveGID,
		SecretID: rotating.ID, Secret: mgrSecret, Caps: cephmsgr.MonPeerCaps{AllowAll: true}, TTL: time.Hour})
	if err != nil {
		t.Fatalf("mon-mgrc session to mgr.%s: %v", mgrMap.ActiveName, err)
	}
	select {
	case <-mgrc.Done():
		t.Fatalf("mgr.%s ended the mon-mgrc session: %v", mgrMap.ActiveName, mgrc.Err())
	case <-time.After(3 * time.Second):
	}
	t.Logf("mon-mgrc: mgr.%s (gid %d) accepted the MON-to-MGR authorizer under MGR secret ID %d, features %#x", mgrMap.ActiveName, mgrMap.ActiveGID, rotating.ID, mgrc.Features())
	mgrc.Close()

	// MMonJoin last: it changes the stock MonMap until monJoin removes the
	// member again.
	stockRanks := map[uint64]string{}
	for _, mon := range monMap.Mons {
		stockRanks[mon.Rank] = mon.Name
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
