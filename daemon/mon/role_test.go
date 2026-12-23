package mon

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/framelink"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Synthetic checks of the MON-role API between Go endpoints and this
// repository's own client session code. They establish publication,
// identity, refusal records and send outcomes, not interoperability with
// stock daemons, which the native MON-role tests cover.

func monTestKey(t *testing.T, kind uint16, fill byte) ceph.Key {
	t.Helper()
	k, err := ceph.ParseKey(base64.StdEncoding.EncodeToString(peertest.EncodedKey(kind, fill)))
	if err != nil {
		t.Fatal(err)
	}
	return k
}

// fixedKeyServer knows client.admin and the AUTH and MON service secrets.
type fixedKeyServer struct {
	mu     sync.Mutex
	admin  ceph.Key
	auth   ServiceSecret
	mon    ServiceSecret
	nextID uint64
}

func (k *fixedKeyServer) StartSession(e ceph.EntityName, id uint64) (uint64, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if id == 0 {
		k.nextID++
		id = k.nextID
	}
	return id, nil
}
func (k *fixedKeyServer) Entity(e ceph.EntityName) (EntitySecrets, bool) {
	if e != (ceph.EntityName{Type: ceph.EntityTypeClient, ID: "admin"}) {
		return EntitySecrets{}, false
	}
	return EntitySecrets{Secret: k.admin}, true
}
func (k *fixedKeyServer) UsedPendingKey(ceph.EntityName) {}
func (k *fixedKeyServer) ServiceSecret(service uint32) (ServiceSecret, bool) {
	switch service {
	case ceph.EntityTypeAuth:
		return k.auth, true
	case ceph.EntityTypeMon:
		return k.mon, true
	}
	return ServiceSecret{}, false
}
func (k *fixedKeyServer) ServiceSecretByID(service uint32, id uint64) (ceph.Key, bool) {
	s, ok := k.ServiceSecret(service)
	return s.Secret, ok && s.ID == id
}
func (k *fixedKeyServer) Caps(e ceph.EntityName, service uint32) (bool, string, bool) {
	return false, "allow *", e.Type == ceph.EntityTypeClient && service == ceph.EntityTypeMon
}
func (k *fixedKeyServer) Rotating(ceph.EntityName) ([]RotatingSecret, uint64, bool) {
	return nil, 0, false
}

type monRoleFixture struct {
	endpoint *Endpoint
	listener *Listener
	addr     ceph.Address
}

func newMonRoleFixture(t *testing.T, rank uint64, secret ceph.Key, keys KeyServer, authorize func(context.Context, PeerIdentity) error) *monRoleFixture {
	t.Helper()
	return newMonRoleFixtureWith(t, rank, secret, keys, authorize, nil)
}

// newMonRoleFixtureWith lets adjust change the endpoint options.
func newMonRoleFixtureWith(t *testing.T, rank uint64, secret ceph.Key, keys KeyServer, authorize func(context.Context, PeerIdentity) error, adjust func(*EndpointOptions)) *monRoleFixture {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ceph.Address{Type: 2, Endpoint: ln.Addr().(*net.TCPAddr).AddrPort()}
	options := EndpointOptions{
		Rank: rank, Addresses: []ceph.Address{addr}, ConnectionMode: messenger.SecureMode,
		MonSecret: func() (ceph.Key, bool) { return secret, true }, MonPeerCaps: PeerCaps{AllowAll: true},
		KeyServer: keys, Authorize: authorize, HandshakeTimeout: 5 * time.Second,
	}
	if adjust != nil {
		adjust(&options)
	}
	e, err := NewEndpoint(options)
	if err != nil {
		t.Fatal(err)
	}
	l, err := e.Listen(ln)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.Close() })
	return &monRoleFixture{endpoint: e, listener: l, addr: addr}
}

func admitMonPeer(context.Context, PeerIdentity) error { return nil }

func accepted(t *testing.T, l *Listener) *Peer {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	p, err := l.Accept(ctx)
	if err != nil {
		t.Fatalf("accept: %v (%+v)", err, l.State().Recent)
	}
	return p
}

func TestMonEndpointAcceptsAnAuthModeMonClient(t *testing.T) {
	adminKey := monTestKey(t, cephx.AES256K, 0x11)
	keys := &fixedKeyServer{admin: adminKey, auth: ServiceSecret{ID: 3, Secret: monTestKey(t, cephx.AES256K, 0x21), TTL: time.Hour},
		mon: ServiceSecret{ID: 4, Secret: monTestKey(t, cephx.AES256K, 0x22), TTL: time.Hour}}
	f := newMonRoleFixture(t, 2, monTestKey(t, cephx.AES256K, 0x31), keys, admitMonPeer)
	client, err := cephx.NewClient("client.admin", cephx.FromKey(adminKey), 0)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := net.Dial("tcp", f.addr.Endpoint.String())
	if err != nil {
		t.Fatal(err)
	}
	target := slices.Clone([]ceph.Address{f.addr})[0]
	tr, err := policy.Handshake(context.Background(), conn, policy.DialOptions{Target: target,
		Role:    1,
		PeerID:  policy.PeerID(2),
		Auth:    policy.MonAuth{Client: client},
		Mode:    messenger.SecureMode,
		Limit:   1 << 20,
		Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(tr.Conn)
	p := accepted(t, f.listener)
	id := p.Identity()
	if id.Entity != "client.admin" || id.GlobalID != 1 || id.GlobalIDStatus == "" || id.Lossless || id.Caps.Text != "allow *" || id.Generation == 0 {
		t.Fatalf("identity %+v", id)
	}
	m := message.Message{Sequence: 1, Type: ceph.PingMessage, Version: 1, CompatVersion: 1, Front: []byte{7}}
	if err := framelink.Writer(tr).Write(transport.MessageFrame(m)); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	in, err := p.Next(ctx)
	if err != nil || in.Type != ceph.PingMessage || in.Generation != id.Generation || in.Front[0] != 7 {
		t.Fatalf("inbound %+v %v", in, err)
	}
	if _, err := p.Send(ctx, id.Generation+1, presence.OutboundMessage{Type: ceph.PingMessage}); !errors.Is(err, messenger.ErrNotSent) || !errors.Is(err, messenger.ErrStaleGeneration) {
		t.Fatalf("stale send %v", err)
	}
	out := NewOutbound(cephmon.KVData{Prefix: "mgr/", Version: 10})
	out.Generation = id.Generation + 1
	if _, err := p.SendMessage(ctx, out); !errors.Is(err, messenger.ErrStaleGeneration) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("stale KV send", err)
	}
	out.Generation = id.Generation
	if _, err := p.SendMessage(ctx, out); err != nil {
		t.Fatal(err)
	}
	if got, err := readTransportMessage(tr); err != nil || got.Type != ceph.KVDataMessage {
		t.Fatal("KV send", got, err)
	}
	// An in-session request the handshake did not answer: rotating keys
	// for an entity without them is refused with -EACCES.
	e := wire.Encoder{}
	e.U16(0x0400)
	if _, status := p.CephX(e.Data); status != cephx.CodeEACCES {
		t.Fatalf("rotating status %d", status)
	}
}

func checkRefusalKeys(t *testing.T, r presence.ListenerRefusal) {
	t.Helper()
	// Check the complete record, including the rendered error and reason.
	record := fmt.Sprintf("%+v", r)
	for _, fill := range []byte{0x12, 0x13, 0x21, 0x31} {
		encoded := peertest.EncodedKey(cephx.AES, fill)
		for _, key := range [][]byte{encoded, encoded[len(encoded)-16:]} {
			for _, value := range []string{string(key), hex.EncodeToString(key), base64.StdEncoding.EncodeToString(key), fmt.Sprintf("%d", key)} {
				if strings.Contains(record, value) {
					t.Fatal("refusal exposed key material")
				}
			}
		}
	}
}

func TestMonEndpointRecordsRefusalsWithoutKeyMaterial(t *testing.T) {
	adminKey := monTestKey(t, cephx.AES, 0x12)
	keys := &fixedKeyServer{admin: adminKey, auth: ServiceSecret{ID: 3, Secret: monTestKey(t, cephx.AES, 0x21), TTL: time.Hour}}
	f := newMonRoleFixture(t, 0, monTestKey(t, cephx.AES, 0x31), keys, nil)
	wrong, _ := cephx.NewClient("client.admin", cephx.FromKey(monTestKey(t, cephx.AES, 0x13)), 0)
	conn, _ := net.Dial("tcp", f.addr.Endpoint.String())
	target := slices.Clone([]ceph.Address{f.addr})[0]
	_, err := policy.Handshake(context.Background(), conn, policy.DialOptions{Target: target,
		Role:    1,
		Auth:    policy.MonAuth{Client: wrong},
		Mode:    messenger.SecureMode,
		Limit:   1 << 20,
		Timeout: 5 * time.Second})
	var refusal *ceph.AuthenticationError
	if !errors.As(err, &refusal) || refusal.Code != cephx.CodeEACCES {
		t.Fatalf("wrong key: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	r, err := f.listener.WaitRefusal(ctx, 0)
	if err != nil || !r.Refused || r.Stage != "authentication" {
		t.Fatalf("record %+v %v", r, err)
	}
	checkRefusalKeys(t, r)
	// No Authorize hook: an authenticated client is refused.
	right, _ := cephx.NewClient("client.admin", cephx.FromKey(adminKey), 0)
	conn, _ = net.Dial("tcp", f.addr.Endpoint.String())
	if _, err := policy.Handshake(context.Background(), conn, policy.DialOptions{Target: target,
		Role:    1,
		Auth:    policy.MonAuth{Client: right},
		Mode:    messenger.SecureMode,
		Limit:   1 << 20,
		Timeout: 5 * time.Second}); err == nil {
		t.Fatal("unauthorized client admitted")
	}
	r, err = f.listener.WaitRefusal(ctx, r.Sequence)
	if err != nil || !r.Refused || !errors.Is(r.Err, ErrPeerDenied) || r.Entity != "client.admin" {
		t.Fatalf("record %+v %v", r, err)
	}
	checkRefusalKeys(t, r)
}

// Delivery can precede the accept handler's accounting. It updates the
// counters and finishes the handshake under the same lock before signaling.
func stateAfterHandshakes(t *testing.T, ctx context.Context, l *Listener) ListenerState {
	t.Helper()
	for {
		l.mu.Lock()
		pending, changed := l.admission.Handshakes, l.changed
		l.mu.Unlock()
		if pending == 0 {
			return l.State()
		}
		select {
		case <-changed:
		case <-ctx.Done():
			t.Fatalf("waiting for handshake accounting: %v, state %+v", ctx.Err(), l.State())
		}
	}
}

func TestMonEndpointPeersResumeAndRefuseAWrongMonSecret(t *testing.T) {
	secret := monTestKey(t, cephx.AES256K, 0x41)
	keys := &fixedKeyServer{}
	a := newMonRoleFixture(t, 0, secret, keys, admitMonPeer)
	b := newMonRoleFixture(t, 1, secret, keys, admitMonPeer)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pa, err := a.endpoint.DialMon(ctx, []ceph.Address{b.addr})
	if err != nil {
		t.Fatal(err)
	}
	pb := accepted(t, b.listener)
	ia, ib := pa.Identity(), pb.Identity()
	if !ia.Lossless || !ia.Dialed || ia.PresentedID != 1 || ib.PresentedID != 0 || ib.Entity != "mon." || !ib.Caps.AllowAll || ia.Generation != 1 {
		t.Fatalf("identities %+v %+v", ia, ib)
	}
	send := func(p *Peer, n byte) {
		t.Helper()
		s, err := p.Send(ctx, p.Identity().Generation, presence.OutboundMessage{Type: ceph.PingMessage, Version: 1, CompatVersion: 1, Front: []byte{n}})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Result(ctx); err != nil {
			t.Fatal(err)
		}
		if state, _ := s.State(); state != messenger.SendAcknowledged {
			t.Fatalf("state %d", state)
		}
	}
	send(pa, 1)
	if m, err := pb.Next(ctx); err != nil || m.Front[0] != 1 {
		t.Fatalf("%+v %v", m, err)
	}
	pa.Break()
	send(pa, 2)
	if m, err := pb.Next(ctx); err != nil || m.Front[0] != 2 || m.Generation != 1 {
		t.Fatalf("%+v %v", m, err)
	}
	if state := pa.State(); state.Resumes != 1 || state.Resets != 0 {
		t.Fatalf("state.Resumes %d state.Resets %d", state.Resumes, state.Resets)
	}
	if s := stateAfterHandshakes(t, ctx, b.listener); s.Accepted != 1 || s.Continued != 1 {
		t.Fatalf("listener %+v", s)
	}
	// A monitor holding another mon. secret is refused by AUTH_BAD_METHOD.
	c := newMonRoleFixture(t, 2, monTestKey(t, cephx.AES256K, 0x42), keys, admitMonPeer)
	_, err = c.endpoint.DialMon(ctx, []ceph.Address{b.addr})
	var refusal *ceph.AuthenticationError
	if !errors.As(err, &refusal) || refusal.Code != cephx.CodeEACCES {
		t.Fatalf("wrong mon. secret: %v", err)
	}
}

// The HELLO type binds only a MON peer's ticket; a daemon's startup
// MonClient presents its daemon ticket through a CLIENT messenger and is a
// client session, as at a stock MON; a daemon messenger is a service session
// under its ticket's name.
func TestMonCheckIdentity(t *testing.T) {
	peer := func(hello uint8, kind uint32, id string, gid uint64) messenger.AcceptedPeer {
		return messenger.AcceptedPeer{PeerType: hello, Auth: policy.TicketAuth(cephx.PeerTicket{EntityType: kind, EntityID: id, GlobalID: gid})}
	}
	for _, c := range []struct {
		peer messenger.AcceptedPeer
		want error
	}{
		{peer(1, ceph.EntityTypeMon, "", 0), nil},
		{peer(1, ceph.EntityTypeMon, "", 7), messenger.ErrPeerIdentity},
		{peer(1, ceph.EntityTypeClient, "admin", 7), messenger.ErrPeerIdentity},
		{peer(uint8(ceph.EntityTypeClient), ceph.EntityTypeClient, "admin", 7), nil},
		{peer(uint8(ceph.EntityTypeClient), ceph.EntityTypeOSD, "0", 7), nil},
		{peer(uint8(ceph.EntityTypeOSD), ceph.EntityTypeOSD, "0", 7), nil},
		{peer(uint8(ceph.EntityTypeMDS), ceph.EntityTypeMDS, "a", 7), nil},
		{peer(uint8(ceph.EntityTypeMgr), ceph.EntityTypeClient, "admin", 7), nil},
	} {
		if err := checkIdentity(c.peer); !errors.Is(err, c.want) || (c.want == nil) != (err == nil) {
			t.Errorf("%+v: %v, want %v", policy.PeerTicket(c.peer.Auth), err, c.want)
		}
	}
}
