package cephmsgr

import (
	"bytes"
	"context"
	"crypto/hmac"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"io"
	"net"
	"net/netip"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Synthetic checks of the public MGR listener: admission, publication,
// delivery, bounds, cancellation and shutdown. The peer below is a test
// OSD built from this repository's frame and CephX code, so these tests
// are not interoperability evidence; the native MGR acceptor test is.

type recordingConn struct {
	net.Conn
	rx, tx  bytes.Buffer
	enabled bool
}

func (c *recordingConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if c.enabled {
		c.rx.Write(p[:n])
	}
	return n, err
}

func (c *recordingConn) Write(p []byte) (int, error) {
	if c.enabled {
		c.tx.Write(p)
	}
	return c.Conn.Write(p)
}

type OSDPeer struct {
	Conn   net.Conn
	R      *transport.Reader
	W      *transport.Writer
	Server transport.Frame
	Gid    uint64
}

type OSDPeerConfig struct {
	Mode     messenger.ConnectionMode
	Osd      uint64
	GlobalID uint64
	SecretID uint64
	RingKey  cephx.Key
	Target   ceph.Address
	// stopAfter ends the handshake early: "hello" stops before HELLO.
	StopAfter string
	// client makes the peer client.test (entity type CLIENT) whose
	// CLIENT_IDENT numeric name is its global ID; identWrongID sends another.
	Client, IdentWrongID bool
	// peerType, when set, makes the peer that entity type (ticket entity
	// "x") whose CLIENT_IDENT numeric name is its global ID; service is the
	// authorizer's service (zero: MGR); supported and required, when set,
	// replace the CLIENT_IDENT masks.
	PeerType            uint8
	Service             uint32
	Supported, Required uint64
}

func OSDTicketInfo(t *testing.T, ringKey, session cephx.Key, sessionBytes []byte, osd, globalID uint64) []byte {
	return PeerTicketInfo(t, ringKey, sessionBytes, ceph.EntityTypeOSD, fmt.Sprint(osd), globalID)
}

func PeerTicketInfo(t *testing.T, ringKey cephx.Key, sessionBytes []byte, entityType uint32, entityID string, globalID uint64) []byte {
	t.Helper()
	e := wire.Encoder{}
	e.U8(1)
	e.U8(2)
	e.U32(entityType)
	e.String(entityID)
	e.U64(globalID)
	e.U64(^uint64(0))
	e.U64(0)
	e.U32(uint32(time.Now().Add(time.Hour).Unix()))
	e.U32(0)
	e.U8(1)
	e.U8(0)
	caps := wire.Encoder{}
	caps.String("allow profile osd")
	e.Bytes(caps.Data)
	e.U32(0)
	e.Raw(sessionBytes)
	blob, err := ringKey.Seal(0x30, e.Data)
	if err != nil {
		t.Fatal(err)
	}
	return blob
}

// dialTestOSD runs an OSD-shaped initiating handshake against address.
func DialOSDPeer(t *testing.T, address string, c OSDPeerConfig) (*OSDPeer, error) {
	t.Helper()
	raw, err := net.DialTimeout("tcp", address, time.Second)
	if err != nil {
		return nil, err
	}
	raw.SetDeadline(time.Now().Add(5 * time.Second))
	if c.StopAfter == "connect" {
		return &OSDPeer{Conn: raw}, nil
	}
	conn := &recordingConn{Conn: raw, enabled: true}
	fail := func(err error) (*OSDPeer, error) { raw.Close(); return nil, err }
	local := transport.Banner{Supported: transport.Revision1, Required: transport.Revision1}
	if err := transport.WriteFull(conn, local.Encode()); err != nil {
		return fail(err)
	}
	if _, err := transport.ReadBanner(conn, local); err != nil {
		return fail(err)
	}
	r, w := transport.NewReader(conn, 1<<20), transport.NewWriter(conn, 1<<20)
	write := func(tag transport.Tag, p []byte) error {
		return w.Write(transport.Frame{Tag: tag, Segments: [][]byte{p}})
	}
	hello := wire.Encoder{}
	if c.PeerType != 0 {
		hello.U8(c.PeerType)
	} else if c.Client {
		hello.U8(uint8(ceph.EntityTypeClient))
	} else {
		hello.U8(4)
	}
	c.Target.Encode(&hello)
	if err := write(transport.Hello, hello.Data); err != nil {
		return fail(err)
	}
	if f, err := r.Read(); err != nil || f.Tag != transport.Hello {
		return fail(fmt.Errorf("hello: %v", err))
	}
	_, sessionBytes := clienttest.CredentialKey()
	session, _ := clienttest.CredentialKey()
	client, err := cephx.NewClient("client.osd", cephx.FromKey(session), ceph.EntityTypeAuth|ceph.EntityTypeMDS|ceph.EntityTypeMgr|ceph.EntityTypeOSD)
	if err != nil {
		return fail(err)
	}
	client.GlobalID = c.GlobalID
	blob := OSDTicketInfo(t, c.RingKey, cephx.FromKey(session), sessionBytes, c.Osd, c.GlobalID)
	if c.Client {
		blob = PeerTicketInfo(t, c.RingKey, sessionBytes, ceph.EntityTypeClient, "test", c.GlobalID)
	}
	if c.PeerType != 0 {
		blob = PeerTicketInfo(t, c.RingKey, sessionBytes, uint32(c.PeerType), "x", c.GlobalID)
	}
	service := c.Service
	if service == 0 {
		service = ceph.EntityTypeMgr
	}
	client.Tickets[service] = cephx.Ticket{Key: cephx.FromKey(session), SecretID: c.SecretID, Blob: blob, Expires: time.Now().Add(time.Hour)}
	authorizer, err := client.Authorizer(service)
	if err != nil {
		return fail(err)
	}
	payload, _ := authorizer.Payload(nil)
	request := wire.Encoder{}
	request.U32(2)
	request.U32(1)
	request.U32(uint32(connect.Mode(c.Mode)))
	request.Bytes(payload)
	if err := write(transport.AuthRequest, request.Data); err != nil {
		return fail(err)
	}
	var secret []byte
	gid := uint64(0)
	for done := false; !done; {
		f, err := r.Read()
		if err != nil {
			return fail(err)
		}
		d := wire.NewDecoder(f.Segments[0])
		switch f.Tag {
		case transport.AuthReplyMore:
			proof, err := authorizer.Payload(d.Bytes())
			if err != nil {
				return fail(err)
			}
			more := wire.Encoder{}
			more.Bytes(proof)
			if err := write(transport.AuthRequestMore, more.Data); err != nil {
				return fail(err)
			}
		case transport.AuthDone:
			gid = d.U64()
			d.U32()
			if secret, err = authorizer.Finish(d.Bytes(), connect.Mode(c.Mode) == messenger.SecureMode); err != nil {
				return fail(err)
			}
			done = true
		case transport.AuthBadMethod:
			return fail(&ceph.AuthenticationError{Method: d.U32(), Code: int32(d.U32())})
		default:
			return fail(fmt.Errorf("tag %d", f.Tag))
		}
	}
	if connect.Mode(c.Mode) == messenger.SecureMode {
		r.EnableSecure(secret[:16], secret[16:28])
		w.EnableSecure(secret[:16], secret[28:40])
	}
	sig, expected := cephx.FromKey(session).Signature(conn.rx.Bytes()), cephx.FromKey(session).Signature(conn.tx.Bytes())
	conn.enabled = false
	if err := write(transport.AuthSignature, sig); err != nil {
		return fail(err)
	}
	if f, err := r.Read(); err != nil || f.Tag != transport.AuthSignature || !hmac.Equal(f.Segments[0], expected) {
		return fail(fmt.Errorf("server signature: %v", err))
	}
	ident := wire.Encoder{}
	ceph.EncodeAddresses(&ident, []ceph.Address{{Type: 2, Nonce: 9, Endpoint: netip.MustParseAddrPort("192.0.2.30:6802")}})
	c.Target.Encode(&ident)
	switch {
	case c.PeerType != 0:
		ident.U64(c.GlobalID)
	case c.Client && c.IdentWrongID:
		ident.U64(c.GlobalID + 1)
	case c.Client:
		ident.U64(c.GlobalID)
	default:
		ident.U64(c.Osd)
	}
	ident.U64(1)
	if c.Supported != 0 {
		ident.U64(c.Supported)
	} else {
		ident.U64(^uint64(0) >> 2)
	}
	if c.Required != 0 {
		ident.U64(c.Required)
	} else {
		ident.U64(1<<0 | 1<<9 | 1<<13 | 1<<59)
	}
	ident.U64(1)
	ident.U64(0)
	if err := write(transport.ClientIdent, ident.Data); err != nil {
		return fail(err)
	}
	server, err := r.Read()
	if err != nil {
		return fail(err)
	}
	if server.Tag != transport.ServerIdent {
		return fail(fmt.Errorf("server ident tag %d", server.Tag))
	}
	raw.SetDeadline(time.Time{})
	return &OSDPeer{Conn: raw, R: r, W: w, Server: server, Gid: gid}, nil
}

func (o *OSDPeer) Send(t *testing.T, seq uint64, typ uint16, front []byte) {
	t.Helper()
	if err := o.W.Write(transport.MessageFrame(message.Message{Sequence: seq, Type: typ, Version: 1, CompatVersion: 1, Front: front})); err != nil {
		t.Fatal(err)
	}
}

type listenerFixture struct {
	mon      *FakeMon
	daemon   *MgrDaemon
	listener *presence.Listener
	address  ceph.Address
	ring     cephx.Key
}

func newListenerFixture(t *testing.T, options presence.ListenerOptions) *listenerFixture {
	t.Helper()
	f := &listenerFixture{mon: NewFakeMon(t)}
	d, err := DialMgrDaemon(context.Background(), mgrOptions(f.mon))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := d.WaitRotatingKeys(ctx, 0); err != nil {
		t.Fatal(err)
	}
	f.daemon = d
	ring, _ := clienttest.CredentialKey()
	f.ring = cephx.FromKey(ring)
	bound, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	endpoint := bound.Addr().(*net.TCPAddr).AddrPort()
	f.address = ceph.Address{Type: 2, Nonce: 31, Endpoint: endpoint}
	options.Listener = bound
	if options.Addresses == nil {
		options.Addresses = []presence.ManagerAddress{{Type: 2, Nonce: 31, Endpoint: endpoint}}
	}
	l, err := d.Listen(options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	f.listener = l
	return f
}

func (f *listenerFixture) osd(t *testing.T, c OSDPeerConfig) (*OSDPeer, error) {
	t.Helper()
	if c.SecretID == 0 {
		c.SecretID = 6
	}
	if c.GlobalID == 0 {
		c.GlobalID = 777
	}
	if c.RingKey.Type() == 0 {
		c.RingKey = f.ring
	}
	if c.Target == (ceph.Address{}) {
		c.Target = f.address
	}
	return DialOSDPeer(t, f.listener.State().Bound.String(), c)
}

func allowAll(context.Context, presence.PeerIdentity) error { return nil }

func TestMgrListenerRefusesEveryPeerWithoutAnAuthorizeHook(t *testing.T) {
	f := newListenerFixture(t, presence.ListenerOptions{})
	if _, err := f.osd(t, OSDPeerConfig{Osd: 2}); err == nil {
		t.Fatal("peer admitted without an Authorize hook")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	refusal, err := f.listener.WaitRefusal(ctx, 0)
	if err != nil || !refusal.Refused || refusal.Stage != "authorization" || !errors.Is(refusal.Err, presence.ErrPeerDenied) || refusal.Entity != "osd.2" {
		t.Fatal("refusal", refusal, err)
	}
	if s := f.listener.State(); s.Accepted != 0 || s.Peers != 0 || s.Refused != 1 {
		t.Fatal("state", s)
	}
}

func TestMgrListenerPublishesIdentifiedPeersAndDeliversOwnedMessages(t *testing.T) {
	for _, mode := range []messenger.ConnectionMode{messenger.SecureMode, messenger.CRCMode} {
		var seen []presence.PeerIdentity
		var mu sync.Mutex
		f := newListenerFixture(t, presence.ListenerOptions{ConnectionMode: mode, Authorize: func(_ context.Context, id presence.PeerIdentity) error {
			mu.Lock()
			seen = append(seen, id)
			mu.Unlock()
			return nil
		}})
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		osd, err := f.osd(t, OSDPeerConfig{Mode: mode, Osd: 2})
		if err != nil {
			t.Fatal(err)
		}
		if osd.Gid != 777 {
			t.Fatal("AUTH_DONE global ID", osd.Gid)
		}
		d := wire.NewDecoder(osd.Server.Segments[0])
		addresses := ceph.DecodeAddresses(d)
		if len(addresses) != 1 || addresses[0] != f.address || d.U64() != 4242 || d.U64() != 1 {
			t.Fatal("SERVER_IDENT identity", addresses)
		}
		peer, err := f.listener.Accept(ctx)
		if err != nil {
			t.Fatal(err)
		}
		id := peer.Identity()
		if id.Generation != 1 || id.Entity != "osd.2" || id.GlobalID != 777 || id.SecretID != 6 || id.MgrGlobalID != 4242 ||
			id.PeerID != 2 || id.Caps != (presence.PeerCaps{Text: "allow profile osd"}) || id.ConnectionMode != mode ||
			id.Features != policy.MgrOSDPeerFeatures || len(id.Addresses) != 1 || id.Remote.Addr() != netip.MustParseAddr("127.0.0.1") {
			t.Fatalf("identity %+v", id)
		}
		mu.Lock()
		if len(seen) != 1 || seen[0].Generation != 0 || seen[0].Entity != "osd.2" {
			t.Fatal("authorize input", seen)
		}
		mu.Unlock()
		front := []byte("raw only")
		osd.Send(t, 1, rawOnlyType, front)
		m, err := peer.Next(ctx)
		if err != nil || m.Type != rawOnlyType || m.Sequence != 1 || string(m.Front) != "raw only" || m.Open != nil {
			t.Fatal("inbound message", m, err)
		}
		m.Front[0] = 'x'
		// A canceled wait consumes nothing; the next message still arrives.
		short, stop := context.WithCancel(ctx)
		stop()
		if _, err := peer.Next(short); !errors.Is(err, context.Canceled) {
			t.Fatal("canceled Next", err)
		}
		osd.Send(t, 2, 0x701, nil)
		if m, err := peer.Next(ctx); err != nil || m.Type != 0x701 {
			t.Fatal("second message", m, err)
		}
		// A type the initiating side matches to its requests (here a MGR
		// command reply) is delivered like any other message.
		osd.Send(t, 3, ceph.MgrCommandReplyMessage, []byte("reply"))
		if m, err := peer.Next(ctx); err != nil || m.Type != ceph.MgrCommandReplyMessage || string(m.Front) != "reply" {
			t.Fatal("reply-typed message", m, err)
		}
		// The peer's loss ends the session, after which a reconnection is a
		// new session with a new generation.
		osd.Conn.Close()
		select {
		case <-peer.Done():
		case <-ctx.Done():
			t.Fatal("peer loss not observed")
		}
		if _, err := peer.Next(ctx); err == nil {
			t.Fatal("Next after loss")
		}
		again, err := f.osd(t, OSDPeerConfig{Mode: mode, Osd: 2})
		if err != nil {
			t.Fatal(err)
		}
		second, err := f.listener.Accept(ctx)
		if err != nil || second.Identity().Generation != 2 || second == peer {
			t.Fatal("reconnection", err)
		}
		again.Conn.Close()
		cancel()
	}
}

func TestMgrListenerRefusalsAreRecordedWithoutPublication(t *testing.T) {
	f := newListenerFixture(t, presence.ListenerOptions{Authorize: allowAll})
	other := f.address
	other.Nonce++
	wrong := AcceptKey(0x44)
	for name, c := range map[string]OSDPeerConfig{
		"unknown secret ID": {Osd: 1, SecretID: 99},
		"wrong ring key":    {Osd: 1, RingKey: wrong},
		"other target":      {Osd: 1, Target: other},
		"CRC to secure":     {Osd: 1, Mode: messenger.CRCMode},
	} {
		before := f.listener.State()
		if _, err := f.osd(t, c); err == nil {
			t.Fatal(name, "admitted")
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		refusal, err := f.listener.WaitRefusal(ctx, before.Refused+before.Failed)
		cancel()
		if err != nil || !refusal.Refused {
			t.Fatal(name, refusal, err)
		}
		t.Logf("%s: %s %s", name, refusal.Stage, refusal.Reason)
	}
	if s := f.listener.State(); s.Accepted != 0 || s.Peers != 0 || s.Refused != 4 {
		t.Fatal("state", s)
	}
}

func AcceptKey(fill byte) cephx.Key {
	e := wire.Encoder{}
	e.U16(2)
	e.U32(0)
	e.U32(0)
	e.U16(32)
	e.Raw(bytes.Repeat([]byte{fill}, 32))
	return cephx.DecodeKey(wire.NewDecoder(e.Data))
}

func TestMgrListenerBoundsHandshakesAndIsolatesSlowPeers(t *testing.T) {
	f := newListenerFixture(t, presence.ListenerOptions{Authorize: allowAll, MaxHandshakes: 2, HandshakeTimeout: 500 * time.Millisecond})
	// Two stalled connections hold both handshake slots; a third connection
	// is closed at once, and both stalled ones end at the deadline.
	var stalled []*OSDPeer
	for range 2 {
		o, err := f.osd(t, OSDPeerConfig{StopAfter: "connect"})
		if err != nil {
			t.Fatal(err)
		}
		stalled = append(stalled, o)
	}
	waitListener(t, f.listener, func(s presence.ListenerState) bool { return s.Handshakes == 2 })
	if _, err := f.osd(t, OSDPeerConfig{Osd: 1}); err == nil {
		t.Fatal("handshake beyond the limit admitted")
	}
	s := waitListener(t, f.listener, func(s presence.ListenerState) bool { return s.Handshakes == 0 && s.Failed == 2 })
	if s.Refused != 1 || s.Recent[0].Stage != "admission" {
		t.Fatal("handshake limit refusal", s.Recent)
	}
	for _, o := range stalled {
		o.Conn.Close()
	}
	// One stalled peer does not delay another peer's admission.
	slow, _ := f.osd(t, OSDPeerConfig{StopAfter: "connect"})
	defer slow.Conn.Close()
	start := time.Now()
	osd, err := f.osd(t, OSDPeerConfig{Osd: 1})
	if err != nil || time.Since(start) > 400*time.Millisecond {
		t.Fatal("admission waited for a slow peer", err, time.Since(start))
	}
	osd.Conn.Close()
}

func waitListener(t *testing.T, l *presence.Listener, ok func(presence.ListenerState) bool) presence.ListenerState {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		s := l.State()
		if ok(s) {
			return s
		}
		if time.Now().After(deadline) {
			t.Fatalf("listener state did not settle: %+v", s)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestMgrPeerOverflowFailsAfterDraining(t *testing.T) {
	f := newListenerFixture(t, presence.ListenerOptions{Authorize: allowAll, MaxBufferedMessages: 2})
	osd, err := f.osd(t, OSDPeerConfig{Osd: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer osd.Conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	peer, err := f.listener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for seq := uint64(1); seq <= 3; seq++ {
		osd.Send(t, seq, rawOnlyType, []byte{byte(seq)})
	}
	<-peer.Done()
	for want := byte(1); want <= 2; want++ {
		if m, err := peer.Next(ctx); err != nil || m.Front[0] != want {
			t.Fatal("drained message", m, err)
		}
	}
	if _, err := peer.Next(ctx); !errors.Is(err, presence.ErrPeerOverflow) {
		t.Fatal("overflow cause", err)
	}
}

func TestMgrListenerCloseReleasesEveryWorkerAndWaiter(t *testing.T) {
	before := runtime.NumGoroutine()
	f := newListenerFixture(t, presence.ListenerOptions{Authorize: allowAll, HandshakeTimeout: 10 * time.Second})
	osd, err := f.osd(t, OSDPeerConfig{Osd: 1})
	if err != nil {
		t.Fatal(err)
	}
	stalled, _ := f.osd(t, OSDPeerConfig{StopAfter: "connect"})
	ctx := context.Background()
	peer, err := f.listener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	pending, _ := f.osd(t, OSDPeerConfig{Osd: 2}) // published, never accepted
	waitListener(t, f.listener, func(s presence.ListenerState) bool { return s.Pending == 1 && s.Handshakes == 1 })
	waits := make(chan error, 2)
	go func() { _, err := peer.Next(ctx); waits <- err }()
	go func() {
		time.Sleep(50 * time.Millisecond)
		f.listener.Accept(ctx)
		_, err := f.listener.Accept(ctx)
		waits <- err
	}()
	time.Sleep(100 * time.Millisecond)
	var wg sync.WaitGroup
	for range 3 {
		wg.Add(1)
		go func() { defer wg.Done(); f.listener.Close() }()
	}
	wg.Wait()
	for range 2 {
		select {
		case err := <-waits:
			if !errors.Is(err, messenger.ErrClosed) {
				t.Fatal("waiter cause", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("waiter not released by Close")
		}
	}
	for _, c := range []*OSDPeer{osd, stalled, pending} {
		c.Conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		if _, err := io.ReadAll(c.Conn); err != nil {
			t.Fatal("peer socket not closed by Close", err)
		}
		c.Conn.Close()
	}
	if _, err := net.Dial("tcp", f.listener.State().Bound.String()); err == nil {
		t.Fatal("listener socket still accepts")
	}
	f.daemon.Close()
	deadline := time.Now().Add(5 * time.Second)
	for runtime.NumGoroutine() > before+2 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if n := runtime.NumGoroutine(); n > before+2 {
		t.Fatalf("goroutines %d after Close, %d before", n, before)
	}
}

func TestMgrDaemonCloseClosesItsListeners(t *testing.T) {
	f := newListenerFixture(t, presence.ListenerOptions{Authorize: allowAll})
	f.daemon.Close()
	if s := f.listener.State(); !s.Closed {
		t.Fatal("listener survived its daemon", s)
	}
	if _, err := f.listener.Accept(context.Background()); !errors.Is(err, messenger.ErrClosed) {
		t.Fatal("Accept after daemon Close", err)
	}
	bound, _ := net.Listen("tcp", "127.0.0.1:0")
	if _, err := f.daemon.Listen(presence.ListenerOptions{Listener: bound, Addresses: []presence.ManagerAddress{{Type: 2, Endpoint: bound.Addr().(*net.TCPAddr).AddrPort()}}}); !errors.Is(err, messenger.ErrClosed) {
		t.Fatal("Listen on a closed daemon", err)
	}
}

// TestMgrDaemonFatalMonCauseClosesItsListeners ends the daemon with a fatal
// cause of its established MON session (a MonMap of another cluster): the
// daemon's failure must close its listeners as Close does.
func TestMgrDaemonFatalMonCauseClosesItsListeners(t *testing.T) {
	f := newListenerFixture(t, presence.ListenerOptions{Authorize: allowAll})
	mon := f.mon.Next(t)
	if err := mon.Push(message.Message{Type: ceph.MonMapMessage, Front: clienttest.MonMapAuthEpoch(20, [16]byte{2}, []ceph.Address{{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.1:3300")}}, 2, 0)}); err != nil {
		t.Fatal(err)
	}
	state := waitDaemon(t, f.daemon, func(s MgrDaemonState) bool { return s.Err != nil })
	if !isFSIDMismatch(state.Err) {
		t.Fatal("daemon cause", state.Err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for !f.listener.State().Closed && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if s := f.listener.State(); !s.Closed {
		t.Fatal("listener survived its daemon's failure", s)
	}
	if _, err := f.listener.Accept(context.Background()); err == nil {
		t.Fatal("Accept after the daemon failed")
	}
}

func TestMgrListenerValidatesItsOptions(t *testing.T) {
	f := newListenerFixture(t, presence.ListenerOptions{Authorize: allowAll})
	endpoint := netip.MustParseAddrPort("127.0.0.1:1")
	for name, change := range map[string]func(*presence.ListenerOptions){
		"no addresses": func(o *presence.ListenerOptions) { o.Addresses = nil },
		"msgr1 address": func(o *presence.ListenerOptions) {
			o.Addresses = []presence.ManagerAddress{{Type: 1, Endpoint: endpoint}}
		},
		"no endpoint": func(o *presence.ListenerOptions) { o.Addresses = []presence.ManagerAddress{{Type: 2}} },
		"mode":        func(o *presence.ListenerOptions) { o.ConnectionMode = 9 },
		"handshakes":  func(o *presence.ListenerOptions) { o.MaxHandshakes = 2000 },
		"pending":     func(o *presence.ListenerOptions) { o.MaxPeers, o.MaxPendingPeers = 2, 3 },
		"keepalive":   func(o *presence.ListenerOptions) { o.KeepaliveInterval, o.KeepaliveTimeout = time.Second, time.Second },
		"frame":       func(o *presence.ListenerOptions) { o.MaxFrameSize = 100 },
	} {
		bound, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		options := presence.ListenerOptions{Listener: bound, Addresses: []presence.ManagerAddress{{Type: 2, Endpoint: endpoint}}}
		change(&options)
		if l, err := f.daemon.Listen(options); err == nil {
			l.Close()
			t.Fatal(name, "accepted")
		}
		if _, err := net.Dial("tcp", bound.Addr().String()); err == nil {
			t.Fatal(name, "left the refused listener open")
		}
	}
	if _, err := f.daemon.Listen(presence.ListenerOptions{}); err == nil {
		t.Fatal("accepted no listener")
	}
}

func TestMgrListenerRefusesPeersBeyondItsLimitsBeforeServerIdent(t *testing.T) {
	f := newListenerFixture(t, presence.ListenerOptions{Authorize: allowAll, MaxPeers: 2, MaxPendingPeers: 1})
	first, err := f.osd(t, OSDPeerConfig{Osd: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer first.Conn.Close()
	if _, err := f.osd(t, OSDPeerConfig{Osd: 2}); err == nil {
		t.Fatal("a peer beyond MaxPendingPeers got SERVER_IDENT")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	refusal, err := f.listener.WaitRefusal(ctx, 0)
	if err != nil || refusal.Stage != "authorization" || refusal.Err == nil || !strings.HasSuffix(refusal.Err.Error(), ": ceph: MGR peer or pending-session limit reached") {
		t.Fatal("pending limit", refusal, err)
	}
	if _, err := f.listener.Accept(ctx); err != nil {
		t.Fatal(err)
	}
	second, err := f.osd(t, OSDPeerConfig{Osd: 2})
	if err != nil {
		t.Fatal("a slot freed by Accept", err)
	}
	defer second.Conn.Close()
	if _, err := f.listener.Accept(ctx); err != nil {
		t.Fatal(err)
	}
	// Two published sessions fill MaxPeers.
	if _, err := f.osd(t, OSDPeerConfig{Osd: 3}); err == nil {
		t.Fatal("a peer beyond MaxPeers got SERVER_IDENT")
	}
	if s := f.listener.State(); s.Peers != 2 || s.Accepted != 2 || s.Refused != 2 {
		t.Fatal("state", s)
	}
}

// acceptRecorder reports the first Accept call of the listener it wraps.
type acceptRecorder struct {
	net.Listener
	once  sync.Once
	first func()
}

func (r *acceptRecorder) Accept() (net.Conn, error) {
	r.once.Do(r.first)
	return r.Listener.Accept()
}

// TestMgrListenerWorkerIsAccountedWhenPublished closes the daemon right
// after Listen published the listener and before Listen returned. The
// daemon's Close finds the listener, so it must also wait for that
// listener's accept worker: the worker runs before Close returns, never
// after.
func TestMgrListenerWorkerIsAccountedWhenPublished(t *testing.T) {
	f := NewFakeMon(t)
	hooks := &daemon.Hooks{}
	d, err := DialMgrDaemon(daemon.WithHooks(context.Background(), hooks), mgrOptions(f))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	var closeReturned atomic.Bool
	hooks.AfterListenerPublished = func(any) {
		d.Close()
		closeReturned.Store(true)
	}
	bound, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	accepted := make(chan bool, 1)
	recorder := &acceptRecorder{Listener: bound, first: func() { accepted <- closeReturned.Load() }}
	l, err := d.Listen(presence.ListenerOptions{Listener: recorder, Addresses: []presence.ManagerAddress{{Type: 2, Endpoint: bound.Addr().(*net.TCPAddr).AddrPort()}}})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case afterClose := <-accepted:
		if afterClose {
			t.Fatal("the accept worker started after the daemon's Close returned")
		}
	default:
		t.Fatal("the daemon's Close returned before the listener's accept worker ran")
	}
	if s := l.State(); !s.Closed {
		t.Fatal("listener survived its daemon", s)
	}
}

// rawOnlyType is a message type the peer delivers raw only (no MGR daemon
// message has it).
const rawOnlyType = 0x7f0
