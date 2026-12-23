package mon

import (
	"context"
	"errors"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestMonEndpointBoundsOpenClients(t *testing.T) {
	adminKey := monTestKey(t, cephx.AES256K, 0x11)
	keys := &fixedKeyServer{admin: adminKey, auth: ServiceSecret{ID: 3, Secret: monTestKey(t, cephx.AES256K, 0x21), TTL: time.Hour},
		mon: ServiceSecret{ID: 4, Secret: monTestKey(t, cephx.AES256K, 0x22), TTL: time.Hour}}
	f := newMonRoleFixtureWith(t, 2, monTestKey(t, cephx.AES256K, 0x31), keys, admitMonPeer, func(o *EndpointOptions) { o.MaxPeers = 1 })
	client, err := cephx.NewClient("client.admin", cephx.FromKey(adminKey), 0)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := net.Dial("tcp", f.addr.Endpoint.String())
	if err != nil {
		t.Fatal(err)
	}
	target := slices.Clone([]ceph.Address{f.addr})[0]
	tr, err := policy.Handshake(context.Background(), conn, policy.DialOptions{Target: target, Role: uint8(ceph.EntityTypeMon), PeerID: policy.PeerID(2), Auth: policy.MonAuth{Client: client}, Mode: messenger.SecureMode, Limit: 1 << 20, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(tr.Conn)
	p := accepted(t, f.listener)
	defer cleanuptest.Close(p)
	if f.listener.State().Open != 1 {
		t.Fatal(f.listener.State())
	}
	client, err = cephx.NewClient("client.admin", cephx.FromKey(adminKey), 0)
	if err != nil {
		t.Fatal(err)
	}
	conn, err = net.Dial("tcp", f.addr.Endpoint.String())
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(conn)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err = policy.Handshake(ctx, conn, policy.DialOptions{Target: target, Role: uint8(ceph.EntityTypeMon), PeerID: policy.PeerID(2), Auth: policy.MonAuth{Client: client}, Mode: messenger.SecureMode, Limit: 1 << 20, Timeout: 5 * time.Second}); err == nil {
		t.Fatal("second client admitted")
	}
	r, err := f.listener.WaitRefusal(ctx, 0)
	if err != nil || !r.Refused || !errors.Is(r.Err, presence.ErrPeerLimit) {
		t.Fatal(r, err)
	}
}

func TestMonLimitBeforeIdentification(t *testing.T) {
	secret := monTestKey(t, cephx.AES256K, 0x41)
	keys := &fixedKeyServer{}
	limited := newMonRoleFixtureWith(t, 0, secret, keys, admitMonPeer, func(o *EndpointOptions) { o.MaxPeers = 1 })
	b := newMonRoleFixture(t, 1, secret, keys, admitMonPeer)
	c := newMonRoleFixture(t, 2, secret, keys, admitMonPeer)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	p, err := limited.endpoint.DialMon(ctx, []ceph.Address{b.addr})
	if err != nil {
		t.Fatal(err)
	}
	accepted(t, b.listener)
	if again, err := limited.endpoint.DialMon(ctx, []ceph.Address{b.addr}); err != nil || again != p {
		t.Fatal("existing link", err)
	}
	for _, invalid := range [][]ceph.Address{nil, {{Type: 1, Endpoint: c.addr.Endpoint}}, {{Type: 2}}} {
		if _, err := limited.endpoint.DialMon(ctx, invalid); err == nil || errors.Is(err, presence.ErrPeerLimit) {
			t.Fatalf("invalid target %v at capacity: %v", invalid, err)
		}
	}
	if _, err := limited.endpoint.DialMon(ctx, []ceph.Address{c.addr}); !errors.Is(err, presence.ErrPeerLimit) {
		t.Fatal("local limit", err)
	}
	if c.listener.State().Accepted != 0 {
		t.Error("remote published despite local limit")
	}
	if _, err := c.endpoint.DialMon(ctx, []ceph.Address{limited.addr}); err == nil {
		t.Error("remote limit did not refuse handshake")
	}
	r, err := limited.listener.WaitRefusal(ctx, 0)
	if err != nil || !r.Refused || r.Stage != "authorization" || r.Entity != "mon." || !errors.Is(r.Err, presence.ErrPeerLimit) {
		t.Fatal(r, err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := limited.endpoint.DialMon(ctx, []ceph.Address{c.addr}); err != nil {
		t.Fatal("slot not released", err)
	}
}

// Hold the incoming claim after SERVER_IDENT and before Accept installs
// its transport. The crossed DialMon must exit while the link is admitting.
type claimListener struct {
	net.Listener
	claimed context.CancelFunc
	release <-chan struct{}
}

func (l claimListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return claimConn{c, l.claimed, l.release}, nil
}

type claimConn struct {
	net.Conn
	claimed context.CancelFunc
	release <-chan struct{}
}

func (c claimConn) SetDeadline(d time.Time) error {
	if d.IsZero() {
		c.claimed()
		<-c.release
	}
	return c.Conn.SetDeadline(d)
}

func TestMonCanceledCrossedDialRetainsLinkSlot(t *testing.T) {
	secret := monTestKey(t, cephx.AES256K, 0x49)
	b := newMonRoleFixture(t, 1, secret, &fixedKeyServer{}, admitMonPeer)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(ln)
	// The smaller address wins the crossed dial. Give b the smaller nonce.
	addr := ceph.Address{Type: 2, Nonce: 1, Endpoint: ln.Addr().(*net.TCPAddr).AddrPort()}
	options := b.endpoint.options
	options.Addresses = []ceph.Address{addr}
	options.Rank = 2
	options.MaxPeers, options.MaxPendingPeers = 1, 1
	started := make(chan struct{}, 1)
	options.Dial = func(ctx context.Context, _, address string) (net.Conn, error) {
		if address != b.addr.Endpoint.String() {
			return nil, errors.New("unexpected dial beyond MaxPeers")
		}
		select {
		case started <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	a, err := NewEndpoint(options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(a)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	gate, release := context.WithCancel(ctx)
	defer release()
	claimed, signal := context.WithCancel(ctx)
	defer signal()
	l, err := a.Listen(claimListener{ln, signal, gate.Done()})
	if err != nil {
		t.Fatal(err)
	}
	target := []ceph.Address{b.addr}
	dial, stop := context.WithCancel(ctx)
	defer stop()
	result := make(chan error, 1)
	go func() { _, err := a.DialMon(dial, target); result <- err }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, err := b.endpoint.DialMon(ctx, []ceph.Address{addr}); err != nil {
		t.Fatal(err)
	}
	<-claimed.Done()
	if ctx.Err() != nil {
		t.Fatal(ctx.Err())
	}
	stop()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatal("superseded dial", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	release()
	// Close joins the handshake and drops all setup reservations. The
	// successful claim belongs to the endpoint even after the listener ends.
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if s := l.State(); s.Continued != 1 || s.Accepted != 0 || s.Open != 1 || !a.lossless.Live(target) {
		t.Fatal("crossed admission", s)
	}
	if _, err := a.DialMon(ctx, []ceph.Address{addr}); !errors.Is(err, presence.ErrPeerLimit) {
		t.Fatal("second key at capacity", err)
	}
	p, err := a.DialMon(ctx, target)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if s := l.State(); s.Open != 0 {
		t.Fatal("slot retained after link close", s)
	}
}

// Hold publication until DialMon has acquired the newly installed link.
func TestMonDialOwnsLinkBeforeListenerPublication(t *testing.T) {
	for _, mode := range []string{"closed", "full", "refused"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			secret := monTestKey(t, cephx.AES256K, 0x52)
			keys := &fixedKeyServer{}
			entered, resume := make(chan struct{}), make(chan struct{})
			a := newMonRoleFixtureWith(t, 0, secret, keys, func(_ context.Context, id PeerIdentity) error {
				if !id.Dialed && id.PresentedID == 1 {
					close(entered)
					select {
					case <-resume:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				return nil
			}, func(o *EndpointOptions) { o.MaxPendingPeers = 1 })
			b := newMonRoleFixture(t, 1, secret, keys, admitMonPeer)
			target := []ceph.Address{b.addr}
			var old *Peer
			if mode != "closed" {
				// Authorize sees a live key and skips the pending reservation.
				var err error
				old, err = a.endpoint.DialMon(ctx, target)
				if err != nil {
					t.Fatal(err)
				}
				if err := accepted(t, b.listener).Close(); err != nil {
					t.Fatal(err)
				}
				c := newMonRoleFixture(t, 2, secret, keys, admitMonPeer)
				if _, err := c.endpoint.DialMon(ctx, []ceph.Address{a.addr}); err != nil {
					t.Fatal(err)
				}
				if s := stateAfterHandshakes(t, ctx, a.listener); s.Pending != 1 {
					t.Fatal(s)
				}
			}
			done := make(chan error, 1)
			go func() { _, err := b.endpoint.DialMon(ctx, []ceph.Address{a.addr}); done <- err }()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if old != nil {
				if err := old.Close(); err != nil {
					t.Fatal(err)
				}
			}
			l := a.listener
			var p *Peer
			func() {
				l.mu.Lock()
				defer l.mu.Unlock()
				close(resume)
				select {
				case err := <-done:
					if err != nil {
						t.Fatal(err)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				if mode == "refused" {
					return
				}
				var err error
				p, err = a.endpoint.DialMon(ctx, target)
				if err != nil {
					t.Fatal(err)
				}
				if mode == "closed" {
					l.closed = true
				}
			}()
			if mode == "closed" {
				if err := l.Close(); err != nil {
					t.Fatal(err)
				}
			}
			s := stateAfterHandshakes(t, ctx, l)
			if mode == "refused" {
				if s.Refused != 1 || s.Failed != 0 || len(s.Recent) != 1 || !errors.Is(s.Recent[0].Err, errPendingFull) || a.endpoint.lossless.Live(target) {
					t.Fatalf("pending refusal: %+v", s)
				}
				return
			}
			if s.Continued != 1 || s.Refused+s.Failed != 0 || p.Err() != nil {
				t.Fatalf("state %+v, peer %v", s, p.Err())
			}
			if again, err := a.endpoint.DialMon(ctx, target); err != nil || again != p {
				t.Fatalf("lost dialed peer: %v", err)
			}
		})
	}
}
