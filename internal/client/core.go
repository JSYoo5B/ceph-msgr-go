package client

import (
	"context"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"net"
	"net/netip"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// Config is the resolved setup of a core. The owner validates and defaults it
// before New; the core never changes it.
type Config struct {
	// Monitors are the validated monitor seeds, dialed before learned addresses.
	Monitors []string
	// Identity and Key are the client's CephX entity name and secret, from
	// which every private MON connection authenticates on its own.
	Identity string
	Key      ceph.Key
	// Hostname is sent unchanged in every MON subscription.
	Hostname string
	// ConnectTimeout bounds each endpoint's setup, additional bootstrap
	// retries and retired MON draining.
	ConnectTimeout time.Duration
	// KeepaliveInterval and KeepaliveTimeout configure every session.
	KeepaliveInterval, KeepaliveTimeout time.Duration
	// MaxFrameSize bounds every frame of every session.
	MaxFrameSize uint32
	// MaxInFlightBytes is the shared logical payload limit, or zero for unlimited.
	MaxInFlightBytes uint64
	// Mode is the only transport mode offered to every peer.
	Mode messenger.ConnectionMode
	// DialContext opens every transport connection.
	DialContext func(context.Context, string, string) (net.Conn, error)
	// MonProfile is selected from the owner's options independently of authentication.
	MonProfile policy.Profile
	// ManagerChanged and ManagerTargetChanged are the owner's public errors
	// for a replaced active MGR and a changed named MGR binding. The core
	// returns these values so errors.Is matches the owner's names.
	ManagerChanged, ManagerTargetChanged error
	// MonitorTargetChanged is the owner's public error for a private MON
	// whose MonMap no longer associates the requested name with its address.
	MonitorTargetChanged error
	// EnableMgrService is the owner's opt-in to MGR service registration,
	// which package mgrservice checks before it opens a registration.
	EnableMgrService bool
}

// Core is the client core. Its exported mutable fields are guarded by Mu
// unless their comment says otherwise. Every write that a waiter must
// observe is followed by Signal under the same critical section.
type Core struct {
	Config Config
	budget byteBudget
	// Ctx is the client lifetime: Close cancels it, and every child
	// connection derives its context from it. Immutable after New.
	Ctx    context.Context
	Cancel context.CancelFunc

	Mu      sync.Mutex
	Closed  bool
	Changed chan struct{} // closed and replaced by Signal
	// Auth is the published CephX state. Published snapshots are immutable;
	// a writer installs a copy.
	Auth *cephx.Client
	// AuthTrace is a private, nil-default test observer; see AuthTraceHooks.
	AuthTrace      *AuthTraceHooks
	authTraceNext  uint64
	FSID           ceph.FSID
	MonMap         maps.Mon
	MgrMap         cephmaps.Mgr
	Mon, Mgr       *messenger.Session
	MonReady       bool
	monTarget      connect.MonTarget     // dial target that admitted Mon
	MonCompression messenger.Compression // negotiated onwire compression on the MON connection
	AuthErr        error                 // Explicit MON reauthentication rejection, until recovery.
	// authBarrier is the highest auth epoch learned as an increase over a
	// known MonMap. authRefreshed holds, per MON endpoint, the auth epoch of
	// the first MonMap a session to it received: that map answers our
	// subscription under the MON's lock, after the commit's AuthMonitor
	// refresh, so a handshake to that MON started afterwards mints tickets
	// from refreshed keys.
	authBarrier   uint32
	authRefreshed map[string]uint32
	// Sessions are the attached sessions; Close fails them all.
	Sessions map[*messenger.Session]struct{}
	// MgrGate serializes MGR command and service setup outside Mu.
	MgrGate chan struct{}
	// Wake asks the supervisor to recover or renew now. Not guarded by Mu.
	Wake chan struct{}
	// Calls bounds concurrent commands and private MON operations
	// (MaxInFlight). Not guarded by Mu.
	Calls     chan struct{}
	batchOnce sync.Once
	batchGate chan struct{}
	// WG counts every worker and setup Close must join.
	WG sync.WaitGroup
	// Instance is the client's address identity: the one address, and the
	// one increasing global sequence, of every transport opened with
	// OpenInstance, every MDS transport and every Messenger resume attempt.
	// The pointer is immutable after New.
	Instance *messenger.Instance

	kindsMu sync.Mutex // after Mu in lock order
	kinds   map[any]any
	hooks   []Hooks
}

// New allocates a core for auth and the client address identity. It dials
// nothing; Start admits the first MON session. maxInFlight sizes Calls.
func New(config Config, auth *cephx.Client, maxInFlight int) (*Core, error) {
	base, cancel := context.WithCancel(context.Background())
	c := &Core{Config: config, Ctx: base, Cancel: cancel, Changed: make(chan struct{}), Auth: auth, Sessions: make(map[*messenger.Session]struct{}), MgrGate: make(chan struct{}, 1), Wake: make(chan struct{}, 1), Calls: make(chan struct{}, maxInFlight)}
	var err error
	if c.Instance, err = messenger.NewInstance(); err != nil {
		cancel()
		return nil, err
	}
	return c, nil
}

// Start establishes and authenticates the first MON session under ctx and
// then starts the supervisor that recovers MON sessions and renews tickets
// until Close. ctx also carries the optional AuthTraceHooks. The caller
// owns Close even if bootstrap fails.
func (c *Core) Start(ctx context.Context) error {
	c.AuthTrace = authTraceFromContext(ctx)
	if err := bootstrap(ctx, c.Config.ConnectTimeout, c.ConnectMonitor); err != nil {
		return err
	}
	c.WG.Add(1)
	go c.supervise()
	return nil
}

// BeginSetup makes Close wait for an operation before it has a session
// to attach. On success the caller must call WG.Done after all cleanup.
func (c *Core) BeginSetup() error {
	c.Mu.Lock()
	defer c.Mu.Unlock()
	if c.Closed {
		return messenger.ErrClosed
	}
	c.WG.Add(1)
	return nil
}

// Signal wakes every waiter on Changed. Mu held.
func (c *Core) Signal() { close(c.Changed); c.Changed = make(chan struct{}) }

// WakeMonitor asks the supervisor to recover the MON session or renew
// tickets without waiting for its schedule.
func (c *Core) WakeMonitor() {
	select {
	case c.Wake <- struct{}{}:
	default:
	}
}

// SnapshotAuth returns a copy of the published CephX state.
func (c *Core) SnapshotAuth() *cephx.Client {
	c.Mu.Lock()
	defer c.Mu.Unlock()
	return connect.CopyAuth(c.Auth)
}

// LinkedContext bounds one endpoint's setup by ctx, ConnectTimeout and the
// client lifetime. The caller calls the returned release.
func (c *Core) LinkedContext(ctx context.Context) (context.Context, func()) {
	linked, cancel := context.WithTimeout(ctx, c.Config.ConnectTimeout)
	stop := context.AfterFunc(c.Ctx, cancel)
	return linked, func() { stop(); cancel() }
}

// Open dials endpoint for a lossy MON or MGR session. The caller supplies
// Target, Role, PeerID, Auth and Profile and leaves Instance nil for a fresh
// nonce. DialPeer fills an absent Target endpoint from the connected peer.
// Config supplies Mode, MaxFrameSize and ConnectTimeout in place of the
// caller's Mode, Limit and Timeout.
//
// MON and MGR sessions keep
// a nonce per transport: neither daemon applies blocklist admission to
// clients, and both admit lossy clients without registering them
// (src/ceph_mon.cc, src/mgr/DaemonServer.cc stateless_server), so their
// source address fences nothing.
func (c *Core) Open(ctx context.Context, endpoint string, o policy.DialOptions) (*messenger.Transport, error) {
	conn, address, err := c.DialPeer(ctx, endpoint, o.Target)
	if err != nil {
		return nil, err
	}
	o.Target, o.Mode, o.Limit, o.Timeout = address, c.Config.Mode, c.Config.MaxFrameSize, c.Config.ConnectTimeout
	return policy.Handshake(ctx, conn, o)
}

// OpenInstance takes the same caller fields and applies the same address
// and Config rules as Open. It always replaces the supplied Instance with
// the client's shared instance. Every OSD and MDS transport
// identifies as that instance, so an exact blocklist entry for its address
// (a librbd lock break's entry from a lock record, or an MDS eviction's)
// fences all of them, including those opened later by this client.
func (c *Core) OpenInstance(ctx context.Context, endpoint string, o policy.DialOptions) (*messenger.Transport, error) {
	conn, address, err := c.DialPeer(ctx, endpoint, o.Target)
	if err != nil {
		return nil, err
	}
	o.Target, o.Mode, o.Limit, o.Timeout = address, c.Config.Mode, c.Config.MaxFrameSize, c.Config.ConnectTimeout
	o.Instance = c.Instance
	return policy.HandshakeInstance(ctx, conn, o)
}

// DialPeer dials endpoint. When address has no endpoint, as for a hostname
// seed, it takes the peer IP address from the connection; the handshake then
// requires SERVER_IDENT to match it. Every handshake policy shares this
// dialing and address ownership.
func (c *Core) DialPeer(ctx context.Context, endpoint string, address ceph.Address) (net.Conn, ceph.Address, error) {
	conn, err := c.Config.DialContext(ctx, "tcp", endpoint)
	if err != nil {
		return nil, address, err
	}
	if !address.Endpoint.IsValid() {
		remote := conn.RemoteAddr()
		if tcp, ok := remote.(*net.TCPAddr); ok {
			// TCPAddr uses AF_INET for IP.To4(), including a 16-byte ParseIP
			// value. Only inferred socket addresses follow that convention;
			// literal seeds and learned wire addresses retain their family.
			endpoint := tcp.AddrPort()
			address.Endpoint = netip.AddrPortFrom(endpoint.Addr().Unmap(), endpoint.Port())
		} else if remote != nil {
			address.Endpoint, _ = netip.ParseAddrPort(remote.String())
		}
		if !address.Endpoint.IsValid() {
			_ = conn.Close()
			return nil, address, errors.New("ceph: dialer returned no peer IP address")
		}
	}
	return conn, address, nil
}

// Attach starts s and makes the core own it until it ends: Close fails it
// and waits for it. It returns false after Close, leaving s unstarted.
// Called with Mu held so no worker is added after Close begins waiting.
func (c *Core) Attach(s *messenger.Session) bool {
	if c.Closed {
		return false
	}
	c.Sessions[s] = struct{}{}
	s.Start()
	c.WG.Add(1)
	go func() {
		<-s.Done()
		s.Wait()
		c.Mu.Lock()
		delete(c.Sessions, s)
		c.Mu.Unlock()
		c.WG.Done()
	}()
	return true
}

// SessionConfig returns the write and keepalive bounds of every session
// and the Ceph reply table its Calls complete with.
func (c *Core) SessionConfig() messenger.Config {
	return messenger.Config{WriteTimeout: c.Config.ConnectTimeout, KeepaliveInterval: c.Config.KeepaliveInterval, KeepaliveTimeout: c.Config.KeepaliveTimeout, Replies: policy.Replies()}
}

// Monitor waits under ctx for the admitted MON session. An explicit
// authentication rejection returns at once, and Close returns ErrClosed.
func (c *Core) Monitor(ctx context.Context) (*messenger.Session, error) {
	for {
		c.Mu.Lock()
		if c.Closed {
			c.Mu.Unlock()
			return nil, messenger.ErrClosed
		}
		s, ready, changed, authErr := c.Mon, c.MonReady, c.Changed, c.AuthErr
		c.Mu.Unlock()
		if authErr != nil {
			return nil, authErr
		}
		if s != nil && ready {
			if err := s.Err(); err == nil {
				return s, nil
			}
		}
		if s != nil {
			if err := s.Err(); err != nil {
				c.WakeMonitor()
			}
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// Close is idempotent and waits for all connection workers to exit. It fails
// every attached session with ErrClosed and reports Close to every registered
// kind, after giving the current MON session's fatal cause to what was
// registered on it.
func (c *Core) Close() {
	// A session can already have a fatal cause while custom connection cleanup
	// delays onClose and a watch worker has not observed Done. Preserve that
	// registered source's cause before publishing ordinary client shutdown.
	// Error inspection and watch cancellation may invoke custom code.
	c.Mu.Lock()
	if c.Closed {
		c.Mu.Unlock()
		c.WG.Wait()
		return
	}
	source := c.Mon
	c.Mu.Unlock()
	if source != nil {
		err := source.Err()
		for _, h := range c.registered() {
			if h.SourceFailed != nil {
				h.SourceFailed(source, err)
			}
		}
	}
	c.Mu.Lock()
	if c.Closed {
		c.Mu.Unlock()
		c.WG.Wait()
		return
	}
	c.Closed = true
	var after []func()
	for _, h := range c.registered() {
		if h.ClosingLocked != nil {
			if f := h.ClosingLocked(messenger.ErrClosed); f != nil {
				after = append(after, f)
			}
		}
	}
	c.Signal()
	all := make([]*messenger.Session, 0, len(c.Sessions))
	for s := range c.Sessions {
		all = append(all, s)
	}
	c.Mu.Unlock()
	c.Cancel()
	for _, f := range after {
		f()
	}
	for _, s := range all {
		s.Fail(messenger.ErrClosed)
	}
	c.WG.Wait()
}
