package presence

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// The daemon-role core (protocol stage 3, SPEC.md "Protocol stages"): one
// daemon identity's presence on the cluster messenger, which every daemon
// role builds on. A Daemon authenticates a named principal to stock MON as
// its role's entity type, keeps the MON-assigned global ID, holds the
// principal's rotating service secrets and its tickets, reconnects to MON,
// and registers the role's acceptors and dialed sessions so that its Close
// and failure end them. The role (Role) supplies what its MON
// sessions present and subscribe to and what they deliver; the role's
// consumer decides everything else.
//
// Native reference (ceph/ceph/blob/v20.2.4/): src/mon/MonClient.cc
// (in-session ticket renewal and rotating-secret refresh) and the role
// daemons' MonClient setup (src/mgr/MgrStandby.cc, src/osd/OSD.cc,
// src/mds/MDSDaemon.cc).

// ErrIdentityChanged ends a Daemon whose MON session would carry a
// different global ID than the one it was admitted with: a MON assigned a
// new ID on reconnection or in a renewal reply. The consumer starts a new
// lifecycle; work fenced by the old global ID stays fenced.
var ErrIdentityChanged = errors.New("ceph: MGR daemon global ID changed")

// TerminalError marks a MON session cause that ends the daemon because
// every other MON session would meet it again: a MonMap of another cluster,
// or a committed MonMap or MgrMap this library cannot decode. A role's
// delivery returns one for a cause that ends the daemon.
type TerminalError struct{ Err error }

func (e *TerminalError) Error() string { return e.Err.Error() }

func (e *TerminalError) Unwrap() error { return e.Err }

// daemonFatal reports whether a MON session cause ends the daemon instead
// of being retried as MON loss: an explicit refusal, a changed global ID, a
// minimum release earlier than Tentacle or a terminal cause. Transport
// loss, a missing auth reply and a reply that does not answer the oldest
// request retire only that session; the next one starts with no
// outstanding requests.
func daemonFatal(err error) bool {
	var rejection *ceph.AuthenticationError
	var terminal *TerminalError
	return errors.As(err, &rejection) || errors.As(err, &terminal) || errors.Is(err, ErrIdentityChanged) ||
		errors.Is(err, maps.ErrRelease)
}

// errDaemonAuthReplyTimeout retires a MON session that left an MAuth
// unanswered past its deadline (daemonAuthRequest.deadline).
var errDaemonAuthReplyTimeout = errors.New("ceph: MON did not answer an MGR daemon auth request")

// Options configures the MON control channel every daemon role
// shares. Fields mean what they mean on control.Options unless stated
// otherwise.
type Options struct {
	Monitors []string
	// Identity is the programmatic principal of the role (mgr.<id>,
	// osd.<id>, mds.<name>); Key is its secret. Text keyrings and
	// configuration files stay with the consumer.
	Identity       string
	Key            ceph.Key
	ConnectionMode messenger.ConnectionMode
	ExpectedFSID   string
	// Hostname is sent with subscriptions, as on control.Options.
	Hostname string
	// ServiceTicketTTL is the cluster's auth_service_ticket_ttl, which the
	// native rotating-secret refresh rule reads from its own configuration.
	// Zero selects the native default of one hour. It must be the value the
	// MONs run with, which a ceph.conf setting can make differ from the
	// central configuration database. A larger value delays each refresh up
	// to 30 s after the held current key expired, so the MON can rotate past
	// the held set and issue service tickets under a secret ID it lacks.
	ServiceTicketTTL  time.Duration
	ConnectTimeout    time.Duration
	KeepaliveInterval time.Duration
	KeepaliveTimeout  time.Duration
	MaxFrameSize      uint32
	DialContext       func(context.Context, string, string) (net.Conn, error)
}

// Identity is the identity a daemon was admitted with. The global ID
// is the MON's assignment, separate from the configured name, and fixed for
// the daemon's lifetime.
type Identity struct {
	Entity   string    // The principal, <type>.<id>.
	Name     string    // The bare <id>.
	GlobalID uint64    // MON-assigned.
	FSID     ceph.FSID // From the authenticated MonMap.
}

// RotatingKey identifies one rotating service secret without its key
// material.
type RotatingKey struct {
	ID      uint64
	Expires time.Time
}

// RotatingKeys describes the held rotating service secrets of the daemon's
// own service. Keys are in ascending ID order (native previous, current,
// next). Generation counts complete sets published locally (zero: none
// yet); Invalidations counts auth-epoch invalidations, which discard the
// held set. MonitorGeneration is the MON session whose reply the set came
// from.
type RotatingKeys struct {
	Keys              []RotatingKey
	MaxVersion        uint64
	Generation        uint64
	Invalidations     uint64
	MonitorGeneration uint64
	Received          time.Time
}

// Ticket is the local schedule and numeric secret ID of one held
// service ticket, without key or ticket material. Service is "auth",
// "mon", "osd", "mds" or "mgr".
type Ticket struct {
	Service             string
	SecretID            uint64
	Expires, RenewAfter time.Time
}

// State is a local point-in-time view. It performs no I/O and holds
// no secrets.
type State struct {
	Closed   bool
	Err      error // Terminal cause, once the daemon has failed or closed.
	Identity Identity
	Monitor  struct {
		Ready      bool
		Endpoint   string // Peer of the held MON connection.
		Generation uint64 // Local count of admitted MON sessions.
		MapEpoch   uint32
		AuthEpoch  uint32
	}
	Tickets  []Ticket
	Renewals uint64 // Accepted in-session ticket renewals.
	// RotatingKeys are the held rotating secrets of the daemon's service.
	RotatingKeys RotatingKeys
	// StaleRotatingReplies counts verified rotating-secret replies that were
	// not published because their request predates the current MON
	// session, auth epoch or invalidation.
	StaleRotatingReplies uint64
}

// daemonAuthRequest is one MAuth outstanding on a MON session. The MON
// answers them in order without a transaction ID, so a reply is matched to
// the oldest entry. An entry still unanswered at its deadline
// (KeepaliveTimeout after it was queued, the silence bound of the session
// itself) retires the session: its correlation cannot be trusted, and the
// next session renews and refreshes with an empty queue.
type daemonAuthRequest struct {
	rotating      bool
	deadline      time.Time
	generation    uint64
	authEpoch     uint32
	invalidations uint64
}

// Role is a daemon role on the MON control channel of a Daemon.
type Role interface {
	// MonitorIdentity is the messenger identity the role presents on its
	// MON sessions; false selects the plain MON handshake of the MGR
	// role.
	MonitorIdentity() (MonitorIdentity, bool)
	// MonitorSubscribe is the MMonSubscribe a new MON session sends before
	// its admission. An error ends that session.
	MonitorSubscribe(hostname string, limit uint32) (message.Message, error)
	// MonitorInbound creates the delivery of one MON session the transport
	// admitted, before the session exists. The admission's Session and
	// Generation are set before the session starts.
	MonitorInbound(admission *Admission, transport *messenger.Transport) Delivery
}

// MonitorIdentity is the identity a daemon role presents in the HELLO and
// CLIENT_IDENT of its MON sessions: its entity type and numeric name, the
// addresses it presents, and the features it supports and requires.
// Instance, when set, supplies the CLIENT_IDENT global sequence: its next
// value, so the daemon's connections present increasing values as one stock
// messenger's do. Its nonce is not used; Addresses are presented as given.
type MonitorIdentity struct {
	EntityType          uint8
	ID                  uint64
	Addresses           []ceph.Address
	Supported, Required uint64
	Instance            *messenger.Instance
}

// Admission is one MON session as the daemon admits it: the
// session, its local admission count and the daemon's frame limit.
type Admission struct {
	Session      *messenger.Session
	Generation   uint64
	MaxFrameSize uint32
}

// Delivery is a role's part of one MON session. Deliver takes every
// message other than MonMap and MAuth replies, in arrival order, on the
// session's reader; an error ends the session, a *TerminalError the
// daemon. Queue is what the session's handles read (Monitor.Inbound).
// Release, when set, runs under the daemon's lock once the session is
// admitted. Inbound leaves the session without a reply table
// (messenger.Config.Replies), so every received message reaches Deliver;
// otherwise the session takes the Ceph reply table.
type Delivery struct {
	Queue   any
	Deliver func(message.Message) error
	Release func()
	Inbound bool
}

// Acceptor is an acceptor whose authorizers a daemon's rotating
// secrets verify: the MGR role's Listener (also the MDS role's command
// acceptor), the OSD role's listeners and the MDS messenger. Start
// launches its accept worker under the daemon's lock; Shutdown ends it
// without blocking; Close also joins its workers and removes it
// (Daemon.Remove).
type Acceptor struct {
	Start    func()
	Shutdown func(error)
	Close    func() error
}

// Daemon is one daemon identity's MON control channel and the registry of
// its acceptors and sessions. Its methods are safe for concurrent use.
// Close releases its connections and worker.
type Daemon struct {
	options Options
	role    Role
	ctx     context.Context
	cancel  context.CancelFunc
	hooks   *daemon.Hooks
	wg      sync.WaitGroup
	wake    chan struct{}

	mu       sync.Mutex
	changed  chan struct{}
	closed   bool
	failure  error
	auth     *cephx.Client // Published snapshots are immutable.
	identity Identity
	fsid     [16]byte
	monMap   maps.Mon

	mon           *messenger.Session
	monReady      bool
	monEndpoint   string
	monGeneration uint64
	sessions      map[*messenger.Session]struct{}
	pending       []daemonAuthRequest
	lastRenewal   time.Time
	lastRotating  time.Time
	renewals      uint64

	ring           cephx.RotatingSecrets
	ringGeneration uint64
	invalidations  uint64
	ringSession    uint64
	ringReceived   time.Time
	staleRotating  uint64

	listeners map[*Acceptor]struct{}
	globalSeq atomic.Uint64

	// sends are the MON sends in flight (MonitorSend), each withdrawn under
	// this lock when its session's end is recorded.
	sends map[*daemonMonitorSend]struct{}

	// monInbound and monFeatures belong to the current MON session (d.mon):
	// the queue its delivery fills and the negotiated features.
	monInbound  any
	monFeatures uint64
}

// CheckOptions applies the defaults and bounds every daemon role's
// MON control channel shares to options.
func CheckOptions(options *Options) error {
	if connect.Mode(options.ConnectionMode) == 0 {
		return errors.New("ceph: invalid connection mode")
	}
	if len(options.Monitors) == 0 {
		return errors.New("ceph: at least one monitor is required")
	}
	options.Monitors = append([]string(nil), options.Monitors...)
	for _, seed := range options.Monitors {
		if _, _, err := connect.SeedAddress(seed); err != nil {
			return err
		}
	}
	if options.ConnectTimeout == 0 {
		options.ConnectTimeout = 10 * time.Second
	}
	if options.KeepaliveInterval == 0 {
		options.KeepaliveInterval = 15 * time.Second
	}
	if options.KeepaliveTimeout == 0 {
		options.KeepaliveTimeout = 45 * time.Second
	}
	if options.ConnectTimeout < 0 || options.KeepaliveInterval < 0 || options.KeepaliveTimeout <= options.KeepaliveInterval {
		return errors.New("ceph: invalid daemon timeouts")
	}
	if options.MaxFrameSize == 0 {
		options.MaxFrameSize = wire.DefaultLimit
	}
	if options.MaxFrameSize < 1024 || options.MaxFrameSize > 1<<30 {
		return errors.New("ceph: frame limit must be between 1 KiB and 1 GiB")
	}
	if options.ServiceTicketTTL == 0 {
		options.ServiceTicketTTL = time.Hour
	}
	if options.ServiceTicketTTL < time.Second {
		return errors.New("ceph: ServiceTicketTTL must be at least one second")
	}
	if uint64(len(options.Hostname))+109 > uint64(options.MaxFrameSize) {
		return fmt.Errorf("ceph: hostname requests exceed frame limit: %w", wire.ErrLimit)
	}
	if options.DialContext == nil {
		dialer := &net.Dialer{Timeout: options.ConnectTimeout}
		options.DialContext = dialer.DialContext
	}
	return nil
}

func init() {
	daemon.SetPresence(daemon.Presence[Daemon, Options, Role]{
		New:               newDaemon,
		Ticket:            (*Daemon).ticket,
		RotatingKey:       (*Daemon).rotatingKey,
		RotatingKeyLocked: (*Daemon).rotatingKeyLocked,
	})
}

// newDaemon prepares the daemon of a principal whose options CheckOptions
// resolved, for role; Start then admits its first MON session. A daemon
// start refused is closed. The role packages reach it through
// internal/daemon.PresenceOf, so CephX stays out of this package's API.
func newDaemon(ctx context.Context, options Options, auth *cephx.Client, role Role) (*Daemon, error) {
	var err error
	base, cancel := context.WithCancel(context.Background())
	d := &Daemon{options: options, role: role, ctx: base, cancel: cancel, wake: make(chan struct{}, 1), changed: make(chan struct{}), auth: auth, sessions: make(map[*messenger.Session]struct{}), sends: make(map[*daemonMonitorSend]struct{})}
	if d.hooks = daemon.HooksFrom(ctx); d.hooks != nil {
		d.hooks.PendingSends = func() int {
			d.mu.Lock()
			defer d.mu.Unlock()
			return len(d.sends)
		}
	}
	d.identity = Identity{Entity: auth.Name, Name: auth.ID()}
	if options.ExpectedFSID != "" {
		if d.fsid, err = ceph.ParseFSID(options.ExpectedFSID); err != nil {
			cancel()
			return nil, err
		}
	}
	return d, nil
}

// Start admits the first MON session and starts the daemon's worker. On success
// the daemon renews tickets in session (MAuth with the handshake's server
// challenge) when any ticket passes its renewal time, refreshes the
// rotating secrets by the native rule, and on MON loss reconnects to a seed
// or MonMap MON presenting the same global ID and AUTH ticket. An MAuth the
// MON leaves unanswered for KeepaliveTimeout counts as MON loss. These
// causes end the daemon instead, whether they arrive while a session is
// admitted or while it is established, and State reports them: an explicit
// MON rejection (ceph.AuthenticationError), a different global ID
// (ErrIdentityChanged), a MonMap whose minimum release is earlier
// than Tentacle or whose FSID differs from the expected or first
// authenticated one, a MonMap that does not decode, and a terminal cause of
// the role's delivery. A cause of a session that was already replaced is
// ignored. ctx bounds setup only.
func (d *Daemon) Start(ctx context.Context) error {
	if err := d.connect(ctx); err != nil {
		d.Close()
		return err
	}
	d.wg.Add(1)
	go d.supervise()
	return nil
}

// Lock and Unlock take and release the daemon's lock, which guards its
// state and the state a role keeps beside it (the MGR role's maps). Methods
// named ...Locked are called with it held.
func (d *Daemon) Lock() { d.mu.Lock() }

func (d *Daemon) Unlock() { d.mu.Unlock() }

// SignalLocked wakes every wait on ChangedLocked's channel. Lock held.
func (d *Daemon) SignalLocked() { close(d.changed); d.changed = make(chan struct{}) }

// ChangedLocked is closed at the next SignalLocked. Lock held.
func (d *Daemon) ChangedLocked() <-chan struct{} { return d.changed }

func (d *Daemon) wakeWorker() {
	select {
	case d.wake <- struct{}{}:
	default:
	}
}

// Fail records the first terminal cause and stops the daemon's work. It
// does not wait for workers; Close does.
func (d *Daemon) Fail(err error) {
	d.mu.Lock()
	all := d.failLocked(err)
	d.mu.Unlock()
	d.stop(all, err)
}

// RecordFailureLocked records err as the terminal cause unless one is
// recorded, without stopping anything; the caller then calls Fail outside
// the lock. Lock held.
func (d *Daemon) RecordFailureLocked(err error) {
	if d.failure == nil {
		d.failure = err
	}
	d.SignalLocked()
}

// failLocked records the first terminal cause and returns the sessions the
// caller passes to stop once it has released daemon.mu: failing a session
// runs its close callback, which takes the lock. daemon.mu held.
func (d *Daemon) failLocked(err error) []*messenger.Session {
	if d.failure == nil {
		d.failure = err
	}
	d.expireSendsLocked(nil, d.failure)
	all := make([]*messenger.Session, 0, len(d.sessions))
	for s := range d.sessions {
		all = append(all, s)
	}
	d.SignalLocked()
	return all
}

// stop ends the work of a daemon whose failure is recorded. An acceptor
// published before the failure is in d.listeners by then, and publishing a
// later one is refused (Publish), so reading the set here, after the
// record, misses none.
func (d *Daemon) stop(all []*messenger.Session, err error) {
	d.mu.Lock()
	listeners := d.listenersLocked()
	d.mu.Unlock()
	d.cancel()
	for _, s := range all {
		s.Fail(err)
	}
	for _, l := range listeners {
		l.Shutdown(err)
	}
}

func (d *Daemon) listenersLocked() []*Acceptor {
	out := make([]*Acceptor, 0, len(d.listeners))
	for l := range d.listeners {
		out = append(out, l)
	}
	return out
}

// Publish registers l and starts its accept worker under daemon.mu, the
// lock Close and Fail take to find the daemon's acceptors: one that finds l
// also waits for that worker (l.Close), and a daemon already closed or
// failed refuses l.
func (d *Daemon) Publish(l *Acceptor) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed || d.failure != nil {
		return false
	}
	if d.listeners == nil {
		d.listeners = make(map[*Acceptor]struct{})
	}
	d.listeners[l] = struct{}{}
	l.Start()
	return true
}

// Remove unregisters an acceptor its Close has joined.
func (d *Daemon) Remove(l *Acceptor) {
	d.mu.Lock()
	delete(d.listeners, l)
	d.mu.Unlock()
}

// Adopt registers s, a session a daemon role opened besides its MON
// session (the OSD role's MGR and heartbeat sessions, the MDS role's MGR
// sessions), and starts it, so that the daemon's Close and failure end it
// and Close joins its workers. A daemon already closed or failed refuses s;
// the caller then fails it.
func (d *Daemon) Adopt(s *messenger.Session) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed || d.failure != nil {
		return false
	}
	d.sessions[s] = struct{}{}
	s.Start()
	d.wg.Add(1)
	go func() {
		defer d.wg.Done()
		<-s.Done()
		s.Wait()
		d.mu.Lock()
		delete(d.sessions, s)
		d.mu.Unlock()
	}()
	return true
}

// NextGlobalSeq allocates the global sequence of one accepted connection,
// increasing over every acceptor of the daemon, as a native messenger's
// get_global_seq does.
func (d *Daemon) NextGlobalSeq() uint64 { return d.globalSeq.Add(1) }

// Options returns the resolved options.
func (d *Daemon) Options() Options { return d.options }

// Context ends when the daemon closes or fails.
func (d *Daemon) Context() context.Context { return d.ctx }

func (d *Daemon) targets() []connect.MonTarget {
	d.mu.Lock()
	learned := append([]ceph.Address(nil), d.monMap.Addresses...)
	previous := d.monEndpoint
	d.mu.Unlock()
	targets, _ := connect.MonTargets(d.options.Monitors, learned, connect.MonTarget{}, false)
	// Try the MON that admitted the previous session first: its rotating
	// AUTH keys certainly verify the presented reclaim ticket.
	slices.SortStableFunc(targets, func(a, b connect.MonTarget) int {
		switch {
		case a.Endpoint == previous && b.Endpoint != previous:
			return -1
		case b.Endpoint == previous && a.Endpoint != previous:
			return 1
		}
		return 0
	})
	seen := make(map[connect.MonTarget]bool, len(targets))
	unique := targets[:0]
	for _, target := range targets {
		if !seen[target] {
			seen[target] = true
			unique = append(unique, target)
		}
	}
	return unique
}

// connect admits one MON session, trying every target once.
func (d *Daemon) connect(ctx context.Context) error {
	var failures []error
	for _, target := range d.targets() {
		if err := d.ctx.Err(); err != nil {
			return messenger.ErrClosed
		}
		err := d.attempt(ctx, target)
		if err == nil {
			return nil
		}
		failures = append(failures, err)
		if daemonFatal(err) || ctx.Err() != nil {
			return errors.Join(failures...)
		}
	}
	if len(failures) == 0 {
		return errors.New("ceph: no monitor target")
	}
	return errors.Join(failures...)
}

func (d *Daemon) attempt(ctx context.Context, target connect.MonTarget) error {
	linked, release := context.WithTimeout(ctx, d.options.ConnectTimeout)
	stop := context.AfterFunc(d.ctx, release)
	defer func() { stop(); release() }()
	d.mu.Lock()
	auth := connect.CopyAuth(d.auth)
	gid, invalidations := d.identity.GlobalID, d.invalidations
	d.mu.Unlock()
	conn, err := d.options.DialContext(linked, "tcp", target.Endpoint)
	if err != nil {
		return err
	}
	address := target.Address
	if !address.Endpoint.IsValid() {
		if tcp, ok := conn.RemoteAddr().(*net.TCPAddr); ok {
			endpoint := tcp.AddrPort()
			address.Endpoint = netip.AddrPortFrom(endpoint.Addr().Unmap(), endpoint.Port())
		}
		if !address.Endpoint.IsValid() {
			conn.Close()
			return errors.New("ceph: dialer returned no peer IP address")
		}
	}
	var transport *messenger.Transport
	if identity, ok := d.role.MonitorIdentity(); ok {
		self := policy.DaemonIdentity{EntityType: identity.EntityType, ID: identity.ID, Addresses: identity.Addresses, Supported: identity.Supported, Required: identity.Required, Instance: identity.Instance}
		transport, err = policy.HandshakeDaemon(linked, conn, address, 1, 0, policy.MonAuth{Client: auth}, self, connect.Mode(d.options.ConnectionMode), d.options.MaxFrameSize, d.options.ConnectTimeout)
	} else {
		transport, err = policy.Handshake(linked, conn, address, 1, 0, policy.MonAuth{Client: auth}, connect.Mode(d.options.ConnectionMode), d.options.MaxFrameSize, d.options.ConnectTimeout)
	}
	if err != nil {
		return err
	}
	if gid != 0 && transport.GlobalID != gid {
		transport.Conn.Close()
		return ErrIdentityChanged
	}
	admitted := make(chan struct{})
	var s *messenger.Session
	var generation uint64
	admission := &Admission{MaxFrameSize: d.options.MaxFrameSize}
	delivery := d.role.MonitorInbound(admission, transport)
	handler := &daemonSession{daemon: d, admission: admission, admitted: admitted, deliver: delivery.Deliver}
	// A role whose consumer correlates its MON replies itself (the MDS
	// role's mds.MonitorSession.SendCommand) asks for an inbound session:
	// without a reply table every message, MON command replies included,
	// reaches handle.
	config := messenger.Config{WriteTimeout: d.options.ConnectTimeout, KeepaliveInterval: d.options.KeepaliveInterval, KeepaliveTimeout: d.options.KeepaliveTimeout}
	if !delivery.Inbound {
		config.Replies = policy.Replies()
	}
	s = messenger.New(transport, config, func(m message.Message) error { return handler.handle(m) }, func(err error) {
		if d.hooks != nil && d.hooks.BeforeSessionClosed != nil {
			d.hooks.BeforeSessionClosed(admission.Generation)
		}
		d.sessionClosed(s, err)
	})
	d.mu.Lock()
	if d.closed || d.failure != nil {
		d.mu.Unlock()
		transport.Conn.Close()
		return messenger.ErrClosed
	}
	d.monGeneration++
	generation = d.monGeneration
	admission.Session, admission.Generation = s, generation
	old := d.mon
	d.mon, d.monReady, d.monEndpoint, d.pending = s, false, target.Endpoint, nil
	d.monInbound, d.monFeatures = delivery.Queue, transport.Features
	d.expireSendsLocked(s, errors.New("ceph: MGR daemon MON session replaced"))
	d.sessions[s] = struct{}{}
	s.Start()
	d.wg.Add(1)
	go func() {
		defer d.wg.Done()
		<-s.Done()
		s.Wait()
		d.mu.Lock()
		delete(d.sessions, s)
		d.mu.Unlock()
	}()
	d.SignalLocked()
	d.mu.Unlock()
	if old != nil {
		old.Fail(errors.New("ceph: MGR daemon MON session replaced"))
	}
	subscribe, err := d.role.MonitorSubscribe(d.options.Hostname, d.options.MaxFrameSize)
	if err != nil {
		s.Fail(err)
		return err
	}
	err = s.SendControl(linked, subscribe)
	if err == nil {
		select {
		case <-admitted:
			err = s.Err()
		case <-s.Done():
			err = s.Err()
		case <-linked.Done():
			s.Fail(linked.Err())
			err = s.Err()
		}
	}
	if err != nil {
		s.Fail(err)
		return err
	}
	d.mu.Lock()
	if d.mon != s || s.Err() != nil {
		d.mu.Unlock()
		if err := s.Err(); err != nil {
			// The session's own cause, which sessionClosed classified.
			return err
		}
		return errors.New("ceph: MGR daemon MON session lost during admission")
	}
	if d.identity.GlobalID == 0 {
		d.identity.GlobalID = transport.GlobalID
	}
	if d.invalidations != invalidations {
		// An auth epoch increased while this session authenticated; its
		// handshake tickets may predate the wipe. Renew them in session.
		auth = connect.InvalidateAuthTickets(auth)
	}
	d.auth = auth
	d.monReady = true
	if delivery.Release != nil {
		delivery.Release()
	}
	d.SignalLocked()
	d.mu.Unlock()
	d.wakeWorker()
	return nil
}

// sessionClosed runs once per MON session with its cause, after the session
// made Done observable and closed its transport.
func (d *Daemon) sessionClosed(s *messenger.Session, cause error) {
	d.mu.Lock()
	all, fatal := d.settleLocked(s, cause)
	d.mu.Unlock()
	if fatal {
		d.stop(all, cause)
	}
	d.wakeWorker()
}

// settleLocked accounts for the end of MON session s with its cause. Only
// the current session's cause can end the daemon (daemonFatal); a
// replaced session's cause belongs to state the daemon already left. A
// session makes Done observable before its close callback runs, so the
// supervisor settles the current session itself before it reconnects:
// whichever of the two runs first decides under the same lock that d.mon
// still names s, and the replacing admission, which also takes that lock,
// can only follow. A fatal cause is recorded here, and the caller passes the
// returned sessions to stop after releasing daemon.mu. daemon.mu held.
func (d *Daemon) settleLocked(s *messenger.Session, cause error) ([]*messenger.Session, bool) {
	if d.mon != s || cause == nil {
		return nil, false
	}
	d.monReady = false
	d.pending = nil
	d.expireSendsLocked(nil, cause)
	d.SignalLocked()
	if d.failure != nil || d.closed || !daemonFatal(cause) {
		return nil, false
	}
	return d.failLocked(cause), true
}

// OwnsLocked reports whether s is the current MON session and has not
// ended. Only such a session publishes maps, tickets or rotating secrets or
// queues an auth request: between a session's end and its settlement, d.mon
// still names it. Lock held.
func (d *Daemon) OwnsLocked(s *messenger.Session) bool {
	return d.mon == s && s.Err() == nil
}

// supervise reconnects after MON loss and keeps tickets and rotating secrets
// current, on a one-second tick like native MonClient.
func (d *Daemon) supervise() {
	defer d.wg.Done()
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		d.mu.Lock()
		s := d.mon
		var all []*messenger.Session
		var fatal bool
		var cause error
		if s != nil {
			// The session's error is set before Done closes, so a session
			// that woke this loop is settled here even if its close
			// callback has not run yet.
			cause = s.Err()
			all, fatal = d.settleLocked(s, cause)
		}
		ready, failed := d.monReady, d.closed || d.failure != nil
		d.mu.Unlock()
		if fatal {
			d.stop(all, cause)
		}
		if failed || d.ctx.Err() != nil {
			return
		}
		if s == nil || !ready {
			err := d.connect(d.ctx)
			if err != nil && daemonFatal(err) {
				d.Fail(err)
				return
			}
			if err != nil {
				select {
				case <-d.ctx.Done():
					return
				case <-time.After(500 * time.Millisecond):
				}
			}
			continue
		}
		d.maintain(s)
		select {
		case <-d.ctx.Done():
			return
		case <-d.wake:
		case <-tick.C:
		case <-s.Done():
		}
	}
}

// maintain retires a session whose oldest MAuth passed its deadline, and
// otherwise sends at most one ticket renewal and one rotating request while
// none of that kind is outstanding, each at most once a second.
func (d *Daemon) maintain(s *messenger.Session) {
	now := time.Now()
	var messages []message.Message
	d.mu.Lock()
	if !d.OwnsLocked(s) || !d.monReady {
		d.mu.Unlock()
		return
	}
	if len(d.pending) > 0 && !now.Before(d.pending[0].deadline) {
		d.mu.Unlock()
		s.Fail(errDaemonAuthReplyTimeout)
		return
	}
	deadline := now.Add(d.options.KeepaliveTimeout)
	outstanding := func(rotating bool) bool {
		return slices.ContainsFunc(d.pending, func(r daemonAuthRequest) bool { return r.rotating == rotating })
	}
	if !outstanding(false) && now.Sub(d.lastRenewal) >= time.Second && ticketsNeedRenewal(d.auth, now) {
		if payload, err := d.auth.RenewalRequest(); err == nil {
			d.pending = append(d.pending, daemonAuthRequest{deadline: deadline, generation: d.monGeneration, authEpoch: d.monMap.AuthEpoch, invalidations: d.invalidations})
			d.lastRenewal = now
			messages = append(messages, mon.AuthMessageRequest(payload, d.monMap.Epoch))
		}
	}
	if !outstanding(true) && now.Sub(d.lastRotating) >= time.Second && d.ring.NeedsRefresh(now, d.options.ServiceTicketTTL) {
		d.pending = append(d.pending, daemonAuthRequest{rotating: true, deadline: deadline, generation: d.monGeneration, authEpoch: d.monMap.AuthEpoch, invalidations: d.invalidations})
		d.lastRotating = now
		messages = append(messages, mon.AuthMessageRequest(cephx.RotatingRequest(), d.monMap.Epoch))
	}
	d.mu.Unlock()
	for _, m := range messages {
		// Admission alone is bounded by the daemon: the recorded FIFO entry
		// must match a message that is actually written.
		if err := s.SendControl(d.ctx, m); err != nil {
			s.Fail(err)
			return
		}
	}
}

// ticketsNeedRenewal is CephXTicketManager's need: a requested ticket that is
// missing or past its renewal time.
func ticketsNeedRenewal(auth *cephx.Client, now time.Time) bool {
	for service := uint32(1); service <= ceph.EntityTypeAuth; service <<= 1 {
		if auth.Services()&service == 0 {
			continue
		}
		ticket, ok := auth.Tickets[service]
		if !ok || !now.Before(ticket.RenewAfter) {
			return true
		}
	}
	return false
}

// daemonSession handles one MON session's messages on its reader.
type daemonSession struct {
	daemon    *Daemon
	admission *Admission
	admitted  chan struct{}
	ready     bool // A MonMap arrived; guarded by daemon.mu.
	// deliver takes the role's messages (Delivery.Deliver).
	deliver func(message.Message) error
}

func (h *daemonSession) handle(m message.Message) error {
	d := h.daemon
	switch m.Type {
	case ceph.MonMapMessage:
	case ceph.AuthReplyMessage:
		return h.authReply(m)
	default:
		return h.deliver(m)
	}
	if err := connect.ValidateMapMessageHeader(m); err != nil {
		return err
	}
	mon, err := maps.DecodeMon(m.Front)
	if err != nil {
		if errors.Is(err, maps.ErrRelease) {
			return err
		}
		return &TerminalError{fmt.Errorf("%w: invalid MON map: %w", message.ErrFrame, err)}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.OwnsLocked(h.admission.Session) {
		return nil
	}
	if d.fsid != [16]byte{} && d.fsid != mon.FSID {
		return &TerminalError{errors.New("ceph: monitor FSID mismatch")}
	}
	d.fsid = mon.FSID
	d.identity.FSID = mon.FSID
	if mon.Epoch >= d.monMap.Epoch {
		if d.monMap.Epoch != 0 && mon.AuthEpoch > d.monMap.AuthEpoch {
			// A service-key wipe committed a new auth epoch. Discard the
			// held set and service tickets; requests sent before this
			// point can no longer publish (daemonAuthRequest.authEpoch).
			d.ring = cephx.RotatingSecrets{}
			d.invalidations++
			d.auth = connect.InvalidateAuthTickets(d.auth)
			d.wakeWorker()
		}
		d.monMap = mon
	}
	if !h.ready {
		h.ready = true
		close(h.admitted)
	}
	d.SignalLocked()
	return nil
}

func (h *daemonSession) authReply(m message.Message) error {
	d := h.daemon
	reply, err := mon.DecodeAuthReply(m, d.options.MaxFrameSize)
	if err != nil {
		return err
	}
	d.mu.Lock()
	if !d.OwnsLocked(h.admission.Session) {
		d.mu.Unlock()
		return nil
	}
	if len(d.pending) == 0 {
		d.mu.Unlock()
		return fmt.Errorf("%w: unsolicited auth reply", message.ErrFrame)
	}
	request := d.pending[0]
	d.pending = d.pending[1:]
	auth := connect.CopyAuth(d.auth)
	gid := d.identity.GlobalID
	d.mu.Unlock()
	if reply.Result != 0 {
		// An explicit refusal of a renewal or rotating request: the
		// principal's key or caps changed. The daemon cannot keep serving;
		// sessionClosed ends it with this cause.
		return &ceph.AuthenticationError{Method: 2, Code: reply.Result}
	}
	if reply.GlobalID != 0 && reply.GlobalID != gid {
		return ErrIdentityChanged
	}
	kind, err := cephx.ResponseType(reply.ResultBL)
	if err != nil || (kind == 0x0400) != request.rotating {
		return fmt.Errorf("%w: auth reply does not answer the oldest request", message.ErrFrame)
	}
	if !request.rotating {
		if err := auth.FinishRenewal(reply.ResultBL); err != nil {
			return err
		}
		d.mu.Lock()
		if d.OwnsLocked(h.admission.Session) && request.authEpoch == d.monMap.AuthEpoch && request.invalidations == d.invalidations {
			d.auth = auth
			d.renewals++
			d.SignalLocked()
		}
		d.mu.Unlock()
		return nil
	}
	ring, err := cephx.DecodeRotatingReply(reply.ResultBL, auth.Key)
	if err != nil {
		return err
	}
	if d.hooks != nil && d.hooks.BeforeRotatingPublish != nil {
		d.hooks.BeforeRotatingPublish(request.generation)
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.OwnsLocked(h.admission.Session) || request.generation != d.monGeneration || request.authEpoch != d.monMap.AuthEpoch || request.invalidations != d.invalidations {
		d.staleRotating++
		d.wakeWorker()
		return nil
	}
	d.ring = ring
	d.ringGeneration++
	d.ringSession = request.generation
	d.ringReceived = time.Now()
	d.SignalLocked()
	return nil
}

// rotatingKey returns the held rotating secret of exactly id, the lookup an
// acceptor performs before the rest of authorizer verification.
func (d *Daemon) rotatingKey(id uint64) (cephx.Key, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.rotatingKeyLocked(id)
}

// rotatingKeyLocked is rotatingKey with the daemon's lock held.
func (d *Daemon) rotatingKeyLocked(id uint64) (cephx.Key, bool) { return d.ring.Lookup(id) }

// ticket returns a copy of the held authentication state for building
// service authorizers.
func (d *Daemon) ticket() *cephx.Client {
	d.mu.Lock()
	defer d.mu.Unlock()
	return connect.CopyAuth(d.auth)
}

// Identity returns the admitted identity.
func (d *Daemon) Identity() Identity {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.identity
}

// IdentityLocked is Identity with the lock held.
func (d *Daemon) IdentityLocked() Identity { return d.identity }

// FSIDLocked is the cluster FSID: the expected one until the first MonMap,
// then the authenticated one. Lock held.
func (d *Daemon) FSIDLocked() [16]byte { return d.fsid }

// MonitorFeatures are the features negotiated on the current MON session.
func (d *Daemon) MonitorFeatures() uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.monFeatures
}

// MonitorLocked is the current MON session and whether it is admitted.
// Lock held.
func (d *Daemon) MonitorLocked() (*messenger.Session, bool) { return d.mon, d.monReady }

// State returns a local snapshot without I/O. Its slices are copies.
func (d *Daemon) State() State {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.StateLocked()
}

// StateLocked is State with the lock held.
func (d *Daemon) StateLocked() State {
	var state State
	state.Closed, state.Err, state.Identity = d.closed, d.failure, d.identity
	state.Monitor.Ready = d.monReady && d.mon != nil && d.mon.Err() == nil
	if d.mon != nil {
		if remote := d.mon.RemoteAddr(); remote != nil {
			state.Monitor.Endpoint = remote.String()
		}
	}
	state.Monitor.Generation, state.Monitor.MapEpoch, state.Monitor.AuthEpoch = d.monGeneration, d.monMap.Epoch, d.monMap.AuthEpoch
	names := map[uint32]string{ceph.EntityTypeAuth: "auth", ceph.EntityTypeMon: "mon", ceph.EntityTypeOSD: "osd", ceph.EntityTypeMDS: "mds", ceph.EntityTypeMgr: "mgr"}
	for _, service := range []uint32{ceph.EntityTypeAuth, ceph.EntityTypeMon, ceph.EntityTypeOSD, ceph.EntityTypeMDS, ceph.EntityTypeMgr} {
		if ticket, ok := d.auth.Tickets[service]; ok {
			state.Tickets = append(state.Tickets, Ticket{Service: names[service], SecretID: ticket.SecretID, Expires: ticket.Expires, RenewAfter: ticket.RenewAfter})
		}
	}
	state.Renewals = d.renewals
	state.RotatingKeys = d.rotatingKeysLocked()
	state.StaleRotatingReplies = d.staleRotating
	return state
}

func (d *Daemon) rotatingKeysLocked() RotatingKeys {
	keys := RotatingKeys{MaxVersion: d.ring.MaxVersion, Generation: d.ringGeneration, Invalidations: d.invalidations, MonitorGeneration: d.ringSession, Received: d.ringReceived}
	for _, key := range d.ring.Keys {
		keys.Keys = append(keys.Keys, RotatingKey{ID: key.ID, Expires: key.Expires})
	}
	return keys
}

// TerminalLocked is the cause that ends waits. Lock held.
func (d *Daemon) TerminalLocked() error {
	if d.failure != nil {
		return d.failure
	}
	if d.closed {
		return messenger.ErrClosed
	}
	return nil
}

// Terminal is TerminalLocked under the lock.
func (d *Daemon) Terminal() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.TerminalLocked()
}

// WaitRotatingKeys waits for a published rotating set whose Generation
// exceeds after. ctx bounds only this wait.
func (d *Daemon) WaitRotatingKeys(ctx context.Context, after uint64) (RotatingKeys, error) {
	for {
		d.mu.Lock()
		if d.ringGeneration > after && len(d.ring.Keys) > 0 {
			keys := d.rotatingKeysLocked()
			d.mu.Unlock()
			return keys, nil
		}
		err, changed := d.TerminalLocked(), d.changed
		d.mu.Unlock()
		if err != nil {
			return RotatingKeys{}, err
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return RotatingKeys{}, ctx.Err()
		}
	}
}

// Close is idempotent: it ends the MON session, every acceptor with its
// sessions, every adopted session and the worker, and waits for them. It
// sends no unregistering message. A daemon that fails closes its acceptors'
// sockets too.
func (d *Daemon) Close() error {
	d.mu.Lock()
	if !d.closed {
		d.closed = true
		d.SignalLocked()
	}
	d.expireSendsLocked(nil, messenger.ErrClosed)
	all := make([]*messenger.Session, 0, len(d.sessions))
	for s := range d.sessions {
		all = append(all, s)
	}
	listeners := d.listenersLocked()
	d.mu.Unlock()
	if d.hooks != nil && d.hooks.CloseRecorded != nil {
		d.hooks.CloseRecorded()
	}
	d.cancel()
	for _, s := range all {
		s.Fail(messenger.ErrClosed)
	}
	for _, l := range listeners {
		l.Close()
	}
	d.wg.Wait()
	return nil
}

// Monitor is one admitted MON session as Monitor found it: the
// session, the queue its delivery fills (Delivery.Queue), its local
// admission count, its negotiated features and its peer address.
type Monitor struct {
	Session    *messenger.Session
	Inbound    any
	Generation uint64
	Features   uint64
	Endpoint   string
}

// Monitor waits under ctx for an admitted MON session and returns it. ctx
// bounds only this wait; a daemon that closed or failed returns its
// terminal cause.
func (d *Daemon) Monitor(ctx context.Context) (Monitor, error) {
	done := ctx.Done()
	for {
		d.mu.Lock()
		if err := d.TerminalLocked(); err != nil {
			d.mu.Unlock()
			return Monitor{}, err
		}
		if daemon.Signaled(done) {
			d.mu.Unlock()
			return Monitor{}, ctx.Err()
		}
		if s := d.mon; s != nil && d.monReady && s.Err() == nil {
			h := Monitor{Session: s, Inbound: d.monInbound, Generation: d.monGeneration, Features: d.monFeatures}
			if remote := s.RemoteAddr(); remote != nil {
				h.Endpoint = remote.String()
			}
			d.mu.Unlock()
			return h, nil
		}
		changed := d.changed
		d.mu.Unlock()
		select {
		case <-changed:
		case <-done:
			return Monitor{}, ctx.Err()
		}
	}
}

// daemonMonitorSend is one MonitorSend between its admission and its
// outcome; cancel withdraws it with the recorded end of its session.
type daemonMonitorSend struct {
	session *messenger.Session
	cancel  context.CancelCauseFunc
}

// expireSendsLocked withdraws every send in flight on a session other than
// keep (nil: every send) with cause. A withdrawn send whose write has not
// started is never written (messenger.Deliver decides that under the
// session's lock). daemon.mu held.
func (d *Daemon) expireSendsLocked(keep *messenger.Session, cause error) {
	for send := range d.sends {
		if send.session != keep {
			send.cancel(cause)
			delete(d.sends, send)
		}
	}
}

// MonitorSend writes one message on MON session s, a session Monitor
// returned. Under the daemon lock, a daemon that closed or failed and a
// session that has ended or was replaced are refused with expire applied
// to the cause, and a ctx that has ended with an error wrapping
// messenger.ErrNotSent. Otherwise the message is queued for the session's
// ordered writer, and a send still queued when the end of its session is
// recorded is withdrawn under that lock, so nothing is written on a session
// after its end was recorded. Outcomes: nil once the frame was written to
// the socket; an error wrapping messenger.ErrNotSent (expire applied, for a
// withdrawn send) when it never started; an messenger.OutcomeUnknownError
// when the write started and then failed or was abandoned. Nothing is
// retried or moved to another session. It serves every daemon role's MON
// session handles.
func (d *Daemon) MonitorSend(ctx context.Context, s *messenger.Session, message message.Message, expire func(error) error) error {
	done := ctx.Done()
	send, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	entry := &daemonMonitorSend{session: s, cancel: cancel}
	d.mu.Lock()
	switch {
	case d.TerminalLocked() != nil:
		cause := d.TerminalLocked()
		d.mu.Unlock()
		return expire(cause)
	case !d.OwnsLocked(s) || !d.monReady:
		cause := s.Err()
		d.mu.Unlock()
		if cause == nil {
			cause = errors.New("ceph: daemon MON session replaced")
		}
		return expire(cause)
	case daemon.Signaled(done):
		d.mu.Unlock()
		return daemon.NotSent(ctx.Err())
	}
	d.sends[entry] = struct{}{}
	d.mu.Unlock()
	err := s.Deliver(send, message)
	d.mu.Lock()
	delete(d.sends, entry)
	d.mu.Unlock()
	if err == nil {
		return nil
	}
	// A cancellation of send that did not come from ctx is the recorded end
	// of the session.
	var withdrawn error
	if ctx.Err() == nil && send.Err() != nil {
		withdrawn = context.Cause(send)
	}
	var unknown *messenger.OutcomeUnknownError
	switch {
	case errors.As(err, &unknown):
		if withdrawn != nil {
			return &messenger.OutcomeUnknownError{Cause: withdrawn}
		}
		return err
	case errors.Is(err, messenger.ErrNotSent) && withdrawn != nil:
		return expire(withdrawn)
	case errors.Is(err, messenger.ErrNotSent) && ctx.Err() == nil && s.Err() != nil:
		return expire(s.Err())
	}
	return err
}

// Listen starts accepting sessions on options.Listener as role presents
// this daemon. The daemon's rotating secrets of role.Service verify each
// authorizer, so a peer can be admitted only once WaitRotatingKeys has
// returned a set holding its ticket's secret ID. Closing the daemon closes
// the listener and waits for its workers: a Listen racing the daemon's
// Close or failure either returns messenger.ErrClosed or a listener that
// the daemon has closed, never one whose worker outlives the daemon's
// Close.
func (d *Daemon) Listen(options ListenerOptions, role ListenerRole) (*Listener, error) {
	if options.Listener == nil {
		return nil, errors.New("ceph: MGR listener requires a bound listener")
	}
	fail := func(err error) (*Listener, error) {
		options.Listener.Close()
		return nil, err
	}
	mode := connect.Mode(options.ConnectionMode)
	if mode == 0 {
		return fail(errors.New("ceph: invalid connection mode"))
	}
	if len(options.Addresses) == 0 || len(options.Addresses) > 16 {
		return fail(errors.New("ceph: MGR listener needs 1 to 16 advertised addresses"))
	}
	for _, a := range options.Addresses {
		if a.Type != 2 || !a.Endpoint.IsValid() {
			return fail(errors.New("ceph: every advertised MGR address must be a msgr2 address with an endpoint"))
		}
	}
	options.Addresses = slices.Clone(options.Addresses)
	defaults := []struct {
		value      *int
		def, limit int
		name       string
	}{
		{&options.MaxHandshakes, 16, 1024, "MaxHandshakes"},
		{&options.MaxPeers, 256, 65536, "MaxPeers"},
		{&options.MaxBufferedMessages, 64, 4096, "MaxBufferedMessages"},
	}
	for _, field := range defaults {
		if *field.value == 0 {
			*field.value = field.def
		}
		if *field.value < 1 || *field.value > field.limit {
			return fail(fmt.Errorf("ceph: %s must be between 1 and %d", field.name, field.limit))
		}
	}
	if options.MaxPendingPeers == 0 {
		options.MaxPendingPeers = min(16, options.MaxPeers)
	}
	if options.MaxPendingPeers < 1 || options.MaxPendingPeers > options.MaxPeers {
		return fail(errors.New("ceph: MaxPendingPeers must be between 1 and MaxPeers"))
	}
	if options.HandshakeTimeout == 0 {
		options.HandshakeTimeout = 10 * time.Second
	}
	if options.KeepaliveInterval == 0 {
		options.KeepaliveInterval = d.Options().KeepaliveInterval
	}
	if options.KeepaliveTimeout == 0 {
		options.KeepaliveTimeout = d.Options().KeepaliveTimeout
	}
	if options.MaxFrameSize == 0 {
		options.MaxFrameSize = d.Options().MaxFrameSize
	}
	if options.HandshakeTimeout < 0 || options.KeepaliveInterval <= 0 || options.KeepaliveTimeout <= options.KeepaliveInterval {
		return fail(errors.New("ceph: invalid MGR listener timeouts"))
	}
	if options.MaxFrameSize < 1024 || options.MaxFrameSize > 1<<30 {
		return fail(errors.New("ceph: frame limit must be between 1 KiB and 1 GiB"))
	}
	if options.MaxBufferedBytes == 0 {
		options.MaxBufferedBytes = int(options.MaxFrameSize)
	}
	if options.MaxBufferedBytes < 1024 || options.MaxBufferedBytes > 1<<30 {
		return fail(errors.New("ceph: MaxBufferedBytes must be between 1 KiB and 1 GiB"))
	}
	ctx, cancel := context.WithCancel(context.Background())
	l := &Listener{daemon: d, options: options, listener: options.Listener, ctx: ctx, cancel: cancel, changed: make(chan struct{}), peers: make(map[*Peer]struct{}),
		serverID: role.ServerID}
	l.policy = messenger.AcceptPolicy{
		Self: role.Self, Addresses: WireAddresses(options.Addresses),
		Peers:    role.Peers,
		Mode:     mode,
		Verifier: policy.ServiceVerifier(role.Service, d.rotatingKey), CheckIdentity: policy.CheckIdentity(false),
		HandshakeLimit: min(64<<10, options.MaxFrameSize), MessageLimit: options.MaxFrameSize,
		GlobalSeq: d.NextGlobalSeq,
	}
	l.acceptor = Acceptor{Start: l.start, Shutdown: l.shutdown, Close: l.Close}
	if !d.Publish(&l.acceptor) {
		cancel()
		return fail(messenger.ErrClosed)
	}
	if d.hooks != nil && d.hooks.AfterListenerPublished != nil {
		d.hooks.AfterListenerPublished(l)
	}
	return l, nil
}

// CommandListener returns a command listener of this daemon whose sessions
// end with ctx. It is not registered with the daemon: its owner shuts it
// down and joins it.
func (d *Daemon) CommandListener(ctx context.Context, options ListenerOptions) *CommandListener {
	return &CommandListener{&Listener{daemon: d, ctx: ctx, cancel: func() {}, changed: make(chan struct{}), peers: make(map[*Peer]struct{}), commandsOnly: true, options: options}}
}
