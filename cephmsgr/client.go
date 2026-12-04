package cephmsgr

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/maps"
	"github.com/JSYoo5B/ceph-msgr-go/internal/msgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/session"
	"github.com/JSYoo5B/ceph-msgr-go/internal/wire"
)

// Client is one authenticated client identity's connection to a Ceph cluster.
// It holds the MON session admitted by Dial, which it keeps current across
// MON failover and ticket renewal, the active MGR session opened on demand,
// and every OSD, MDS, MGR service and watch handle opened from it. Its methods
// are safe for concurrent use.
//
// A method's context bounds that call, or for a Watch method that watch,
// never the client. Recovery never re-executes a command or request whose
// transmission started; see OutcomeUnknownError. The client lives until
// Close, which the caller must call to release its connections and workers.
//
// A Client is one address identity, as one librados client is one Messenger
// (src/librados/RadosClient.cc connect, src/msg/Messenger.cc
// create_client_messenger at the pinned tag): Dial samples one random nonzero
// address nonce, State.AddressNonce, which every OSD and MDS connection
// presents until Close. Reopened OSD handles, MDS reconnects and Messenger
// resume keep it, and it is never sampled again, so a client whose exact
// address was blocklisted stays fenced on every OSD and MDS connection; only
// a new Client has a new identity. An entry for the whole IP, or a source IP
// that differs between connections, is outside what the nonce selects. Every
// fresh identification and every Messenger resume attempt of the Client takes
// the next value of one global sequence, raised above a peer's
// SESSION_RETRY_GLOBAL value, so a daemon that still holds an earlier
// connection of the Client never drops a later one as stale.
type Client struct {
	options       Options
	ctx           context.Context
	cancel        context.CancelFunc
	mu            sync.Mutex
	closed        bool
	changed       chan struct{}
	auth          *cephx.Client   // Published snapshots are immutable.
	authTrace     *authTraceHooks // Private, nil-default test observer.
	authTraceNext uint64
	fsid          [16]byte
	monMap        maps.Mon
	mgrMap        maps.Mgr
	mon, mgr      *session.Session
	monReady      bool
	monTarget     monTarget                 // dial target that admitted c.mon
	monComp       msgr.CompressionAlgorithm // negotiated onwire compression on the MON connection
	authErr       error                     // Explicit MON reauthentication rejection, until recovery.
	// authBarrier is the highest auth epoch learned as an increase over a
	// known MonMap. authRefreshed holds, per MON endpoint, the auth epoch of
	// the first MonMap a session to it received: that map answers our
	// subscription under the MON's lock, after the commit's AuthMonitor
	// refresh, so a handshake to that MON started afterwards mints tickets
	// from refreshed keys.
	authBarrier     uint32
	authRefreshed   map[string]uint32
	sessions        map[*session.Session]struct{}
	mgrGate         chan struct{}
	wake            chan struct{}
	calls           chan struct{}
	wg              sync.WaitGroup
	logWatch        *LogStream
	configWatch     *ConfigStream
	digestWatch     *DigestStream
	serviceMapWatch *ServiceMapStream
	osdMapWatch     *OSDMapStream

	mgrServices map[mgrServiceKey]*MgrService // guarded by mu

	osds          map[int32]*OSDConnection
	osdNext       atomic.Uint64
	versionHandle atomic.Uint64
	osdGeneration uint64 // guarded by mu; local connection identity, separate from TIDs

	mdss          map[mdsTargetKey]*MDSConnection
	mdsNext       atomic.Uint64
	mdsGeneration uint64
	// mdsUnresolved holds exact MDS addresses whose CephFS session ended
	// without a confirmed CLOSE/REJECT; mdsSessionGeneration counts sessions.
	mdsUnresolved        map[msgr.Address]bool
	mdsSessionGeneration uint64
	// instance is the client's address identity: the one nonce, and the
	// one increasing global sequence, of every OSD and MDS transport it
	// opens and every Messenger resume attempt. Immutable after Dial; see
	// State.AddressNonce.
	instance *session.Instance

	fsMapWatch, mdsMapWatch             *monMDSMapWatch
	mdsMapBindings                      map[*session.Session]mdsMapBinding
	mdsMapSourceGenerations             map[*session.Session]uint64
	nextMDSMapWatchID, mdsMapGeneration uint64
}

// Dial establishes and authenticates a MON connection and verifies a MonMap
// whose configured minimum monitor release is Tentacle or later. ctx governs
// setup only: canceling it after Dial returns does not affect the client.
// Close owns the returned client's lifetime. Until then the client recovers
// MON sessions and renews tickets in the background. On error no connection
// or worker remains.
func Dial(ctx context.Context, options Options) (*Client, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateOSDProfile(options); err != nil {
		return nil, err
	}
	if options.ConnectionMode.sessionMode() == 0 {
		return nil, errors.New("ceph: invalid connection mode")
	}
	if len(options.Monitors) == 0 {
		return nil, errors.New("ceph: at least one monitor is required")
	}
	options.Monitors = append([]string(nil), options.Monitors...)
	for _, seed := range options.Monitors {
		if _, _, err := seedAddress(seed); err != nil {
			return nil, err
		}
	}
	if options.ConnectTimeout == 0 {
		options.ConnectTimeout = 10 * time.Second
	}
	if options.ConnectTimeout < 0 {
		return nil, errors.New("ceph: negative connect timeout")
	}
	if options.KeepaliveInterval == 0 {
		options.KeepaliveInterval = 15 * time.Second
	}
	if options.KeepaliveTimeout == 0 {
		options.KeepaliveTimeout = 45 * time.Second
	}
	if options.KeepaliveInterval < 0 || options.KeepaliveTimeout <= options.KeepaliveInterval {
		return nil, errors.New("ceph: keepalive timeout must exceed a positive interval")
	}
	if options.MaxFrameSize == 0 {
		options.MaxFrameSize = wire.DefaultLimit
	}
	if options.MaxFrameSize < 1024 || options.MaxFrameSize > 1<<30 {
		return nil, errors.New("ceph: frame limit must be between 1 KiB and 1 GiB")
	}
	if options.MaxInFlight == 0 {
		options.MaxInFlight = 64
	}
	if options.MaxInFlight < 1 || options.MaxInFlight > 1024 {
		return nil, errors.New("ceph: MaxInFlight must be between 1 and 1024")
	}
	if options.EnableCephFS && !options.EnableMDS {
		return nil, errors.New("ceph: EnableCephFS requires EnableMDS")
	}
	if options.EnableCephFSCharmap && !options.EnableCephFS {
		return nil, errors.New("ceph: EnableCephFSCharmap requires EnableCephFS")
	}
	if options.MaxMDSConnections == 0 {
		options.MaxMDSConnections = 16
	}
	if options.MaxMDSConnections < 1 || options.MaxMDSConnections > 1024 {
		return nil, errors.New("ceph: MaxMDSConnections must be between 1 and 1024")
	}
	if options.MaxOSDConnections == 0 {
		options.MaxOSDConnections = 16
	}
	if options.MaxOSDConnections < 1 || options.MaxOSDConnections > 1024 {
		return nil, errors.New("ceph: MaxOSDConnections must be between 1 and 1024")
	}
	if options.MaxBufferedOSDMapBytes == 0 {
		options.MaxBufferedOSDMapBytes = options.MaxFrameSize
	}
	if options.MaxBufferedOSDMapBytes < 1024 || options.MaxBufferedOSDMapBytes > 1<<30 {
		return nil, errors.New("ceph: OSD map buffer limit must be between 1 KiB and 1 GiB")
	}
	if options.DialContext == nil {
		dialer := &net.Dialer{Timeout: options.ConnectTimeout}
		options.DialContext = dialer.DialContext
	}
	var services uint32
	if options.EnableOSD || options.EnableMDS {
		services = cephx.ServiceAuth | cephx.ServiceMgr
	}
	if options.EnableOSD {
		services |= cephx.ServiceOSD
	}
	if options.EnableMDS {
		services |= cephx.ServiceMDS
	}
	auth, err := cephx.NewClient(options.Identity, options.Key.value, services)
	if err != nil {
		return nil, err
	}
	// Account for the largest subscription and the identity-bearing MGetConfig
	// before copying hostname into a frame. Both include the Messenger header.
	requestBytes := max(uint64(109), 57+uint64(len(strings.TrimPrefix(auth.Name, "client."))))
	if uint64(len(options.Hostname))+requestBytes > uint64(options.MaxFrameSize) {
		return nil, fmt.Errorf("ceph: hostname requests exceed frame limit: %w", wire.ErrLimit)
	}
	base, cancel := context.WithCancel(context.Background())
	c := &Client{options: options, ctx: base, cancel: cancel, changed: make(chan struct{}), auth: auth, sessions: make(map[*session.Session]struct{}), mgrGate: make(chan struct{}, 1), wake: make(chan struct{}, 1), calls: make(chan struct{}, options.MaxInFlight), osds: make(map[int32]*OSDConnection)}
	if c.instance, err = session.NewInstance(); err != nil {
		cancel()
		return nil, err
	}
	c.authTrace = authTraceFromContext(ctx)
	if options.ExpectedFSID != "" {
		c.fsid, err = parseFSID(options.ExpectedFSID)
		if err != nil {
			cancel()
			return nil, err
		}
	}
	if err = c.bootstrap(ctx); err != nil {
		c.Close()
		return nil, err
	}
	c.wg.Add(1)
	go c.supervise()
	return c, nil
}

func seedAddress(seed string) (string, msgr.Address, error) {
	var a msgr.Address
	a.Type = 2
	if strings.HasPrefix(seed, "v1:") {
		return "", a, errors.New("ceph: msgr1 monitor address unsupported")
	}
	seed = strings.TrimPrefix(seed, "v2:")
	if i := strings.LastIndex(seed, "/"); i >= 0 {
		n, err := strconv.ParseUint(seed[i+1:], 10, 32)
		if err != nil {
			return "", a, errors.New("ceph: invalid address nonce")
		}
		a.Nonce = uint32(n)
		seed = seed[:i]
	}
	host, port, err := net.SplitHostPort(seed)
	if err != nil || host == "" {
		return "", a, fmt.Errorf("ceph: monitor must be host:port: %q", seed)
	}
	n, err := strconv.ParseUint(port, 10, 16)
	if err != nil || n == 0 {
		return "", a, errors.New("ceph: invalid monitor port")
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		if ip.Zone() != "" {
			return "", a, errors.New("ceph: IPv6 monitor seed zones are unsupported")
		}
		a.Endpoint = netip.AddrPortFrom(ip, uint16(n))
	}
	return seed, a, nil
}
func dialAddress(a msgr.Address) string {
	ip := a.Endpoint.Addr()
	if a.ScopeID != 0 && ip.Is6() {
		ip = ip.WithZone(strconv.FormatUint(uint64(a.ScopeID), 10))
	}
	return netip.AddrPortFrom(ip, a.Endpoint.Port()).String()
}
func (c *Client) signal() { close(c.changed); c.changed = make(chan struct{}) } // mu held
func (c *Client) wakeMonitor() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}
func (c *Client) snapshotAuth() *cephx.Client {
	c.mu.Lock()
	defer c.mu.Unlock()
	return copyAuth(c.auth)
}
func copyAuth(auth *cephx.Client) *cephx.Client {
	copyAuth := *auth
	copyAuth.Tickets = make(map[uint32]cephx.Ticket, len(auth.Tickets))
	for id, t := range auth.Tickets {
		copyAuth.Tickets[id] = t
	}
	return &copyAuth
}
func invalidateAuthTickets(auth *cephx.Client) *cephx.Client {
	invalidated := copyAuth(auth)
	for id, ticket := range invalidated.Tickets {
		// Tentacle keeps AUTH rotating keys during a service-key wipe. Retain
		// the old proof and session key for secure global-ID reclamation.
		ticket.Expires, ticket.RenewAfter = time.Time{}, time.Time{}
		invalidated.Tickets[id] = ticket
	}
	return invalidated
}
func (c *Client) linkedContext(ctx context.Context) (context.Context, func()) {
	linked, cancel := context.WithTimeout(ctx, c.options.ConnectTimeout)
	stop := context.AfterFunc(c.ctx, cancel)
	return linked, func() { stop(); cancel() }
}
func (c *Client) open(ctx context.Context, endpoint string, address msgr.Address, role uint8, id uint64, auth session.Authenticator) (*session.Transport, error) {
	return c.openHandshake(ctx, endpoint, address, role, id, auth, nil)
}

func (c *Client) openFreshMDS(ctx context.Context, address msgr.Address, rank int32, auth session.Authenticator) (*session.Transport, error) {
	return c.openHandshake(ctx, dialAddress(address), address, 2, uint64(rank), auth, &rank)
}

// resumeCephFS dials the same MDS address and resumes a stateful CephFS
// Messenger session with SESSION_RECONNECT.
func (c *Client) resumeCephFS(ctx context.Context, address msgr.Address, rank int32, auth session.Authenticator, state session.ResumeState) (*session.Transport, error) {
	conn, err := c.options.DialContext(ctx, "tcp", dialAddress(address))
	if err != nil {
		return nil, err
	}
	return session.HandshakeResumeCephFS(ctx, conn, address, rank, auth, c.options.ConnectionMode.sessionMode(), c.options.MaxFrameSize, c.options.ConnectTimeout, state)
}

// Both fixed policies share dialing/address ownership. Only the explicit MDS
// entry selects fresh stateful admission; ordinary sessions stay lossy.
func (c *Client) openHandshake(ctx context.Context, endpoint string, address msgr.Address, role uint8, id uint64, auth session.Authenticator, freshMDSRank *int32) (*session.Transport, error) {
	conn, err := c.options.DialContext(ctx, "tcp", endpoint)
	if err != nil {
		return nil, err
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
			conn.Close()
			return nil, errors.New("ceph: dialer returned no peer IP address")
		}
	}
	// Every OSD and MDS transport identifies as the client's one instance,
	// so an exact blocklist entry for its address (a librbd lock break's
	// entry from a lock record, or an MDS eviction's) fences all of them,
	// including those opened later by this client.
	if freshMDSRank != nil && c.options.EnableCephFS {
		return session.HandshakeFreshCephFS(ctx, conn, address, *freshMDSRank, auth, c.options.ConnectionMode.sessionMode(), c.options.MaxFrameSize, c.options.ConnectTimeout, c.instance)
	}
	if freshMDSRank != nil {
		return session.HandshakeFreshMDS(ctx, conn, address, *freshMDSRank, auth, c.options.ConnectionMode.sessionMode(), c.options.MaxFrameSize, c.options.ConnectTimeout, c.instance)
	}
	if role == 4 {
		return session.HandshakeInstance(ctx, conn, address, role, id, auth, c.options.ConnectionMode.sessionMode(), c.options.MaxFrameSize, c.options.ConnectTimeout, c.instance)
	}
	// MON and MGR sessions keep a nonce per transport: neither daemon applies
	// blocklist admission to clients, and both admit lossy clients without
	// registering them (src/ceph_mon.cc, src/mgr/DaemonServer.cc
	// stateless_server), so their source address fences nothing.
	return session.Handshake(ctx, conn, address, role, id, auth, c.options.ConnectionMode.sessionMode(), c.options.MaxFrameSize, c.options.ConnectTimeout)
}

func (c *Client) attach(s *session.Session) bool {
	// Called with mu held so no worker is added after Close begins waiting.
	if c.closed {
		return false
	}
	c.sessions[s] = struct{}{}
	s.Start()
	c.wg.Add(1)
	go func() {
		<-s.Done()
		s.Wait()
		c.mu.Lock()
		delete(c.sessions, s)
		c.mu.Unlock()
		c.wg.Done()
	}()
	return true
}

func (c *Client) sessionConfig() session.Config {
	return session.Config{WriteTimeout: c.options.ConnectTimeout, KeepaliveInterval: c.options.KeepaliveInterval, KeepaliveTimeout: c.options.KeepaliveTimeout}
}

// monTarget is one MON dial candidate: the dial string and the full address
// SERVER_IDENT must match.
type monTarget struct {
	endpoint string
	address  msgr.Address
}

// monTargets returns the seeds, then the learned MonMap addresses. When the
// current MON session is admitted and healthy and its exact target is still
// listed, that target moves to the front: routine renewal re-authenticates to
// the MON that already admitted this GlobalID, instead of first spending the
// setup timeout on an unreachable earlier seed while the rotating keys behind
// the reclaim proof age (native Tentacle refuses a reclaim whose rotating AUTH
// secret expired with -13). The other targets keep their order as fallbacks.
// Every attempt presents the same GlobalID and current AUTH ticket.
func monTargets(seeds []string, learned []msgr.Address, admitted monTarget, healthy bool) ([]monTarget, []error) {
	var failures []error
	targets := make([]monTarget, 0, len(seeds)+len(learned))
	for _, seed := range seeds {
		endpoint, address, err := seedAddress(seed)
		if err != nil {
			failures = append(failures, err)
			continue
		}
		targets = append(targets, monTarget{endpoint: endpoint, address: address})
	}
	for _, address := range learned {
		// A dial string cannot retain all authenticated address fields.
		// SERVER_IDENT compares the full target, including IPv6 scope/flow.
		targets = append(targets, monTarget{endpoint: dialAddress(address), address: address})
	}
	if healthy {
		if i := slices.Index(targets, admitted); i > 0 {
			targets = slices.Insert(slices.Delete(targets, i, i+1), 0, admitted)
		}
	}
	return targets, failures
}

func (c *Client) connectMonitor(ctx context.Context) error {
	c.mu.Lock()
	seeds := append([]string(nil), c.options.Monitors...)
	learned := append([]msgr.Address(nil), c.monMap.Addresses...)
	old, wasReady := c.mon, c.monReady
	admitted := c.monTarget
	c.mu.Unlock()
	healthy := old != nil && wasReady && old.Err() == nil && admitted.endpoint != ""
	targets, failures := monTargets(seeds, learned, admitted, healthy)
	seen := make(map[monTarget]bool)
	barrierRetried := make(map[monTarget]bool)
	for i := 0; i < len(targets); i++ {
		candidateTarget := targets[i]
		if seen[candidateTarget] {
			continue
		}
		seen[candidateTarget] = true
		linked, release := c.linkedContext(ctx)
		c.mu.Lock()
		attempt := monAttempt{target: candidateTarget, auth: copyAuth(c.auth), authEpoch: c.monMap.AuthEpoch, knownEpoch: c.monMap.Epoch != 0, refreshedBefore: c.authRefreshed[candidateTarget.endpoint], barrierRetried: barrierRetried[candidateTarget]}
		c.mu.Unlock()
		transport, err := c.open(linked, candidateTarget.endpoint, candidateTarget.address, 1, 0, session.MonAuth{Client: attempt.auth, MDSMaps: c.options.EnableMDSMaps, OSDCachePools: c.options.EnableOSDCachePools, ReplicatedPGV8: c.options.EnableOSD && c.options.OSDProfile.replicatedPG()})
		if err != nil {
			release()
			failures = append(failures, err)
			if ctx.Err() != nil || c.ctx.Err() != nil {
				return errors.Join(failures...)
			}
			continue
		}
		admission := newMonAdmission(c)
		var s *session.Session
		s = session.New(transport, c.sessionConfig(), admission.handle, func(err error) { c.monitorSessionClosed(s, err) })
		admission.session = s // before attach starts the reader
		if old != nil {
			// The old session may already be terminal while its custom Conn.Close
			// still delays onClose. Record its registered watch's cause before
			// making that callback stale by adopting this candidate.
			c.stopLogForFailedSession(old, old.Err())
			c.stopMonSnapshotsForFailedSession(old, old.Err())
			c.stopOSDMapForFailedSession(old, old.Err())
			c.stopMDSMapsForFailedSession(old, old.Err())
		}
		c.mu.Lock()
		c.mon, c.monReady, c.monComp = s, false, transport.Compression
		// A watch worker may miss a fast candidate failure and observe only
		// restoration of the same old session. Force every watch to register
		// again: logs from their cursor, snapshots with a fresh full request.
		c.resetMonWatchSourcesLocked()
		attached := c.attach(s)
		c.signal()
		c.mu.Unlock()
		if !attached {
			release()
			s.Fail(ErrClosed)
			return ErrClosed
		}
		err = s.Send(c.ctx, msgr.Subscribe(0, 0, c.options.Hostname))
		if err == nil {
			err = waitMonitorAdmission(linked, s, admission.ready)
		}
		release()
		if err == nil {
			var published monPublication
			published, err = c.publishMonitorAdmission(s, attempt, admission.result())
			published.finish(c)
		}
		if err == nil {
			if old != nil && old != s {
				c.retireMonitor(old)
			}
			return nil
		}
		c.restoreMonitor(s, old, wasReady, err)
		if err == errAuthRefreshBarrier {
			barrierRetried[candidateTarget] = true
			seen[candidateTarget] = false
			targets = slices.Insert(targets, i+1, candidateTarget)
		} else {
			failures = append(failures, err)
		}
		if ctx.Err() != nil || c.ctx.Err() != nil {
			return errors.Join(append(failures, err)...)
		}
	}
	return errors.Join(failures...)
}

// monAttempt is the state connectMonitor captured before one candidate's
// handshake: its target, the credentials it authenticated with, and the auth
// epochs needed to decide whether those tickets can be published.
type monAttempt struct {
	target          monTarget
	auth            *cephx.Client
	authEpoch       uint32 // published MonMap auth epoch before the handshake
	knownEpoch      bool   // a MonMap had been published before the handshake
	refreshedBefore uint32 // auth epoch already proven refreshed on target
	barrierRetried  bool
}

// monPublication holds the effects of publishing an admitted candidate that
// must run outside mu.
type monPublication struct {
	auth        *cephx.Client
	observation *authIssuerObservation
	oldManager  *session.Session
	oldOSDs     []*session.Session
	oldMDSs     []*session.Session
}

// publishMonitorAdmission publishes an admitted candidate's tickets and
// readiness under mu, using the MonMap that admitted it. It returns
// errAuthRefreshBarrier when the tickets may predate that map's auth-epoch key
// refresh on this MON, and ErrClosed after Client.Close; neither publishes.
func (c *Client) publishMonitorAdmission(s *session.Session, attempt monAttempt, admitted maps.Mon) (monPublication, error) {
	published := monPublication{auth: attempt.auth}
	c.mu.Lock()
	defer c.mu.Unlock()
	endpoint := attempt.target.endpoint
	if c.authRefreshed == nil {
		c.authRefreshed = make(map[string]uint32)
	}
	c.authRefreshed[endpoint] = max(c.authRefreshed[endpoint], admitted.AuthEpoch)
	if c.closed {
		return monPublication{}, ErrClosed
	}
	if admitted.AuthEpoch >= c.authBarrier && attempt.refreshedBefore < c.authBarrier && !attempt.barrierRetried {
		// A key wipe commits the MonMap auth epoch and the new keys
		// together, but the MON pushes the MonMap before AuthMonitor
		// applies the keys and handshakes mint tickets outside the
		// MON's lock. This handshake may have used pre-wipe service
		// keys; its MonMap reply now proves the refresh, so discard
		// the tickets and authenticate to the same MON once more.
		// Source: ceph/ceph/blob/v20.2.4/src/mon/AuthMonitor.cc (the wipe
		// and epoch bump commit together), MonmapMonitor.cc (the MonMap
		// push during refresh) and Monitor.cc (handshakes take only
		// auth_lock; a native MonClient renews in-session under mon.lock).
		return monPublication{}, errAuthRefreshBarrier
	}
	if (attempt.knownEpoch && c.monMap.AuthEpoch > attempt.authEpoch) || admitted.AuthEpoch < c.monMap.AuthEpoch {
		// Authentication may precede a key wipe learned from MonMap.
		// Never overwrite its invalidation with an older candidate.
		published.auth = invalidateAuthTickets(published.auth)
	}
	if c.auth.GlobalID != published.auth.GlobalID {
		published.oldManager, c.mgr = c.mgr, nil
		for _, mds := range c.mdss {
			if mds.session != nil {
				mds.session.Retire()
				published.oldMDSs = append(published.oldMDSs, mds.session)
			}
		}
		for _, osd := range c.osds {
			if osd.session != nil {
				osd.session.Retire()
				published.oldOSDs = append(published.oldOSDs, osd.session)
			}
		}
	}
	c.auth = published.auth
	c.authErr = nil
	c.monReady = true
	c.monTarget = attempt.target
	if c.authTrace != nil && c.authTrace.installed != nil {
		c.authTraceNext++
		published.observation = &authIssuerObservation{session: s, endpoint: endpoint, monMap: admitted, sequence: c.authTraceNext}
		if c.authTrace.cycle != nil {
			published.observation.cycle = int(c.authTrace.cycle.Load())
		}
	}
	c.signal()
	return published, nil
}

// finish reports the published identity to the test observer and fails the
// sessions an identity change retired. mu must not be held.
func (p monPublication) finish(c *Client) {
	if p.observation != nil {
		c.authTrace.installed(*p.observation, p.auth)
	}
	if p.oldManager != nil {
		p.oldManager.Fail(errors.New("ceph: authenticated client identity changed"))
	}
	for _, mds := range p.oldMDSs {
		mds.Fail(ErrMDSIdentityChanged)
	}
	for _, osd := range p.oldOSDs {
		osd.Fail(errors.New("ceph: authenticated client identity changed"))
	}
}

// monitorSessionClosed is a MON session's onClose callback. Watches registered
// on it first record a fatal cause; a session that is still current then
// drops readiness and asks every watch to register again.
func (c *Client) monitorSessionClosed(s *session.Session, err error) {
	c.stopLogForFailedSession(s, err)
	c.stopMonSnapshotsForFailedSession(s, err)
	c.stopOSDMapForFailedSession(s, err)
	c.stopMDSMapsForFailedSession(s, err)
	c.mu.Lock()
	delete(c.mdsMapBindings, s)
	delete(c.mdsMapSourceGenerations, s)
	if c.mon == s {
		wasReady := c.monReady
		c.monReady = false
		c.resetMonWatchSourcesLocked()
		c.signal()
		if wasReady {
			c.wakeMonitor()
		}
	}
	c.mu.Unlock()
}

// resetMonWatchSourcesLocked makes every MON-backed watch register on the next
// admitted session. mu held.
func (c *Client) resetMonWatchSourcesLocked() {
	c.resetMDSMapSourcesLocked()
	if c.logWatch != nil {
		c.logWatch.source = nil
	}
	c.resetMonSnapshotSourcesLocked()
	if c.osdMapWatch != nil {
		c.osdMapWatch.source = nil
	}
}

// restoreMonitor fails a rejected candidate and, if it is still the current
// MON session, reinstates the previous session and its readiness.
func (c *Client) restoreMonitor(candidate, old *session.Session, wasReady bool, cause error) {
	candidate.Fail(cause)
	c.mu.Lock()
	if c.mon == candidate {
		c.mon, c.monReady = old, wasReady && old != nil && old.Err() == nil
		c.signal()
	}
	c.mu.Unlock()
}

// errAuthRefreshBarrier discards a MON session whose tickets may predate the
// auth epoch's key refresh on that MON; it is retried, never returned alone.
var errAuthRefreshBarrier = errors.New("ceph: MON tickets may predate the auth epoch key refresh")

func waitMonitorAdmission(ctx context.Context, s *session.Session, ready <-chan struct{}) error {
	select {
	case <-ready:
		return s.Err()
	case <-s.Done():
		return s.Err()
	case <-ctx.Done():
		// A protocol failure can already be terminal when this goroutine
		// resumes after the setup deadline. Fail preserves the first cause
		// atomically, including when a reader is finishing concurrently.
		s.Fail(ctx.Err())
		return s.Err()
	}
}

func validateMapMessageHeader(m msgr.MessageData) error {
	// MMonMap and MMgrMap support message header version 1. Their nested map
	// envelopes have independent versions; a newer compatible header is valid.
	if (m.Type == msgr.MonMapMessage || m.Type == msgr.MgrMapMessage) && m.CompatVersion > 1 {
		return fmt.Errorf("%w: map message compatibility version %d: %w", msgr.ErrFrame, m.CompatVersion, wire.ErrVersion)
	}
	return nil
}

// handleMap applies a MonMap or MgrMap from the current MON session. For an
// accepted MonMap it returns the validated map, including one older than the
// published map, which is still accepted as this session's identity proof.
func (c *Client) handleMap(source *session.Session, m msgr.MessageData) (*maps.Mon, error) {
	c.mu.Lock()
	current := c.mon == source
	c.mu.Unlock()
	if !current {
		return nil, nil
	}
	if err := validateMapMessageHeader(m); err != nil {
		return nil, err
	}
	switch m.Type {
	case msgr.MonMapMessage:
		mon, err := maps.DecodeMon(m.Front)
		if err != nil {
			if errors.Is(err, maps.ErrRelease) {
				return nil, err
			}
			return nil, fmt.Errorf("%w: invalid MON map: %w", msgr.ErrFrame, err)
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.mon != source {
			return nil, nil
		}
		if c.fsid != [16]byte{} && c.fsid != mon.FSID {
			return nil, errors.New("ceph: monitor FSID mismatch")
		}
		c.fsid = mon.FSID
		if mon.Epoch >= c.monMap.Epoch {
			if mon.AuthEpoch > c.monMap.AuthEpoch {
				if c.monMap.Epoch != 0 {
					c.authBarrier = max(c.authBarrier, mon.AuthEpoch)
				}
				c.auth = invalidateAuthTickets(c.auth)
				c.wakeMonitor()
			}
			c.monMap = mon
		}
		c.signal()
		return &mon, nil
	case msgr.MgrMapMessage:
		mgr, err := maps.DecodeMgr(m.Front)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid MGR map: %w", msgr.ErrFrame, err)
		}
		c.mu.Lock()
		if c.mon != source || mgr.Epoch < c.mgrMap.Epoch {
			c.mu.Unlock()
			return nil, nil
		}
		changed := mgr.Name != c.mgrMap.Name || mgr.GlobalID != c.mgrMap.GlobalID || mgr.Available != c.mgrMap.Available || !reflect.DeepEqual(mgr.Addresses, c.mgrMap.Addresses)
		old := c.mgr
		if changed {
			c.mgr = nil
		}
		c.mgrMap = mgr
		c.signal()
		c.mu.Unlock()
		if changed && old != nil {
			old.Fail(ErrManagerChanged)
		}
	}
	return nil, nil
}

func (c *Client) monitor(ctx context.Context) (*session.Session, error) {
	for {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return nil, ErrClosed
		}
		s, ready, changed, authErr := c.mon, c.monReady, c.changed, c.authErr
		c.mu.Unlock()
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
				c.wakeMonitor()
			}
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}
func (c *Client) manager(ctx context.Context) (*session.Session, error) {
	return c.managerForBinding(ctx, nil)
}

func (c *Client) managerForBinding(ctx context.Context, binding *managerBinding) (*session.Session, error) {
	release, err := c.beginManagerSetup(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
retryManager:
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if _, err := c.monitor(ctx); err != nil {
			return nil, err
		}
		c.mu.Lock()
		if binding != nil && !binding.matches(c.mgrMap, c.auth.GlobalID) {
			c.mu.Unlock()
			return nil, ErrManagerTargetChanged
		}
		if c.mgr != nil && c.mgr.Err() == nil {
			s := c.mgr
			c.mu.Unlock()
			return s, nil
		}
		mapSnapshot, auth, changed := c.mgrMap, c.auth, c.changed
		c.mu.Unlock()
		if !mapSnapshot.Available {
			select {
			case <-changed:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-c.ctx.Done():
				return nil, ErrClosed
			}
		}
		authorizer, err := auth.Authorizer(cephx.ServiceMgr)
		if errors.Is(err, cephx.ErrTicket) {
			// No command or MGR handshake has started. Let the coordinator
			// obtain a current ticket and keep waiting under this context.
			c.wakeMonitor()
			select {
			case <-changed:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-c.ctx.Done():
				return nil, ErrClosed
			}
		}
		if err != nil {
			return nil, err
		}
		var failures []error
		for _, address := range mapSnapshot.Addresses {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			linked, release := c.linkedContext(ctx)
			var attemptAuth session.Authenticator = session.ServiceAuth{Authorizer: authorizer}
			var finishAttempt func(error)
			if c.authTrace != nil && c.authTrace.manager != nil {
				cycle := 0
				if c.authTrace.cycle != nil {
					cycle = int(c.authTrace.cycle.Load())
				}
				attemptAuth, finishAttempt = c.authTrace.manager(cycle, auth, mapSnapshot, address, attemptAuth)
			}
			transport, err := c.open(linked, dialAddress(address), address, 16, mapSnapshot.GlobalID, attemptAuth)
			if finishAttempt != nil {
				finishAttempt(err)
			}
			release()
			if err != nil {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				c.mu.Lock()
				stale := c.closed || c.authErr != nil || c.auth != auth || c.mgrMap.Name != mapSnapshot.Name || c.mgrMap.GlobalID != mapSnapshot.GlobalID || !c.mgrMap.Available || !reflect.DeepEqual(c.mgrMap.Addresses, mapSnapshot.Addresses)
				c.mu.Unlock()
				if stale {
					// Setup has not submitted an application command. Resolve
					// the current identity/map before returning an obsolete
					// endpoint or authorizer failure.
					continue retryManager
				}
				failures = append(failures, err)
				continue
			}
			var s *session.Session
			config := c.sessionConfig()
			selected := bindManager(mapSnapshot, auth.GlobalID)
			config.BeforeWrite = func(msgr.MessageData) error {
				return c.managerBeforeWrite(s, selected)
			}
			s = session.New(transport, config, nil, func(error) {
				c.mu.Lock()
				if c.mgr == s {
					c.mgr = nil
					c.signal()
				}
				c.mu.Unlock()
			})
			c.mu.Lock()
			stale := c.closed || c.authErr != nil || c.auth.GlobalID != auth.GlobalID || c.mgrMap.Name != mapSnapshot.Name || c.mgrMap.GlobalID != mapSnapshot.GlobalID || !c.mgrMap.Available || !reflect.DeepEqual(c.mgrMap.Addresses, mapSnapshot.Addresses)
			if !stale {
				c.mgr = s
				stale = !c.attach(s)
			}
			c.mu.Unlock()
			if stale {
				s.Fail(ErrManagerChanged)
				continue retryManager
			}
			return s, nil
		}
		if len(failures) > 0 {
			return nil, errors.Join(failures...)
		}
	}
}

// Close is idempotent and waits for all connection workers to exit. It fails
// every MON, MGR, OSD and MDS session with ErrClosed, so a call whose
// transmission had started returns an OutcomeUnknownError; Close does not
// wait for or cancel remote execution. Active watches drain their accepted
// data and then report ErrClosed, unless an earlier terminal cause already
// ended them, and owned handles become unusable. Later calls return ErrClosed.
func (c *Client) Close() error {
	// A session can already have a fatal cause while custom connection cleanup
	// delays onClose and a watch worker has not observed Done. Preserve that
	// registered source's cause before publishing ordinary client shutdown.
	// Error inspection and watch cancellation may invoke custom code.
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		c.wg.Wait()
		return nil
	}
	source := c.mon
	c.mu.Unlock()
	if source != nil {
		err := source.Err()
		c.stopLogForFailedSession(source, err)
		c.stopMonSnapshotsForFailedSession(source, err)
		c.stopOSDMapForFailedSession(source, err)
		c.stopMDSMapsForFailedSession(source, err)
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		c.wg.Wait()
		return nil
	}
	c.closed = true
	mdsMapWatches := c.stopMDSMapWatchesLocked(ErrClosed)
	snapshotWatches := c.stopMonSnapshotsLocked(ErrClosed)
	logWatch, osdMapWatch := c.logWatch, c.osdMapWatch
	if logWatch != nil {
		logWatch.stopLocked(ErrClosed)
	}
	if osdMapWatch != nil {
		osdMapWatch.stopLocked(ErrClosed)
	}
	c.signal()
	all := make([]*session.Session, 0, len(c.sessions))
	for s := range c.sessions {
		all = append(all, s)
	}
	c.mu.Unlock()
	c.cancel()
	for _, watch := range mdsMapWatches {
		watch.cancel()
	}
	for _, watch := range snapshotWatches {
		watch.cancelWatch()
	}
	if logWatch != nil {
		logWatch.cancel()
	}
	if osdMapWatch != nil {
		osdMapWatch.cancel()
	}
	for _, s := range all {
		s.Fail(ErrClosed)
	}
	c.wg.Wait()
	return nil
}
