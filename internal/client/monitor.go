package client

import (
	"context"
	"errors"
	"fmt"

	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// ConnectMonitor admits a MON session: it tries the seeds and learned MonMap
// addresses, publishes the first candidate whose MonMap the client accepts
// and retires the previous session. A rejected candidate restores the
// previous session and its readiness. Bootstrap and the supervisor call it;
// it is exported for packages of this module that drive recovery directly.
func (c *Core) ConnectMonitor(ctx context.Context) error {
	c.Mu.Lock()
	seeds := append([]string(nil), c.Config.Monitors...)
	learned := append([]ceph.Address(nil), c.MonMap.Addresses...)
	old, wasReady := c.Mon, c.MonReady
	admitted := c.monTarget
	c.Mu.Unlock()
	healthy := old != nil && wasReady && old.Err() == nil && admitted.Endpoint != ""
	var preference connect.MonPreference
	if healthy {
		preference.Admitted = &admitted
	}
	targets, failures := connect.MonTargets(seeds, learned, preference)
	for _, target := range targets {
		err := c.tryMonitor(ctx, target, old, wasReady, false)
		if err == errAuthRefreshBarrier && ctx.Err() == nil && c.Ctx.Err() == nil {
			err = c.tryMonitor(ctx, target, old, wasReady, true)
		}
		if err == nil {
			return nil
		}
		if err == messenger.ErrClosed && c.Ctx.Err() != nil {
			return err
		}
		failures = append(failures, err)
		if ctx.Err() != nil || c.Ctx.Err() != nil {
			break
		}
	}
	return errors.Join(failures...)
}

// tryMonitor owns a single candidate through admission. Only a published
// session supersedes the previous one.
func (c *Core) tryMonitor(ctx context.Context, candidateTarget connect.MonTarget, old *messenger.Session, wasReady, retried bool) (err error) {
	linked, release := c.LinkedContext(ctx)
	defer release()
	c.Mu.Lock()
	attempt := monAttempt{target: candidateTarget, auth: connect.CopyAuth(c.Auth), authEpoch: c.MonMap.AuthEpoch, knownEpoch: c.MonMap.Epoch != 0, refreshedBefore: c.authRefreshed[candidateTarget.Endpoint], barrierRetried: retried}
	c.Mu.Unlock()
	transport, err := c.Open(linked, candidateTarget.Endpoint, policy.DialOptions{Target: candidateTarget.Address, Role: uint8(ceph.EntityTypeMon), Profile: c.Config.MonProfile, Auth: policy.MonAuth{Client: attempt.auth}})
	if err != nil {
		return err
	}
	admission := newMonAdmission(c)
	var s *messenger.Session
	config := c.SessionConfig()
	config.OnMessage = admission.handle
	config.OnClose = func(err error) { c.monitorSessionClosed(s, err) }
	s = messenger.New(transport, config)
	admission.session = s // before attach starts the reader
	if old != nil {
		// The old session may already be terminal while its custom Conn.Close
		// still delays onClose. Record its registered watch's cause before
		// making that callback stale by adopting this candidate.
		c.sourceFailed(old)
	}
	c.Mu.Lock()
	c.Mon, c.MonReady, c.MonCompression = s, false, transport.Compression
	// A watch worker may miss a fast candidate failure and observe only
	// restoration of the same old session. Force every watch to register
	// again: logs from their cursor, snapshots with a fresh full request.
	c.resetSourcesLocked()
	attached := c.Attach(s)
	c.Signal()
	c.Mu.Unlock()
	defer func() {
		if err != nil {
			c.restoreMonitor(s, old, wasReady, err)
		}
	}()
	if !attached {
		return messenger.ErrClosed
	}
	err = c.Subscribe(c.Ctx, s, mon.ControlItems())
	if err == nil {
		err = WaitMonitorAdmission(linked, s, admission.ready)
	}
	if err == nil {
		var published monPublication
		published, err = c.publishMonitorAdmission(s, attempt, admission.result())
		published.finish(c)
	}
	if err == nil && old != nil && old != s {
		c.RetireMonitor(old)
	}
	return err
}

// monAttempt is the state ConnectMonitor captured before one candidate's
// handshake: its target, the credentials it authenticated with, and the auth
// epochs needed to decide whether those tickets can be published.
type monAttempt struct {
	target          connect.MonTarget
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
	observation *AuthIssuerObservation
	oldManager  *messenger.Session
	// retired fail the child sessions an identity change retired.
	retired []func()
}

// publishMonitorAdmission publishes an admitted candidate's tickets and
// readiness under mu, using the MonMap that admitted it. It returns
// errAuthRefreshBarrier when the tickets may predate that map's auth-epoch key
// refresh on this MON, and ErrClosed after Close; neither publishes.
func (c *Core) publishMonitorAdmission(s *messenger.Session, attempt monAttempt, admitted maps.Mon) (monPublication, error) {
	published := monPublication{auth: attempt.auth}
	c.Mu.Lock()
	defer c.Mu.Unlock()
	endpoint := attempt.target.Endpoint
	if c.authRefreshed == nil {
		c.authRefreshed = make(map[string]uint32)
	}
	c.authRefreshed[endpoint] = max(c.authRefreshed[endpoint], admitted.AuthEpoch)
	if c.Closed {
		return monPublication{}, messenger.ErrClosed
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
	if (attempt.knownEpoch && c.MonMap.AuthEpoch > attempt.authEpoch) || admitted.AuthEpoch < c.MonMap.AuthEpoch {
		// Authentication may precede a key wipe learned from MonMap.
		// Never overwrite its invalidation with an older candidate.
		published.auth = connect.InvalidateAuthTickets(published.auth)
	}
	if c.Auth.GlobalID != published.auth.GlobalID {
		published.oldManager, c.Mgr = c.Mgr, nil
		for _, h := range c.registered() {
			if h.IdentityChangedLocked != nil {
				if f := h.IdentityChangedLocked(); f != nil {
					published.retired = append(published.retired, f)
				}
			}
		}
	}
	c.Auth = published.auth
	c.AuthErr = nil
	c.MonReady = true
	c.monTarget = attempt.target
	if c.AuthTrace != nil && c.AuthTrace.Installed != nil {
		c.authTraceNext++
		published.observation = &AuthIssuerObservation{Session: s, Endpoint: endpoint, MonMap: admitted, Sequence: c.authTraceNext}
		if c.AuthTrace.Cycle != nil {
			published.observation.Cycle = int(c.AuthTrace.Cycle.Load())
		}
	}
	c.Signal()
	return published, nil
}

// finish reports the published identity to the test observer and fails the
// sessions an identity change retired. mu must not be held.
func (p monPublication) finish(c *Core) {
	if p.observation != nil {
		c.AuthTrace.Installed(*p.observation, p.auth)
	}
	if p.oldManager != nil {
		p.oldManager.Fail(errors.New("ceph: authenticated client identity changed"))
	}
	for _, fail := range p.retired {
		fail()
	}
}

// monitorSessionClosed is a MON session's onClose callback. Watches registered
// on it first record a fatal cause; a session that is still current then
// drops readiness and asks every watch to register again.
func (c *Core) monitorSessionClosed(s *messenger.Session, err error) {
	for _, h := range c.registered() {
		if h.SourceFailed != nil {
			h.SourceFailed(s, err)
		}
	}
	c.Mu.Lock()
	for _, h := range c.registered() {
		if h.SourceClosedLocked != nil {
			h.SourceClosedLocked(s)
		}
	}
	if c.Mon == s {
		wasReady := c.MonReady
		c.MonReady = false
		c.resetSourcesLocked()
		c.Signal()
		if wasReady {
			c.WakeMonitor()
		}
	}
	c.Mu.Unlock()
}

// resetSourcesLocked makes every MON-backed watch register on the next
// admitted session. Mu held.
func (c *Core) resetSourcesLocked() {
	for _, h := range c.registered() {
		if h.ResetSourcesLocked != nil {
			h.ResetSourcesLocked()
		}
	}
}

// sourceFailed gives a MON session's current fatal cause to what was
// registered on it, before a replacement makes its delayed onClose stale.
func (c *Core) sourceFailed(old *messenger.Session) {
	for _, h := range c.registered() {
		if h.SourceFailed != nil {
			h.SourceFailed(old, old.Err())
		}
	}
}

// restoreMonitor fails a rejected candidate and, if it is still the current
// MON session, reinstates the previous session and its readiness.
func (c *Core) restoreMonitor(candidate, old *messenger.Session, wasReady bool, cause error) {
	candidate.Fail(cause)
	var renew bool
	c.Mu.Lock()
	if c.Mon == candidate {
		c.Mon, c.MonReady = old, wasReady && old != nil && old.Err() == nil
		renew = c.MonReady && !c.Closed
		c.Signal()
	}
	c.Mu.Unlock()
	// The old MON can advance both cursors while HandleMap ignores its
	// pushes. Ask for current snapshots even when no optional watch exists.
	if renew {
		if err := c.Subscribe(c.Ctx, old, mon.ControlItems()); err != nil {
			old.Fail(err)
		}
	}
}

// errAuthRefreshBarrier discards a MON session whose tickets may predate the
// auth epoch's key refresh on that MON; it is retried, never returned alone.
// It reaches a caller only joined with the other failures when the context
// ends right after a retry, so it matches ceph.ErrTicket there.
var errAuthRefreshBarrier error = staleTicketError{}

type staleTicketError struct{}

func (staleTicketError) Error() string {
	return "ceph: MON tickets may predate the auth epoch key refresh"
}
func (staleTicketError) Unwrap() error { return ceph.ErrTicket }

// WaitMonitorAdmission ends when ready closes or s ends, and returns the
// session error. When ctx ends first it fails s with the context error.
func WaitMonitorAdmission(ctx context.Context, s *messenger.Session, ready <-chan struct{}) error {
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

// HandleMap applies a MonMap or MgrMap from the current MON session. For an
// accepted MonMap it returns the validated map, including one older than the
// published map, which is still accepted as this session's identity proof.
func (c *Core) HandleMap(source *messenger.Session, m message.Message) (*maps.Mon, error) {
	c.Mu.Lock()
	current := c.Mon == source
	c.Mu.Unlock()
	if !current {
		return nil, nil
	}
	if err := connect.ValidateMapMessageHeader(m); err != nil {
		return nil, err
	}
	switch m.Type {
	case ceph.MonMapMessage:
		mon, err := maps.DecodeMon(m.Front, c.Config.MaxFrameSize)
		if err != nil {
			if errors.Is(err, ceph.ErrRelease) {
				return nil, err
			}
			return nil, fmt.Errorf("%w: invalid MON map: %w", message.ErrFrame, err)
		}
		c.Mu.Lock()
		defer c.Mu.Unlock()
		if c.Mon != source {
			return nil, nil
		}
		if c.FSID != (ceph.FSID{}) && c.FSID != mon.FSID {
			return nil, errors.New("ceph: monitor FSID mismatch")
		}
		c.FSID = mon.FSID
		if mon.Epoch >= c.MonMap.Epoch {
			if mon.AuthEpoch > c.MonMap.AuthEpoch {
				if c.MonMap.Epoch != 0 {
					c.authBarrier = max(c.authBarrier, mon.AuthEpoch)
				}
				c.Auth = connect.InvalidateAuthTickets(c.Auth)
				c.WakeMonitor()
			}
			c.MonMap = mon
		}
		c.Signal()
		return &mon, nil
	case ceph.MgrMapMessage:
		mgr, err := maps.DecodeMgr(m.Front, c.Config.MaxFrameSize)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid MGR map: %w", message.ErrFrame, err)
		}
		c.Mu.Lock()
		if c.Mon != source || mgr.Epoch < c.MgrMap.Epoch {
			c.Mu.Unlock()
			return nil, nil
		}
		// Only the map changes in this comparison. Identity changes retire sessions separately.
		changed := !BindManager(c.MgrMap, 0).Matches(mgr, 0)
		old := c.Mgr
		if changed {
			c.Mgr = nil
		}
		c.MgrMap = mgr
		c.Signal()
		c.Mu.Unlock()
		if changed && old != nil {
			old.Fail(c.Config.ManagerChanged)
		}
	}
	return nil, nil
}

// Subscribe sends only the listed topics, preserving every other subscription.
func (c *Core) Subscribe(ctx context.Context, s *messenger.Session, items []cephmon.SubscribeItem) error {
	m, err := mon.SubscribeItems(items, c.Config.Hostname, c.Config.MaxFrameSize)
	if err != nil {
		return err
	}
	return s.Send(ctx, m)
}
