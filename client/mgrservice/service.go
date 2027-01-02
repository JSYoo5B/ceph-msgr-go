package mgrservice

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// MaxServices limits the number of open registrations per client. Further
// opens return messenger.ErrLimitExceeded.
const MaxServices = 16

var (
	// ErrDisabled means control.Options.EnableMgrService was not set.
	ErrDisabled = errors.New("ceph: MGR service registration requires Options.EnableMgrService")
	// ErrExists means this client already holds a registration for the
	// same service and daemon name. Nothing was sent.
	ErrExists = errors.New("ceph: MGR service registration already open")
	// ErrServiceClosed means the registration handle was closed or failed.
	ErrServiceClosed = errors.New("ceph: MGR service registration closed")
	// ErrCloseUnconfirmed means the MGR's close acknowledgement was not
	// received. The local connection is torn down, but the MGR may still list the
	// daemon until its own beacon grace expires.
	ErrCloseUnconfirmed = errors.New("ceph: MGR service close not acknowledged")
)

// Options identifies one service daemon registration and carries its
// raw, caller-supplied metadata and status. The client never infers host
// identity, reads configuration or collects statistics.
type Options struct {
	// Service and Daemon are the service name (for example "rgw") and daemon
	// name the MGR files the daemon under. Both are required: a CLIENT peer
	// without a service name is not a daemon to the MGR.
	Service, Daemon string
	// Metadata and Status are sent unchanged in the open message.
	Metadata, Status map[string]string
	// DisableBeacon stops the automatic empty report the MGR needs within
	// mgr_service_beacon_grace to keep the daemon registered. The caller then
	// owns liveness with Report.
	DisableBeacon bool
}

type serviceKey struct{ service, daemon string }

// Service is one open service-daemon registration on a dedicated
// connection to the active MGR, bound to that daemon's identity and map
// address. If the connection fails or the active MGR changes, the handle
// fails; registering again is an explicit new Open call.
//
// This is a communication primitive, not an RGW or daemon implementation.
// Registration was implemented independently in Go. Its protocol behaviour
// was determined from Ceph v20.2.4
// (7f793731f1b39eb4f465e960113d2363c311b964, LGPL-2.1),
// src/mgr/MgrClient.cc and src/mgr/DaemonServer.cc
// (ceph/ceph/blob/v20.2.4/src/mgr/DaemonServer.cc). The ordinary MGR command
// session sends no MMgrOpen (MgrClient::reconnect opens only for a service
// daemon or a non-CLIENT entity), and enabling registration adds no feature bit.
// Pinned DaemonServer behaviour bounds what a handle can promise:
//   - handle_open performs no capability check on the opener, so registration
//     has no defined permission-denial result.
//   - handle_open adds a CLIENT service registration to no daemon_connections
//     set, so handle_conf_change never broadcasts runtime period or threshold
//     changes to it: an open handle keeps its initial Configure, and only a new
//     registration observes current values.
//   - handle_update replaces metadata in the MGR's daemon-state index
//     (DaemonStateIndex::update_metadata in src/mgr/DaemonState.h, which drops
//     omitted keys) but not the initial metadata in the MON's ServiceMap, so a
//     ServiceMap watch or "service status" cannot show an applied update. It
//     ignores an empty map, which UpdateMetadata therefore refuses locally.
//   - ms_handle_reset does not unregister CLIENT services; a daemon whose close
//     was lost stays listed until mgr_service_beacon_grace expires.
//
// Not verified against a live daemon: repeated Configure delivery to a CLIENT
// session (the pinned broadcast path excludes it; only synthetic tests cover
// it), native vectors for nonempty configure extensions or older configure
// versions, and failure schedules other than withheld receive bytes, discarded
// writes, active-MGR replacement and an initially unavailable MGR.
type Service struct {
	c       *client.Core
	options Options
	key     serviceKey
	binding client.ManagerBinding
	s       *messenger.Session

	mu         sync.Mutex
	configure  cephmgr.Configure
	configured chan struct{} // closed on the first configure push
	periodWake chan struct{}
	closeAck   chan struct{}
	closing    bool
	closeDone  chan struct{} // closed once the first Close has its terminal result
	closeErr   error         // published by closing closeDone, immutable afterwards
	closeCause error         // session failure during Close, separate from the shared result
	err        error
	done       chan struct{}
	doneOnce   sync.Once
}

// Open registers a service daemon with the active MGR. It returns
// once the MGR's configure push shows that the open was dispatched; it does not
// observe ServiceMap, whose publication follows on the MGR's own schedule (use
// a ServiceMap stream for visibility). Setup presents an MGR-refused authorizer
// again as control.Client.MgrCommand does. ctx governs setup and that wait only:
// ending it after a handle is returned does not affect the handle. A received
// Configure takes precedence over cancellation or session loss. The returned
// handle may already be terminal. After queueing and before confirmation,
// cancellation or failure returns *messenger.OutcomeUnknownError,
// and the MGR may have registered the daemon. A registered service continues
// sending on its bound MGR connection during MON recovery. A change of
// manager or authenticated client identity ends the handle. An available
// active MGR without an msgr2 endpoint makes Open return ceph/mgr.ErrNoMsgr2Address.
func Open(ctx context.Context, owner *control.Client, options Options) (*Service, error) {
	c := client.Of(owner)
	if !c.Config.EnableMgrService {
		return nil, ErrDisabled
	}
	open, err := mgr.MgrOpen(options.Service, options.Daemon, options.Metadata, options.Status)
	if err != nil {
		return nil, err
	}
	options.Metadata, options.Status = maps.Clone(options.Metadata), maps.Clone(options.Status)
	svc := newService(c, options)
	if err := reserveService(c, svc); err != nil {
		return nil, err
	}
	if err := dialService(ctx, c, svc); err != nil {
		releaseService(c, svc)
		return nil, err
	}
	return svc.register(ctx, open)
}

// register starts the lifetime workers before queueing MMgrOpen on the
// bound session. A failure in either step releases the reserved identity.
func (svc *Service) register(ctx context.Context, open message.Message) (*Service, error) {
	if err := startServiceWorkers(svc.c, svc); err != nil {
		return nil, err
	}
	if err := svc.s.SendControl(ctx, open); err != nil {
		svc.fail(err)
		return nil, err
	}
	return svc.waitOpen(ctx)
}

func (s *Service) waitOpen(ctx context.Context) (*Service, error) {
	if waitConfirmed(ctx, s.configured, s.done) {
		return s, nil
	}
	err := s.Err()
	if err == nil {
		err = ctx.Err()
		s.fail(err)
	} else {
		// Cancellation can win after fail records its cause but before
		// it releases the registration. Join that failure before retry.
		<-s.done
	}
	return nil, &messenger.OutcomeUnknownError{Cause: err}
}

// waitConfirmed gives a published result priority over both ways a wait
// can end. A concurrent Close waits for the first caller's result even
// after session teardown, so it supplies a nil ended channel.
func waitConfirmed(ctx context.Context, result, ended <-chan struct{}) bool {
	select {
	case <-result:
		return true
	case <-ended:
	case <-ctx.Done():
	}
	select {
	case <-result:
		return true
	default:
		return false
	}
}

func newService(c *client.Core, options Options) *Service {
	return &Service{
		c: c, options: options, key: serviceKey{options.Service, options.Daemon},
		configured: make(chan struct{}), periodWake: make(chan struct{}, 1),
		closeAck: make(chan struct{}), closeDone: make(chan struct{}), done: make(chan struct{}),
	}
}

func reserveService(c *client.Core, svc *Service) error {
	c.Mu.Lock()
	defer c.Mu.Unlock()
	if c.Closed {
		return messenger.ErrClosed
	}
	services := &registry(c).services
	if services.Get(svc.key) != nil {
		return ErrExists
	}
	if services.Len() >= MaxServices {
		return messenger.ErrLimitExceeded
	}
	services.Put(svc.key, svc)
	return nil
}

// startServiceWorkers admits the handle's binding watcher and beacon loop.
// The setup admission of dialService ends when the dial returns, so Close
// can publish shutdown and finish waiting between that return and this call.
// Admission therefore shares Close's critical section: either the workers are
// owned before Close begins to wait, or the client is already closed and no
// worker starts. In the second case nothing was queued for the MGR, so the
// open fails as a known local messenger.ErrClosed and the reserved identity is released.
func startServiceWorkers(c *client.Core, svc *Service) error {
	c.Mu.Lock()
	if c.Closed {
		c.Mu.Unlock()
		svc.fail(messenger.ErrClosed)
		return messenger.ErrClosed
	}
	c.WG.Add(2)
	c.Mu.Unlock()
	go svc.watchBinding()
	go svc.beaconLoop()
	return nil
}

func releaseService(c *client.Core, svc *Service) {
	c.Mu.Lock()
	registry(c).services.Release(svc.key, svc)
	c.Mu.Unlock()
}

// dialService opens a connection to the current active MGR for svc, bound
// to that MGR's name, GID, addresses and the client's authenticated identity.
func dialService(ctx context.Context, c *client.Core, svc *Service) error {
	return c.OpenManager(ctx, client.ManagerHooks{
		Bind:    func(s *messenger.Session, b client.ManagerBinding) { svc.s, svc.binding = s, b },
		Message: svc.onMessage, Close: svc.fail,
		BeforeWrite: func(b client.ManagerBinding) error { return c.ManagerBeforeWrite(nil, b) },
	})
}

// watchBinding fails the handle as soon as the active MGR identity or the
// client's authenticated identity differs from the bound one.
func (s *Service) watchBinding() {
	defer s.c.WG.Done()
	for {
		s.c.Mu.Lock()
		changed := s.c.Changed
		ok := s.c.Closed || s.binding.Matches(s.c.MgrMap, s.c.Auth.GlobalID)
		s.c.Mu.Unlock()
		if !ok {
			s.fail(control.ErrManagerChanged)
			return
		}
		select {
		case <-changed:
		case <-s.done:
			return
		case <-s.c.Ctx.Done():
			return
		}
	}
}

func (s *Service) onMessage(m message.Message) error {
	switch m.Type {
	case ceph.MgrConfigureMessage:
		cfg, err := mgr.DecodeMgrConfigure(m, s.c.Config.MaxFrameSize)
		if err != nil {
			return err
		}
		s.mu.Lock()
		s.configure = cfg.Configure()
		select {
		case <-s.configured:
		default:
			close(s.configured)
		}
		s.mu.Unlock()
		select {
		case s.periodWake <- struct{}{}:
		default:
		}
	case ceph.MgrCloseMessage:
		service, daemon, err := mgr.DecodeMgrClose(m, s.c.Config.MaxFrameSize)
		if err != nil {
			return err
		}
		if service == s.options.Service && daemon == s.options.Daemon {
			s.mu.Lock()
			select {
			case <-s.closeAck:
			default:
				close(s.closeAck)
			}
			s.mu.Unlock()
		}
	}
	return nil
}

// beaconLoop sends the empty service report at the period the MGR configured,
// as the native client does. A period of zero means no reports. Every
// configure push restarts the timer at the latest period (threshold-only
// changes included); a report admitted before the push may still be sent, so
// Configure is not a transport barrier. A disabled beacon is never enabled by
// reconfiguration.
func (s *Service) beaconLoop() {
	defer s.c.WG.Done()
	if s.options.DisableBeacon {
		return
	}
	var timer *time.Timer
	var tick <-chan time.Time
	stop := func() {
		if timer != nil {
			timer.Stop()
			timer, tick = nil, nil
		}
	}
	defer stop()
	for {
		select {
		case <-s.periodWake:
			stop()
			if period := s.Configure().StatsPeriod; period > 0 {
				timer = time.NewTimer(period)
				tick = timer.C
			}
		case <-tick:
			stop()
			report, err := mgr.MgrReport(s.options.Service, s.options.Daemon, nil, nil)
			if err == nil {
				err = s.queue(s.c.Ctx, report)
			}
			if err != nil {
				s.fail(err)
				return
			}
			if period := s.Configure().StatsPeriod; period > 0 {
				timer = time.NewTimer(period)
				tick = timer.C
			}
		case <-s.done:
			return
		case <-s.c.Ctx.Done():
			return
		}
	}
}

// queue enqueues one protocol message in order, unless the handle is closing
// or failed. ctx governs queue admission only.
func (s *Service) queue(ctx context.Context, m message.Message) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	closing, failure := s.closing, s.err
	s.mu.Unlock()
	if failure != nil {
		return fmt.Errorf("%w: %w", ErrServiceClosed, failure)
	}
	if closing {
		return ErrServiceClosed
	}
	return s.s.SendControl(ctx, m)
}

// PeerSupported returns this daemon's full Messenger feature mask from
// SERVER_IDENT. It includes bits outside the negotiated intersection and
// stays fixed for the lifetime of this handle.
func (s *Service) PeerSupported() uint64 { return s.s.PeerSupported() }

// Configure returns the latest statistics configuration pushed by the MGR.
func (s *Service) Configure() cephmgr.Configure {
	s.mu.Lock()
	defer s.mu.Unlock()
	cfg := s.configure
	cfg.Extension = append([]byte(nil), cfg.Extension...)
	return cfg
}

// UpdateMetadata queues replacement daemon metadata (MMgrUpdate). The MGR sends
// no reply: success means the message was queued, not that the MGR applied it,
// and a later session failure leaves that unknown.
func (s *Service) UpdateMetadata(ctx context.Context, metadata map[string]string) error {
	m, err := mgr.MgrUpdate(s.options.Service, s.options.Daemon, metadata)
	if err != nil {
		return err
	}
	return s.queue(ctx, m)
}

// Report supplies independent replacements for daemon and task status.
// For each field, nil preserves the previous value and an empty map clears
// it. Service.Report encodes the maps during the call and retains neither.
// The zero value sends a liveness beacon without changing either status.
type Report struct {
	Status, TaskStatus map[string]string
}

// Report queues one service report (MMgrReport) with optional daemon status and
// task status. A nil map keeps the MGR's previous value; a non-nil map replaces
// it. It is also a liveness beacon. As with UpdateMetadata, success only means
// the message was queued.
func (s *Service) Report(ctx context.Context, report Report) error {
	m, err := mgr.MgrReport(s.options.Service, s.options.Daemon, report.Status, report.TaskStatus)
	if err != nil {
		return err
	}
	return s.queue(ctx, m)
}

// Done is closed when the handle is closed or has failed.
func (s *Service) Done() <-chan struct{} { return s.done }

// Err returns the failure recorded before Close began. Otherwise it
// returns nil, even if Close returned ErrCloseUnconfirmed.
func (s *Service) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

func (s *Service) fail(err error) {
	s.mu.Lock()
	if s.closing && s.closeCause == nil {
		s.closeCause = err
	} else if s.err == nil && !s.closing {
		s.err = err
	}
	s.mu.Unlock()
	s.finish(err)
}

func (s *Service) finish(err error) {
	s.doneOnce.Do(func() {
		// A waiter can immediately reopen the same identity after Done.
		releaseService(s.c, s)
		close(s.done)
	})
	// Session.Fail is idempotent and calls back into fail synchronously, so it
	// must run outside the Once.
	if s.s != nil {
		s.s.Fail(err)
	}
}

// Close returns an existing handle failure without sending MMgrClose.
// Otherwise it sends MMgrClose and waits for the MGR's acknowledgement, then
// closes the connection. ctx bounds the wait. An available acknowledgement takes
// precedence over concurrent cancellation or session loss. Without one it
// still tears the connection down and returns ErrCloseUnconfirmed:
// the MGR may keep the daemon until its beacon grace.
//
// Close may be called concurrently and repeatedly. Only the first call can send
// MMgrClose. Every other call waits for that call's terminal result under its
// own context and then returns the same result, so an unconfirmed close is
// never reported as success; a caller whose context ends first gets
// ErrCloseUnconfirmed wrapping its own context error. A result already
// published by the first caller takes precedence over cancellation.
func (s *Service) Close(ctx context.Context) error {
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		if !waitConfirmed(ctx, s.closeDone, nil) {
			return fmt.Errorf("%w: %w", ErrCloseUnconfirmed, ctx.Err())
		}
		return s.closeErr
	}
	s.closing = true
	failed := s.err
	s.mu.Unlock()
	result := s.closeOnce(ctx, failed)
	s.mu.Lock()
	s.closeErr = result
	close(s.closeDone)
	s.mu.Unlock()
	return result
}

func (s *Service) closeOnce(ctx context.Context, failed error) error {
	if failed != nil {
		s.finish(ErrServiceClosed)
		return failed
	}
	closeMessage, err := mgr.MgrClose(s.options.Service, s.options.Daemon)
	if err == nil {
		err = s.s.SendControl(ctx, closeMessage)
	}
	if err == nil {
		err = s.waitCloseAck(ctx)
	}
	s.finish(ErrServiceClosed)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrCloseUnconfirmed, err)
	}
	return nil
}

func (s *Service) waitCloseAck(ctx context.Context) error {
	if waitConfirmed(ctx, s.closeAck, s.done) {
		return nil
	}
	s.mu.Lock()
	cause := s.closeCause
	s.mu.Unlock()
	if cause != nil {
		return fmt.Errorf("connection ended before the acknowledgement: %w", cause)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return errors.New("connection ended before the acknowledgement")
}

// serviceState holds the MGR service registrations of a client. Each owns a
// dedicated MGR connection, which binds the active MGR and fails on its own
// when the binding changes.
type serviceState struct {
	services client.Registry[serviceKey, *Service]
}

var serviceKind = client.NewKind[serviceState]("MGR service connections")

func registry(c *client.Core) *serviceState {
	return serviceKind.Of(c, func() (*serviceState, client.Hooks) {
		return &serviceState{}, client.Hooks{}
	})
}
