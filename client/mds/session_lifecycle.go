package mds

import (
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"time"

	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
)

// OpenSession sends one REQUEST_OPEN on this connection and waits for OPEN.
// An explicit REJECT returns *SessionRejectedError and a server CLOSE
// returns ErrSessionClosed; both leave no session. An OPEN observed before returning wins a concurrent cancellation.
// When ctx ends after the
// request was queued, OpenSession returns the still-opening session with a
// messenger.OutcomeUnknownError: the MDS may open it later. Keep waiting with WaitOpen
// or end it with Close. Transport loss while awaiting OPEN returns no
// session and a messenger.OutcomeUnknownError wrapping the cause. This
// client refuses the unresolved MDS address with ErrSessionActive for the
// lifetime of the control.Client, even after reconnecting to a new address.
// To open a fresh session at the old address, dial a new control.Client.
func (m *Connection) OpenSession(ctx context.Context, options SessionOptions) (*Session, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c := m.client
	if err := validateSessionOptions(&options); err != nil {
		return nil, err
	}
	if uint32(len(options.Metadata)) > mdsproto.MaxSessionMetadata {
		return nil, fmt.Errorf("ceph: MDS session metadata entry count: %w", messenger.ErrLimitExceeded)
	}
	features := c.mdsClientFeatures()
	if options.EnableMetrics {
		if !c.options.EnableCephFS {
			return nil, ErrCephFSDisabled
		}
		if m.target.Rank != 0 {
			return nil, errors.New("ceph: client metrics require rank zero")
		}
		features = mdsproto.WithMetrics(features)
	}
	request := mdsproto.EncodeRequestOpen(options.Metadata, features)
	if request.FrameSize() > uint64(c.options.MaxFrameSize) {
		return nil, fmt.Errorf("ceph: MDS session metadata exceeds frame limit: %w", messenger.ErrLimitExceeded)
	}
	return m.beginSession(ctx, options, []message.Message{request}, options.Metadata["uuid"], 0, nil)
}

func validateSessionOptions(options *SessionOptions) error {
	if options.RenewInterval <= 0 {
		return errors.New("ceph: MDS session requires a positive RenewInterval")
	}
	if options.MaxEvents == 0 {
		const defaultMaxEvents = 64
		options.MaxEvents = defaultMaxEvents
	}
	if options.MaxEvents < 1 || options.MaxEvents > 4096 {
		return errors.New("ceph: MDS session MaxEvents must be between 1 and 4096")
	}
	return nil
}

// beginSession admits one session on m, queues its opening messages
// (REQUEST_OPEN, or the MClientReconnect sequence) and waits for OPEN.
func (m *Connection) beginSession(ctx context.Context, options SessionOptions, messages []message.Message, uuid string, reconnectFrom uint64, prepare func(*Session) error) (*Session, error) {
	c := m.client
	c.core.Mu.Lock()
	if c.core.Closed || m.closed || m.ctx.Err() != nil {
		c.core.Mu.Unlock()
		return nil, messenger.ErrClosed
	}
	s := m.session
	if err := s.Err(); err != nil {
		c.core.Mu.Unlock()
		return nil, err
	}
	if c.core.Auth.GlobalID != m.globalID {
		c.core.Mu.Unlock()
		return nil, ErrIdentityChanged
	}
	if m.cephfs != nil {
		c.core.Mu.Unlock()
		return nil, ErrSessionExists
	}
	if c.mdsConns().unresolved[m.address] {
		c.core.Mu.Unlock()
		return nil, ErrSessionActive
	}
	if c.mdsConns().sessionGeneration == ^uint64(0) {
		c.core.Mu.Unlock()
		return nil, errors.New("ceph: MDS session generations exhausted")
	}
	c.mdsConns().sessionGeneration++
	session := &Session{conn: m, metrics: options.EnableMetrics, generation: c.mdsConns().sessionGeneration, renewInterval: options.RenewInterval, maxEvents: options.MaxEvents,
		renewNow: make(chan struct{}, 1), closeNow: make(chan struct{}, 1), done: make(chan struct{}), state: SessionOpening,
		changed: make(chan struct{}), renewSent: make(map[uint64]time.Time), reconnectFrom: reconnectFrom, uuid: uuid}
	m.cephfs = session
	c.core.Mu.Unlock()
	if prepare != nil {
		// Resubmitted requests precede the opening messages, as natively.
		if err := prepare(session); err != nil {
			session.mu.Lock()
			queued := session.queued
			session.mu.Unlock()
			session.finish(SessionLost, err)
			if queued {
				return nil, &messenger.OutcomeUnknownError{Cause: err}
			}
			return nil, err
		}
	}
	// Admission only: after success each queued message is ordered before
	// every later message even if ctx ends.
	for _, msg := range messages {
		err := session.admitOpening(func() error { return s.SendControl(ctx, msg) })
		if err == nil {
			continue
		}
		// After the first message the MDS may hold a partial session.
		session.mu.Lock()
		queued := session.queued
		session.mu.Unlock()
		session.finish(SessionLost, err)
		// A peer refusal can win the race with admission of a later
		// fragment. ReconnectSession handles any earlier cap flushes.
		if status := session.Status(); status.State == SessionClosed || status.State == SessionRejected {
			return nil, status.Err
		}
		if queued {
			return nil, &messenger.OutcomeUnknownError{Cause: err}
		}
		if s.Err() != nil {
			return nil, err
		}
		return nil, client.TargetError(m.ctx, err)
	}
	go session.renewLoop()
	if _, err := session.WaitOpen(ctx); err != nil {
		status := session.Status()
		if status.State == SessionLost {
			return nil, &messenger.OutcomeUnknownError{Cause: status.Err}
		}
		// OPEN may have arrived after WaitOpen selected ctx.Done.
		// A live session past Opening has already confirmed admission.
		if !status.State.terminal() && status.State != SessionOpening {
			return session, nil
		}
		if status.State == SessionOpening {
			return session, &messenger.OutcomeUnknownError{Cause: err}
		}
		return nil, err
	}
	return session, nil
}

// Close sends REQUEST_CLOSE (with the current push sequence) once and waits
// for the MDS CLOSE, a terminal transport failure or ctx. It returns nil after
// a confirmed CLOSE or REJECT. A ctx error leaves the session Closing; Close
// can be called again to keep waiting. If the transport ends first, the remote
// session is unconfirmed: the error wraps ErrSessionActive and this client
// refuses further connections to that MDS address. Server::handle_client_session drops a REQUEST_CLOSE whose sequence is behind the
// push sequence without replying, so a counted push that arrives while the
// CLOSE waits for writer admission makes the session send a fresh CLOSE with
// the current sequence, as Client::got_mds_push does. If admission of
// that resend times out, the session keeps retrying while Closing.
func (s *Session) Close(ctx context.Context) error {
	if err := s.lockRequestAdmission(ctx); err != nil {
		return s.closeResult(err)
	}
	s.mu.Lock()
	send := !s.state.terminal() && !s.closeSent
	if send {
		s.closeSent = true
	}
	seq := s.push
	s.mu.Unlock()
	if send {
		msg, err := mdsproto.EncodeSessionControl(cephmds.SessionRequestClose, seq)
		if err != nil {
			s.unlockRequestAdmission()
			return err
		}
		if err := s.conn.session.SendControl(ctx, msg); err != nil {
			s.mu.Lock()
			if !s.state.terminal() {
				s.closeSent = false
			}
			s.mu.Unlock()
			s.unlockRequestAdmission()
			return s.closeResult(err)
		}
		s.mu.Lock()
		retry := false
		if !s.state.terminal() {
			s.setStateLocked(SessionClosing)
			// A counted push may arrive while the selected CLOSE waits for
			// queue admission. Its handler still saw Open and could not
			// trigger closeNow; the MDS drops our old sequence unanswered.
			retry = s.push != seq
		}
		s.mu.Unlock()
		if retry {
			s.triggerClose()
		}
	}
	s.unlockRequestAdmission()
	for {
		s.mu.Lock()
		state, err, changed := s.state, s.err, s.changed
		s.mu.Unlock()
		if state.terminal() {
			return s.closeResult(err)
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// lockRequestAdmission orders request registration/transmission against Close.
// The reader and terminal resolver use only mu and can make progress while
// SendControl is blocked. Each waiter keeps its own cancellation boundary.
func (s *Session) lockRequestAdmission(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	if s.requestAdmission == nil {
		s.requestAdmission = make(chan struct{}, 1)
	}
	gate := s.requestAdmission
	s.mu.Unlock()
	select {
	case gate <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-s.done:
		return s.Err()
	}
}

func (s *Session) unlockRequestAdmission() { <-s.requestAdmission }

func (s *Session) closeResult(cause error) error {
	s.mu.Lock()
	state := s.state
	s.mu.Unlock()
	switch state {
	case SessionClosed, SessionRejected:
		return nil
	case SessionLost:
		return fmt.Errorf("%w: %w", ErrSessionActive, s.Err())
	}
	return cause
}

func (s *Session) setStateLocked(state SessionState) {
	s.state = state
	close(s.changed)
	s.changed = make(chan struct{})
}

// finish publishes a terminal state once and releases the connection's
// session slot. Check admission under the same lock as retirement so loss
// cannot race a stale snapshot. The caller holds neither mutex.
func (s *Session) finish(state SessionState, err error) {
	m := s.conn
	c := m.client
	// Match the client-before-session lock order used for admission. Retire
	// the slot and record uncertainty before publishing any terminal signal.
	c.core.Mu.Lock()
	defer c.core.Mu.Unlock()
	s.mu.Lock()
	if s.state.terminal() {
		s.mu.Unlock()
		return
	}
	if m.cephfs == s {
		m.cephfs = nil
	}
	if state == SessionLost && (s.queued || s.admitting) {
		if c.mdsConns().unresolved == nil {
			c.mdsConns().unresolved = make(map[ceph.Address]bool)
		}
		c.mdsConns().unresolved[m.address] = true
	}
	s.err = err
	s.setStateLocked(state)
	s.renewSent = nil
	s.failRequestsLocked(err)
	close(s.done)
	s.mu.Unlock()
}

// lost is called when the owning transport ends. A session whose
// REQUEST_OPEN was queued may exist remotely and becomes unresolved.
func (s *Session) lost(cause error) {
	s.finish(SessionLost, cause)
}

// mdsTransportEnded marks a live CephFS session as lost when its transport
// ends; called from the Session close callback.
func (m *Connection) mdsTransportEnded(cause error) {
	c := m.client
	c.core.Mu.Lock()
	s := m.cephfs
	c.core.Mu.Unlock()
	if s != nil {
		s.lost(cause)
	}
}

// A transport loss during admission cannot distinguish a queued write
// from a writer still waiting for space. Keep that address unresolved.
func (s *Session) admitOpening(send func() error) error {
	s.mu.Lock()
	if s.state.terminal() {
		err := s.err
		s.mu.Unlock()
		return err
	}
	s.admitting = true
	s.mu.Unlock()
	err := send()
	s.mu.Lock()
	s.admitting = false
	s.queued = s.queued || err == nil
	s.mu.Unlock()
	return err
}
