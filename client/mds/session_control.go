package mds

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"

	"context"
	"errors"
	"maps"
	"slices"
	"time"

	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
)

// Renew sends one REQUEST_RENEWCAPS and waits for a RENEWCAPS reply with the
// same or a later sequence. ctx bounds only the local wait.
func (s *Session) Renew(ctx context.Context) (SessionRenewal, error) {
	if err := ctx.Err(); err != nil {
		return SessionRenewal{}, err
	}
	seq, err := s.sendRenewal(ctx)
	if err != nil {
		return SessionRenewal{}, err
	}
	for {
		s.mu.Lock()
		renewal, state, terminal, changed := s.renewal, s.state, s.err, s.changed
		s.mu.Unlock()
		if renewal.Sequence >= seq {
			return renewal, nil
		}
		if state.terminal() {
			return SessionRenewal{}, terminal
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return SessionRenewal{}, ctx.Err()
		}
	}
}

// FlushJournal asks the MDS to flush its journal now (REQUEST_FLUSH_MDLOG,
// as native Client::flush_mdlog does) so pending unsafe requests become safe
// sooner. The MDS sends no answer; safe replies remain the only completion
// signal. ctx governs write admission only.
func (s *Session) FlushJournal(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	state, err, features := s.state, s.err, s.open.SupportedFeatures
	s.mu.Unlock()
	if state.terminal() {
		return err
	}
	if state == SessionOpening {
		return ErrSessionNotOpen
	}
	// Native clients send this only to MDSs advertising LUMINOUS (bit 7).
	if !mdsproto.FeatureBitsetHas(features, ceph.CephFSFeatureLuminous) {
		return ErrRequestFeatures
	}
	message, err := mdsproto.EncodeSessionControl(mdsproto.SessionRequestFlushMDLog, 0)
	if err != nil {
		return err
	}
	return s.conn.session.SendControl(ctx, message)
}

// AcknowledgeFlush sends FLUSHMSG_ACK for a FLUSHMSG event's sequence. The
// library never acknowledges a flush on the caller's behalf. ctx governs only
// write admission; success is not proof that the MDS processed the ack.
func (s *Session) AcknowledgeFlush(ctx context.Context, seq uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	state, err := s.state, s.err
	s.mu.Unlock()
	if state.terminal() {
		return err
	}
	if state == SessionOpening {
		return ErrSessionNotOpen
	}
	message, err := mdsproto.EncodeSessionControl(mdsproto.SessionFlushMessageAck, seq)
	if err != nil {
		return err
	}
	return s.conn.session.SendControl(ctx, message)
}

func (s *Session) sendRenewal(ctx context.Context) (uint64, error) {
	s.mu.Lock()
	if s.state.terminal() {
		err := s.err
		s.mu.Unlock()
		return 0, err
	}
	if s.state == SessionOpening {
		s.mu.Unlock()
		return 0, ErrSessionNotOpen
	}
	if s.renewSeq == ^uint64(0) {
		s.mu.Unlock()
		return 0, errors.New("ceph: MDS session renewal sequences exhausted")
	}
	s.renewSeq++
	seq := s.renewSeq
	s.renewSent[seq] = time.Now()
	// Bound outstanding renewals: a reply covers every older sequence.
	if len(s.renewSent) > 64 {
		delete(s.renewSent, slices.Min(slices.Collect(maps.Keys(s.renewSent))))
	}
	s.mu.Unlock()
	message, err := mdsproto.EncodeSessionControl(cephmds.SessionRequestRenewCaps, seq)
	if err != nil {
		return 0, err
	}
	if err := s.conn.session.SendControl(ctx, message); err != nil {
		return 0, err
	}
	return seq, nil
}

func (s *Session) renewLoop() {
	ticker := time.NewTicker(s.renewInterval)
	defer ticker.Stop()
	for {
		select {
		case <-s.done:
			return
		case <-ticker.C:
		case <-s.renewNow:
		case <-s.closeNow:
			s.retryClose()
			continue
		}
		s.mu.Lock()
		state := s.state
		s.mu.Unlock()
		if state != SessionOpen && state != SessionStale {
			continue
		}
		ctx, cancel := context.WithTimeout(s.conn.ctx, s.renewInterval)
		_, err := s.sendRenewal(ctx)
		cancel()
		if err != nil && s.conn.session.Err() != nil {
			return
		}
	}
}

func (s *Session) triggerRenewal() {
	select {
	case s.renewNow <- struct{}{}:
	default:
	}
}

func (s *Session) triggerClose() {
	select {
	case s.closeNow <- struct{}{}:
	default:
	}
}

// A counted push made the previous CLOSE stale. The MDS drops it without
// replying, so a local admission timeout must not consume the last signal.
func (s *Session) retryClose() {
	s.mu.Lock()
	state, seq := s.state, s.push
	s.mu.Unlock()
	if state != SessionClosing {
		return
	}
	msg, err := mdsproto.EncodeSessionControl(cephmds.SessionRequestClose, seq)
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(s.conn.ctx, s.renewInterval)
	defer cancel()
	if err := s.conn.session.SendControl(ctx, msg); errors.Is(err, context.DeadlineExceeded) && s.conn.ctx.Err() == nil && s.conn.session.Err() == nil {
		s.triggerClose()
	}
}
