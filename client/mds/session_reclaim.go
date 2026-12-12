package mds

import (
	"context"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
)

// Reclaim asks the MDS to evict the session whose client metadata uuid is
// uuid and blocklist its address, then answer (MClientReclaim with
// CEPH_RECLAIM_RESET, as Client::start_reclaim sends it). The target must
// belong to the same CephX identity (the MDS answers EPERM otherwise) and this
// session must not use that uuid itself. The MDS must advertise
// RECLAIM_CLIENT. One reclaim may be pending per session. ctx bounds only the
// local wait; after the message is sent a cancelled wait or session end
// returns an messenger.OutcomeUnknownError because the target may already be evicted.
func (s *Session) Reclaim(ctx context.Context, uuid string) (cephmds.ReclaimReply, error) {
	if err := ctx.Err(); err != nil {
		return cephmds.ReclaimReply{}, err
	}
	message, err := mdsproto.EncodeReclaim(uuid, mdsproto.ReclaimReset)
	if err != nil {
		return cephmds.ReclaimReply{}, err
	}
	s.mu.Lock()
	state, terminal, features := s.state, s.err, s.open.SupportedFeatures
	switch {
	case state.terminal():
		s.mu.Unlock()
		return cephmds.ReclaimReply{}, terminal
	case state == SessionOpening:
		s.mu.Unlock()
		return cephmds.ReclaimReply{}, errors.New("ceph: MDS session is not open")
	case !mdsproto.FeatureBitsetHas(features, ceph.CephFSFeatureReclaimClient):
		s.mu.Unlock()
		return cephmds.ReclaimReply{}, ErrReclaimUnsupported
	case uuid == s.uuid:
		s.mu.Unlock()
		return cephmds.ReclaimReply{}, ErrReclaimSelf
	case s.reclaim != nil:
		s.mu.Unlock()
		return cephmds.ReclaimReply{}, ErrReclaimPending
	case s.reclaimUncertain:
		s.mu.Unlock()
		return cephmds.ReclaimReply{}, ErrReclaimUncertain
	}
	wait := make(chan cephmds.ReclaimReply, 1)
	s.reclaim = wait
	s.mu.Unlock()
	clear := func(abandoned bool) {
		s.mu.Lock()
		if s.reclaim == wait {
			s.reclaim = nil
			if abandoned {
				s.reclaimUncertain = true
			}
		}
		s.mu.Unlock()
	}
	if err := s.conn.session.SendControl(ctx, message); err != nil {
		clear(false)
		return cephmds.ReclaimReply{}, err
	}
	select {
	case reply := <-wait:
		return reply, nil
	case <-s.done:
		clear(true)
		select {
		case reply := <-wait:
			return reply, nil
		default:
		}
		return cephmds.ReclaimReply{}, &messenger.OutcomeUnknownError{Cause: s.Err()}
	case <-ctx.Done():
		clear(true)
		select {
		case reply := <-wait:
			return reply, nil
		default:
		}
		return cephmds.ReclaimReply{}, &messenger.OutcomeUnknownError{Cause: ctx.Err()}
	}
}

// FinishReclaim sends MClientReclaim with only FLAG_FINISH, as
// Client::finish_reclaim does after a successful reclaim. The MDS sends no
// answer and, after a RESET reclaim, has nothing left to finish. ctx governs
// write admission only.
func (s *Session) FinishReclaim(ctx context.Context) error {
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
		return errors.New("ceph: MDS session is not open")
	}
	if !mdsproto.FeatureBitsetHas(features, ceph.CephFSFeatureReclaimClient) {
		return ErrReclaimUnsupported
	}
	message, err := mdsproto.EncodeReclaim("", mdsproto.ReclaimFinish)
	if err != nil {
		return err
	}
	return s.conn.session.SendControl(ctx, message)
}

// deliverReclaim hands a reply to the pending Reclaim. A reply with no waiter
// is a late answer to an abandoned wait and is ignored.
func (s *Session) deliverReclaim(reply cephmds.ReclaimReply) {
	s.mu.Lock()
	wait := s.reclaim
	s.reclaim = nil
	s.mu.Unlock()
	if wait != nil {
		wait <- reply
	}
}
