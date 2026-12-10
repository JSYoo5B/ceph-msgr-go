package cephmsgr

import (
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"slices"
	"time"

	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
)

func (s *MDSSession) pushEventLocked(event MDSSessionEvent) error {
	if len(s.events) >= s.maxEvents {
		return ErrMDSSessionOverflow
	}
	s.events = append(s.events, event)
	return nil
}

// dispatch runs on the transport read loop and never blocks. An error fails
// the MDS transport (and with it the session as Lost).
func (s *MDSSession) dispatch(update mdsproto.ClientSession, received time.Time) error {
	s.mu.Lock()
	if s.state.terminal() {
		s.mu.Unlock()
		return fmt.Errorf("%w: MDS session message after terminal state", message.ErrFrame)
	}
	s.arrival++
	event := MDSSessionEvent{Arrival: s.arrival, Type: ceph.ClientSessionMessage, Op: update.Op, Sequence: update.Sequence, MaxCaps: update.MaxCaps, MaxLeases: update.MaxLeases,
		Flags: update.Flags, Metadata: update.Metadata, SupportedFeatures: update.SupportedFeatures, Received: received}
	var terminal MDSSessionState
	var cause error
	renew := false
	var err error
	switch update.Op {
	case mdsproto.SessionOpen:
		info := MDSSessionOpenInfo{Sequence: update.Sequence, SupportedFeatures: update.SupportedFeatures, MetricFlags: update.MetricFlags,
			Flags: update.Flags, Metadata: update.Metadata, CapAuths: publicCapAuths(update.CapAuths)}
		if s.push == 0 && update.Sequence != 0 {
			s.push = update.Sequence
		}
		if s.state == MDSSessionOpening {
			s.open = info
			s.state = MDSSessionOpen
			renew = true
		} else {
			// Native clients refresh MDS features from a later OPEN.
			s.open.SupportedFeatures, s.open.MetricFlags = info.SupportedFeatures, info.MetricFlags
			err = s.pushEventLocked(event)
		}
	case mdsproto.SessionClose:
		terminal, cause = MDSSessionClosed, ErrMDSSessionClosed
		if s.reconnectFrom != 0 && s.state == MDSSessionOpening {
			cause = fmt.Errorf("%w: %w", ErrMDSSessionReconnectDenied, ErrMDSSessionClosed)
		}
	case mdsproto.SessionReject:
		reason := update.Metadata["error_string"]
		terminal, cause = MDSSessionRejected, &MDSSessionRejectedError{Reason: reason, Flags: update.Flags, Blocklisted: update.Flags&mdsproto.SessionFlagBlocklisted != 0, Metadata: update.Metadata}
	case mdsproto.SessionRenewCaps:
		if s.state == MDSSessionOpening {
			err = fmt.Errorf("%w: MDS RENEWCAPS before OPEN", message.ErrFrame)
			break
		}
		if sent, ok := s.renewSent[update.Sequence]; ok {
			for seq := range s.renewSent {
				if seq <= update.Sequence {
					delete(s.renewSent, seq)
				}
			}
			s.renewal = MDSSessionRenewal{Sequence: update.Sequence, Requested: sent, Confirmed: received}
			if s.state == MDSSessionStale && update.Sequence == s.renewSeq {
				s.state = MDSSessionOpen
			}
		} else if update.Sequence == 0 || update.Sequence > s.renewSeq {
			err = fmt.Errorf("%w: MDS RENEWCAPS for an unsent sequence", message.ErrFrame)
		}
	case mdsproto.SessionStale:
		if s.state == MDSSessionOpening {
			err = fmt.Errorf("%w: MDS STALE before OPEN", message.ErrFrame)
			break
		}
		if s.state == MDSSessionOpen {
			s.state = MDSSessionStale
		}
		renew = true
		err = s.pushEventLocked(event)
	case mdsproto.SessionRecallState, mdsproto.SessionFlushMessage:
		if s.state == MDSSessionOpening {
			err = fmt.Errorf("%w: MDS session control before OPEN", message.ErrFrame)
			break
		}
		err = s.pushEventLocked(event)
	case mdsproto.SessionForceReadOnly:
		s.readOnly = true
		err = s.pushEventLocked(event)
	default:
		err = fmt.Errorf("%w: unexpected MDS session operation %d", message.ErrFrame, update.Op)
	}
	if err == nil && terminal == 0 {
		// Wake Next/Renew/WaitOpen waiters for queued events or renewals.
		s.setStateLocked(s.state)
	}
	s.mu.Unlock()
	if err != nil {
		return err
	}
	if terminal != 0 {
		// CLOSE and REJECT are confirmed by the MDS; nothing stays unresolved.
		s.finish(terminal, cause, false)
		return nil
	}
	if renew {
		s.triggerRenewal()
	}
	return nil
}

func publicCapAuths(in []mdsproto.CapAuth) []MDSCapAuth {
	out := make([]MDSCapAuth, len(in))
	for i, a := range in {
		out[i] = MDSCapAuth{UID: a.UID, GIDs: slices.Clone(a.GIDs), Path: a.Path, FilesystemName: a.FilesystemName, RootSquash: a.RootSquash, Readable: a.Readable, Writeable: a.Writeable}
	}
	return out
}

// dispatchMDSMessage routes one non-reply MDS message. MClientSession is
// always implemented; replies, forwards and counted pushes only with
// EnableCephFS. Anything else fails the transport as unsupported.
func (m *MDSConnection) dispatchMDSMessage(msg message.Message) error {
	if msg.Type == ceph.ClientReclaimReplyMessage {
		decoded, err := mdsproto.DecodeReclaimReply(msg, m.client.options.MaxFrameSize)
		if err != nil {
			return fmt.Errorf("%w: invalid MDS reclaim reply: %w", message.ErrFrame, err)
		}
		m.client.core.Mu.Lock()
		s := m.cephfs
		m.client.core.Mu.Unlock()
		if s == nil {
			return fmt.Errorf("%w: MDS reclaim reply without a local session", message.ErrFrame)
		}
		s.deliverReclaim(decoded)
		return nil
	}
	if msg.Type != ceph.ClientSessionMessage {
		return m.dispatchCephFS(msg)
	}
	c := m.client
	decoded, err := mdsproto.DecodeClientSession(msg, c.options.MaxFrameSize)
	if err != nil {
		return fmt.Errorf("%w: invalid MDS session message: %w", message.ErrFrame, err)
	}
	c.core.Mu.Lock()
	s := m.cephfs
	c.core.Mu.Unlock()
	if s == nil {
		return fmt.Errorf("%w: MDS session message without a local session", message.ErrFrame)
	}
	return s.dispatch(decoded, time.Now())
}

// dispatchCephFS routes replies, forwards and counted pushes (EnableCephFS).
func (m *MDSConnection) dispatchCephFS(msg message.Message) error {
	c := m.client
	cephfs := c.options.EnableCephFS
	switch msg.Type {
	case ceph.ClientReplyMessage, ceph.ClientRequestForwardMessage:
	case ceph.ClientCapsMessage, ceph.ClientLeaseMessage, ceph.ClientSnapMessage, ceph.ClientQuotaMessage:
	default:
		cephfs = false
	}
	if !cephfs {
		return fmt.Errorf("%w: unsupported MDS message %d", transport.ErrFeatures, msg.Type)
	}
	c.core.Mu.Lock()
	s := m.cephfs
	c.core.Mu.Unlock()
	if s == nil {
		return fmt.Errorf("%w: CephFS message without a local session", message.ErrFrame)
	}
	received := time.Now()
	if msg.Type == ceph.ClientReplyMessage || msg.Type == ceph.ClientRequestForwardMessage {
		s.mu.Lock()
		err := s.dispatchReplyLocked(msg, received)
		if err == nil {
			s.setStateLocked(s.state)
		}
		s.mu.Unlock()
		return err
	}
	event, err := decodePush(msg, c.options.MaxFrameSize)
	if err != nil {
		return err
	}
	event.Received = received
	s.mu.Lock()
	if s.state.terminal() || s.state == MDSSessionOpening {
		s.mu.Unlock()
		return fmt.Errorf("%w: MDS push outside an open session", message.ErrFrame)
	}
	if s.push == ^uint64(0) {
		s.mu.Unlock()
		return fmt.Errorf("%w: MDS push sequence exhausted", message.ErrFrame)
	}
	// Every capability, lease, snapshot and quota push is counted by the MDS
	// (send_message_client_counted) and by the native client (got_mds_push).
	s.push++
	s.arrival++
	event.Arrival = s.arrival
	closing := s.state == MDSSessionClosing
	err = s.pushEventLocked(event)
	if err == nil {
		s.setStateLocked(s.state)
	}
	s.mu.Unlock()
	if err != nil {
		return err
	}
	if closing {
		select {
		case s.closeNow <- struct{}{}:
		default:
		}
	}
	return nil
}
