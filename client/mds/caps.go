package mds

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
)

// sendable reports whether the session can carry a client CephFS message.
func (s *Session) sendable() error {
	if !s.conn.client.options.EnableCephFS {
		return ErrCephFSDisabled
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state.terminal() {
		return s.err
	}
	if s.state == SessionOpening {
		return ErrSessionNotOpen
	}
	return nil
}

func (s *Session) sendMessage(ctx context.Context, message message.Message) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.sendable(); err != nil {
		return err
	}
	if uint64(len(message.Front))+uint64(len(message.Middle))+41 > uint64(s.conn.client.options.MaxFrameSize) {
		return fmt.Errorf("ceph: MDS message exceeds frame limit: %w", messenger.ErrLimitExceeded)
	}
	return s.conn.session.SendControl(ctx, message)
}

// SendCaps sends one client MClientCaps (UPDATE, DROP, FLUSH, FLUSHSNAP,
// RELEASE or RENEW) in v12 or, with SubvolumeID or after a v13 push, v13. flushTID is the caller's flush
// transaction for a dirty UPDATE, FLUSH or FLUSHSNAP, echoed in the MDS
// FLUSH_ACK or FLUSHSNAP_ACK event. ctx
// governs write admission only; success is not proof of MDS processing.
//
// The outcome has two classes. A non-nil error is returned only before the
// message enters the session's ordered writer (invalid operation, frame
// limit, cancelled ctx, a closed, rejected or Lost session, or an ended
// transport): this session never transmits that message, so the caller may
// send the same flush TID again later. A nil return means the message was
// admitted. It may already be on the wire, retransmitted by Messenger resume
// or dropped with the session, and the MDS may or may not have applied it;
// only a correlated ACK resolves that uncertainty. The library never resends
// an admitted or refused message on another session by itself.
//
// FscryptAuth and FscryptFile need Reef. On a Quincy cluster or MDS SendCaps
// refuses them with ceph.ErrRelease, because that MDS would ignore them. Until
// the first OPEN arrives it refuses them with ErrSessionNotOpen, also on a
// session that is closing.
func (s *Session) SendCaps(ctx context.Context, caps cephmds.Caps, flushTID uint64) error {
	if err := s.checkFscrypt(capsUseFscrypt(caps)); err != nil {
		return err
	}
	s.mu.Lock()
	extended := s.extendedCaps
	s.mu.Unlock()
	if extended && caps.SubvolumeID == nil {
		caps.SubvolumeID = new(uint64)
	}
	message, err := encodeMDSCaps(caps, flushTID, s.conn.client.options.MaxFrameSize)
	if err != nil {
		return err
	}
	return s.sendMessage(ctx, message)
}

// capsUseFscrypt reports whether an MDS without fscrypt fields would lose a part
// of caps. Empty fields say nothing that it could ignore.
func capsUseFscrypt(caps cephmds.Caps) bool {
	return len(caps.FscryptAuth) != 0 || len(caps.FscryptFile) != 0
}

// checkFscrypt refuses a message that uses fscrypt fields if the MDS would skip
// them without an error. The decoders of v17.2.8 stop before them, and its SETATTR
// ignores the mask bits that select them. The OPEN also identifies an MDS that
// is not upgraded yet while the MONs already are. Before that OPEN the MDS is
// unknown, so the fields are refused with ErrSessionNotOpen even if the session
// could carry the message by the time it is sent.
func (s *Session) checkFscrypt(used bool) error {
	if !used {
		return nil
	}
	s.mu.Lock()
	opened, refused, cause := s.opened, s.noFscrypt, s.err
	s.mu.Unlock()
	if !opened {
		return cmp.Or(cause, ErrSessionNotOpen)
	}
	if refused || s.conn.client.owner.Snapshot().Monitor.MinimumRelease < 18 {
		return fmt.Errorf("%w: CephFS fscrypt fields require Reef or later", ceph.ErrRelease)
	}
	return nil
}

// mdsCapsFrameBytes includes the message header and every variable-length
// field before allocating the encoded front or cloning the xattr middle.
// The encoder supplies the fixed header and trailer size rather than maintaining a
// second copy of that layout here.
func mdsCapsFrameBytes(caps cephmds.Caps) uint64 {
	base := mdsproto.EncodeCaps(cephmds.Caps{SubvolumeID: caps.SubvolumeID}, 0)
	return uint64(41+len(base.Front)) + uint64(len(caps.SnapTrace)) + uint64(len(caps.Xattrs)) +
		uint64(len(caps.Flock)) + uint64(len(caps.InlineData)) + uint64(len(caps.Layout.PoolNamespace)) +
		uint64(len(caps.FscryptAuth)) + uint64(len(caps.FscryptFile))
}

func encodeMDSCaps(caps cephmds.Caps, flushTID uint64, limit uint32) (message.Message, error) {
	switch caps.Op {
	case cephmds.CapOpUpdate, cephmds.CapOpDrop, cephmds.CapOpFlush, cephmds.CapOpFlushSnap, cephmds.CapOpRelease, cephmds.CapOpRenew:
	default:
		return message.Message{}, fmt.Errorf("ceph: MDS capability operation %d is not a client operation", caps.Op)
	}
	if mdsCapsFrameBytes(caps) > uint64(limit) {
		return message.Message{}, fmt.Errorf("ceph: MDS capability message exceeds frame limit: %w", messenger.ErrLimitExceeded)
	}
	// EncodeCaps copies front fields and clones the middle; queued messages
	// therefore retain no caller-owned byte slices.
	return mdsproto.EncodeCaps(caps, flushTID), nil
}

// ReleaseCaps sends one MClientCapRelease batch. osdEpochBarrier is the
// caller's OSD map barrier for the released capabilities.
func (s *Session) ReleaseCaps(ctx context.Context, items []cephmds.CapItem, osdEpochBarrier uint32) error {
	msg, err := mdsproto.EncodeCapRelease(slices.Clone(items), osdEpochBarrier)
	if err != nil {
		return fmt.Errorf("ceph: MDS capability release: %w", messenger.ErrLimitExceeded)
	}
	return s.sendMessage(ctx, msg)
}

// SendLease sends a client MClientLease (RELEASE or RENEW).
func (s *Session) SendLease(ctx context.Context, lease cephmds.Lease) error {
	if lease.Action != cephmds.LeaseRelease && lease.Action != cephmds.LeaseRenew {
		return fmt.Errorf("ceph: MDS lease action %d is not a client action", lease.Action)
	}
	return s.sendMessage(ctx, mdsproto.EncodeLease(lease))
}

// decodePush decodes one counted MDS push into an event. Only server-side
// operations are accepted.
func decodePush(msg message.Message, limit uint32) (SessionEvent, error) {
	event := SessionEvent{Type: msg.Type, Transaction: msg.Transaction}
	var err error
	switch msg.Type {
	case ceph.ClientCapsMessage:
		var caps cephmds.Caps
		caps, err = mdsproto.DecodeCaps(msg, limit)
		switch caps.Op {
		case cephmds.CapOpGrant, cephmds.CapOpRevoke, cephmds.CapOpTrunc, cephmds.CapOpExport, cephmds.CapOpImport, cephmds.CapOpFlushAck, cephmds.CapOpFlushSnapAck:
		default:
			if err == nil {
				err = fmt.Errorf("client capability operation %d from MDS", caps.Op)
			}
		}
		event.Caps = &caps
	case ceph.ClientLeaseMessage:
		var lease cephmds.Lease
		lease, err = mdsproto.DecodeLease(msg, limit)
		if err == nil && lease.Action != cephmds.LeaseRevoke && lease.Action != cephmds.LeaseRenew {
			err = fmt.Errorf("client lease action %d from MDS", lease.Action)
		}
		event.Lease = &lease
	case ceph.ClientSnapMessage:
		var snap cephmds.Snap
		snap, err = mdsproto.DecodeSnap(msg, limit)
		event.Snap = &snap
	case ceph.ClientQuotaMessage:
		var quota cephmds.Quota
		quota, err = mdsproto.DecodeQuota(msg, limit)
		event.Quota = &quota
	default:
		return event, fmt.Errorf("%w: unsupported MDS message %d", ceph.ErrFeatures, msg.Type)
	}
	if err != nil {
		return SessionEvent{}, fmt.Errorf("%w: invalid MDS push: %w", message.ErrFrame, err)
	}
	return event, nil
}
