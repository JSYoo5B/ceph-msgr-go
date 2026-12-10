package cephmsgr

import (
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"slices"

	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
)

// Capability, lease, snapshot-realm and quota wire messages. The caller owns
// every capability and cache decision: the library delivers MDS pushes as
// session events and sends client messages only when asked.
type (
	MDSCaps    = mdsproto.Caps
	MDSCapPeer = mdsproto.CapPeer
	MDSCapItem = mdsproto.CapItem
	MDSLease   = mdsproto.Lease
	MDSSnap    = mdsproto.Snap
	MDSQuota   = mdsproto.Quota
)

const (
	MDSCapOpGrant        = mdsproto.CapOpGrant
	MDSCapOpRevoke       = mdsproto.CapOpRevoke
	MDSCapOpTrunc        = mdsproto.CapOpTrunc
	MDSCapOpExport       = mdsproto.CapOpExport
	MDSCapOpImport       = mdsproto.CapOpImport
	MDSCapOpUpdate       = mdsproto.CapOpUpdate
	MDSCapOpDrop         = mdsproto.CapOpDrop
	MDSCapOpFlush        = mdsproto.CapOpFlush
	MDSCapOpFlushAck     = mdsproto.CapOpFlushAck
	MDSCapOpFlushSnap    = mdsproto.CapOpFlushSnap
	MDSCapOpFlushSnapAck = mdsproto.CapOpFlushSnapAck
	MDSCapOpRelease      = mdsproto.CapOpRelease
	MDSCapOpRenew        = mdsproto.CapOpRenew

	MDSLeaseRevoke  = mdsproto.LeaseRevoke
	MDSLeaseRelease = mdsproto.LeaseRelease
	MDSLeaseRenew   = mdsproto.LeaseRenew

	MDSSnapOpUpdate  = mdsproto.SnapOpUpdate
	MDSSnapOpCreate  = mdsproto.SnapOpCreate
	MDSSnapOpDestroy = mdsproto.SnapOpDestroy
	MDSSnapOpSplit   = mdsproto.SnapOpSplit
)

// sendable reports whether the session can carry a client CephFS message.
func (s *MDSSession) sendable() error {
	if !s.conn.client.options.EnableCephFS {
		return ErrCephFSDisabled
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state.terminal() {
		return s.err
	}
	if s.state == MDSSessionOpening {
		return errors.New("ceph: MDS session is not open")
	}
	return nil
}

func (s *MDSSession) sendMessage(ctx context.Context, message message.Message) error {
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
// RELEASE or RENEW) in the current v12 layout. flushTID is the caller's flush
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
func (s *MDSSession) SendCaps(ctx context.Context, caps MDSCaps, flushTID uint64) error {
	message, err := encodeMDSCaps(caps, flushTID, s.conn.client.options.MaxFrameSize)
	if err != nil {
		return err
	}
	return s.sendMessage(ctx, message)
}

// mdsCapsFrameBytes includes the message header and every variable-length
// field before allocating the encoded front or cloning the xattr middle.
// The encoder supplies the fixed v12 size rather than maintaining a
// second copy of that layout here.
func mdsCapsFrameBytes(caps MDSCaps) uint64 {
	base := mdsproto.EncodeCaps(MDSCaps{}, 0)
	return uint64(41+len(base.Front)) + uint64(len(caps.SnapTrace)) + uint64(len(caps.Xattrs)) +
		uint64(len(caps.Flock)) + uint64(len(caps.InlineData)) + uint64(len(caps.Layout.PoolNamespace)) +
		uint64(len(caps.FscryptAuth)) + uint64(len(caps.FscryptFile))
}

func encodeMDSCaps(caps MDSCaps, flushTID uint64, limit uint32) (message.Message, error) {
	switch caps.Op {
	case mdsproto.CapOpUpdate, mdsproto.CapOpDrop, mdsproto.CapOpFlush, mdsproto.CapOpFlushSnap, mdsproto.CapOpRelease, mdsproto.CapOpRenew:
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
func (s *MDSSession) ReleaseCaps(ctx context.Context, items []MDSCapItem, osdEpochBarrier uint32) error {
	msg, err := mdsproto.EncodeCapRelease(slices.Clone(items), osdEpochBarrier)
	if err != nil {
		return fmt.Errorf("ceph: MDS capability release: %w", messenger.ErrLimitExceeded)
	}
	return s.sendMessage(ctx, msg)
}

// SendLease sends a client MClientLease (RELEASE or RENEW).
func (s *MDSSession) SendLease(ctx context.Context, lease MDSLease) error {
	if lease.Action != mdsproto.LeaseRelease && lease.Action != mdsproto.LeaseRenew {
		return fmt.Errorf("ceph: MDS lease action %d is not a client action", lease.Action)
	}
	return s.sendMessage(ctx, mdsproto.EncodeLease(lease))
}

// decodePush decodes one counted MDS push into an event. Only server-side
// operations are accepted.
func decodePush(msg message.Message, limit uint32) (MDSSessionEvent, error) {
	event := MDSSessionEvent{Type: msg.Type, Transaction: msg.Transaction}
	var err error
	switch msg.Type {
	case ceph.ClientCapsMessage:
		var caps mdsproto.Caps
		caps, err = mdsproto.DecodeCaps(msg, limit)
		switch caps.Op {
		case mdsproto.CapOpGrant, mdsproto.CapOpRevoke, mdsproto.CapOpTrunc, mdsproto.CapOpExport, mdsproto.CapOpImport, mdsproto.CapOpFlushAck, mdsproto.CapOpFlushSnapAck:
		default:
			if err == nil {
				err = fmt.Errorf("client capability operation %d from MDS", caps.Op)
			}
		}
		event.Caps = &caps
	case ceph.ClientLeaseMessage:
		var lease mdsproto.Lease
		lease, err = mdsproto.DecodeLease(msg, limit)
		if err == nil && lease.Action != mdsproto.LeaseRevoke && lease.Action != mdsproto.LeaseRenew {
			err = fmt.Errorf("client lease action %d from MDS", lease.Action)
		}
		event.Lease = &lease
	case ceph.ClientSnapMessage:
		var snap mdsproto.Snap
		snap, err = mdsproto.DecodeSnap(msg, limit)
		event.Snap = &snap
	case ceph.ClientQuotaMessage:
		var quota mdsproto.Quota
		quota, err = mdsproto.DecodeQuota(msg, limit)
		event.Quota = &quota
	default:
		return event, fmt.Errorf("%w: unsupported MDS message %d", transport.ErrFeatures, msg.Type)
	}
	if err != nil {
		return MDSSessionEvent{}, fmt.Errorf("%w: invalid MDS push: %w", message.ErrFrame, err)
	}
	return event, nil
}
