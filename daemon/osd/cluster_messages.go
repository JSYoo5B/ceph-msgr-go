package osd

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	osdclient "github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

var (
	// ErrClusterReplyDuplicate refuses a second reply to one request.
	ErrClusterReplyDuplicate = errors.New("ceph: OSD cluster request already answered")
	// ErrClusterNotRequest refuses a reply to a message that is not the
	// request the reply answers.
	ErrClusterNotRequest = errors.New("ceph: OSD cluster message is not that request")
)

func legacyBackfill(features uint64) bool {
	const mask = 1<<ceph.FeatureRecoveryReservation2 | 1<<ceph.FeatureServerJewel
	return features&mask != mask
}

// decodeOSDCluster decodes peering, replication, recovery, backfill and scrub
// messages before ACK (LosslessConfig.DecodeSession). Refusal ends the peer, wrapping
// message.ErrFrame. Other types are delivered raw (nil).
func decodeOSDCluster(limit uint32) func(*messenger.Link, messenger.LinkIdentity, message.Message) (any, error) {
	return func(_ *messenger.Link, id messenger.LinkIdentity, m message.Message) (v any, err error) {
		switch m.Type {
		case ceph.OSDMapMessage:
			if m.Version == 4 && m.CompatVersion == 3 {
				v, err = decodeOSDMapBatch(m, limit)
			}
		case ceph.OSDPGNotify2Message:
			v, err = decoded(osdproto.DecodeOSDPGNotify2(m, limit))
		case ceph.OSDPGQuery2Message:
			v, err = decoded(osdproto.DecodeOSDPGQuery2(m, limit))
		case ceph.OSDPGInfo2Message:
			v, err = decoded(osdproto.DecodeOSDPGInfo2(m, limit))
		case ceph.OSDPGLogMessage:
			v, err = decoded(osdproto.DecodeOSDPGLog(m, limit))
		case ceph.OSDScrubReserveMessage:
			v, err = decoded(osdproto.DecodeOSDScrubReserve(m, limit))
		case ceph.OSDRepScrubMessage:
			v, err = decoded(osdproto.DecodeOSDRepScrub(m, limit))
		case ceph.OSDRepScrubMapMessage:
			v, err = decoded(osdproto.DecodeOSDRepScrubMap(m, limit))
		case ceph.OSDPGPushReplyMessage:
			v, err = decoded(osdproto.DecodeOSDPGPushReply(m, limit))
		case ceph.OSDPGPullMessage:
			v, err = decoded(osdproto.DecodeOSDPGPull(m, limit))
		case ceph.OSDPGPushMessage:
			v, err = decoded(osdproto.DecodeOSDPGPush(m, limit))
		case ceph.OSDPGBackfillMessage:
			v, err = decoded(osdproto.DecodeOSDPGBackfill(m, limit))
		case ceph.OSDPGScanMessage:
			v, err = decoded(osdproto.DecodeOSDPGScan(m, limit))
		case ceph.OSDPGBackfillRemoveMessage:
			v, err = decoded(osdproto.DecodeOSDPGBackfillRemove(m, limit))
		case ceph.OSDPGRecoveryDeleteReplyMessage:
			v, err = decoded(osdproto.DecodeOSDPGRecoveryDeleteReply(m, limit))
		case ceph.OSDPGRecoveryDeleteMessage:
			v, err = decoded(osdproto.DecodeOSDPGRecoveryDelete(m, limit))
		case ceph.OSDBackfillReserveMessage:
			if (m.Version == 3) != legacyBackfill(id.Features) {
				err = fmt.Errorf("%w: MBackfillReserve %d/%d on a session with features %#x", cephosd.ErrOSDPeerVersion, m.Version, m.CompatVersion, id.Features)
				break
			}
			v, err = decoded(osdproto.DecodeOSDBackfillReserve(m, limit))
		case ceph.OSDRecoveryReserveMessage:
			v, err = decoded(osdproto.DecodeOSDRecoveryReserve(m, limit))
		case ceph.OSDPGTrimMessage:
			v, err = decoded(osdproto.DecodeOSDPGTrim(m, limit))
		case ceph.OSDPGLeaseMessage:
			v, err = decoded(osdproto.DecodeOSDPGLease(m, limit))
		case ceph.OSDPGLeaseAckMessage:
			v, err = decoded(osdproto.DecodeOSDPGLeaseAck(m, limit))
		case ceph.OSDPGRemoveMessage:
			v, err = decoded(osdproto.DecodeOSDPGRemove(m, limit))
		case ceph.OSDRepOpMessage:
			v, err = decoded(osdproto.DecodeOSDRepOp(m, limit))
		case ceph.OSDRepOpReplyMessage:
			v, err = decoded(osdproto.DecodeOSDRepOpReply(m, limit))
		case ceph.OSDPGPCTMessage:
			v, err = decoded(osdproto.DecodeOSDPGPCT(m, limit))
		case ceph.OSDPGUpdateLogMissingMessage:
			v, err = decoded(osdproto.DecodeOSDPGUpdateLogMissing(m, limit))
		case ceph.OSDPGUpdateLogMissingReplyMessage:
			v, err = decoded(osdproto.DecodeOSDPGUpdateLogMissingReply(m, limit))
		case ceph.OSDECSubOpWriteMessage:
			v, err = decoded(osdproto.DecodeOSDECSubOpWrite(m, limit))
		case ceph.OSDECSubOpWriteReplyMessage:
			v, err = decoded(osdproto.DecodeOSDECSubOpWriteReply(m, limit))
		case ceph.OSDECSubOpReadMessage:
			v, err = decoded(osdproto.DecodeOSDECSubOpRead(m, limit))
		case ceph.OSDECSubOpReadReplyMessage:
			v, err = decoded(osdproto.DecodeOSDECSubOpReadReply(m, limit))
		default:
			return nil, nil
		}
		if err != nil && !errors.Is(err, message.ErrFrame) {
			err = fmt.Errorf("%w: %w", message.ErrFrame, err)
		}
		return v, err
	}
}

func decoded[T any](v T, err error) (any, error) {
	if err != nil {
		return nil, err
	}
	return &v, nil
}

// ClusterMessage is one message a cluster peer delivered, in arrival
// order: the generation of the session it arrived in, its header, owned
// copies of its segments and, for a recognized message, exactly one decoded
// field (the others nil). Its decoded structures alias the segments. The
// reply helpers answer the request as Next received it: editing these
// fields, or a copy of the message, does not change the reply.
type ClusterMessage struct {
	OSDMap                                 *osdclient.MapBatch
	Generation                             uint64
	Sequence, Transaction                  uint64
	Type, Priority, Version, CompatVersion uint16
	Front, Middle, Data                    []byte

	Notify                *cephosd.OSDPGNotify2
	Query                 *cephosd.OSDPGQuery2
	Info                  *cephosd.OSDPGInfo2
	Log                   *cephosd.OSDPGLog
	ScrubReserve          *cephosd.OSDScrubReserve
	RepScrub              *cephosd.OSDRepScrub
	RepScrubMap           *cephosd.OSDRepScrubMap
	PushReply             *cephosd.OSDPGPushReply
	Pull                  *cephosd.OSDPGPull
	Push                  *cephosd.OSDPGPush
	Backfill              *cephosd.OSDPGBackfill
	Scan                  *cephosd.OSDPGScan
	BackfillRemove        *cephosd.OSDPGBackfillRemove
	RecoveryDeleteReply   *cephosd.OSDPGRecoveryDeleteReply
	RecoveryDelete        *cephosd.OSDPGRecoveryDelete
	BackfillReserve       *cephosd.OSDBackfillReserve
	RecoveryReserve       *cephosd.OSDRecoveryReserve
	Trim                  *cephosd.OSDPGTrim
	Lease                 *cephosd.OSDPGLease
	LeaseAck              *cephosd.OSDPGLeaseAck
	Remove                *cephosd.OSDPGRemove
	RepOp                 *cephosd.OSDRepOp
	RepOpReply            *cephosd.OSDRepOpReply
	PCT                   *cephosd.OSDPGPCT
	UpdateLogMissing      *cephosd.OSDPGUpdateLogMissing
	UpdateLogMissingReply *cephosd.OSDPGUpdateLogMissingReply
	ECWrite               *cephosd.OSDECSubOpWrite
	ECWriteReply          *cephosd.OSDECSubOpWriteReply
	ECRead                *cephosd.OSDECSubOpRead
	ECReadReply           *cephosd.OSDECSubOpReadReply

	reply *osdClusterReply
}

// osdClusterReply is a received request's reply state, shared by copies of
// its message. Next fixes the request's family, generation and correlation
// fields here on receipt: the reply helpers build from this snapshot, never
// from the message's exported fields, so editing or copying the message
// cannot retarget the reply. The snapshot holds only the fields a reply
// copies, all values (no aliased bytes).
type osdClusterReply struct {
	peer       *ClusterPeer
	generation uint64
	family     uint16
	request    osdClusterRequest
	mu         sync.Mutex
	// sending is set while a reply is admitted, answered once one queued.
	sending, answered bool
}

// osdClusterRequest is the correlation of a received request, the field of
// its family set (each with only the fields its reply copies).
type osdClusterRequest struct {
	repOp            cephosd.OSDRepOp
	updateLogMissing cephosd.OSDPGUpdateLogMissing
	query            cephosd.OSDPGQuery2
	lease            cephosd.OSDPGLease
	ecWrite          cephosd.OSDECSubOpWrite
	ecRead           cephosd.OSDECSubOpRead
}

// newOSDClusterReply snapshots the correlation of the request m carries
// as Next built it, nil when m is not a request.
func newOSDClusterReply(p *ClusterPeer, m *ClusterMessage) *osdClusterReply {
	h := &osdClusterReply{peer: p, generation: m.Generation, family: m.Type}
	r := &h.request
	switch {
	case m.RepOp != nil:
		o := m.RepOp
		r.repOp = cephosd.OSDRepOp{TID: o.TID, MinEpoch: o.MinEpoch, ReqID: o.ReqID, PG: o.PG, From: o.From}
	case m.UpdateLogMissing != nil:
		u := m.UpdateLogMissing
		r.updateLogMissing = cephosd.OSDPGUpdateLogMissing{MapEpoch: u.MapEpoch, PG: u.PG, From: u.From, RepTID: u.RepTID, MinEpoch: u.MinEpoch}
	case m.Query != nil:
		q := m.Query
		r.query = cephosd.OSDPGQuery2{PG: q.PG, Query: cephosd.PGQuery{Type: q.Query.Type, EpochSent: q.Query.EpochSent, To: q.Query.To, From: q.Query.From}}
	case m.Lease != nil:
		r.lease = cephosd.OSDPGLease{PG: m.Lease.PG}
	case m.ECWrite != nil:
		w := m.ECWrite
		r.ecWrite = cephosd.OSDECSubOpWrite{PG: w.PG, MinEpoch: w.MinEpoch, Op: cephosd.ECSubWrite{From: w.Op.From, TID: w.Op.TID}}
	case m.ECRead != nil:
		e := m.ECRead
		r.ecRead = cephosd.OSDECSubOpRead{PG: e.PG, MinEpoch: e.MinEpoch, Op: cephosd.ECSubRead{From: e.Op.From, TID: e.Op.TID}}
	default:
		return nil
	}
	return h
}

// Next returns the peer's oldest undelivered message. Messages accepted
// before the peer ended drain first; then Next returns an error wrapping
// ErrPeerExpired and the cause. ctx bounds only this wait; a canceled
// wait consumes nothing.
func (p *ClusterPeer) Next(ctx context.Context) (*ClusterMessage, error) {
	m, err := p.link.Next(ctx)
	if err != nil {
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			return nil, err
		}
		return nil, osdPeerExpired(err)
	}
	d := m.Message
	out := &ClusterMessage{
		Generation: m.Generation, Sequence: d.Sequence, Transaction: d.Transaction, Type: d.Type, Priority: d.Priority,
		Version: d.Version, CompatVersion: d.CompatVersion, Front: d.Front, Middle: d.Middle, Data: d.Data,
	}
	switch v := m.Decoded.(type) {
	case *osdclient.MapBatch:
		out.OSDMap = v
	case *cephosd.OSDPGNotify2:
		out.Notify = v
	case *cephosd.OSDPGQuery2:
		out.Query = v
	case *cephosd.OSDPGInfo2:
		out.Info = v
	case *cephosd.OSDPGLog:
		out.Log = v
	case *cephosd.OSDScrubReserve:
		out.ScrubReserve = v
	case *cephosd.OSDRepScrub:
		out.RepScrub = v
	case *cephosd.OSDRepScrubMap:
		out.RepScrubMap = v
	case *cephosd.OSDPGPushReply:
		out.PushReply = v
	case *cephosd.OSDPGPull:
		out.Pull = v
	case *cephosd.OSDPGPush:
		out.Push = v
	case *cephosd.OSDPGBackfill:
		out.Backfill = v
	case *cephosd.OSDPGScan:
		out.Scan = v
	case *cephosd.OSDPGBackfillRemove:
		out.BackfillRemove = v
	case *cephosd.OSDPGRecoveryDeleteReply:
		out.RecoveryDeleteReply = v
	case *cephosd.OSDPGRecoveryDelete:
		out.RecoveryDelete = v
	case *cephosd.OSDBackfillReserve:
		out.BackfillReserve = v
	case *cephosd.OSDRecoveryReserve:
		out.RecoveryReserve = v
	case *cephosd.OSDPGTrim:
		out.Trim = v
	case *cephosd.OSDPGLease:
		out.Lease = v
	case *cephosd.OSDPGLeaseAck:
		out.LeaseAck = v
	case *cephosd.OSDPGRemove:
		out.Remove = v
	case *cephosd.OSDRepOp:
		out.RepOp = v
	case *cephosd.OSDRepOpReply:
		out.RepOpReply = v
	case *cephosd.OSDPGPCT:
		out.PCT = v
	case *cephosd.OSDPGUpdateLogMissing:
		out.UpdateLogMissing = v
	case *cephosd.OSDPGUpdateLogMissingReply:
		out.UpdateLogMissingReply = v
	case *cephosd.OSDECSubOpWrite:
		out.ECWrite = v
	case *cephosd.OSDECSubOpWriteReply:
		out.ECWriteReply = v
	case *cephosd.OSDECSubOpRead:
		out.ECRead = v
	case *cephosd.OSDECSubOpReadReply:
		out.ECReadReply = v
	}
	out.reply = newOSDClusterReply(p, out)
	return out, nil
}

// ClusterOutbound is one message to send: exactly one field set. Raw
// is any other message, sent as given (the library assigns its sequence);
// the typed ones are encoded as the reference encoder writes them.
type ClusterOutbound struct {
	// MapShare carries maps encoded by the caller for ClusterIdentity.Features.
	// Send it before traffic requiring the new epoch on this generation.
	MapShare              *MapShare
	Notify                *cephosd.OSDPGNotify2
	Query                 *cephosd.OSDPGQuery2
	Info                  *cephosd.OSDPGInfo2
	Log                   *cephosd.OSDPGLog
	ScrubReserve          *cephosd.OSDScrubReserve
	RepScrub              *cephosd.OSDRepScrub
	RepScrubMap           *cephosd.OSDRepScrubMap
	PushReply             *cephosd.OSDPGPushReply
	Pull                  *cephosd.OSDPGPull
	Push                  *cephosd.OSDPGPush
	Backfill              *cephosd.OSDPGBackfill
	Scan                  *cephosd.OSDPGScan
	BackfillRemove        *cephosd.OSDPGBackfillRemove
	RecoveryDeleteReply   *cephosd.OSDPGRecoveryDeleteReply
	RecoveryDelete        *cephosd.OSDPGRecoveryDelete
	BackfillReserve       *cephosd.OSDBackfillReserve
	RecoveryReserve       *cephosd.OSDRecoveryReserve
	Trim                  *cephosd.OSDPGTrim
	Lease                 *cephosd.OSDPGLease
	LeaseAck              *cephosd.OSDPGLeaseAck
	Remove                *cephosd.OSDPGRemove
	RepOp                 *cephosd.OSDRepOp
	RepOpReply            *cephosd.OSDRepOpReply
	PCT                   *cephosd.OSDPGPCT
	UpdateLogMissing      *cephosd.OSDPGUpdateLogMissing
	UpdateLogMissingReply *cephosd.OSDPGUpdateLogMissingReply
	ECWrite               *cephosd.OSDECSubOpWrite
	ECWriteReply          *cephosd.OSDECSubOpWriteReply
	ECRead                *cephosd.OSDECSubOpRead
	ECReadReply           *cephosd.OSDECSubOpReadReply
	Raw                   *presence.OutboundMessage
}

// encode builds the message, refusing anything but exactly one field.
func (o ClusterOutbound) encode(features uint64, limit uint32) (message.Message, error) {
	var (
		m   message.Message
		err error
		n   int
	)
	pick := func(set bool, f func() (message.Message, error)) {
		if set {
			n++
			if n == 1 {
				m, err = f()
			}
		}
	}
	pick(o.MapShare != nil, func() (message.Message, error) { return o.MapShare.encode(features, limit) })
	pick(o.Notify != nil, func() (message.Message, error) { return osdproto.EncodeOSDPGNotify2(*o.Notify, limit) })
	pick(o.Query != nil, func() (message.Message, error) { return osdproto.EncodeOSDPGQuery2(*o.Query, limit) })
	pick(o.Info != nil, func() (message.Message, error) { return osdproto.EncodeOSDPGInfo2(*o.Info, limit) })
	pick(o.Log != nil, func() (message.Message, error) { return osdproto.EncodeOSDPGLog(*o.Log, limit) })
	pick(o.ScrubReserve != nil, func() (message.Message, error) { return osdproto.EncodeOSDScrubReserve(*o.ScrubReserve, limit) })
	pick(o.RepScrub != nil, func() (message.Message, error) { return osdproto.EncodeOSDRepScrub(*o.RepScrub, limit) })
	pick(o.RepScrubMap != nil, func() (message.Message, error) { return osdproto.EncodeOSDRepScrubMap(*o.RepScrubMap, limit) })
	pick(o.PushReply != nil, func() (message.Message, error) { return osdproto.EncodeOSDPGPushReply(*o.PushReply, limit) })
	pick(o.Pull != nil, func() (message.Message, error) { return osdproto.EncodeOSDPGPull(*o.Pull, limit) })
	pick(o.Push != nil, func() (message.Message, error) { return osdproto.EncodeOSDPGPush(*o.Push, limit) })
	pick(o.Backfill != nil, func() (message.Message, error) { return osdproto.EncodeOSDPGBackfill(*o.Backfill, limit) })
	pick(o.Scan != nil, func() (message.Message, error) { return osdproto.EncodeOSDPGScan(*o.Scan, limit) })
	pick(o.BackfillRemove != nil, func() (message.Message, error) { return osdproto.EncodeOSDPGBackfillRemove(*o.BackfillRemove, limit) })
	pick(o.RecoveryDeleteReply != nil, func() (message.Message, error) {
		return osdproto.EncodeOSDPGRecoveryDeleteReply(*o.RecoveryDeleteReply, limit)
	})
	pick(o.RecoveryDelete != nil, func() (message.Message, error) { return osdproto.EncodeOSDPGRecoveryDelete(*o.RecoveryDelete, limit) })
	pick(o.BackfillReserve != nil, func() (message.Message, error) { return osdproto.EncodeOSDBackfillReserve(*o.BackfillReserve, limit) })
	pick(o.RecoveryReserve != nil, func() (message.Message, error) { return osdproto.EncodeOSDRecoveryReserve(*o.RecoveryReserve, limit) })
	pick(o.Trim != nil, func() (message.Message, error) { return osdproto.EncodeOSDPGTrim(*o.Trim, limit) })
	pick(o.Lease != nil, func() (message.Message, error) { return osdproto.EncodeOSDPGLease(*o.Lease, limit) })
	pick(o.LeaseAck != nil, func() (message.Message, error) { return osdproto.EncodeOSDPGLeaseAck(*o.LeaseAck, limit) })
	pick(o.Remove != nil, func() (message.Message, error) { return osdproto.EncodeOSDPGRemove(*o.Remove, limit) })
	pick(o.RepOp != nil, func() (message.Message, error) { return osdproto.EncodeOSDRepOp(*o.RepOp, limit) })
	pick(o.RepOpReply != nil, func() (message.Message, error) { return osdproto.EncodeOSDRepOpReply(*o.RepOpReply, limit) })
	pick(o.PCT != nil, func() (message.Message, error) { return osdproto.EncodeOSDPGPCT(*o.PCT, limit) })
	pick(o.UpdateLogMissing != nil, func() (message.Message, error) {
		return osdproto.EncodeOSDPGUpdateLogMissing(*o.UpdateLogMissing, limit)
	})
	pick(o.UpdateLogMissingReply != nil, func() (message.Message, error) {
		return osdproto.EncodeOSDPGUpdateLogMissingReply(*o.UpdateLogMissingReply, limit)
	})
	pick(o.ECWrite != nil, func() (message.Message, error) { return osdproto.EncodeOSDECSubOpWrite(*o.ECWrite, limit) })
	pick(o.ECWriteReply != nil, func() (message.Message, error) { return osdproto.EncodeOSDECSubOpWriteReply(*o.ECWriteReply, limit) })
	pick(o.ECRead != nil, func() (message.Message, error) { return osdproto.EncodeOSDECSubOpRead(*o.ECRead, limit) })
	pick(o.ECReadReply != nil, func() (message.Message, error) { return osdproto.EncodeOSDECSubOpReadReply(*o.ECReadReply, limit) })
	pick(o.Raw != nil, func() (message.Message, error) {
		r := o.Raw
		return message.Message{Transaction: r.Transaction, Type: r.Type, Priority: r.Priority, Version: r.Version,
			CompatVersion: r.CompatVersion, Front: r.Front, Middle: r.Middle, Data: r.Data}, nil
	})
	if n != 1 {
		return message.Message{}, fmt.Errorf("%w: an outbound OSD cluster message needs exactly one field, %d set", cephosd.ErrOSDPeerContent, n)
	}
	return m, err
}

// Send encodes m and queues it for the session of generation. Content the
// reference encoder would not write (cephosd.ErrOSDPeerContent), a frame over
// MaxFrameSize (messenger.ErrLimitExceeded), a stale generation (messenger.ErrStaleGeneration),
// a full queue or a closed peer refuse it before any write, wrapping
// messenger.ErrNotSent. ctx bounds only that decision.
func (p *ClusterPeer) Send(ctx context.Context, generation uint64, m ClusterOutbound) (presence.Send, error) {
	features := p.Identity().Features
	if m.BackfillReserve != nil {
		slot := *m.BackfillReserve
		slot.Legacy = legacyBackfill(features)
		m.BackfillReserve = &slot
	}
	data, err := m.encode(features, p.cluster.options.MaxFrameSize)
	if err != nil {
		return nil, daemon.NotSent(err)
	}
	return p.send(ctx, generation, data)
}

func (p *ClusterPeer) send(ctx context.Context, generation uint64, data message.Message) (presence.Send, error) {
	o, err := p.link.Send(ctx, generation, data)
	if err != nil {
		return nil, err
	}
	return o, nil
}

// answer sends one reply to the request m was received as, in the
// generation it arrived in, once: a refusal before any write leaves the
// request open, a queued reply closes it. family is the request type the
// helper answers; ok, when set, further restricts the request (a query's
// type). Both are checked against the receipt snapshot.
func (m *ClusterMessage) answer(ctx context.Context, family uint16, ok func(*osdClusterRequest) bool, build func(r *osdClusterRequest, limit uint32) (message.Message, error)) (presence.Send, error) {
	h := m.reply
	if h == nil || h.family != family || ok != nil && !ok(&h.request) {
		return nil, daemon.NotSent(ErrClusterNotRequest)
	}
	h.mu.Lock()
	if h.sending || h.answered {
		h.mu.Unlock()
		return nil, daemon.NotSent(ErrClusterReplyDuplicate)
	}
	h.sending = true
	h.mu.Unlock()
	s, err := func() (presence.Send, error) {
		data, err := build(&h.request, h.peer.cluster.options.MaxFrameSize)
		if err != nil {
			return nil, daemon.NotSent(err)
		}
		return h.peer.send(ctx, h.generation, data)
	}()
	h.mu.Lock()
	h.sending, h.answered = false, err == nil
	h.mu.Unlock()
	return s, err
}

// The reply helpers below take the request's correlation (header TID,
// request ID, PG, shards, epochs, query type) as Next received it, in the
// generation it arrived in: editing the message's exported fields, or
// replacing its decoded pointers, changes neither what a reply answers nor
// its generation.

// RepOpResponse supplies the replica fields for ClusterMessage.ReplyRepOp.
// The received request supplies correlation.
type RepOpResponse struct {
	From               ceph.PGShard
	Result             int32
	MapEpoch           uint32
	AckType            uint8
	LastCompleteOnDisk ceph.EVersion
}

// ReplyRepOp answers a MOSDRepOp with the MOSDRepOpReply its constructor
// builds (cephosd.OSDRepOp.Reply): the header TID, request ID and PG (the primary's
// shard) come from the request. The caller supplies From, Result, MapEpoch,
// AckType and LastCompleteOnDisk. A stock primary counts
// the write committed on a reply with cephosd.OSDFlagOnDisk.
func (m *ClusterMessage) ReplyRepOp(ctx context.Context, response RepOpResponse) (presence.Send, error) {
	return m.answer(ctx, ceph.OSDRepOpMessage, nil, func(r *osdClusterRequest, limit uint32) (message.Message, error) {
		return osdproto.EncodeOSDRepOpReply(r.repOp.Reply(response.From, response.Result, response.MapEpoch, response.AckType, response.LastCompleteOnDisk), limit)
	})
}

// ReplyUpdateLogMissing answers a MOSDPGUpdateLogMissing as
// PrimaryLogPG::do_update_log_missing does (cephosd.OSDPGUpdateLogMissing.Reply).
func (m *ClusterMessage) ReplyUpdateLogMissing(ctx context.Context, from int8, lastCompleteOnDisk ceph.EVersion) (presence.Send, error) {
	return m.answer(ctx, ceph.OSDPGUpdateLogMissingMessage, nil, func(r *osdClusterRequest, limit uint32) (message.Message, error) {
		return osdproto.EncodeOSDPGUpdateLogMissingReply(r.updateLogMissing.Reply(from, lastCompleteOnDisk), limit)
	})
}

// QueryNotifyResponse supplies the replica fields for ClusterMessage.ReplyQueryNotify.
// The received request supplies correlation. Byte slices are borrowed during encoding.
type QueryNotifyResponse struct {
	EpochSent     uint32
	Info          []byte
	PastIntervals []byte
	PGFeatures    uint64
}

// ReplyQueryNotify answers an INFO query of a MOSDPGQuery2 with the
// MOSDPGNotify2 a stock replica sends (PeeringState::fulfill_info and
// fulfill_query in ceph/ceph/blob/v20.2.4/src/osd/PeeringState.cc): the PG
// with the querier's shard, To and From swapped from the query and
// QueryEpoch its epoch_sent. EpochSent (the replica's map epoch), Info (a
// complete pg_info_t), PastIntervals and PGFeatures are the consumer's.
func (m *ClusterMessage) ReplyQueryNotify(ctx context.Context, response QueryNotifyResponse) (presence.Send, error) {
	ok := func(r *osdClusterRequest) bool { return r.query.Query.Type == cephosd.PGQueryInfo }
	return m.answer(ctx, ceph.OSDPGQuery2Message, ok, func(r *osdClusterRequest, limit uint32) (message.Message, error) {
		q := r.query
		return osdproto.EncodeOSDPGNotify2(cephosd.OSDPGNotify2{PG: cephosd.SPGID{PG: q.PG.PG, Shard: q.Query.From}, Notify: cephosd.PGNotify{
			QueryEpoch: q.Query.EpochSent, EpochSent: response.EpochSent, Info: response.Info, To: q.Query.From, From: q.Query.To,
			PastIntervals: response.PastIntervals, PGFeatures: response.PGFeatures,
		}}, limit)
	})
}

// QueryLogResponse supplies the replica fields for ClusterMessage.ReplyQueryLog.
// The received request supplies correlation. Byte slices are borrowed during encoding.
type QueryLogResponse struct {
	Epoch         uint32
	Info          []byte
	Log           []byte
	Missing       []byte
	PastIntervals []byte
}

// ReplyQueryLog answers a LOG or FULLLOG query of a MOSDPGQuery2 with the
// MOSDPGLog a stock replica sends (PeeringState::fulfill_log): To and From
// swapped from the query and QueryEpoch its epoch_sent. Epoch, Info,
// Log, Missing and PastIntervals (complete raw structures) are the
// consumer's.
func (m *ClusterMessage) ReplyQueryLog(ctx context.Context, response QueryLogResponse) (presence.Send, error) {
	ok := func(r *osdClusterRequest) bool {
		return r.query.Query.Type == cephosd.PGQueryLog || r.query.Query.Type == cephosd.PGQueryFullLog
	}
	return m.answer(ctx, ceph.OSDPGQuery2Message, ok, func(r *osdClusterRequest, limit uint32) (message.Message, error) {
		q := r.query
		return osdproto.EncodeOSDPGLog(cephosd.OSDPGLog{Epoch: response.Epoch, QueryEpoch: q.Query.EpochSent, Info: response.Info, Log: response.Log, Missing: response.Missing,
			PastIntervals: response.PastIntervals, To: q.Query.From, From: q.Query.To}, limit)
	})
}

// AckLease answers a MOSDPGLease with the MOSDPGLeaseAck a stock replica
// sends (PeeringState::proc_lease): the lease's pg_t with primaryShard (the
// primary's shard, which MOSDPGLease does not carry: -1 for a replicated
// pool), the consumer's epoch and ack.
func (m *ClusterMessage) AckLease(ctx context.Context, epoch uint32, primaryShard int8, ack cephosd.PGLeaseAck) (presence.Send, error) {
	return m.answer(ctx, ceph.OSDPGLeaseMessage, nil, func(r *osdClusterRequest, limit uint32) (message.Message, error) {
		return osdproto.EncodeOSDPGLeaseAck(cephosd.OSDPGLeaseAck{Epoch: epoch, PG: cephosd.SPGID{PG: r.lease.PG.PG, Shard: primaryShard}, LeaseAck: ack}, limit)
	})
}

// ReplyECWrite answers a MOSDECSubOpWrite with the primary's shard
// (Op.From.Shard), the request's MinEpoch and the sub-operation TID.
// The consumer supplies from, mapEpoch and the rest of reply. The request's
// MinEpoch agrees with the stock replica's get_interval_start_epoch() when
// both peers are in the same PG interval (Ceph v20.2.4 src/osd/ECBackend.cc).
func (m *ClusterMessage) ReplyECWrite(ctx context.Context, from ceph.PGShard, mapEpoch uint32, reply cephosd.ECSubWriteReply) (presence.Send, error) {
	return m.answer(ctx, ceph.OSDECSubOpWriteMessage, nil, func(r *osdClusterRequest, limit uint32) (message.Message, error) {
		w := r.ecWrite
		reply.From, reply.TID = from, w.Op.TID
		return osdproto.EncodeOSDECSubOpWriteReply(cephosd.OSDECSubOpWriteReply{PG: cephosd.SPGID{PG: w.PG.PG, Shard: w.Op.From.Shard},
			MapEpoch: mapEpoch, MinEpoch: w.MinEpoch, Op: reply}, limit)
	})
}

// ReplyECRead answers a MOSDECSubOpRead with the primary's shard,
// the request's MinEpoch and the sub-operation TID. The consumer supplies
// from, mapEpoch, reply (including its version) and data (the buffers of a
// reply of version 2 or 3). The stock replica uses get_interval_start_epoch(), which
// agrees with MinEpoch within the same PG interval (Ceph v20.2.4
// src/osd/ECBackend.cc).
func (m *ClusterMessage) ReplyECRead(ctx context.Context, from ceph.PGShard, mapEpoch uint32, reply cephosd.ECSubReadReply, data []byte) (presence.Send, error) {
	return m.answer(ctx, ceph.OSDECSubOpReadMessage, nil, func(r *osdClusterRequest, limit uint32) (message.Message, error) {
		e := r.ecRead
		reply.From, reply.TID = from, e.Op.TID
		return osdproto.EncodeOSDECSubOpReadReply(cephosd.OSDECSubOpReadReply{PG: cephosd.SPGID{PG: e.PG.PG, Shard: e.Op.From.Shard},
			MapEpoch: mapEpoch, MinEpoch: e.MinEpoch, Op: reply, Data: data}, limit)
	})
}

// PGLogSPG is the PG a stock receiver files l under: the pg_t of l.Info with
// the shard l.To (MOSDPGLog::get_spg). It refuses an Info that is not one
// complete pg_info_t.
func PGLogSPG(l cephosd.OSDPGLog) (cephosd.SPGID, error) { return osdproto.PGLogSPG(l) }
