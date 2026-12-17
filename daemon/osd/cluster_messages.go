package osd

import (
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"sync"

	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// Message types of the part-2 messages.
const (
	// PGNotify2Message selects the pgnotify2message on the OSD peer session.
	PGNotify2Message = ceph.OSDPGNotify2Message
	// PGQuery2Message selects the pgquery2message on the OSD peer session.
	PGQuery2Message = ceph.OSDPGQuery2Message
	// PGInfo2Message selects the pginfo2message on the OSD peer session.
	PGInfo2Message = ceph.OSDPGInfo2Message
	// PGLogMessage selects the pglog message on the OSD peer session.
	PGLogMessage = ceph.OSDPGLogMessage
	// PGTrimMessage selects the pgtrim message on the OSD peer session.
	PGTrimMessage = ceph.OSDPGTrimMessage
	// PGLeaseMessage selects the pglease message on the OSD peer session.
	PGLeaseMessage = ceph.OSDPGLeaseMessage
	// PGLeaseAckMessage selects the pglease ack message on the OSD peer session.
	PGLeaseAckMessage = ceph.OSDPGLeaseAckMessage
	// PGRemoveMessage selects the pgremove message on the OSD peer session.
	PGRemoveMessage = ceph.OSDPGRemoveMessage
	// RepOpMessage selects the rep op message on the OSD peer session.
	RepOpMessage = ceph.OSDRepOpMessage
	// RepOpReplyMessage selects the rep op reply message on the OSD peer session.
	RepOpReplyMessage = ceph.OSDRepOpReplyMessage
	// PGPCTMessage selects the pgpctmessage on the OSD peer session.
	PGPCTMessage = ceph.OSDPGPCTMessage
	// PGUpdateLogMissingMessage selects the pgupdate log missing message on the OSD peer session.
	PGUpdateLogMissingMessage = ceph.OSDPGUpdateLogMissingMessage
	// PGUpdateLogMissingReplyMessage selects the pgupdate log missing reply message on the OSD peer session.
	PGUpdateLogMissingReplyMessage = ceph.OSDPGUpdateLogMissingReplyMessage
	// ECSubOpWriteMessage selects the ecsub op write message on the OSD peer session.
	ECSubOpWriteMessage = ceph.OSDECSubOpWriteMessage
	// ECSubOpWriteReplyMessage selects the ecsub op write reply message on the OSD peer session.
	ECSubOpWriteReplyMessage = ceph.OSDECSubOpWriteReplyMessage
	// ECSubOpReadMessage selects the ecsub op read message on the OSD peer session.
	ECSubOpReadMessage = ceph.OSDECSubOpReadMessage
	// ECSubOpReadReplyMessage selects the ecsub op read reply message on the OSD peer session.
	ECSubOpReadReplyMessage = ceph.OSDECSubOpReadReplyMessage
)

var (
	// ErrClusterReplyDuplicate refuses a second reply to one request.
	ErrClusterReplyDuplicate = errors.New("ceph: OSD cluster request already answered")
	// ErrClusterNotRequest refuses a reply to a message that is not the
	// request the reply answers.
	ErrClusterNotRequest = errors.New("ceph: OSD cluster message is not that request")
)

// decodeOSDCluster decodes each part-2 message on receipt, before it is
// acknowledged (LosslessConfig.Decode): a refusal ends the peer, wrapping
// ErrMalformedMessage. Other types are delivered raw (nil).
func decodeOSDCluster(limit uint32) func(message.Message) (any, error) {
	return func(m message.Message) (v any, err error) {
		switch m.Type {
		case ceph.OSDPGNotify2Message:
			v, err = decoded(osdproto.DecodeOSDPGNotify2(m, limit))
		case ceph.OSDPGQuery2Message:
			v, err = decoded(osdproto.DecodeOSDPGQuery2(m, limit))
		case ceph.OSDPGInfo2Message:
			v, err = decoded(osdproto.DecodeOSDPGInfo2(m, limit))
		case ceph.OSDPGLogMessage:
			v, err = decoded(osdproto.DecodeOSDPGLog(m, limit))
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
// copies of its segments and, for a part-2 message, exactly one decoded
// field (the others nil). Its decoded structures alias the segments. The
// reply helpers answer the request as Next received it: editing these
// fields, or a copy of the message, does not change the reply.
type ClusterMessage struct {
	Generation                             uint64
	Sequence, Transaction                  uint64
	Type, Priority, Version, CompatVersion uint16
	Front, Middle, Data                    []byte

	Notify                *cephosd.OSDPGNotify2
	Query                 *cephosd.OSDPGQuery2
	Info                  *cephosd.OSDPGInfo2
	Log                   *cephosd.OSDPGLog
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
	case *cephosd.OSDPGNotify2:
		out.Notify = v
	case *cephosd.OSDPGQuery2:
		out.Query = v
	case *cephosd.OSDPGInfo2:
		out.Info = v
	case *cephosd.OSDPGLog:
		out.Log = v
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
// the typed ones are encoded as the pinned encoder writes them.
type ClusterOutbound struct {
	Notify                *cephosd.OSDPGNotify2
	Query                 *cephosd.OSDPGQuery2
	Info                  *cephosd.OSDPGInfo2
	Log                   *cephosd.OSDPGLog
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
func (o ClusterOutbound) encode(limit uint32) (message.Message, error) {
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
	pick(o.Notify != nil, func() (message.Message, error) { return osdproto.EncodeOSDPGNotify2(*o.Notify, limit) })
	pick(o.Query != nil, func() (message.Message, error) { return osdproto.EncodeOSDPGQuery2(*o.Query, limit) })
	pick(o.Info != nil, func() (message.Message, error) { return osdproto.EncodeOSDPGInfo2(*o.Info, limit) })
	pick(o.Log != nil, func() (message.Message, error) { return osdproto.EncodeOSDPGLog(*o.Log, limit) })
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

// ClusterSendState is a send's outcome so far.
type ClusterSendState uint8

const (
	// ClusterSendQueued: not yet written.
	ClusterSendQueued = ClusterSendState(messenger.SendQueued)
	// ClusterSendWritten: written at least once, not acknowledged.
	ClusterSendWritten = ClusterSendState(messenger.SendWritten)
	// ClusterSendAcknowledged: a msgr2 ACK of the peer covered it (final).
	ClusterSendAcknowledged = ClusterSendState(messenger.SendAcknowledged)
	// ClusterSendNotSent: discarded before any write (final).
	ClusterSendNotSent = ClusterSendState(messenger.SendNotSent)
	// ClusterSendUncertain: written, then discarded unacknowledged by a
	// full session reset or Close (final).
	ClusterSendUncertain = ClusterSendState(messenger.SendUncertain)
)

// ClusterSend tracks one queued message. WrittenIn reports the generations
// in which it was written. AcknowledgedIn reports the generation that
// acknowledged it, which does not establish processing or persistence.
type ClusterSend struct {
	outbound *messenger.Outbound
}

// Generation is the session generation the message was sent for.
func (s *ClusterSend) Generation() uint64 { return s.outbound.Generation() }

// State returns the outcome so far and, once final and not acknowledged,
// its cause.
func (s *ClusterSend) State() (ClusterSendState, error) {
	state, err := s.outbound.State()
	return ClusterSendState(state), err
}

// Done is closed once the outcome is final.
func (s *ClusterSend) Done() <-chan struct{} { return s.outbound.Done() }

// Result returns nil once acknowledged, an error wrapping messenger.ErrNotSent when
// discarded before any write, or an *messenger.OutcomeUnknownError when written and
// then discarded. ctx bounds only this wait.
func (s *ClusterSend) Result(ctx context.Context) error { return s.outbound.Result(ctx) }

// WrittenIn returns the generations the message was written in, in order,
// at most 32; more counts later ones. A write in a generation other than
// AcknowledgedIn stays uncertain: that session's peer instance may have
// received it.
func (s *ClusterSend) WrittenIn() (generations []uint64, more uint64) {
	return s.outbound.WrittenIn()
}

// AcknowledgedIn is the generation whose peer acknowledged the message,
// zero unless the outcome is ClusterSendAcknowledged.
func (s *ClusterSend) AcknowledgedIn() uint64 { return s.outbound.AcknowledgedIn() }

// Send encodes m and queues it for the session of generation. Content the
// pinned encoder would not write (cephosd.ErrOSDPeerContent), a frame over
// MaxFrameSize (messenger.ErrLimitExceeded), a stale generation (presence.ErrStaleGeneration),
// a full queue or a closed peer refuse it before any write, wrapping
// messenger.ErrNotSent. ctx bounds only that decision.
func (p *ClusterPeer) Send(ctx context.Context, generation uint64, m ClusterOutbound) (*ClusterSend, error) {
	data, err := m.encode(p.cluster.options.MaxFrameSize)
	if err != nil {
		return nil, daemon.NotSent(err)
	}
	return p.send(ctx, generation, data)
}

func (p *ClusterPeer) send(ctx context.Context, generation uint64, data message.Message) (*ClusterSend, error) {
	o, err := p.link.Send(ctx, generation, data)
	if err != nil {
		return nil, err
	}
	return &ClusterSend{outbound: o}, nil
}

// answer sends one reply to the request m was received as, in the
// generation it arrived in, once: a refusal before any write leaves the
// request open, a queued reply closes it. family is the request type the
// helper answers; ok, when set, further restricts the request (a query's
// type). Both are checked against the receipt snapshot.
func (m *ClusterMessage) answer(ctx context.Context, family uint16, ok func(*osdClusterRequest) bool, build func(r *osdClusterRequest, limit uint32) (message.Message, error)) (*ClusterSend, error) {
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
	s, err := func() (*ClusterSend, error) {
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

// ReplyRepOp answers a MOSDRepOp with the MOSDRepOpReply its constructor
// builds (cephosd.OSDRepOp.Reply): the header TID, request ID and PG (the primary's
// shard) come from the request; from, result, mapEpoch, ackType and the
// last complete version on disk are the consumer's. A stock primary counts
// the write committed on a reply with cephosd.OSDFlagOnDisk.
func (m *ClusterMessage) ReplyRepOp(ctx context.Context, from ceph.PGShard, result int32, mapEpoch uint32, ackType uint8, lastCompleteOnDisk ceph.EVersion) (*ClusterSend, error) {
	return m.answer(ctx, RepOpMessage, nil, func(r *osdClusterRequest, limit uint32) (message.Message, error) {
		return osdproto.EncodeOSDRepOpReply(r.repOp.Reply(from, result, mapEpoch, ackType, lastCompleteOnDisk), limit)
	})
}

// ReplyUpdateLogMissing answers a MOSDPGUpdateLogMissing as
// PrimaryLogPG::do_update_log_missing does (cephosd.OSDPGUpdateLogMissing.Reply).
func (m *ClusterMessage) ReplyUpdateLogMissing(ctx context.Context, from int8, lastCompleteOnDisk ceph.EVersion) (*ClusterSend, error) {
	return m.answer(ctx, PGUpdateLogMissingMessage, nil, func(r *osdClusterRequest, limit uint32) (message.Message, error) {
		return osdproto.EncodeOSDPGUpdateLogMissingReply(r.updateLogMissing.Reply(from, lastCompleteOnDisk), limit)
	})
}

// ReplyQueryNotify answers an INFO query of a MOSDPGQuery2 with the
// MOSDPGNotify2 a stock replica sends (PeeringState::fulfill_info and
// fulfill_query in ceph/ceph/blob/v20.2.4/src/osd/PeeringState.cc): the PG
// with the querier's shard, To and From swapped from the query and
// QueryEpoch its epoch_sent. epochSent (the replica's map epoch), info (a
// complete pg_info_t), pastIntervals and pgFeatures are the consumer's.
func (m *ClusterMessage) ReplyQueryNotify(ctx context.Context, epochSent uint32, info, pastIntervals []byte, pgFeatures uint64) (*ClusterSend, error) {
	ok := func(r *osdClusterRequest) bool { return r.query.Query.Type == cephosd.PGQueryInfo }
	return m.answer(ctx, PGQuery2Message, ok, func(r *osdClusterRequest, limit uint32) (message.Message, error) {
		q := r.query
		return osdproto.EncodeOSDPGNotify2(cephosd.OSDPGNotify2{PG: cephosd.SPGID{PG: q.PG.PG, Shard: q.Query.From}, Notify: cephosd.PGNotify{
			QueryEpoch: q.Query.EpochSent, EpochSent: epochSent, Info: info, To: q.Query.From, From: q.Query.To,
			PastIntervals: pastIntervals, PGFeatures: pgFeatures,
		}}, limit)
	})
}

// ReplyQueryLog answers a LOG or FULLLOG query of a MOSDPGQuery2 with the
// MOSDPGLog a stock replica sends (PeeringState::fulfill_log): To and From
// swapped from the query and QueryEpoch its epoch_sent. epoch, info, the
// log, missing and past intervals (complete raw structures) are the
// consumer's.
func (m *ClusterMessage) ReplyQueryLog(ctx context.Context, epoch uint32, info, log, missing, pastIntervals []byte) (*ClusterSend, error) {
	ok := func(r *osdClusterRequest) bool {
		return r.query.Query.Type == cephosd.PGQueryLog || r.query.Query.Type == cephosd.PGQueryFullLog
	}
	return m.answer(ctx, PGQuery2Message, ok, func(r *osdClusterRequest, limit uint32) (message.Message, error) {
		q := r.query
		return osdproto.EncodeOSDPGLog(cephosd.OSDPGLog{Epoch: epoch, QueryEpoch: q.Query.EpochSent, Info: info, Log: log, Missing: missing,
			PastIntervals: pastIntervals, To: q.Query.From, From: q.Query.To}, limit)
	})
}

// AckLease answers a MOSDPGLease with the MOSDPGLeaseAck a stock replica
// sends (PeeringState::proc_lease): the lease's pg_t with primaryShard (the
// primary's shard, which MOSDPGLease does not carry: -1 for a replicated
// pool), the consumer's epoch and ack.
func (m *ClusterMessage) AckLease(ctx context.Context, epoch uint32, primaryShard int8, ack cephosd.PGLeaseAck) (*ClusterSend, error) {
	return m.answer(ctx, PGLeaseMessage, nil, func(r *osdClusterRequest, limit uint32) (message.Message, error) {
		return osdproto.EncodeOSDPGLeaseAck(cephosd.OSDPGLeaseAck{Epoch: epoch, PG: cephosd.SPGID{PG: r.lease.PG.PG, Shard: primaryShard}, LeaseAck: ack}, limit)
	})
}

// ReplyECWrite answers a MOSDECSubOpWrite as ECBackend::sub_write_committed
// does: the PG with the primary's shard (Op.From.Shard), the request's
// minimum epoch and the sub-operation TID; from, mapEpoch and the rest of
// reply are the consumer's.
func (m *ClusterMessage) ReplyECWrite(ctx context.Context, from ceph.PGShard, mapEpoch uint32, reply cephosd.ECSubWriteReply) (*ClusterSend, error) {
	return m.answer(ctx, ECSubOpWriteMessage, nil, func(r *osdClusterRequest, limit uint32) (message.Message, error) {
		w := r.ecWrite
		reply.From, reply.TID = from, w.Op.TID
		return osdproto.EncodeOSDECSubOpWriteReply(cephosd.OSDECSubOpWriteReply{PG: cephosd.SPGID{PG: w.PG.PG, Shard: w.Op.From.Shard},
			MapEpoch: mapEpoch, MinEpoch: w.MinEpoch, Op: reply}, limit)
	})
}

// ReplyECRead answers a MOSDECSubOpRead as ECBackend::handle_sub_read_n_reply
// does: the PG with the primary's shard, the request's minimum epoch and
// the TID; from, mapEpoch, the reply's version and rest, and data (the
// buffers of a version-2 reply) are the consumer's.
func (m *ClusterMessage) ReplyECRead(ctx context.Context, from ceph.PGShard, mapEpoch uint32, reply cephosd.ECSubReadReply, data []byte) (*ClusterSend, error) {
	return m.answer(ctx, ECSubOpReadMessage, nil, func(r *osdClusterRequest, limit uint32) (message.Message, error) {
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
