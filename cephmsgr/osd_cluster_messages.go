package cephmsgr

import (
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"sync"

	"github.com/JSYoo5B/ceph-msgr-go/internal/msgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/session"
)

// Peering and replication messages of an OSD cluster session
// (internal/osdrole part 2). The wire types are the codec's (internal/msgr
// osd_peering.go, osd_replication.go and osd_ec_subop.go), whose comments
// name the pinned encoders and the versions admitted.
type (
	PGShard                    = msgr.PGShard
	BlkinTrace                 = msgr.BlkinTrace
	OSDRequestID               = msgr.OSDReqID
	HObject                    = msgr.HObject
	PGSpan                     = msgr.Span
	PGLease                    = msgr.PGLease
	PGLeaseAck                 = msgr.PGLeaseAck
	PGNotify                   = msgr.PGNotify
	PGQuery                    = msgr.PGQuery
	ECSubWrite                 = msgr.ECSubWrite
	ECSubWriteReply            = msgr.ECSubWriteReply
	ECSubRead                  = msgr.ECSubRead
	ECSubReadReply             = msgr.ECSubReadReply
	OSDPGNotify2               = msgr.OSDPGNotify2
	OSDPGQuery2                = msgr.OSDPGQuery2
	OSDPGInfo2                 = msgr.OSDPGInfo2
	OSDPGLog                   = msgr.OSDPGLog
	OSDPGTrim                  = msgr.OSDPGTrim
	OSDPGLease                 = msgr.OSDPGLease
	OSDPGLeaseAck              = msgr.OSDPGLeaseAck
	OSDPGRemove                = msgr.OSDPGRemove
	OSDRepOp                   = msgr.OSDRepOp
	OSDRepOpReply              = msgr.OSDRepOpReply
	OSDPGPCT                   = msgr.OSDPGPCT
	OSDPGUpdateLogMissing      = msgr.OSDPGUpdateLogMissing
	OSDPGUpdateLogMissingReply = msgr.OSDPGUpdateLogMissingReply
	OSDECSubOpWrite            = msgr.OSDECSubOpWrite
	OSDECSubOpWriteReply       = msgr.OSDECSubOpWriteReply
	OSDECSubOpRead             = msgr.OSDECSubOpRead
	OSDECSubOpReadReply        = msgr.OSDECSubOpReadReply
)

// pg_query_t types and MOSDRepOpReply acknowledgement flags.
const (
	PGQueryInfo    = msgr.PGQueryInfo
	PGQueryLog     = msgr.PGQueryLog
	PGQueryMissing = msgr.PGQueryMissing
	PGQueryFullLog = msgr.PGQueryFullLog
	OSDFlagAck     = msgr.OSDFlagAck
	OSDFlagOnNVRAM = msgr.OSDFlagOnNVRAM
	OSDFlagOnDisk  = msgr.OSDFlagOnDisk
)

// Message types of the part-2 messages.
const (
	OSDPGNotify2Message               = msgr.OSDPGNotify2Message
	OSDPGQuery2Message                = msgr.OSDPGQuery2Message
	OSDPGInfo2Message                 = msgr.OSDPGInfo2Message
	OSDPGLogMessage                   = msgr.OSDPGLogMessage
	OSDPGTrimMessage                  = msgr.OSDPGTrimMessage
	OSDPGLeaseMessage                 = msgr.OSDPGLeaseMessage
	OSDPGLeaseAckMessage              = msgr.OSDPGLeaseAckMessage
	OSDPGRemoveMessage                = msgr.OSDPGRemoveMessage
	OSDRepOpMessage                   = msgr.OSDRepOpMessage
	OSDRepOpReplyMessage              = msgr.OSDRepOpReplyMessage
	OSDPGPCTMessage                   = msgr.OSDPGPCTMessage
	OSDPGUpdateLogMissingMessage      = msgr.OSDPGUpdateLogMissingMessage
	OSDPGUpdateLogMissingReplyMessage = msgr.OSDPGUpdateLogMissingReplyMessage
	OSDECSubOpWriteMessage            = msgr.OSDECSubOpWriteMessage
	OSDECSubOpWriteReplyMessage       = msgr.OSDECSubOpWriteReplyMessage
	OSDECSubOpReadMessage             = msgr.OSDECSubOpReadMessage
	OSDECSubOpReadReplyMessage        = msgr.OSDECSubOpReadReplyMessage
)

var (
	// ErrOSDPeerVersion identifies a part-2 message whose header version is
	// not the one the pinned encoder writes.
	ErrOSDPeerVersion = msgr.ErrOSDPeerVersion
	// ErrOSDPeerContent refuses consumer content the pinned encoder would
	// not write; nothing was sent.
	ErrOSDPeerContent = msgr.ErrOSDPeerContent
	// ErrOSDClusterReplyDuplicate refuses a second reply to one request.
	ErrOSDClusterReplyDuplicate = errors.New("ceph: OSD cluster request already answered")
	// ErrOSDClusterNotRequest refuses a reply to a message that is not the
	// request the reply answers.
	ErrOSDClusterNotRequest = errors.New("ceph: OSD cluster message is not that request")
)

// decodeOSDCluster decodes each part-2 message on receipt, before it is
// acknowledged (LosslessConfig.Decode): a refusal ends the peer, wrapping
// ErrMalformedMessage. Other types are delivered raw (nil).
func decodeOSDCluster(limit uint32) func(message.Message) (any, error) {
	return func(m message.Message) (v any, err error) {
		switch m.Type {
		case msgr.OSDPGNotify2Message:
			v, err = decoded(msgr.DecodeOSDPGNotify2(m, limit))
		case msgr.OSDPGQuery2Message:
			v, err = decoded(msgr.DecodeOSDPGQuery2(m, limit))
		case msgr.OSDPGInfo2Message:
			v, err = decoded(msgr.DecodeOSDPGInfo2(m, limit))
		case msgr.OSDPGLogMessage:
			v, err = decoded(msgr.DecodeOSDPGLog(m, limit))
		case msgr.OSDPGTrimMessage:
			v, err = decoded(msgr.DecodeOSDPGTrim(m, limit))
		case msgr.OSDPGLeaseMessage:
			v, err = decoded(msgr.DecodeOSDPGLease(m, limit))
		case msgr.OSDPGLeaseAckMessage:
			v, err = decoded(msgr.DecodeOSDPGLeaseAck(m, limit))
		case msgr.OSDPGRemoveMessage:
			v, err = decoded(msgr.DecodeOSDPGRemove(m, limit))
		case msgr.OSDRepOpMessage:
			v, err = decoded(msgr.DecodeOSDRepOp(m, limit))
		case msgr.OSDRepOpReplyMessage:
			v, err = decoded(msgr.DecodeOSDRepOpReply(m, limit))
		case msgr.OSDPGPCTMessage:
			v, err = decoded(msgr.DecodeOSDPGPCT(m, limit))
		case msgr.OSDPGUpdateLogMissingMessage:
			v, err = decoded(msgr.DecodeOSDPGUpdateLogMissing(m, limit))
		case msgr.OSDPGUpdateLogMissingReplyMessage:
			v, err = decoded(msgr.DecodeOSDPGUpdateLogMissingReply(m, limit))
		case msgr.OSDECSubOpWriteMessage:
			v, err = decoded(msgr.DecodeOSDECSubOpWrite(m, limit))
		case msgr.OSDECSubOpWriteReplyMessage:
			v, err = decoded(msgr.DecodeOSDECSubOpWriteReply(m, limit))
		case msgr.OSDECSubOpReadMessage:
			v, err = decoded(msgr.DecodeOSDECSubOpRead(m, limit))
		case msgr.OSDECSubOpReadReplyMessage:
			v, err = decoded(msgr.DecodeOSDECSubOpReadReply(m, limit))
		default:
			return nil, nil
		}
		if err != nil && !errors.Is(err, msgr.ErrFrame) {
			err = fmt.Errorf("%w: %w", msgr.ErrFrame, err)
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

// OSDClusterMessage is one message a cluster peer delivered, in arrival
// order: the generation of the session it arrived in, its header, owned
// copies of its segments and, for a part-2 message, exactly one decoded
// field (the others nil). Its decoded structures alias the segments. The
// reply helpers answer the request as Next received it: editing these
// fields, or a copy of the message, does not change the reply.
type OSDClusterMessage struct {
	Generation                             uint64
	Sequence, Transaction                  uint64
	Type, Priority, Version, CompatVersion uint16
	Front, Middle, Data                    []byte

	Notify                *OSDPGNotify2
	Query                 *OSDPGQuery2
	Info                  *OSDPGInfo2
	Log                   *OSDPGLog
	Trim                  *OSDPGTrim
	Lease                 *OSDPGLease
	LeaseAck              *OSDPGLeaseAck
	Remove                *OSDPGRemove
	RepOp                 *OSDRepOp
	RepOpReply            *OSDRepOpReply
	PCT                   *OSDPGPCT
	UpdateLogMissing      *OSDPGUpdateLogMissing
	UpdateLogMissingReply *OSDPGUpdateLogMissingReply
	ECWrite               *OSDECSubOpWrite
	ECWriteReply          *OSDECSubOpWriteReply
	ECRead                *OSDECSubOpRead
	ECReadReply           *OSDECSubOpReadReply

	reply *osdClusterReply
}

// osdClusterReply is a received request's reply state, shared by copies of
// its message. Next fixes the request's family, generation and correlation
// fields here on receipt: the reply helpers build from this snapshot, never
// from the message's exported fields, so editing or copying the message
// cannot retarget the reply. The snapshot holds only the fields a reply
// copies, all values (no aliased bytes).
type osdClusterReply struct {
	peer       *OSDClusterPeer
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
	repOp            OSDRepOp
	updateLogMissing OSDPGUpdateLogMissing
	query            OSDPGQuery2
	lease            OSDPGLease
	ecWrite          OSDECSubOpWrite
	ecRead           OSDECSubOpRead
}

// newOSDClusterReply snapshots the correlation of the request m carries
// as Next built it, nil when m is not a request.
func newOSDClusterReply(p *OSDClusterPeer, m *OSDClusterMessage) *osdClusterReply {
	h := &osdClusterReply{peer: p, generation: m.Generation, family: m.Type}
	r := &h.request
	switch {
	case m.RepOp != nil:
		o := m.RepOp
		r.repOp = OSDRepOp{TID: o.TID, MinEpoch: o.MinEpoch, ReqID: o.ReqID, PG: o.PG, From: o.From}
	case m.UpdateLogMissing != nil:
		u := m.UpdateLogMissing
		r.updateLogMissing = OSDPGUpdateLogMissing{MapEpoch: u.MapEpoch, PG: u.PG, From: u.From, RepTID: u.RepTID, MinEpoch: u.MinEpoch}
	case m.Query != nil:
		q := m.Query
		r.query = OSDPGQuery2{PG: q.PG, Query: PGQuery{Type: q.Query.Type, EpochSent: q.Query.EpochSent, To: q.Query.To, From: q.Query.From}}
	case m.Lease != nil:
		r.lease = OSDPGLease{PG: m.Lease.PG}
	case m.ECWrite != nil:
		w := m.ECWrite
		r.ecWrite = OSDECSubOpWrite{PG: w.PG, MinEpoch: w.MinEpoch, Op: ECSubWrite{From: w.Op.From, TID: w.Op.TID}}
	case m.ECRead != nil:
		e := m.ECRead
		r.ecRead = OSDECSubOpRead{PG: e.PG, MinEpoch: e.MinEpoch, Op: ECSubRead{From: e.Op.From, TID: e.Op.TID}}
	default:
		return nil
	}
	return h
}

// Next returns the peer's oldest undelivered message. Messages accepted
// before the peer ended drain first; then Next returns an error wrapping
// ErrOSDPeerExpired and the cause. ctx bounds only this wait; a canceled
// wait consumes nothing.
func (p *OSDClusterPeer) Next(ctx context.Context) (*OSDClusterMessage, error) {
	m, err := p.link.Next(ctx)
	if err != nil {
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			return nil, err
		}
		return nil, osdPeerExpired(err)
	}
	d := m.Message
	out := &OSDClusterMessage{
		Generation: m.Generation, Sequence: d.Sequence, Transaction: d.Transaction, Type: d.Type, Priority: d.Priority,
		Version: d.Version, CompatVersion: d.CompatVersion, Front: d.Front, Middle: d.Middle, Data: d.Data,
	}
	switch v := m.Decoded.(type) {
	case *OSDPGNotify2:
		out.Notify = v
	case *OSDPGQuery2:
		out.Query = v
	case *OSDPGInfo2:
		out.Info = v
	case *OSDPGLog:
		out.Log = v
	case *OSDPGTrim:
		out.Trim = v
	case *OSDPGLease:
		out.Lease = v
	case *OSDPGLeaseAck:
		out.LeaseAck = v
	case *OSDPGRemove:
		out.Remove = v
	case *OSDRepOp:
		out.RepOp = v
	case *OSDRepOpReply:
		out.RepOpReply = v
	case *OSDPGPCT:
		out.PCT = v
	case *OSDPGUpdateLogMissing:
		out.UpdateLogMissing = v
	case *OSDPGUpdateLogMissingReply:
		out.UpdateLogMissingReply = v
	case *OSDECSubOpWrite:
		out.ECWrite = v
	case *OSDECSubOpWriteReply:
		out.ECWriteReply = v
	case *OSDECSubOpRead:
		out.ECRead = v
	case *OSDECSubOpReadReply:
		out.ECReadReply = v
	}
	out.reply = newOSDClusterReply(p, out)
	return out, nil
}

// OSDClusterOutbound is one message to send: exactly one field set. Raw
// is any other message, sent as given (the library assigns its sequence);
// the typed ones are encoded as the pinned encoder writes them.
type OSDClusterOutbound struct {
	Notify                *OSDPGNotify2
	Query                 *OSDPGQuery2
	Info                  *OSDPGInfo2
	Log                   *OSDPGLog
	Trim                  *OSDPGTrim
	Lease                 *OSDPGLease
	LeaseAck              *OSDPGLeaseAck
	Remove                *OSDPGRemove
	RepOp                 *OSDRepOp
	RepOpReply            *OSDRepOpReply
	PCT                   *OSDPGPCT
	UpdateLogMissing      *OSDPGUpdateLogMissing
	UpdateLogMissingReply *OSDPGUpdateLogMissingReply
	ECWrite               *OSDECSubOpWrite
	ECWriteReply          *OSDECSubOpWriteReply
	ECRead                *OSDECSubOpRead
	ECReadReply           *OSDECSubOpReadReply
	Raw                   *MonOutboundMessage
}

// encode builds the message, refusing anything but exactly one field.
func (o OSDClusterOutbound) encode(limit uint32) (message.Message, error) {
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
	pick(o.Notify != nil, func() (message.Message, error) { return msgr.EncodeOSDPGNotify2(*o.Notify, limit) })
	pick(o.Query != nil, func() (message.Message, error) { return msgr.EncodeOSDPGQuery2(*o.Query, limit) })
	pick(o.Info != nil, func() (message.Message, error) { return msgr.EncodeOSDPGInfo2(*o.Info, limit) })
	pick(o.Log != nil, func() (message.Message, error) { return msgr.EncodeOSDPGLog(*o.Log, limit) })
	pick(o.Trim != nil, func() (message.Message, error) { return msgr.EncodeOSDPGTrim(*o.Trim, limit) })
	pick(o.Lease != nil, func() (message.Message, error) { return msgr.EncodeOSDPGLease(*o.Lease, limit) })
	pick(o.LeaseAck != nil, func() (message.Message, error) { return msgr.EncodeOSDPGLeaseAck(*o.LeaseAck, limit) })
	pick(o.Remove != nil, func() (message.Message, error) { return msgr.EncodeOSDPGRemove(*o.Remove, limit) })
	pick(o.RepOp != nil, func() (message.Message, error) { return msgr.EncodeOSDRepOp(*o.RepOp, limit) })
	pick(o.RepOpReply != nil, func() (message.Message, error) { return msgr.EncodeOSDRepOpReply(*o.RepOpReply, limit) })
	pick(o.PCT != nil, func() (message.Message, error) { return msgr.EncodeOSDPGPCT(*o.PCT, limit) })
	pick(o.UpdateLogMissing != nil, func() (message.Message, error) {
		return msgr.EncodeOSDPGUpdateLogMissing(*o.UpdateLogMissing, limit)
	})
	pick(o.UpdateLogMissingReply != nil, func() (message.Message, error) {
		return msgr.EncodeOSDPGUpdateLogMissingReply(*o.UpdateLogMissingReply, limit)
	})
	pick(o.ECWrite != nil, func() (message.Message, error) { return msgr.EncodeOSDECSubOpWrite(*o.ECWrite, limit) })
	pick(o.ECWriteReply != nil, func() (message.Message, error) { return msgr.EncodeOSDECSubOpWriteReply(*o.ECWriteReply, limit) })
	pick(o.ECRead != nil, func() (message.Message, error) { return msgr.EncodeOSDECSubOpRead(*o.ECRead, limit) })
	pick(o.ECReadReply != nil, func() (message.Message, error) { return msgr.EncodeOSDECSubOpReadReply(*o.ECReadReply, limit) })
	pick(o.Raw != nil, func() (message.Message, error) {
		r := o.Raw
		return message.Message{Transaction: r.Transaction, Type: r.Type, Priority: r.Priority, Version: r.Version,
			CompatVersion: r.CompatVersion, Front: r.Front, Middle: r.Middle, Data: r.Data}, nil
	})
	if n != 1 {
		return message.Message{}, fmt.Errorf("%w: an outbound OSD cluster message needs exactly one field, %d set", ErrOSDPeerContent, n)
	}
	return m, err
}

// OSDClusterSendState is a send's outcome so far.
type OSDClusterSendState uint8

const (
	// OSDClusterSendQueued: not yet written.
	OSDClusterSendQueued = OSDClusterSendState(session.SendQueued)
	// OSDClusterSendWritten: written at least once, not acknowledged.
	OSDClusterSendWritten = OSDClusterSendState(session.SendWritten)
	// OSDClusterSendAcknowledged: a msgr2 ACK of the peer covered it (final).
	OSDClusterSendAcknowledged = OSDClusterSendState(session.SendAcknowledged)
	// OSDClusterSendNotSent: discarded before any write (final).
	OSDClusterSendNotSent = OSDClusterSendState(session.SendNotSent)
	// OSDClusterSendUncertain: written, then discarded unacknowledged by a
	// full session reset or Close (final).
	OSDClusterSendUncertain = OSDClusterSendState(session.SendUncertain)
)

// OSDClusterSend is one queued message's handle (see "Send outcomes" in
// osd_cluster.go).
type OSDClusterSend struct {
	outbound *session.Outbound
}

// Generation is the session generation the message was sent for.
func (s *OSDClusterSend) Generation() uint64 { return s.outbound.Generation() }

// State returns the outcome so far and, once final and not acknowledged,
// its cause.
func (s *OSDClusterSend) State() (OSDClusterSendState, error) {
	state, err := s.outbound.State()
	return OSDClusterSendState(state), err
}

// Done is closed once the outcome is final.
func (s *OSDClusterSend) Done() <-chan struct{} { return s.outbound.Done() }

// Result returns nil once acknowledged, an error wrapping ErrNotSent when
// discarded before any write, or an *OutcomeUnknownError when written and
// then discarded. ctx bounds only this wait.
func (s *OSDClusterSend) Result(ctx context.Context) error { return s.outbound.Result(ctx) }

// WrittenIn returns the generations the message was written in, in order,
// at most 32; more counts later ones. A write in a generation other than
// AcknowledgedIn stays uncertain: that session's peer instance may have
// received it.
func (s *OSDClusterSend) WrittenIn() (generations []uint64, more uint64) {
	return s.outbound.WrittenIn()
}

// AcknowledgedIn is the generation whose peer acknowledged the message,
// zero unless the outcome is OSDClusterSendAcknowledged.
func (s *OSDClusterSend) AcknowledgedIn() uint64 { return s.outbound.AcknowledgedIn() }

// Send encodes m and queues it for the session of generation. Content the
// pinned encoder would not write (ErrOSDPeerContent), a frame over
// MaxFrameSize (ErrLimitExceeded), a stale generation (ErrStaleGeneration),
// a full queue or a closed peer refuse it before any write, wrapping
// ErrNotSent. ctx bounds only that decision.
func (p *OSDClusterPeer) Send(ctx context.Context, generation uint64, m OSDClusterOutbound) (*OSDClusterSend, error) {
	data, err := m.encode(p.cluster.options.MaxFrameSize)
	if err != nil {
		return nil, notSent(err)
	}
	return p.send(ctx, generation, data)
}

func (p *OSDClusterPeer) send(ctx context.Context, generation uint64, data message.Message) (*OSDClusterSend, error) {
	o, err := p.link.Send(ctx, generation, data)
	if err != nil {
		return nil, err
	}
	return &OSDClusterSend{outbound: o}, nil
}

// answer sends one reply to the request m was received as, in the
// generation it arrived in, once: a refusal before any write leaves the
// request open, a queued reply closes it. family is the request type the
// helper answers; ok, when set, further restricts the request (a query's
// type). Both are checked against the receipt snapshot.
func (m *OSDClusterMessage) answer(ctx context.Context, family uint16, ok func(*osdClusterRequest) bool, build func(r *osdClusterRequest, limit uint32) (message.Message, error)) (*OSDClusterSend, error) {
	h := m.reply
	if h == nil || h.family != family || ok != nil && !ok(&h.request) {
		return nil, notSent(ErrOSDClusterNotRequest)
	}
	h.mu.Lock()
	if h.sending || h.answered {
		h.mu.Unlock()
		return nil, notSent(ErrOSDClusterReplyDuplicate)
	}
	h.sending = true
	h.mu.Unlock()
	s, err := func() (*OSDClusterSend, error) {
		data, err := build(&h.request, h.peer.cluster.options.MaxFrameSize)
		if err != nil {
			return nil, notSent(err)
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
// builds (OSDRepOp.Reply): the header TID, request ID and PG (the primary's
// shard) come from the request; from, result, mapEpoch, ackType and the
// last complete version on disk are the consumer's. A stock primary counts
// the write committed on a reply with OSDFlagOnDisk.
func (m *OSDClusterMessage) ReplyRepOp(ctx context.Context, from PGShard, result int32, mapEpoch uint32, ackType uint8, lastCompleteOnDisk EVersion) (*OSDClusterSend, error) {
	return m.answer(ctx, OSDRepOpMessage, nil, func(r *osdClusterRequest, limit uint32) (message.Message, error) {
		return msgr.EncodeOSDRepOpReply(r.repOp.Reply(from, result, mapEpoch, ackType, lastCompleteOnDisk), limit)
	})
}

// ReplyUpdateLogMissing answers a MOSDPGUpdateLogMissing as
// PrimaryLogPG::do_update_log_missing does (OSDPGUpdateLogMissing.Reply).
func (m *OSDClusterMessage) ReplyUpdateLogMissing(ctx context.Context, from int8, lastCompleteOnDisk EVersion) (*OSDClusterSend, error) {
	return m.answer(ctx, OSDPGUpdateLogMissingMessage, nil, func(r *osdClusterRequest, limit uint32) (message.Message, error) {
		return msgr.EncodeOSDPGUpdateLogMissingReply(r.updateLogMissing.Reply(from, lastCompleteOnDisk), limit)
	})
}

// ReplyQueryNotify answers an INFO query of a MOSDPGQuery2 with the
// MOSDPGNotify2 a stock replica sends (PeeringState::fulfill_info and
// fulfill_query in ceph/ceph/blob/v20.2.4/src/osd/PeeringState.cc): the PG
// with the querier's shard, To and From swapped from the query and
// QueryEpoch its epoch_sent. epochSent (the replica's map epoch), info (a
// complete pg_info_t), pastIntervals and pgFeatures are the consumer's.
func (m *OSDClusterMessage) ReplyQueryNotify(ctx context.Context, epochSent uint32, info, pastIntervals []byte, pgFeatures uint64) (*OSDClusterSend, error) {
	ok := func(r *osdClusterRequest) bool { return r.query.Query.Type == PGQueryInfo }
	return m.answer(ctx, OSDPGQuery2Message, ok, func(r *osdClusterRequest, limit uint32) (message.Message, error) {
		q := r.query
		return msgr.EncodeOSDPGNotify2(OSDPGNotify2{PG: SPGID{PG: q.PG.PG, Shard: q.Query.From}, Notify: PGNotify{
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
func (m *OSDClusterMessage) ReplyQueryLog(ctx context.Context, epoch uint32, info, log, missing, pastIntervals []byte) (*OSDClusterSend, error) {
	ok := func(r *osdClusterRequest) bool {
		return r.query.Query.Type == PGQueryLog || r.query.Query.Type == PGQueryFullLog
	}
	return m.answer(ctx, OSDPGQuery2Message, ok, func(r *osdClusterRequest, limit uint32) (message.Message, error) {
		q := r.query
		return msgr.EncodeOSDPGLog(OSDPGLog{Epoch: epoch, QueryEpoch: q.Query.EpochSent, Info: info, Log: log, Missing: missing,
			PastIntervals: pastIntervals, To: q.Query.From, From: q.Query.To}, limit)
	})
}

// AckLease answers a MOSDPGLease with the MOSDPGLeaseAck a stock replica
// sends (PeeringState::proc_lease): the lease's pg_t with primaryShard (the
// primary's shard, which MOSDPGLease does not carry: -1 for a replicated
// pool), the consumer's epoch and ack.
func (m *OSDClusterMessage) AckLease(ctx context.Context, epoch uint32, primaryShard int8, ack PGLeaseAck) (*OSDClusterSend, error) {
	return m.answer(ctx, OSDPGLeaseMessage, nil, func(r *osdClusterRequest, limit uint32) (message.Message, error) {
		return msgr.EncodeOSDPGLeaseAck(OSDPGLeaseAck{Epoch: epoch, PG: SPGID{PG: r.lease.PG.PG, Shard: primaryShard}, LeaseAck: ack}, limit)
	})
}

// ReplyECWrite answers a MOSDECSubOpWrite as ECBackend::sub_write_committed
// does: the PG with the primary's shard (Op.From.Shard), the request's
// minimum epoch and the sub-operation TID; from, mapEpoch and the rest of
// reply are the consumer's.
func (m *OSDClusterMessage) ReplyECWrite(ctx context.Context, from PGShard, mapEpoch uint32, reply ECSubWriteReply) (*OSDClusterSend, error) {
	return m.answer(ctx, OSDECSubOpWriteMessage, nil, func(r *osdClusterRequest, limit uint32) (message.Message, error) {
		w := r.ecWrite
		reply.From, reply.TID = from, w.Op.TID
		return msgr.EncodeOSDECSubOpWriteReply(OSDECSubOpWriteReply{PG: SPGID{PG: w.PG.PG, Shard: w.Op.From.Shard},
			MapEpoch: mapEpoch, MinEpoch: w.MinEpoch, Op: reply}, limit)
	})
}

// ReplyECRead answers a MOSDECSubOpRead as ECBackend::handle_sub_read_n_reply
// does: the PG with the primary's shard, the request's minimum epoch and
// the TID; from, mapEpoch, the reply's version and rest, and data (the
// buffers of a version-2 reply) are the consumer's.
func (m *OSDClusterMessage) ReplyECRead(ctx context.Context, from PGShard, mapEpoch uint32, reply ECSubReadReply, data []byte) (*OSDClusterSend, error) {
	return m.answer(ctx, OSDECSubOpReadMessage, nil, func(r *osdClusterRequest, limit uint32) (message.Message, error) {
		e := r.ecRead
		reply.From, reply.TID = from, e.Op.TID
		return msgr.EncodeOSDECSubOpReadReply(OSDECSubOpReadReply{PG: SPGID{PG: e.PG.PG, Shard: e.Op.From.Shard},
			MapEpoch: mapEpoch, MinEpoch: e.MinEpoch, Op: reply, Data: data}, limit)
	})
}
