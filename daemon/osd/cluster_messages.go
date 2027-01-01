package osd

import (
	"context"
	"errors"
	"fmt"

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
		switch {
		case m.Type == ceph.OSDMapMessage:
			// Retain legacy batches raw. Current and later maps keep the
			// original segments alongside the decoded epoch and blob views.
			if m.Version >= 4 {
				v, err = decodeOSDMapBatch(m, limit)
			}
		case m.Type == ceph.OSDBackfillReserveMessage && (m.Version == 3) != legacyBackfill(id.Features):
			err = fmt.Errorf("%w: MBackfillReserve %d/%d on a session with features %#x", cephosd.ErrOSDPeerVersion, m.Version, m.CompatVersion, id.Features)
		default:
			if kind := clusterByType[m.Type]; kind != nil {
				v, err = kind.decode(m, limit)
			}
		}
		if err != nil && !errors.Is(err, message.ErrFrame) {
			err = fmt.Errorf("%w: %w", message.ErrFrame, err)
		}
		return v, err
	}
}

// Each symmetric message binds the wire code, both codecs and both
// public fields together. OSD maps have different input and output types
// and are handled separately. Unknown messages retain only raw segments.
type clusterKind struct {
	code   uint16
	decode func(message.Message, uint32) (any, error)
	assign func(*ClusterMessage, any) bool
	value  func(*ClusterOutbound) any
	encode func(*ClusterOutbound, uint32) (message.Message, error)
}

func clusterCodec[T any](code uint16, decode func(message.Message, uint32) (T, error), encode func(T, uint32) (message.Message, error), set func(*ClusterMessage, *T), get func(*ClusterOutbound) *T) clusterKind {
	return clusterKind{
		code: code,
		decode: func(m message.Message, limit uint32) (any, error) {
			v, err := decode(m, limit)
			if err != nil {
				return nil, err
			}
			return &v, nil
		},
		assign: func(m *ClusterMessage, value any) bool {
			v, ok := value.(*T)
			if ok {
				set(m, v)
			}
			return ok
		},
		value: func(o *ClusterOutbound) any {
			if v := get(o); v != nil {
				return v
			}
			return nil
		},
		encode: func(o *ClusterOutbound, limit uint32) (message.Message, error) { return encode(*get(o), limit) },
	}
}

var clusterKinds = []clusterKind{
	clusterCodec(ceph.OSDPGNotify2Message, osdproto.DecodeOSDPGNotify2, osdproto.EncodeOSDPGNotify2,
		func(m *ClusterMessage, v *cephosd.OSDPGNotify2) { m.Notify = v },
		func(o *ClusterOutbound) *cephosd.OSDPGNotify2 { return o.Notify }),
	clusterCodec(ceph.OSDPGQuery2Message, osdproto.DecodeOSDPGQuery2, osdproto.EncodeOSDPGQuery2,
		func(m *ClusterMessage, v *cephosd.OSDPGQuery2) { m.Query = v },
		func(o *ClusterOutbound) *cephosd.OSDPGQuery2 { return o.Query }),
	clusterCodec(ceph.OSDPGInfo2Message, osdproto.DecodeOSDPGInfo2, osdproto.EncodeOSDPGInfo2,
		func(m *ClusterMessage, v *cephosd.OSDPGInfo2) { m.Info = v },
		func(o *ClusterOutbound) *cephosd.OSDPGInfo2 { return o.Info }),
	clusterCodec(ceph.OSDPGLogMessage, osdproto.DecodeOSDPGLog, osdproto.EncodeOSDPGLog,
		func(m *ClusterMessage, v *cephosd.OSDPGLog) { m.Log = v },
		func(o *ClusterOutbound) *cephosd.OSDPGLog { return o.Log }),
	clusterCodec(ceph.OSDScrubReserveMessage, osdproto.DecodeOSDScrubReserve, osdproto.EncodeOSDScrubReserve,
		func(m *ClusterMessage, v *cephosd.OSDScrubReserve) { m.ScrubReserve = v },
		func(o *ClusterOutbound) *cephosd.OSDScrubReserve { return o.ScrubReserve }),
	clusterCodec(ceph.OSDRepScrubMessage, osdproto.DecodeOSDRepScrub, osdproto.EncodeOSDRepScrub,
		func(m *ClusterMessage, v *cephosd.OSDRepScrub) { m.RepScrub = v },
		func(o *ClusterOutbound) *cephosd.OSDRepScrub { return o.RepScrub }),
	clusterCodec(ceph.OSDRepScrubMapMessage, osdproto.DecodeOSDRepScrubMap, osdproto.EncodeOSDRepScrubMap,
		func(m *ClusterMessage, v *cephosd.OSDRepScrubMap) { m.RepScrubMap = v },
		func(o *ClusterOutbound) *cephosd.OSDRepScrubMap { return o.RepScrubMap }),
	clusterCodec(ceph.OSDPGPushReplyMessage, osdproto.DecodeOSDPGPushReply, osdproto.EncodeOSDPGPushReply,
		func(m *ClusterMessage, v *cephosd.OSDPGPushReply) { m.PushReply = v },
		func(o *ClusterOutbound) *cephosd.OSDPGPushReply { return o.PushReply }),
	clusterCodec(ceph.OSDPGPullMessage, osdproto.DecodeOSDPGPull, osdproto.EncodeOSDPGPull,
		func(m *ClusterMessage, v *cephosd.OSDPGPull) { m.Pull = v },
		func(o *ClusterOutbound) *cephosd.OSDPGPull { return o.Pull }),
	clusterCodec(ceph.OSDPGPushMessage, osdproto.DecodeOSDPGPush, osdproto.EncodeOSDPGPush,
		func(m *ClusterMessage, v *cephosd.OSDPGPush) { m.Push = v },
		func(o *ClusterOutbound) *cephosd.OSDPGPush { return o.Push }),
	clusterCodec(ceph.OSDPGBackfillMessage, osdproto.DecodeOSDPGBackfill, osdproto.EncodeOSDPGBackfill,
		func(m *ClusterMessage, v *cephosd.OSDPGBackfill) { m.Backfill = v },
		func(o *ClusterOutbound) *cephosd.OSDPGBackfill { return o.Backfill }),
	clusterCodec(ceph.OSDPGScanMessage, osdproto.DecodeOSDPGScan, osdproto.EncodeOSDPGScan,
		func(m *ClusterMessage, v *cephosd.OSDPGScan) { m.Scan = v },
		func(o *ClusterOutbound) *cephosd.OSDPGScan { return o.Scan }),
	clusterCodec(ceph.OSDPGBackfillRemoveMessage, osdproto.DecodeOSDPGBackfillRemove, osdproto.EncodeOSDPGBackfillRemove,
		func(m *ClusterMessage, v *cephosd.OSDPGBackfillRemove) { m.BackfillRemove = v },
		func(o *ClusterOutbound) *cephosd.OSDPGBackfillRemove { return o.BackfillRemove }),
	clusterCodec(ceph.OSDPGRecoveryDeleteReplyMessage, osdproto.DecodeOSDPGRecoveryDeleteReply, osdproto.EncodeOSDPGRecoveryDeleteReply,
		func(m *ClusterMessage, v *cephosd.OSDPGRecoveryDeleteReply) { m.RecoveryDeleteReply = v },
		func(o *ClusterOutbound) *cephosd.OSDPGRecoveryDeleteReply { return o.RecoveryDeleteReply }),
	clusterCodec(ceph.OSDPGRecoveryDeleteMessage, osdproto.DecodeOSDPGRecoveryDelete, osdproto.EncodeOSDPGRecoveryDelete,
		func(m *ClusterMessage, v *cephosd.OSDPGRecoveryDelete) { m.RecoveryDelete = v },
		func(o *ClusterOutbound) *cephosd.OSDPGRecoveryDelete { return o.RecoveryDelete }),
	clusterCodec(ceph.OSDBackfillReserveMessage, osdproto.DecodeOSDBackfillReserve, osdproto.EncodeOSDBackfillReserve,
		func(m *ClusterMessage, v *cephosd.OSDBackfillReserve) { m.BackfillReserve = v },
		func(o *ClusterOutbound) *cephosd.OSDBackfillReserve { return o.BackfillReserve }),
	clusterCodec(ceph.OSDRecoveryReserveMessage, osdproto.DecodeOSDRecoveryReserve, osdproto.EncodeOSDRecoveryReserve,
		func(m *ClusterMessage, v *cephosd.OSDRecoveryReserve) { m.RecoveryReserve = v },
		func(o *ClusterOutbound) *cephosd.OSDRecoveryReserve { return o.RecoveryReserve }),
	clusterCodec(ceph.OSDPGTrimMessage, osdproto.DecodeOSDPGTrim, osdproto.EncodeOSDPGTrim,
		func(m *ClusterMessage, v *cephosd.OSDPGTrim) { m.Trim = v },
		func(o *ClusterOutbound) *cephosd.OSDPGTrim { return o.Trim }),
	clusterCodec(ceph.OSDPGLeaseMessage, osdproto.DecodeOSDPGLease, osdproto.EncodeOSDPGLease,
		func(m *ClusterMessage, v *cephosd.OSDPGLease) { m.Lease = v },
		func(o *ClusterOutbound) *cephosd.OSDPGLease { return o.Lease }),
	clusterCodec(ceph.OSDPGLeaseAckMessage, osdproto.DecodeOSDPGLeaseAck, osdproto.EncodeOSDPGLeaseAck,
		func(m *ClusterMessage, v *cephosd.OSDPGLeaseAck) { m.LeaseAck = v },
		func(o *ClusterOutbound) *cephosd.OSDPGLeaseAck { return o.LeaseAck }),
	clusterCodec(ceph.OSDPGRemoveMessage, osdproto.DecodeOSDPGRemove, osdproto.EncodeOSDPGRemove,
		func(m *ClusterMessage, v *cephosd.OSDPGRemove) { m.Remove = v },
		func(o *ClusterOutbound) *cephosd.OSDPGRemove { return o.Remove }),
	clusterCodec(ceph.OSDRepOpMessage, osdproto.DecodeOSDRepOp, osdproto.EncodeOSDRepOp,
		func(m *ClusterMessage, v *cephosd.OSDRepOp) { m.RepOp = v },
		func(o *ClusterOutbound) *cephosd.OSDRepOp { return o.RepOp }),
	clusterCodec(ceph.OSDRepOpReplyMessage, osdproto.DecodeOSDRepOpReply, osdproto.EncodeOSDRepOpReply,
		func(m *ClusterMessage, v *cephosd.OSDRepOpReply) { m.RepOpReply = v },
		func(o *ClusterOutbound) *cephosd.OSDRepOpReply { return o.RepOpReply }),
	clusterCodec(ceph.OSDPGPCTMessage, osdproto.DecodeOSDPGPCT, osdproto.EncodeOSDPGPCT,
		func(m *ClusterMessage, v *cephosd.OSDPGPCT) { m.PCT = v },
		func(o *ClusterOutbound) *cephosd.OSDPGPCT { return o.PCT }),
	clusterCodec(ceph.OSDPGUpdateLogMissingMessage, osdproto.DecodeOSDPGUpdateLogMissing, osdproto.EncodeOSDPGUpdateLogMissing,
		func(m *ClusterMessage, v *cephosd.OSDPGUpdateLogMissing) { m.UpdateLogMissing = v },
		func(o *ClusterOutbound) *cephosd.OSDPGUpdateLogMissing { return o.UpdateLogMissing }),
	clusterCodec(ceph.OSDPGUpdateLogMissingReplyMessage, osdproto.DecodeOSDPGUpdateLogMissingReply, osdproto.EncodeOSDPGUpdateLogMissingReply,
		func(m *ClusterMessage, v *cephosd.OSDPGUpdateLogMissingReply) { m.UpdateLogMissingReply = v },
		func(o *ClusterOutbound) *cephosd.OSDPGUpdateLogMissingReply { return o.UpdateLogMissingReply }),
	clusterCodec(ceph.OSDECSubOpWriteMessage, osdproto.DecodeOSDECSubOpWrite, osdproto.EncodeOSDECSubOpWrite,
		func(m *ClusterMessage, v *cephosd.OSDECSubOpWrite) { m.ECWrite = v },
		func(o *ClusterOutbound) *cephosd.OSDECSubOpWrite { return o.ECWrite }),
	clusterCodec(ceph.OSDECSubOpWriteReplyMessage, osdproto.DecodeOSDECSubOpWriteReply, osdproto.EncodeOSDECSubOpWriteReply,
		func(m *ClusterMessage, v *cephosd.OSDECSubOpWriteReply) { m.ECWriteReply = v },
		func(o *ClusterOutbound) *cephosd.OSDECSubOpWriteReply { return o.ECWriteReply }),
	clusterCodec(ceph.OSDECSubOpReadMessage, osdproto.DecodeOSDECSubOpRead, osdproto.EncodeOSDECSubOpRead,
		func(m *ClusterMessage, v *cephosd.OSDECSubOpRead) { m.ECRead = v },
		func(o *ClusterOutbound) *cephosd.OSDECSubOpRead { return o.ECRead }),
	clusterCodec(ceph.OSDECSubOpReadReplyMessage, osdproto.DecodeOSDECSubOpReadReply, osdproto.EncodeOSDECSubOpReadReply,
		func(m *ClusterMessage, v *cephosd.OSDECSubOpReadReply) { m.ECReadReply = v },
		func(o *ClusterOutbound) *cephosd.OSDECSubOpReadReply { return o.ECReadReply }),
}

var clusterByType = func() map[uint16]*clusterKind {
	index := make(map[uint16]*clusterKind, len(clusterKinds))
	for i := range clusterKinds {
		index[clusterKinds[i].code] = &clusterKinds[i]
	}
	return index
}()

// ClusterMessage is one message a cluster peer delivered, in arrival
// order: the generation of the session it arrived in, its header, owned
// copies of its segments and, for a recognized message, exactly one decoded
// field (the others nil). Its decoded structures alias the segments. The
// reply helpers answer the request as Next received it: editing these
// fields, or a copy of the message, does not change the reply.
// A queued reply spends the handle. A refusal leaves it open, but a
// retry stays bound to the original generation even after loss or reset.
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
	state      daemon.Reply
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
	if m.Decoded != nil {
		if d.Type == ceph.OSDMapMessage {
			var ok bool
			out.OSDMap, ok = m.Decoded.(*osdclient.MapBatch)
			if !ok {
				return nil, fmt.Errorf("%w: unexpected decoded OSD map", message.ErrFrame)
			}
		} else if kind := clusterByType[d.Type]; kind == nil || !kind.assign(out, m.Decoded) {
			return nil, fmt.Errorf("%w: unexpected decoded cluster type %d", message.ErrFrame, d.Type)
		}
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
	var selected *clusterKind
	n := 0
	for i := range clusterKinds {
		kind := &clusterKinds[i]
		if kind.value(&o) != nil {
			selected = kind
			n++
		}
	}
	if o.MapShare != nil {
		n++
	}
	if o.Raw != nil {
		n++
	}
	if n != 1 {
		return message.Message{}, fmt.Errorf("%w: an outbound OSD cluster message needs exactly one field, %d set", cephosd.ErrOSDPeerContent, n)
	}
	if selected != nil {
		return selected.encode(&o, limit)
	}
	if o.MapShare != nil {
		return o.MapShare.encode(features, limit)
	}
	r := o.Raw
	return message.Message{Transaction: r.Transaction, Type: r.Type, Priority: r.Priority, Version: r.Version, CompatVersion: r.CompatVersion, Front: r.Front, Middle: r.Middle, Data: r.Data}, nil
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
	if !h.state.Claim() {
		return nil, daemon.NotSent(ErrClusterReplyDuplicate)
	}
	s, err := func() (presence.Send, error) {
		data, err := build(&h.request, h.peer.cluster.options.MaxFrameSize)
		if err != nil {
			return nil, daemon.NotSent(err)
		}
		return h.peer.send(ctx, h.generation, data)
	}()
	if err != nil {
		h.state.Release()
	}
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
