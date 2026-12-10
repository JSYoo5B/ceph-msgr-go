package cephmsgr

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"sync"

	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Client operation traffic at the OSD role's public acceptor
// (internal/osdrole, "Client operation traffic at an accepting OSD"; part 4).
// A stock OSD's ms_public admits clients and OSD objecter peers under
// stateless_registered_server(0) (ceph/ceph/blob/v20.2.4/src/ceph_osd.cc),
// and OSD::ms_fast_dispatch (osd/OSD.cc) queues CEPH_MSG_OSD_OP 42 and
// CEPH_MSG_OSD_BACKOFF 61 per PG, answers nothing to CEPH_MSG_PING 2 and
// sends MSG_COMMAND 97 to OSD::handle_command. The public session of
// OSDPeerListener carries that traffic:
//
//   - Inbound, every message is delivered in arrival order with its raw
//     segments (OSDControlMessage) and, by type, decoded: MOSDOp as
//     ClientOp, MOSDBackoff as Backoff, MCommand as Command. Everything
//     else, CEPH_MSG_PING included, is delivered raw. The session's
//     authenticated identity, caps and negotiated features are its
//     Identity, the same for every message it delivers; each decoded
//     message also carries the session generation.
//   - Outbound, each message is an explicit consumer call: Reply on a
//     received ClientOp (MOSDOpReply) or Command (MCommandReply), and
//     SendBackoff, SendWatchNotify and SendOSDMap on the session. Their
//     content, result codes, versions and map selection are the
//     consumer's. The library executes no operation, keeps no watch or
//     backoff state, routes nothing by PG and checks no caps; it never
//     replies, acknowledges or shares a map on its own.
//
// Versions (internal/osdrole, "Admitted header versions"). The acceptor
// advertises the MOSDOp and MOSDOpReply selectors (OSDPublicFeatures), so a
// Tentacle peer writes MOSDOp 9/3; a session without the full SERVER_SQUID
// mask is admitted MOSDOp 8/3 only, and any other version ends the
// session with osdproto.ErrRequestVersion. Replies are written 8/2 and MOSDMap
// 4/3; a session that lacks a bit selecting them refuses the send with
// ErrOSDPeerFeature before any write.
//
// Send outcomes are those of the other OSD-role sessions: nil once
// written, an error wrapping messenger.ErrNotSent when nothing was written (the
// session had ended, the context ended first, the message exceeded the
// session's frame limit, a selecting feature was missing or the content
// was malformed), and an messenger.OutcomeUnknownError when the write started and
// failed. A written reply does not mean the peer processed it.

// ErrOSDPeerFeature refuses a send whose encoding needs a feature the
// session did not negotiate. It wraps messenger.ErrNotSent.
var ErrOSDPeerFeature = fmt.Errorf("%w: OSD role session lacks the feature selecting this message", messenger.ErrNotSent)

// ErrOSDReplyDone refuses a second reply through the same received
// operation or command, or a reply whose first attempt was written or has
// an uncertain outcome.
var ErrOSDReplyDone = errors.New("ceph: OSD role reply already sent")

// Features of the public session (include/ceph_features.h; incarnation-2
// masks carry bit 57).
const (
	featurePGID64           = 1 << 9
	featurePGPool3          = 1 << 11
	featureOSDEnc           = 1 << 13
	featureRadosBackoff     = 1<<21 | 1<<57
	featureNewOSDOpEncoding = 1 << 56
	featureNewOSDOpReply    = 1 << 58
	featureServerSquid      = 1<<49 | 1<<57
	featureServerTentacle   = 1<<50 | 1<<57
	osdMapEnvelopeFeatures  = featurePGID64 | featurePGPool3 | featureOSDEnc
	osdOpReplyFeatures      = featurePGID64 | featureNewOSDOpReply
	osdOpRequestV8Features  = 1<<8 | featurePGID64 | featureRadosBackoff | featureNewOSDOpEncoding
	tellCommandMessage      = ceph.TellCommandMessage
)

// OSDBackoffAckBlock is a client's acknowledgement of a BLOCK.
const OSDBackoffAckBlock uint8 = osdproto.BackoffAckBlock

// OSDLocator is an object_locator_t: the pool, the locator key, the
// namespace and the explicit hash (-1 for none).
type OSDLocator struct {
	Pool           int64
	Key, Namespace string
	Hash           int64
}

// OSDReqID is an osd_reqid_t: the requesting entity's type and number,
// its TID and its incarnation.
type OSDReqID struct {
	NameType uint8
	NameNum  uint64
	TID      uint64
	Inc      int32
}

// OSDRawOperation is one ceph_osd_op of a received MOSDOp: opcode, flags,
// the opcode-specific union (include/rados.h) as written, and the input
// bytes its payload_len names in the data segment.
type OSDRawOperation struct {
	Code    uint16
	Flags   uint32
	Union   [osdproto.OperationUnionSize]byte
	Payload []byte
}

// OSDClientOp is one received MOSDOp, as written by the peer
// (messages/MOSDOp.h). Transaction is the header TID, which the reply
// carries and a stock Objecter matches. PG and Shard are the spg_t the
// peer computed; on a session without SERVER_TENTACLE a stock OSD rewrites
// an erasure-coded shard other than 0 (OSD::ms_fast_dispatch,
// OSDMap::pgtemp_undo_primaryfirst), and Shard is delivered unrewritten for
// the consumer to apply that rule. ReqID is the osd_reqid_t as written and
// EffectiveReqID the identity a stock OSD uses (MOSDOp::get_reqid): the
// written one when it names an entity or TID, otherwise the session's
// presented entity, the written incarnation and Transaction. OTEL is the raw v9
// jspan_context structure. Nothing is checked against an OSDMap.
type OSDClientOp struct {
	Generation       uint64
	Transaction      uint64
	Priority         uint16
	Version          uint16
	PG               osd.PG
	Shard            int8
	Hash             uint32
	MapEpoch         uint32
	Flags            uint32
	ReqID            OSDReqID
	EffectiveReqID   OSDReqID
	Trace            [3]uint64
	OTEL             []byte
	ClientInc        uint32
	MTimeSeconds     uint32
	MTimeNanoseconds uint32
	Locator          OSDLocator
	Object           string
	Operations       []OSDRawOperation
	SnapID, SnapSeq  uint64
	Snaps            []uint64
	RetryAttempt     int32
	Features         uint64
	handle           *osdReply
}

// OSDOpReplyOperation is one operation of an MOSDOpReply: the ceph_osd_op
// it answers (a stock OSD returns the request's opcode, flags and union),
// the operation's signed result and its output, whose length becomes
// payload_len.
type OSDOpReplyOperation struct {
	Code   uint16
	Flags  uint32
	Union  [osdproto.OperationUnionSize]byte
	Result int32
	Output []byte
}

// OSDClientOpReply is the content of an MOSDOpReply 8/2
// (messages/MOSDOpReply.h), all of it the consumer's: the object name and
// pg_t, the reply flags (ACK, ONDISK and the request flags a stock OSD
// copies), the aggregate result, bad_replay_version, the map epoch, the
// operations, the retry attempt the request carried, the replay and user
// versions, an optional redirect (request_redirect_t, sent with do_redirect
// set) and the blkin trace (zero for none). Priority is the header
// priority, 0 for the default 127.
type OSDClientOpReply struct {
	Object           string
	PG               osd.PG
	Flags            uint64
	Result           int32
	BadReplayVersion osd.Version
	MapEpoch         uint32
	Operations       []OSDOpReplyOperation
	RetryAttempt     int32
	ReplayVersion    osd.Version
	UserVersion      uint64
	Redirect         *osd.Redirect
	Trace            [3]uint64
	Priority         uint16
}

// OSDClientBackoff is an MOSDBackoff 1/1 (messages/MOSDBackoff.h): the
// spg_t, the map epoch, the op (osd.BackoffBlock, OSDBackoffAckBlock or
// osd.BackoffUnblock), the backoff ID and the [Begin, End) object range in
// hobject_t order. Received, it is delivered decoded whatever its op; a
// stock OSD acts only on ACK_BLOCK (OSD::handle_backoff, PrimaryLogPG).
type OSDClientBackoff struct {
	Generation uint64
	PG         osd.PG
	Shard      int8
	MapEpoch   uint32
	Op         uint8
	ID         uint64
	Begin, End osd.PGCursor
}

// OSDClientCommand is a received MCommand (messages/MCommand.h): the TID
// its reply carries, the FSID, the command words and the bulk input. A
// stock OSD answers it -EACCES unless the session caps are allow *
// (OSD::handle_command); that check is the consumer's.
type OSDClientCommand struct {
	Generation  uint64
	Transaction uint64
	FSID        ceph.FSID
	Command     []string
	Input       []byte
	handle      *osdReply
}

// OSDWatchNotifyMessage is an MWatchNotify 3/1 an OSD sends
// (messages/MWatchNotify.h, osd/Watch.cc): Opcode osd.WatchNotification with
// the notifier's payload, osd.WatchCompletion with the result, the
// replies (ascending by global ID, then cookie) and the missed watchers,
// or osd.WatchDisconnect. Version is the object version and
// NotifierGlobalID the notifier's global ID, both as a stock OSD passes
// them.
type OSDWatchNotifyMessage struct {
	Opcode           uint8
	Cookie           uint64
	Version          uint64
	NotifyID         uint64
	Payload          []byte
	ReturnCode       int32
	NotifierGlobalID uint64
	Replies          []osd.NotifyReply
	Missed           []osd.NotifyIdentity
}

// OSDMapShare is an MOSDMap 4/3 to a public peer: the FSID, the oldest and
// newest epochs the consumer holds (cluster_osdmap_trim_lower_bound and
// newest_map) and the incremental and full maps, each in ascending epoch
// order and each the consumer's encoding for the session's negotiated
// features. A stock OSD shares maps with a peer whose operation carried an
// older epoch (OSDService::maybe_share_map, send_incremental_map); which
// maps and when are the consumer's.
type OSDMapShare struct {
	FSID                      ceph.FSID
	OldestMap, NewestMap      uint32
	IncrementalMaps, FullMaps []osd.MapBlob
}

// osdReply is one reply handle of a received operation or command: its
// session, the transaction and, for a command, the family, fixed at
// receipt.
type osdReply struct {
	peer        *osdPeer
	family      uint16
	transaction uint64
	mu          sync.Mutex
	state       uint8
}

// answer writes m once through h with the state rules of peerReply.answer:
// a reply that was not written may be retried while the session lives; a
// written or uncertain one is final.
func (h *osdReply) answer(ctx context.Context, m message.Message) error {
	h.mu.Lock()
	if h.state != daemon.ReplyOpen {
		h.mu.Unlock()
		return ErrOSDReplyDone
	}
	h.state = daemon.ReplySending
	h.mu.Unlock()
	err := h.peer.send(ctx, m, nil)
	h.mu.Lock()
	defer h.mu.Unlock()
	if err != nil && errors.Is(err, messenger.ErrNotSent) {
		h.state = daemon.ReplyOpen
		return err
	}
	h.state = daemon.ReplyDone
	return err
}

func (p *osdPeer) hasFeatures(mask uint64) bool { return p.features&mask == mask }

// boundedElements refuses n repeated elements of at least each encoded
// bytes that cannot fit in limit, before they are converted or copied.
func boundedElements(limit uint32, n int, each uint64) error {
	if uint64(n) > uint64(limit)/each {
		return daemon.NotSent(fmt.Errorf("%w: %d elements exceed the frame limit", wire.ErrLimit, n))
	}
	return nil
}

// encodeError marks a local encoding refusal as never sent.
func encodeError(err error) error {
	if err == nil || errors.Is(err, messenger.ErrNotSent) {
		return err
	}
	return daemon.NotSent(err)
}

// Reply sends the MOSDOpReply of op on the session it was received on, with
// op's header TID. It needs NEW_OSDOPREPLY_ENCODING and PGID64 on the
// session; at most one reply per received operation is written.
func (op *OSDClientOp) Reply(ctx context.Context, r OSDClientOpReply) error {
	if op == nil || op.handle == nil {
		return daemon.NotSent(errors.New("ceph: no received OSD operation to reply to"))
	}
	h := op.handle
	if !h.peer.hasFeatures(osdOpReplyFeatures) {
		return ErrOSDPeerFeature
	}
	if err := boundedElements(h.peer.limit, len(r.Operations), osdproto.ReplyOperationWireSize); err != nil {
		return err
	}
	reply := osdproto.ServerReply{
		Object: r.Object, PG: osdproto.PG{Pool: r.PG.Pool, Seed: r.PG.Seed}, Flags: r.Flags, Result: r.Result,
		BadReplayVersion: osdproto.Version{Version: r.BadReplayVersion.Version, Epoch: r.BadReplayVersion.Epoch},
		MapEpoch:         r.MapEpoch, RetryAttempt: r.RetryAttempt,
		ReplayVersion: osdproto.Version{Version: r.ReplayVersion.Version, Epoch: r.ReplayVersion.Epoch},
		UserVersion:   r.UserVersion, Trace: r.Trace,
	}
	for _, o := range r.Operations {
		reply.Operations = append(reply.Operations, osdproto.ReplyOperation{Code: o.Code, Flags: o.Flags, Union: o.Union, Result: o.Result, Output: o.Output})
	}
	if r.Redirect != nil {
		reply.Redirect = &osdproto.Redirect{Locator: osdproto.Locator{Pool: r.Redirect.Pool, Key: r.Redirect.Key, Namespace: r.Redirect.Namespace, Hash: r.Redirect.Hash},
			Object: r.Redirect.Object, LegacyInstructions: r.Redirect.LegacyInstructions}
	}
	m, err := osdproto.EncodeServerReply(reply, h.transaction, h.peer.limit)
	if err != nil {
		return encodeError(err)
	}
	if r.Priority != 0 {
		m.Priority = r.Priority
	}
	return h.answer(ctx, m)
}

// Reply sends the MCommandReply of c on the session it was received on,
// with c's TID: the signed result (Linux errno values), the status string
// and the bulk output. At most one reply per received command is written.
func (c *OSDClientCommand) Reply(ctx context.Context, result int32, status string, output []byte) error {
	if c == nil || c.handle == nil {
		return daemon.NotSent(errors.New("ceph: no received OSD command to reply to"))
	}
	h := c.handle
	// CommandReplyFor refuses a reply whose whole message (header included)
	// exceeds the frame limit before anything is built.
	m, err := command.CommandReplyFor(h.family, h.transaction, result, status, output, h.peer.limit)
	if err != nil {
		return encodeError(err)
	}
	return h.answer(ctx, m)
}

func publicSession(s *OSDPeerSession) error {
	if s.identity.Messenger != OSDMessengerPublic {
		return daemon.NotSent(errors.New("ceph: client operation traffic is sent on the public messenger only"))
	}
	return nil
}

// SendBackoff sends an MOSDBackoff BLOCK or UNBLOCK on a public session. A
// stock OSD sends backoffs only to a peer with RADOS_BACKOFF
// (PrimaryLogPG::do_request), so a session without it refuses the send
// with ErrOSDPeerFeature. Which ranges are blocked, the backoff IDs and
// when to unblock are the consumer's; the library tracks none of them.
func (s *OSDPeerSession) SendBackoff(ctx context.Context, b OSDClientBackoff) error {
	if err := publicSession(s); err != nil {
		return err
	}
	if b.Op != osd.BackoffBlock && b.Op != osd.BackoffUnblock {
		return daemon.NotSent(fmt.Errorf("%w: an OSD sends only BLOCK and UNBLOCK", osdproto.ErrOperation))
	}
	if !s.peer.hasFeatures(featureRadosBackoff) {
		return ErrOSDPeerFeature
	}
	m, err := osdproto.EncodeBackoff(osdproto.Backoff{PG: osdproto.PG{Pool: b.PG.Pool, Seed: b.PG.Seed}, Shard: b.Shard, MapEpoch: b.MapEpoch, Op: b.Op, ID: b.ID,
		Begin: internalCursor(b.Begin), End: internalCursor(b.End)}, s.peer.limit)
	if err != nil {
		return encodeError(err)
	}
	return s.peer.send(ctx, m, nil)
}

func internalCursor(c osd.PGCursor) osdproto.PGCursor {
	return osdproto.PGCursor{Key: c.Key, Object: c.Object, Namespace: c.Namespace, Snap: c.Snapshot, Hash: c.Hash, Max: c.Max, Pool: c.Pool, Raw: c.Raw}
}

// SendWatchNotify sends an MWatchNotify 3/1 on a public session.
func (s *OSDPeerSession) SendWatchNotify(ctx context.Context, n OSDWatchNotifyMessage) error {
	if err := publicSession(s); err != nil {
		return err
	}
	if err := errors.Join(boundedElements(s.peer.limit, len(n.Replies), osdproto.NotifyReplyWireSize),
		boundedElements(s.peer.limit, len(n.Missed), osdproto.NotifyIdentityWireSize)); err != nil {
		return daemon.NotSent(err)
	}
	event := osdproto.WatchNotifyEvent{Opcode: n.Opcode, Cookie: n.Cookie, Version: n.Version, NotifyID: n.NotifyID, Payload: n.Payload,
		ReturnCode: n.ReturnCode, NotifierGlobalID: n.NotifierGlobalID}
	for _, r := range n.Replies {
		event.Replies = append(event.Replies, osdproto.NotifyReply{NotifyIdentity: osdproto.NotifyIdentity{GlobalID: r.GlobalID, Cookie: r.Cookie}, Data: r.Data})
	}
	for _, m := range n.Missed {
		event.Missed = append(event.Missed, osdproto.NotifyIdentity{GlobalID: m.GlobalID, Cookie: m.Cookie})
	}
	m, err := osdproto.EncodeWatchNotify(event, s.peer.limit)
	if err != nil {
		return encodeError(err)
	}
	return s.peer.send(ctx, m, nil)
}

// SendOSDMap sends an MOSDMap 4/3 on a public session. It needs PGID64,
// PGPOOL3 and OSDENC on the session: a pinned Tentacle OSD writes older
// envelopes without them, which this role does not encode.
func (s *OSDPeerSession) SendOSDMap(ctx context.Context, share OSDMapShare) error {
	if err := publicSession(s); err != nil {
		return err
	}
	if !s.peer.hasFeatures(osdMapEnvelopeFeatures) {
		return ErrOSDPeerFeature
	}
	if len(share.IncrementalMaps)+len(share.FullMaps) > maps.MaxOSDMapBlobs {
		return daemon.NotSent(fmt.Errorf("%w: more than %d maps", message.ErrFrame, maps.MaxOSDMapBlobs))
	}
	message := maps.OSDMessage{FSID: share.FSID, OldestMap: share.OldestMap, NewestMap: share.NewestMap}
	for _, b := range share.IncrementalMaps {
		message.IncrementalMaps = append(message.IncrementalMaps, maps.OSDBlob{Epoch: b.Epoch, Data: b.Data})
	}
	for _, b := range share.FullMaps {
		message.FullMaps = append(message.FullMaps, maps.OSDBlob{Epoch: b.Epoch, Data: b.Data})
	}
	m, err := maps.EncodeOSDMessage(message, s.peer.limit)
	if err != nil {
		return encodeError(err)
	}
	return s.peer.send(ctx, m, nil)
}

// decodeOSDPublic builds the delivered form of m on a public session.
func (p *osdPeer) decodeOSDPublic(m message.Message) (OSDControlMessage, error) {
	out := rawOSDControl(m, p.peer, p.generation)
	switch m.Type {
	case ceph.OSDOpMessage:
		squid := p.hasFeatures(featureServerSquid)
		if m.Version == 9 && !squid || m.Version == 8 && (squid || !p.hasFeatures(osdOpRequestV8Features)) {
			return out, fmt.Errorf("%w: %d/%d on a session with features %#x", osdproto.ErrRequestVersion, m.Version, m.CompatVersion, p.features)
		}
		r, err := osdproto.DecodeServerRequest(m, p.limit)
		if err != nil {
			return out, err
		}
		op := &OSDClientOp{
			Generation: p.generation, Transaction: m.Transaction, Priority: m.Priority, Version: r.Version,
			PG: osd.PG{Pool: r.PG.Pool, Seed: r.PG.Seed}, Shard: r.Shard, Hash: r.Hash, MapEpoch: r.MapEpoch, Flags: r.Flags,
			ReqID:          OSDReqID(r.ReqID),
			EffectiveReqID: OSDReqID(r.EffectiveReqID(p.peer, p.peerID, m.Transaction)),
			Trace:          r.Trace, OTEL: r.OTEL, ClientInc: r.ClientInc, MTimeSeconds: r.MTimeSeconds, MTimeNanoseconds: r.MTimeNanoseconds,
			Locator: OSDLocator(r.Locator), Object: r.Object, SnapID: r.SnapID, SnapSeq: r.SnapSeq, Snaps: r.Snaps,
			RetryAttempt: r.RetryAttempt, Features: r.Features,
			handle: &osdReply{peer: p, family: m.Type, transaction: m.Transaction},
		}
		op.Operations = make([]OSDRawOperation, len(r.Operations))
		for i, o := range r.Operations {
			op.Operations[i] = OSDRawOperation(o)
		}
		out.ClientOp = op
	case ceph.OSDBackoffMessage:
		b, err := osdproto.DecodeBackoff(m, p.limit)
		if err != nil {
			return out, err
		}
		out.Backoff = &OSDClientBackoff{Generation: p.generation, PG: osd.PG{Pool: b.PG.Pool, Seed: b.PG.Seed}, Shard: b.Shard,
			MapEpoch: b.MapEpoch, Op: b.Op, ID: b.ID, Begin: osdConversions.PGCursor(b.Begin), End: osdConversions.PGCursor(b.End)}
	case tellCommandMessage:
		c, err := command.DecodeMgrCommandRequest(m, p.limit)
		if err != nil {
			return out, err
		}
		out.Command = &OSDClientCommand{Generation: p.generation, Transaction: m.Transaction, FSID: c.FSID, Command: c.Command,
			Input: bytes.Clone(m.Data), handle: &osdReply{peer: p, family: m.Type, transaction: m.Transaction}}
	}
	return out, nil
}
