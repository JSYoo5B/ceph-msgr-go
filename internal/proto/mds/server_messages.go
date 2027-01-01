package mds

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Client traffic at an accepting MDS: the opposite direction of every CLIENT<->MDS envelope this
// package already implements for the CLIENT side. DecodeClientInbound reads
// what a client sends an MDS (MClientSession, MClientReconnect,
// MClientReclaim, MClientRequest, MClientCaps, MClientCapRelease,
// MClientLease and MClientMetrics); the Encode functions below and
// EncodeClientOutbound write what an MDS sends a client (MClientSession,
// MClientReply, MClientRequestForward, MClientCaps, MClientLease,
// MClientSnap, MClientQuota and MClientReclaimReply).
//
// Independently written from the pinned Ceph v20.2.4 sources (commit
// 7f793731f1b39eb4f465e960113d2363c311b964, LGPL-2.1; no code copied): the
// message headers named above, messages/MClientMetrics.h,
// include/cephfs/metrics/Types.h, include/ceph_fs.h, include/ceph_features.h,
// mds/mdstypes.{h,cc}, mds/cephfs_features.h, mds/Server.cc, mds/Locker.cc,
// mds/MetricsHandler.cc, client/Client.cc and msg/Message.cc, whose canonical
// encode turns a zero compat version into the head version.
//
// The older layouts were determined from Ceph v17.2.8
// (f817ceb7f187defb1d021d6328fa833eb8e943b3, LGPL-2.1),
// src/messages/{MClientSession,MClientRequest,MClientCaps,MClientReply}.h.
// The session features and observed client formats select the envelopes.
//
//   - MClientSession 1/1, 5/1 or 7/1: 1 when metadata and supported_features are
//     both empty (feature_bitset_t::empty treats an all-zero bitset as
//     empty). Version 5 ends after flags. Version 7 adds cap auths and the oldest TID.
//   - MClientReconnect 5/4, or 3/3 on a session with MDSENC (29): a stock
//     client writes 5 when the MDS's CephFS features include MULTI_RECONNECT
//     and otherwise lets the connection features choose 3 (MDSENC), 2
//     (FLOCK) or 1. DecodeClientInbound admits 5 and, with MDSENC, 3;
//     CheckReconnectVersion ties the admitted version to the CephFS features
//     the accepting MDS advertised. Forms 2 and 1 are refused.
//   - MClientRequest 5/1 or 6/1 on a session with FS_BTIME (59, shared with
//     MSG_ADDR2 and so always negotiated on msgr2); the embedded request head
//     is decoded by its own version field, 1, 2 or 3. The legacy head of a
//     session without FS_BTIME is refused.
//   - MClientCaps 11/1, 12/1 or 13/1 requires FLOCK (3) and EXPORT_PEER (37).
//     Request 5 and caps 11 omit both fscrypt fields.
//     Version 13 adds subvolume_id (v21.2.2 src/messages/MClientCaps.h).
//     The legacy forms 1 and 2 are refused. Without
//     MDS_INLINE_DATA (40) the pinned encoder writes empty inline data, so a
//     non-empty one is refused in both directions.
//   - MClientCapRelease 2/1; MClientLease, MClientReclaim, MClientReply,
//     MClientRequestForward, MClientSnap, MClientQuota and
//     MClientReclaimReply 1/1 (the Message defaults after normalization);
//     MClientMetrics 1/1.
//   - MClientReclaimReply carries an entity_addrvec_t written with the
//     session's features; it is written only for a session with MSG_ADDR2 and
//     the SERVER_NAUTILUS mask (the versioned address form).
//
// A header version or compat outside this is refused with
// ErrServerMessageVersion (which wraps wire.ErrVersion), as is a form a
// session's features select that is not implemented. Decoders refuse a
// segment the class does not write (message.ErrFrame) and content the pinned
// encoder could not have written with ErrServerMessageContent; encoders
// refuse such content, and any field the selected form would silently drop,
// with ErrServerMessageContent before anything is built. Every decoder and
// encoder counts the 41-byte message header with every segment against the
// frame limit (0 selects wire.DefaultLimit), and every decoded collection is
// bounded before allocation.
//
// Envelope. Outbound messages use priority CEPH_MSG_PRIO_DEFAULT (127; no
// pinned MDS code changes it) and carry a header transaction ID (TID) only
// where the pinned sender sets one: MClientReply and MClientRequestForward
// carry the request's TID and MClientCaps the client's flush TID
// (Locker::handle_client_caps acknowledges a flush with set_client_tid); every
// other outbound message has TID 0. DecodeClientInbound reports the inbound
// TID (a request's TID, a caps flush TID) as ClientInbound.TID.
//
// Raw content. Session state, capabilities, leases, locking and every reply's
// content belong to the consumer. MClientReply's trace, extra and snap blobs,
// MClientSnap's trace, MClientCaps' snap trace, xattrs and lock blobs,
// cap_reconnect_t's lock blob and the metric payloads are consumer bytes,
// bounded by the frame limit; only their envelopes are checked here.

// MaxClientMetrics bounds the metric updates of one MClientMetrics.
const MaxClientMetrics uint32 = 4096

// Connection feature bits (include/ceph_features.h) the client envelopes
// depend on.
const (
	featureFlock          uint64 = 1 << 3
	featureMDSEnc         uint64 = 1 << 29
	featureExportPeer     uint64 = 1 << 37
	featureMDSInlineData  uint64 = 1 << 40
	featureFSBTime        uint64 = 1 << 59 // shares its bit with MSG_ADDR2
	featureMsgAddr2       uint64 = 1 << 59
	featureServerNautilus uint64 = 1<<2 | 1<<28 | 1<<57 // with its incarnation markers
)

const serverPriority uint16 = 127

func serverContent(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{cephmds.ErrServerMessageContent}, args...)...)
}

func serverVersion(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{cephmds.ErrServerMessageVersion}, args...)...)
}

type envelopeSpec struct {
	typ          uint16
	limit        uint32
	middle, data bool
	versions     [][2]uint16
}

// serverEnvelope checks a received message's frame size, type, segments
// (middle and data only where the class writes them) and header version
// before any field is read.
func serverEnvelope(m message.Message, spec envelopeSpec) error {
	h := codec.Header{Type: spec.typ, Middle: spec.middle, Data: spec.data}
	if err := codec.CheckFrame(m, h, spec.limit); err != nil {
		return err
	}
	for _, v := range spec.versions {
		if m.Version == v[0] && m.CompatVersion == v[1] {
			return nil
		}
	}
	return serverVersion("type %#x header %d/%d", spec.typ, m.Version, m.CompatVersion)
}

// serverDecoded maps a body decoder's error: the envelope was already
// admitted, so anything left is content.
func serverDecoded(err error) error {
	if err == nil || errors.Is(err, cephmds.ErrServerMessageContent) || errors.Is(err, cephmds.ErrServerMessageVersion) {
		return err
	}
	return fmt.Errorf("%w: %w", cephmds.ErrServerMessageContent, err)
}

// serverMessage frames an encoded payload with the class's header after
// checking the frame limit.
func serverMessage(m message.Message, limit uint32) (message.Message, error) {
	m.Priority = serverPriority
	if m.FrameSize() > uint64(codec.Limit(limit)) {
		return message.Message{}, serverContent("%w", wire.ErrLimit)
	}
	return m, nil
}

// serverWithin refuses, before anything is built or copied, segment
// content of the given sizes that alone would make the framed message
// exceed the frame limit.
func serverWithin(limit uint32, sizes ...uint64) error {
	size := uint64(message.HeaderSize)
	for _, n := range sizes {
		size += n
	}
	if size > uint64(codec.Limit(limit)) {
		return serverContent("%w", wire.ErrLimit)
	}
	return nil
}

// ClientInbound holds exactly one decoded message a client sends an MDS.
type ClientInbound struct {
	// TID is the message's header transaction ID: a request's TID, a caps
	// message's flush TID, 0 where the client sets none.
	TID uint64

	Session    *cephmds.ClientSession
	Reconnect  *cephmds.InboundReconnect
	Reclaim    *cephmds.Reclaim
	Request    *cephmds.InboundRequest
	Caps       *cephmds.Caps
	CapRelease *cephmds.CapRelease
	Lease      *cephmds.Lease
	Metrics    *cephmds.ClientMetrics
}

// DecodeClientInbound decodes m when its type is one a client sends an MDS
// (see above); known=false and no error for any other type, which the caller
// delivers raw. features is the client session's negotiated feature mask.
// Errors wrap ErrServerMessageVersion, message.ErrFrame, wire.ErrLimit or
// ErrServerMessageContent.
func DecodeClientInbound(m message.Message, features uint64, limit uint32) (inbound ClientInbound, known bool, decodeErr error) {
	defer codec.WrapDecode("ClientInbound", &decodeErr)
	in := ClientInbound{TID: m.Transaction}
	var err error
	switch m.Type {
	case ceph.ClientSessionMessage:
		err = decodeInto(&in.Session, decodeServerSession, m, limit)
	case ceph.ClientReconnectMessage:
		err = decodeInto(&in.Reconnect, func(m message.Message, limit uint32) (cephmds.InboundReconnect, error) {
			return decodeServerReconnect(m, features, limit)
		}, m, limit)
	case ceph.ClientReclaimMessage:
		err = decodeInto(&in.Reclaim, decodeServerReclaim, m, limit)
	case ceph.ClientRequestMessage:
		err = decodeInto(&in.Request, func(m message.Message, limit uint32) (cephmds.InboundRequest, error) {
			return decodeServerRequest(m, features, limit)
		}, m, limit)
	case ceph.ClientCapsMessage:
		err = decodeInto(&in.Caps, func(m message.Message, limit uint32) (cephmds.Caps, error) {
			return decodeServerCaps(m, features, limit)
		}, m, limit)
	case ceph.ClientCapReleaseMessage:
		err = decodeInto(&in.CapRelease, decodeServerCapRelease, m, limit)
	case ceph.ClientLeaseMessage:
		err = decodeInto(&in.Lease, decodeServerLease, m, limit)
	case ceph.ClientMetricsMessage:
		err = decodeInto(&in.Metrics, decodeClientMetrics, m, limit)
	default:
		return ClientInbound{}, false, nil
	}
	if err != nil {
		return ClientInbound{}, true, err
	}
	return in, true, nil
}

// ClientFormats selects the older trailers observed on one CLIENT generation.
// The zero value uses the current formats. Negotiated features still apply.
type ClientFormats struct {
	Session5 bool
	Caps11   bool
}

// EncodeClientOutbound encodes the one set field of o with its encoder for a
// client session with the given negotiated features. A ClientOutbound with
// no field or more than one set, or with a TID on a message that carries
// none, is refused with ErrServerMessageContent.
func (f ClientFormats) EncodeClientOutbound(o cephmds.ClientOutbound, features uint64, limit uint32) (message.Message, error) {
	var set []func() (message.Message, error)
	tid := false
	add := func(present, carriesTID bool, encode func() (message.Message, error)) {
		if present {
			set = append(set, encode)
			tid = carriesTID
		}
	}
	add(o.Session != nil, false, func() (message.Message, error) {
		s := *o.Session
		if f.Session5 && sessionVersion(s) != 1 {
			if s.Version != 0 && s.Version != 5 {
				return message.Message{}, serverVersion("client needs MClientSession 5, got %d", s.Version)
			}
			s.Version = 5
		}
		return EncodeServerSession(s, limit)
	})
	add(o.Reply != nil, true, func() (message.Message, error) { return EncodeClientReply(*o.Reply, o.TID, limit) })
	add(o.Forward != nil, true, func() (message.Message, error) { return EncodeRequestForward(*o.Forward, o.TID, limit) })
	add(o.Caps != nil, true, func() (message.Message, error) { return f.EncodeServerCaps(*o.Caps, o.TID, features, limit) })
	add(o.Lease != nil, false, func() (message.Message, error) { return EncodeServerLease(*o.Lease, limit) })
	add(o.Snap != nil, false, func() (message.Message, error) { return EncodeSnap(*o.Snap, limit) })
	add(o.Quota != nil, false, func() (message.Message, error) { return EncodeQuota(*o.Quota, limit) })
	add(o.ReclaimReply != nil, false, func() (message.Message, error) {
		return EncodeReclaimReply(*o.ReclaimReply, features, limit)
	})
	if len(set) != 1 {
		return message.Message{}, serverContent("%d messages set in one ClientOutbound", len(set))
	}
	if !tid && o.TID != 0 {
		return message.Message{}, serverContent("TID %d on a message whose pinned sender sets none", o.TID)
	}
	return set[0]()
}

// cloneFront returns a decoder over an owned copy of m's front, limited to
// its length.
func cloneFront(m message.Message) *wire.Decoder {
	front := bytes.Clone(m.Front)
	return wire.NewDecoderLimit(front, uint32(len(front)))
}
