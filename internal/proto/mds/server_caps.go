package mds

import (
	"bytes"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// checkCapsForm refuses the MClientCaps forms of a session without FLOCK or
// EXPORT_PEER (header 1 and 2), which are not implemented.
func checkCapsForm(features uint64) error {
	if features&featureFlock == 0 || features&featureExportPeer == 0 {
		return serverVersion("MClientCaps header 1 or 2 (a session without FLOCK or EXPORT_PEER) is not implemented")
	}
	return nil
}

// checkCaps refuses MClientCaps content the pinned v12 encoder does not
// write: file_layout_t::to_legacy writes a zero CAS hash, object stripe unit
// and unused field and a non-negative pool; an EXPORT carries only the cap
// peer in its body (zero padding follows), a peer exists only for EXPORT and
// IMPORT, and without MDS_INLINE_DATA the inline data is empty.
func checkCaps(c Caps, features uint64) error {
	if c.Layout.CASHash != 0 || c.Layout.ObjectStripeUnit != 0 || c.Layout.Unused != 0 || c.Layout.Pool < 0 {
		return serverContent("MClientCaps legacy layout carries fields to_legacy does not write")
	}
	if c.Op == CapOpExport {
		body := Caps{Op: c.Op, Size: c.Size, MaxSize: c.MaxSize, TruncateSize: c.TruncateSize, TruncateSeq: c.TruncateSeq,
			MTime: c.MTime, ATime: c.ATime, CTime: c.CTime, TimeWarpSeq: c.TimeWarpSeq}
		body.Layout = c.Layout
		body.Layout.PoolNamespace = ""
		if body.Size != 0 || body.MaxSize != 0 || body.TruncateSize != 0 || body.TruncateSeq != 0 || body.MTime != (Time{}) ||
			body.ATime != (Time{}) || body.CTime != (Time{}) || body.TimeWarpSeq != 0 || body.Layout != (FileLayout{}) {
			return serverContent("MClientCaps EXPORT carries non-export body fields")
		}
	} else if c.Op != CapOpImport && c.Peer != (CapPeer{}) {
		return serverContent("MClientCaps op %d carries a cap peer", c.Op)
	}
	if features&featureMDSInlineData == 0 && len(c.InlineData) != 0 {
		return serverContent("MClientCaps inline data on a session without MDS_INLINE_DATA")
	}
	return nil
}

// EncodeServerCaps builds the MClientCaps 12/1 an MDS sends a client (GRANT,
// REVOKE, TRUNC, EXPORT, IMPORT, FLUSH_ACK, FLUSHSNAP_ACK and the rest are
// the consumer's choice of Op) on a session with FLOCK and EXPORT_PEER, with
// tid as the header TID (the client's flush TID on a FLUSH_ACK or
// FLUSHSNAP_ACK, 0 otherwise). Xattrs is the middle segment. checkCaps'
// content rules apply.
func EncodeServerCaps(c Caps, tid uint64, features uint64, limit uint32) (message.Message, error) {
	if err := checkCapsForm(features); err != nil {
		return message.Message{}, err
	}
	if err := checkCaps(c, features); err != nil {
		return message.Message{}, err
	}
	if err := serverWithin(limit, uint64(len(c.SnapTrace)), uint64(len(c.Xattrs)), uint64(len(c.Flock)), uint64(len(c.InlineData)),
		uint64(len(c.FscryptAuth)), uint64(len(c.FscryptFile)), uint64(len(c.Layout.PoolNamespace))); err != nil {
		return message.Message{}, err
	}
	return serverMessage(ceph.ClientCapsMessage, capsVersion, 1, tid, encodeCapsFront(c), bytes.Clone(c.Xattrs), nil, limit)
}

// decodeServerCaps decodes a client's MClientCaps 12/1 (UPDATE, FLUSH,
// FLUSHSNAP, RELEASE, DROP and the rest) on a session with FLOCK and
// EXPORT_PEER; the xattr blob must exactly fill the middle segment.
func decodeServerCaps(m message.Message, features uint64, limit uint32) (Caps, error) {
	if err := serverEnvelope(m, ceph.ClientCapsMessage, limit, true, false, [2]uint16{capsVersion, 1}); err != nil {
		return Caps{}, err
	}
	if err := checkCapsForm(features); err != nil {
		return Caps{}, err
	}
	c, err := DecodeCaps(m, limit)
	if err != nil {
		return Caps{}, serverDecoded(err)
	}
	if err := checkCaps(c, features); err != nil {
		return Caps{}, err
	}
	return c, nil
}

// CapRelease is a decoded MClientCapRelease: the released capabilities and
// the client's OSD epoch barrier.
type CapRelease struct {
	Items           []CapItem
	OSDEpochBarrier uint32
}

func decodeServerCapRelease(m message.Message, limit uint32) (CapRelease, error) {
	if err := serverEnvelope(m, ceph.ClientCapReleaseMessage, limit, false, false, [2]uint16{2, 1}); err != nil {
		return CapRelease{}, err
	}
	items, barrier, err := DecodeCapRelease(m, limit)
	if err != nil {
		return CapRelease{}, serverDecoded(err)
	}
	return CapRelease{Items: items, OSDEpochBarrier: barrier}, nil
}

// decodeServerLease decodes a client's MClientLease 1/1 (a stock client
// sends RELEASE and RENEW).
func decodeServerLease(m message.Message, limit uint32) (Lease, error) {
	if err := serverEnvelope(m, ceph.ClientLeaseMessage, limit, false, false, [2]uint16{1, 1}); err != nil {
		return Lease{}, err
	}
	l, err := DecodeLease(m, limit)
	return l, serverDecoded(err)
}

// EncodeServerLease builds the MClientLease 1/1 an MDS sends (a REVOKE, or a
// RENEW answer that copies the client's lease); TID 0.
func EncodeServerLease(l Lease, limit uint32) (message.Message, error) {
	if err := serverWithin(limit, uint64(len(l.DentryName))); err != nil {
		return message.Message{}, err
	}
	return serverMessage(ceph.ClientLeaseMessage, 1, 1, 0, EncodeLease(l).Front, nil, nil, limit)
}

// EncodeSnap builds MClientSnap 1/1 (ceph_mds_snap_head, the split inodes and
// realms, then the consumer's snap trace blob); TID 0.
func EncodeSnap(s Snap, limit uint32) (message.Message, error) {
	if uint64(len(s.SplitInos)) > MaxSnapSplitEntries || uint64(len(s.SplitRealms)) > MaxSnapSplitEntries {
		return message.Message{}, serverContent("%d split inodes, %d split realms", len(s.SplitInos), len(s.SplitRealms))
	}
	if uint64(len(s.SplitInos)+len(s.SplitRealms))*8+uint64(len(s.Trace))+snapHeadBytes+41 > uint64(serverLimit(limit)) {
		return message.Message{}, serverContent("%w", wire.ErrLimit)
	}
	e := wire.Encoder{}
	e.U32(s.Op)
	e.U64(s.Split)
	e.U32(uint32(len(s.SplitInos)))
	e.U32(uint32(len(s.SplitRealms)))
	e.U32(uint32(len(s.Trace)))
	for _, v := range s.SplitInos {
		e.U64(v)
	}
	for _, v := range s.SplitRealms {
		e.U64(v)
	}
	e.Raw(s.Trace)
	return serverMessage(ceph.ClientSnapMessage, 1, 1, 0, e.Data, nil, nil, limit)
}

// EncodeQuota builds MClientQuota 1/1 (the inode, its recursive statistics
// and quota_info_t 1/1); TID 0.
func EncodeQuota(q Quota, limit uint32) (message.Message, error) {
	e := wire.Encoder{}
	e.U64(q.Ino)
	encodeTime(&e, q.RCTime)
	e.U64(uint64(q.RBytes))
	e.U64(uint64(q.RFiles))
	e.U64(uint64(q.RSubdirs))
	b := wire.Encoder{}
	b.U64(uint64(q.MaxBytes))
	b.U64(uint64(q.MaxFiles))
	e.Struct(1, 1, b.Data)
	return serverMessage(ceph.ClientQuotaMessage, 1, 1, 0, e.Data, nil, nil, limit)
}

// ClientMetric is one ClientMetricMessage: the metric type and its
// ENCODE_START envelope (version, compat, raw body), which the consumer
// interprets.
type ClientMetric struct {
	Type            uint32
	Version, Compat uint8
	Payload         []byte
}

// ClientMetrics is a decoded MClientMetrics.
type ClientMetrics struct {
	Updates []ClientMetric
}

// clientMetricVersions is each metric type a pinned client encodes (0 CAP_INFO
// through 9 WRITE_IO_SIZES, include/cephfs/metrics/Types.h) with the
// ENCODE_START version and compat its payload writes. Other types have no
// pinned encoder (UnknownPayload writes only its type) and are refused.
var clientMetricVersions = map[uint32][2]uint8{
	0: {1, 1}, 1: {2, 1}, 2: {2, 1}, 3: {2, 1}, 4: {1, 1},
	5: {1, 1}, 6: {1, 1}, 7: {1, 1}, 8: {1, 1}, 9: {1, 1},
}

// decodeClientMetrics decodes MClientMetrics 1/1 (a stock client sends it at
// priority CEPH_MSG_PRIO_HIGH-1): a std::vector of ClientMetricMessage, each
// a u32 type and the payload's envelope at that type's pinned version and
// compat. Payload bodies stay raw, bounded by the frame.
func decodeClientMetrics(m message.Message, limit uint32) (ClientMetrics, error) {
	if err := serverEnvelope(m, ceph.ClientMetricsMessage, limit, false, false, [2]uint16{1, 1}); err != nil {
		return ClientMetrics{}, err
	}
	d := cloneFront(m)
	var out ClientMetrics
	if n := d.Count(4+6, MaxClientMetrics); n != 0 {
		out.Updates = make([]ClientMetric, n)
	}
	for i := range out.Updates {
		u := ClientMetric{Type: d.U32(), Version: d.U8(), Compat: d.U8()}
		u.Payload = cloneOrNil(d.Bytes())
		if v, ok := clientMetricVersions[u.Type]; d.Err() == nil && (!ok || v != [2]uint8{u.Version, u.Compat}) {
			d.Fail(serverContent("client metric type %d at %d/%d", u.Type, u.Version, u.Compat))
		}
		out.Updates[i] = u
	}
	if err := d.Done(); err != nil {
		return ClientMetrics{}, serverDecoded(err)
	}
	return out, nil
}

// InboundReconnect is a decoded MClientReconnect. Version is the header
// version: 5 (compat 4) with realms and the "more" flag, or 3 (compat 3,
// the form a stock client lets an MDSENC session select when the MDS lacks
// MULTI_RECONNECT), which holds only the capabilities: the pinned v3 encoder
// writes no realms (its realm loop sits in the version-1 branch) and no
// "more" flag.
type InboundReconnect struct {
	Version uint16
	Caps    []CapReconnect
	Realms  []RealmReconnect
	More    bool
}

// decodeServerReconnect decodes a client's MClientReconnect from its data
// segment: 5/4, or 3/3 on a session with MDSENC. The v2 and v1 forms of
// sessions without MDSENC are not implemented.
func decodeServerReconnect(m message.Message, features uint64, limit uint32) (InboundReconnect, error) {
	if err := serverEnvelope(m, ceph.ClientReconnectMessage, limit, false, true, [2]uint16{reconnectVersion, reconnectCompat}, [2]uint16{3, 3}); err != nil {
		return InboundReconnect{}, err
	}
	if len(m.Front) != 0 {
		return InboundReconnect{}, message.ErrFrame
	}
	if m.Version == reconnectVersion {
		caps, realms, more, err := DecodeReconnect(m, limit)
		if err != nil {
			return InboundReconnect{}, serverDecoded(err)
		}
		return InboundReconnect{Version: m.Version, Caps: caps, Realms: realms, More: more}, nil
	}
	if features&featureMDSEnc == 0 {
		return InboundReconnect{}, serverVersion("MClientReconnect header 3 on a session without MDSENC")
	}
	raw := bytes.Clone(m.Data)
	d := wire.NewDecoderLimit(raw, uint32(len(raw)))
	caps := decodeReconnectCaps(d)
	if err := d.Done(); err != nil {
		return InboundReconnect{}, serverDecoded(err)
	}
	return InboundReconnect{Version: 3, Caps: caps}, nil
}

// CheckReconnectVersion refuses, with ErrServerMessageVersion, a
// reconnect header version other than the one a stock client selects from
// the CephFS features the accepting MDS advertised in its MClientSession
// (mdsFeatures, a feature_bitset_t image): 5 with MULTI_RECONNECT, 3
// without it.
func CheckReconnectVersion(version uint16, mdsFeatures []byte) error {
	want := uint16(3)
	if FeatureBitsetHas(mdsFeatures, ceph.CephFSFeatureMultiReconnect) {
		want = reconnectVersion
	}
	if version != want {
		return serverVersion("MClientReconnect header %d where the advertised CephFS features select %d", version, want)
	}
	return nil
}

// Reclaim is a decoded MClientReclaim: the uuid of the session to reclaim
// and the flags (ReclaimReset, ReclaimFinish), whose meaning the consumer
// checks.
type Reclaim struct {
	UUID  string
	Flags uint32
}

func decodeServerReclaim(m message.Message, limit uint32) (Reclaim, error) {
	if err := serverEnvelope(m, ceph.ClientReclaimMessage, limit, false, false, [2]uint16{1, 1}); err != nil {
		return Reclaim{}, err
	}
	d := cloneFront(m)
	r := Reclaim{UUID: d.String(), Flags: d.U32()}
	if err := d.Done(); err != nil {
		return Reclaim{}, serverDecoded(err)
	}
	return r, nil
}

// maxReclaimAddresses is the address count ceph.DecodeAddresses admits.
const maxReclaimAddresses = 64

// EncodeReclaimReply builds MClientReclaimReply 1/1 on a session with
// MSG_ADDR2 and the SERVER_NAUTILUS mask, where entity_addrvec_t is written
// in its versioned form: the result, the OSD map epoch and the reclaimed
// session's addresses. Each address needs an IPv4 or IPv6 endpoint (the
// native AF_UNSPEC form is not written); TID 0.
func EncodeReclaimReply(r ReclaimReply, features uint64, limit uint32) (message.Message, error) {
	if features&featureMsgAddr2 == 0 || features&featureServerNautilus != featureServerNautilus {
		return message.Message{}, serverVersion("MClientReclaimReply addresses for a session without MSG_ADDR2 or SERVER_NAUTILUS are not implemented")
	}
	if len(r.Addresses) > maxReclaimAddresses {
		return message.Message{}, serverContent("%d reclaim reply addresses", len(r.Addresses))
	}
	for _, a := range r.Addresses {
		if !a.Endpoint.IsValid() || a.Endpoint.Addr().Zone() != "" {
			return message.Message{}, serverContent("reclaim reply address without an IPv4 or IPv6 endpoint, or with a zone")
		}
		if a.Endpoint.Addr().Is4() && (a.FlowInfo != 0 || a.ScopeID != 0) {
			return message.Message{}, serverContent("IPv4 reclaim reply address with IPv6 fields")
		}
	}
	e := wire.Encoder{}
	e.U32(uint32(r.Result))
	e.U32(r.Epoch)
	ceph.EncodeAddresses(&e, r.Addresses)
	return serverMessage(ceph.ClientReclaimReplyMessage, 1, 1, 0, e.Data, nil, nil, limit)
}
