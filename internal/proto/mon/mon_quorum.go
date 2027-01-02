package mon

import (
	"cmp"
	"encoding/binary"
	"fmt"
	"strings"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// MON-to-MON messages.
// Types are from ceph/ceph/blob/v20.2.4/src/msg/Message.h; layouts and
// header versions are the pinned message headers named on each type
// (ceph/ceph/blob/v20.2.4/src/messages/). Codec rules shared with the
// service messages are in package internal/proto/codec. Every message here is sent and
// received on a MON-peer session; its decoded fields are what the sender
// wrote, and none is checked against the receiver's state: the dispatch
// guards (caps, epochs, membership, synchronizing state) are the
// consumer's.

// Ops of the MON-to-MON messages, from their headers.
const (
	MonProbeOpProbe           int32 = 1
	MonProbeOpReply           int32 = 2
	MonProbeOpSlurp           int32 = 3
	MonProbeOpSlurpLatest     int32 = 4
	MonProbeOpData            int32 = 5
	MonProbeOpMissingFeatures int32 = 6

	MonSyncOpGetCookieFull   uint32 = 1
	MonSyncOpGetCookieRecent uint32 = 2
	MonSyncOpCookie          uint32 = 3
	MonSyncOpGetChunk        uint32 = 4
	MonSyncOpChunk           uint32 = 5
	MonSyncOpLastChunk       uint32 = 6
	MonSyncOpNoCookie        uint32 = 8

	MonElectionOpPropose int32 = 1
	MonElectionOpAck     int32 = 2
	MonElectionOpNak     int32 = 3
	MonElectionOpVictory int32 = 4

	MonPingOpPing  uint8 = 1
	MonPingOpReply uint8 = 2

	MonPaxosOpCollect  int32 = 1
	MonPaxosOpLast     int32 = 2
	MonPaxosOpBegin    int32 = 3
	MonPaxosOpAccept   int32 = 4
	MonPaxosOpCommit   int32 = 5
	MonPaxosOpLease    int32 = 6
	MonPaxosOpLeaseAck int32 = 7

	MonTimeCheckOpPing   int32 = 1
	MonTimeCheckOpPong   int32 = 2
	MonTimeCheckOpReport int32 = 3

	MonScrubOpScrub  uint8 = 1
	MonScrubOpResult uint8 = 2
)

// EntityInst writes i. An address without an endpoint is written as a
// pinned encoder with MSG_ADDR2 writes an AF_UNSPEC entity_addr_t: its type
// and nonce, then sizeof(sockaddr_storage-union) zero bytes, the form
// DecodeAddress reads back as an address without an endpoint.
func encodeEntityInst(e *codec.MonEncoder, i cephmon.EntityInst) {
	e.U8(i.Type)
	e.U64(uint64(i.Num))
	if i.Address.Endpoint.IsValid() {
		e.Address(i.Address)
		return
	}
	e.U8(1)
	e.Struct(1, 1, func(b *codec.MonEncoder) {
		b.U32(i.Address.Type)
		b.U32(i.Address.Nonce)
		b.Bytes(make([]byte, 28))
	})
}

func decodeEntityInst(d *wire.Decoder) cephmon.EntityInst {
	return cephmon.EntityInst{Type: d.U8(), Num: int64(d.U64()), Address: codec.DecodeAddress(d)}
}

func compareEntityName(a, b ceph.EntityName) int {
	return cmp.Or(cmp.Compare(a.Type, b.Type), strings.Compare(a.ID, b.ID))
}

// EncodeMonProbe builds MMonProbe 8/5.
func EncodeMonProbe(p cephmon.MonProbe, features uint64, limit uint32) (message.Message, error) {
	if len(p.MonMap) > 0 && features&(codec.MonFeatureMonEnc|codec.MonFeatureMsgAddr2) != codec.MonFeatureMonEnc|codec.MonFeatureMsgAddr2 {
		return message.Message{}, ceph.ErrMonMessageFeature
	}
	e := codec.NewMonEncoder(limit)
	e.Raw(p.FSID[:])
	e.U32(uint32(p.Op))
	e.String(p.Name)
	e.Int32Set(p.Quorum)
	e.Bytes(p.MonMap)
	e.Bool(p.HasEverJoined)
	e.U64(p.PaxosFirst)
	e.U64(p.PaxosLast)
	e.U64(p.RequiredFeatures)
	e.U8(p.MonRelease)
	e.U32(uint32(p.Leader))
	return e.Message(codec.Header{Type: ceph.MonProbeMessage, Version: 8, Compat: 5, Priority: codec.MonPriorityDefault}, nil, nil)
}

// DecodeMonProbe reads MMonProbe 8/5. Byte slices alias m.
func DecodeMonProbe(m message.Message, limit uint32) (p cephmon.MonProbe, err error) {
	defer codec.AbortDecode("MMonProbe", &p, &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.MonProbeMessage, Version: 8, Compat: 5}, limit)
	if err != nil {
		return p, err
	}
	p.FSID = codec.DecodeFSID(d)
	p.Op = int32(d.U32())
	p.Name = d.String()
	p.Quorum = codec.DecodeInt32Set(d)
	p.MonMap = d.Bytes()
	p.HasEverJoined = d.Bool()
	p.PaxosFirst, p.PaxosLast = d.U64(), d.U64()
	p.RequiredFeatures = d.U64()
	p.MonRelease = d.U8()
	p.Leader = int32(d.U32())
	return p, d.Done()
}

// EncodeMonSync builds MMonSync 2/2.
func EncodeMonSync(s cephmon.MonSync, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit)
	e.U32(s.Op)
	e.U64(s.Cookie)
	e.U64(s.LastCommitted)
	e.String(s.LastKey[0])
	e.String(s.LastKey[1])
	e.Bytes(s.Chunk)
	encodeEntityInst(e, s.ReplyTo)
	return e.Message(codec.Header{Type: ceph.MonSyncMessage, Version: 2, Compat: 2, Priority: codec.MonPriorityDefault}, nil, nil)
}

// DecodeMonSync reads MMonSync 2/2. Chunk aliases m.
func DecodeMonSync(m message.Message, limit uint32) (s cephmon.MonSync, err error) {
	defer codec.AbortDecode("MMonSync", &s, &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.MonSyncMessage, Version: 2, Compat: 2}, limit)
	if err != nil {
		return s, err
	}
	s.Op, s.Cookie, s.LastCommitted = d.U32(), d.U64(), d.U64()
	s.LastKey = [2]string{d.String(), d.String()}
	s.Chunk = d.Bytes()
	s.ReplyTo = decodeEntityInst(d)
	return s, d.Done()
}

// EncodeMonElection builds MMonElection 9/5.
func EncodeMonElection(m cephmon.MonElection, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit)
	e.Raw(m.FSID[:])
	e.U32(uint32(m.Op))
	e.U32(m.Epoch)
	e.Bytes(m.MonMap)
	e.Int32Set(m.Quorum)
	e.U64(m.QuorumFeatures)
	e.U64(0)
	e.U64(0)
	e.Bytes(m.Sharing)
	e.Struct(1, 1, func(b *codec.MonEncoder) { b.U64(m.MonFeatures) })
	codec.EncodeSortedStringMap(e, m.Metadata)
	e.U8(m.MonRelease)
	e.Bytes(m.Scoring)
	e.U8(m.Strategy)
	return e.Message(codec.Header{Type: ceph.MonElectionMessage, Version: 9, Compat: 5, Priority: codec.MonPriorityDefault}, nil, nil)
}

// DecodeMonElection reads MMonElection 9/5. Byte slices alias m.
func DecodeMonElection(msg message.Message, limit uint32) (m cephmon.MonElection, err error) {
	defer codec.AbortDecode("MMonElection", &m, &err)
	d, err := codec.MonDecoder(msg, codec.Header{Type: ceph.MonElectionMessage, Version: 9, Compat: 5}, limit)
	if err != nil {
		return m, err
	}
	m.FSID = codec.DecodeFSID(d)
	m.Op = int32(d.U32())
	m.Epoch = d.U32()
	m.MonMap = d.Bytes()
	m.Quorum = codec.DecodeInt32Set(d)
	m.QuorumFeatures = d.U64()
	d.U64()
	d.U64()
	m.Sharing = d.Bytes()
	v, p := d.Struct(1)
	m.MonFeatures = p.U64()
	codec.End(d, v, 1, p)
	m.Metadata = codec.DecodeSortedStringMap(d, codec.MaxMgrMapEntries, nil)
	m.MonRelease = d.U8()
	m.Scoring = d.Bytes()
	m.Strategy = d.U8()
	return m, d.Done()
}

// EncodeMonPing builds MMonPing 1/1.
func EncodeMonPing(p cephmon.MonPing, limit uint32) (message.Message, error) {
	head := uint64(1 + 8 + 4 + len(p.Tracker))
	var pad uint64
	if uint64(p.MinMessageSize) > head {
		pad = uint64(p.MinMessageSize) - head
	}
	e := codec.NewMonEncoder(limit)
	if !e.Take(0) || head+4+pad > e.Room() {
		return message.Message{}, wire.ErrLimit
	}
	e.U8(p.Op)
	codec.EncodeUTime(e, p.Stamp)
	e.Bytes(p.Tracker)
	e.U32(uint32(pad))
	e.Raw(make([]byte, pad))
	return e.Message(codec.Header{Type: ceph.MonPingMessage, Version: 1, Compat: 1, Priority: codec.MonPriorityDefault}, nil, nil)
}

// DecodeMonPing reads MMonPing 1/1. Tracker aliases m.
func DecodeMonPing(m message.Message, limit uint32) (p cephmon.MonPing, err error) {
	defer codec.AbortDecode("MMonPing", &p, &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.MonPingMessage, Version: 1, Compat: 1}, limit)
	if err != nil {
		return p, err
	}
	p.Op = d.U8()
	p.Stamp = codec.DecodeUTime(d)
	p.Tracker = d.Bytes()
	p.Padding = d.U32()
	d.Raw(p.Padding)
	if d.Err() == nil {
		p.MinMessageSize = uint32(1+8+4+len(p.Tracker)) + p.Padding
	}
	return p, d.Done()
}

// EncodeMonPaxos builds MMonPaxos 4/3.
func EncodeMonPaxos(p cephmon.MonPaxos, limit uint32) (message.Message, error) {
	if !codec.Ascending(p.Values, func(a, b cephmon.MonPaxosValue) int { return cmp.Compare(a.Version, b.Version) }) {
		return message.Message{}, fmt.Errorf("%w: Paxos value versions are not strictly ascending", ceph.ErrMonMessageContent)
	}
	e := codec.NewMonEncoder(limit)
	e.U32(p.Epoch)
	e.U32(uint32(p.Op))
	e.U64(p.FirstCommitted)
	e.U64(p.LastCommitted)
	e.U64(p.PNFrom)
	e.U64(p.PN)
	e.U64(p.UncommittedPN)
	codec.EncodeUTime(e, p.LeaseTimestamp)
	codec.EncodeUTime(e, p.SentTimestamp)
	e.U64(p.LatestVersion)
	e.Bytes(p.LatestValue)
	e.U32(uint32(len(p.Values)))
	for _, v := range p.Values {
		e.U64(v.Version)
		e.Bytes(v.Value)
	}
	e.Bytes(p.FeatureMap)
	return e.Message(codec.Header{Type: ceph.MonPaxosMessage, Version: 4, Compat: 3, Priority: codec.MonPriorityDefault}, nil, nil)
}

// DecodeMonPaxos reads MMonPaxos 4/3. Byte slices alias m.
func DecodeMonPaxos(m message.Message, limit uint32) (p cephmon.MonPaxos, err error) {
	defer codec.AbortDecode("MMonPaxos", &p, &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.MonPaxosMessage, Version: 4, Compat: 3}, limit)
	if err != nil {
		return p, err
	}
	p.Epoch = d.U32()
	p.Op = int32(d.U32())
	p.FirstCommitted, p.LastCommitted = d.U64(), d.U64()
	p.PNFrom, p.PN, p.UncommittedPN = d.U64(), d.U64(), d.U64()
	p.LeaseTimestamp, p.SentTimestamp = codec.DecodeUTime(d), codec.DecodeUTime(d)
	p.LatestVersion = d.U64()
	p.LatestValue = d.Bytes()
	n := d.Count(12, codec.MaxMonEntries)
	p.Values = make([]cephmon.MonPaxosValue, 0, n)
	for i := 0; i < n && d.Err() == nil; i++ {
		p.Values = append(p.Values, cephmon.MonPaxosValue{Version: d.U64(), Value: d.Bytes()})
	}
	if !codec.Ascending(p.Values, func(a, b cephmon.MonPaxosValue) int { return cmp.Compare(a.Version, b.Version) }) {
		d.Fail(fmt.Errorf("%w: Paxos value versions are not strictly ascending", message.ErrFrame))
	}
	p.FeatureMap = d.Bytes()
	return p, d.Done()
}

// EncodeMonJoin builds MMonJoin 3/2; the pinned encoder asserts
// SERVER_NAUTILUS.
func EncodeMonJoin(j cephmon.MonJoin, features uint64, limit uint32) (message.Message, error) {
	if features&codec.MonFeatureServerNautilus != codec.MonFeatureServerNautilus {
		return message.Message{}, ceph.ErrMonMessageFeature
	}
	e := codec.NewMonEncoder(limit)
	codec.PaxosPrefix(e, j.PaxosVersion)
	e.Raw(j.FSID[:])
	e.String(j.Name)
	e.Addresses(j.Addresses)
	codec.EncodeSortedStringMap(e, j.CrushLoc)
	e.Bool(j.ForceLoc)
	return e.Message(codec.Header{Type: ceph.MonJoinMessage, Version: 3, Compat: 2, Priority: codec.MonPriorityDefault}, nil, nil)
}

// DecodeMonJoin reads MMonJoin 3/2.
func DecodeMonJoin(m message.Message, limit uint32) (j cephmon.MonJoin, err error) {
	defer codec.AbortDecode("MMonJoin", &j, &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.MonJoinMessage, Version: 3, Compat: 2}, limit)
	if err != nil {
		return j, err
	}
	j.PaxosVersion = codec.DecodePaxos(d)
	j.FSID = codec.DecodeFSID(d)
	j.Name = d.String()
	j.Addresses = codec.DecodeAddresses(d)
	j.CrushLoc = codec.DecodeSortedStringMap(d, codec.MaxMgrMapEntries, nil)
	j.ForceLoc = d.Bool()
	return j, d.Done()
}

const (
	nestedHeaderSize = 53
	nestedFooterSize = 13
)

func encodeNested(e *codec.MonEncoder, n cephmon.MonNestedMessage) {
	if !e.Take(0) {
		return
	}
	if uint64(len(n.Front))+uint64(len(n.Middle))+uint64(len(n.Data))+nestedHeaderSize+nestedFooterSize+12 > e.Room() {
		e.Fail(wire.ErrLimit)
		return
	}
	h := make([]byte, nestedHeaderSize)
	binary.LittleEndian.PutUint64(h[0:], n.Sequence)
	binary.LittleEndian.PutUint64(h[8:], n.Transaction)
	binary.LittleEndian.PutUint16(h[16:], n.Type)
	binary.LittleEndian.PutUint16(h[18:], n.Priority)
	binary.LittleEndian.PutUint16(h[20:], n.Version)
	binary.LittleEndian.PutUint32(h[22:], uint32(len(n.Front)))
	binary.LittleEndian.PutUint32(h[26:], uint32(len(n.Middle)))
	binary.LittleEndian.PutUint32(h[30:], uint32(len(n.Data)))
	binary.LittleEndian.PutUint16(h[34:], n.DataOffset)
	h[36] = n.SourceType
	binary.LittleEndian.PutUint64(h[37:], uint64(n.SourceNum))
	binary.LittleEndian.PutUint16(h[45:], n.CompatVersion)
	binary.LittleEndian.PutUint32(h[49:], wire.CRC(0, h[:49]))
	e.Raw(h)
	e.U32(wire.CRC(0, n.Front))
	e.U32(wire.CRC(0, n.Middle))
	e.U32(wire.CRC(0, n.Data))
	e.U8(1) // CEPH_MSG_FOOTER_COMPLETE
	e.Bytes(n.Front)
	e.Bytes(n.Middle)
	e.Bytes(n.Data)
}

func decodeNested(d *wire.Decoder) (n cephmon.MonNestedMessage) {
	h := d.Raw(nestedHeaderSize)
	if h == nil {
		return n
	}
	n.Sequence = binary.LittleEndian.Uint64(h[0:])
	n.Transaction = binary.LittleEndian.Uint64(h[8:])
	n.Type = binary.LittleEndian.Uint16(h[16:])
	n.Priority = binary.LittleEndian.Uint16(h[18:])
	n.Version = binary.LittleEndian.Uint16(h[20:])
	front, middle, data := binary.LittleEndian.Uint32(h[22:]), binary.LittleEndian.Uint32(h[26:]), binary.LittleEndian.Uint32(h[30:])
	n.DataOffset = binary.LittleEndian.Uint16(h[34:])
	n.SourceType = h[36]
	n.SourceNum = int64(binary.LittleEndian.Uint64(h[37:]))
	n.CompatVersion = binary.LittleEndian.Uint16(h[45:])
	n.HeaderCRC = binary.LittleEndian.Uint32(h[49:])
	n.FrontCRC, n.MiddleCRC, n.DataCRC = d.U32(), d.U32(), d.U32()
	n.Flags = d.U8()
	n.Front, n.Middle, n.Data = d.Bytes(), d.Bytes(), d.Bytes()
	if d.Err() == nil && (uint32(len(n.Front)) != front || uint32(len(n.Middle)) != middle || uint32(len(n.Data)) != data) {
		d.Fail(fmt.Errorf("%w: nested message lengths differ from its header", message.ErrFrame))
	}
	return n
}

// EncodeMonForward builds MForward 4/4; the pinned encoder writes it only
// to a peer with SERVER_NAUTILUS. The nested message is written as the
// consumer encoded it, for features & ConFeatures.
func EncodeMonForward(f cephmon.MonForward, features uint64, limit uint32) (message.Message, error) {
	if features&codec.MonFeatureServerNautilus != codec.MonFeatureServerNautilus {
		return message.Message{}, ceph.ErrMonMessageFeature
	}
	e := codec.NewMonEncoder(limit)
	e.U64(f.TID)
	e.U8(f.ClientType)
	e.Addresses(f.ClientAddrs)
	e.Address(f.ClientSocketAddr)
	e.Struct(4, 4, func(b *codec.MonEncoder) { b.String(f.Caps) })
	encodeNested(e, f.Message)
	e.U64(f.ConFeatures)
	e.U32(f.Entity.Type)
	e.String(f.Entity.ID)
	return e.Message(codec.Header{Type: ceph.MonForwardMessage, Version: 4, Compat: 4, Priority: codec.MonPriorityDefault}, nil, nil)
}

// DecodeMonForward reads MForward 4/4. Byte slices alias m.
func DecodeMonForward(m message.Message, limit uint32) (f cephmon.MonForward, err error) {
	defer codec.AbortDecode("MForward", &f, &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.MonForwardMessage, Version: 4, Compat: 4}, limit)
	if err != nil {
		return f, err
	}
	f.TID = d.U64()
	f.ClientType = d.U8()
	f.ClientAddrs = codec.DecodeAddresses(d)
	f.ClientSocketAddr = codec.DecodeAddress(d)
	v, p := d.Struct(4)
	f.Caps = p.String()
	codec.End(d, v, 4, p)
	f.Message = decodeNested(d)
	f.ConFeatures = d.U64()
	f.Entity = ceph.EntityName{Type: d.U32(), ID: d.String()}
	return f, d.Done()
}

// unsetEntityInst is a default entity_inst_t: entity_name_t type 0 and
// number 0 and an AF_UNSPEC address of type 0 and nonce 0.
func encodeUnsetEntityInst(e *codec.MonEncoder) {
	encodeEntityInst(e, cephmon.EntityInst{})
}

// EncodeMonRoute builds MRoute 3/3.
func EncodeMonRoute(r cephmon.MonRoute, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit)
	e.U64(r.SessionMonTID)
	encodeUnsetEntityInst(e)
	e.Bool(r.Message != nil)
	if r.Message != nil {
		encodeNested(e, *r.Message)
	}
	e.U32(r.SendOSDMapFirst)
	return e.Message(codec.Header{Type: ceph.MonRouteMessage, Version: 3, Compat: 3, Priority: codec.MonPriorityDefault}, nil, nil)
}

// DecodeMonRoute reads MRoute 3/3. Byte slices alias m.
func DecodeMonRoute(m message.Message, limit uint32) (r cephmon.MonRoute, err error) {
	defer codec.AbortDecode("MRoute", &r, &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.MonRouteMessage, Version: 3, Compat: 3}, limit)
	if err != nil {
		return r, err
	}
	r.SessionMonTID = d.U64()
	decodeEntityInst(d)
	if d.Bool() {
		n := decodeNested(d)
		r.Message = &n
	}
	r.SendOSDMapFirst = d.U32()
	return r, d.Done()
}

func byRank(a, b cephmon.MonTimeValue) int { return cmp.Compare(a.Rank, b.Rank) }

// EncodeMonTimeCheck2 builds MTimeCheck2 1/1.
func EncodeMonTimeCheck2(t cephmon.MonTimeCheck2, limit uint32) (message.Message, error) {
	if !codec.Ascending(t.Skews, byRank) || !codec.Ascending(t.Latencies, byRank) {
		return message.Message{}, fmt.Errorf("%w: ranks are not strictly ascending", ceph.ErrMonMessageContent)
	}
	e := codec.NewMonEncoder(limit)
	e.U32(uint32(t.Op))
	e.U64(t.Epoch)
	e.U64(t.Round)
	codec.EncodeUTime(e, t.Timestamp)
	for _, values := range [][]cephmon.MonTimeValue{t.Skews, t.Latencies} {
		e.U32(uint32(len(values)))
		for _, v := range values {
			e.U32(uint32(v.Rank))
			codec.EncodeFloat64(e, v.Value)
		}
	}
	return e.Message(codec.Header{Type: ceph.MonTimeCheck2Message, Version: 1, Compat: 1, Priority: codec.MonPriorityDefault}, nil, nil)
}

// DecodeMonTimeCheck2 reads MTimeCheck2 1/1.
func DecodeMonTimeCheck2(m message.Message, limit uint32) (t cephmon.MonTimeCheck2, err error) {
	defer codec.AbortDecode("MTimeCheck2", &t, &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.MonTimeCheck2Message, Version: 1, Compat: 1}, limit)
	if err != nil {
		return t, err
	}
	t.Op = int32(d.U32())
	t.Epoch, t.Round = d.U64(), d.U64()
	t.Timestamp = codec.DecodeUTime(d)
	for _, out := range []*[]cephmon.MonTimeValue{&t.Skews, &t.Latencies} {
		n := d.Count(12, codec.MaxMonEntries)
		values := make([]cephmon.MonTimeValue, 0, n)
		for i := 0; i < n && d.Err() == nil; i++ {
			values = append(values, cephmon.MonTimeValue{Rank: int32(d.U32()), Value: codec.DecodeFloat64(d)})
		}
		if !codec.Ascending(values, byRank) {
			d.Fail(fmt.Errorf("%w: ranks are not strictly ascending", message.ErrFrame))
		}
		*out = values
	}
	return t, d.Done()
}

// EncodeMonScrub builds MMonScrub 2/2.
func EncodeMonScrub(s cephmon.MonScrub, limit uint32) (message.Message, error) {
	if !codec.Ascending(s.PrefixCRC, func(a, b cephmon.MonScrubCRC) int { return strings.Compare(a.Prefix, b.Prefix) }) ||
		!codec.Ascending(s.PrefixKeys, func(a, b cephmon.MonScrubKeys) int { return strings.Compare(a.Prefix, b.Prefix) }) {
		return message.Message{}, fmt.Errorf("%w: scrub prefixes are not strictly ascending", ceph.ErrMonMessageContent)
	}
	e := codec.NewMonEncoder(limit)
	e.U8(s.Op)
	e.U64(s.Version)
	e.Struct(1, 1, func(b *codec.MonEncoder) {
		b.U32(uint32(len(s.PrefixCRC)))
		for _, c := range s.PrefixCRC {
			b.String(c.Prefix)
			b.U32(c.CRC)
		}
		b.U32(uint32(len(s.PrefixKeys)))
		for _, k := range s.PrefixKeys {
			b.String(k.Prefix)
			b.U64(k.Keys)
		}
	})
	e.U32(uint32(s.NumKeys))
	e.String(s.Key[0])
	e.String(s.Key[1])
	return e.Message(codec.Header{Type: ceph.MonScrubMessage, Version: 2, Compat: 2, Priority: codec.MonPriorityDefault}, nil, nil)
}

// DecodeMonScrub reads MMonScrub 2/2.
func DecodeMonScrub(m message.Message, limit uint32) (s cephmon.MonScrub, err error) {
	defer codec.AbortDecode("MMonScrub", &s, &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.MonScrubMessage, Version: 2, Compat: 2}, limit)
	if err != nil {
		return s, err
	}
	s.Op = d.U8()
	s.Version = d.U64()
	v, p := d.Struct(1)
	n := p.Count(8, codec.MaxMonEntries)
	for i := 0; i < n && p.Err() == nil; i++ {
		s.PrefixCRC = append(s.PrefixCRC, cephmon.MonScrubCRC{Prefix: p.String(), CRC: p.U32()})
	}
	n = p.Count(12, codec.MaxMonEntries)
	for i := 0; i < n && p.Err() == nil; i++ {
		s.PrefixKeys = append(s.PrefixKeys, cephmon.MonScrubKeys{Prefix: p.String(), Keys: p.U64()})
	}
	if !codec.Ascending(s.PrefixCRC, func(a, b cephmon.MonScrubCRC) int { return strings.Compare(a.Prefix, b.Prefix) }) ||
		!codec.Ascending(s.PrefixKeys, func(a, b cephmon.MonScrubKeys) int { return strings.Compare(a.Prefix, b.Prefix) }) {
		p.Fail(fmt.Errorf("%w: scrub prefixes are not strictly ascending", message.ErrFrame))
	}
	codec.End(d, v, 1, p)
	s.NumKeys = int32(d.U32())
	s.Key = [2]string{d.String(), d.String()}
	return s, d.Done()
}

// EncodeMonGlobalID builds MMonGlobalID 1/1.
func EncodeMonGlobalID(g cephmon.MonGlobalID, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit)
	codec.PaxosPrefix(e, g.PaxosVersion)
	e.U64(g.OldMaxID)
	return e.Message(codec.Header{Type: ceph.MonGlobalIDMessage, Version: 1, Compat: 1, Priority: codec.MonPriorityDefault}, nil, nil)
}

// DecodeMonGlobalID reads MMonGlobalID 1/1.
func DecodeMonGlobalID(m message.Message, limit uint32) (g cephmon.MonGlobalID, err error) {
	defer codec.AbortDecode("MMonGlobalID", &g, &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.MonGlobalIDMessage, Version: 1, Compat: 1}, limit)
	if err != nil {
		return g, err
	}
	g.PaxosVersion = codec.DecodePaxos(d)
	g.OldMaxID = d.U64()
	return g, d.Done()
}

// EncodeMonUsedPendingKeys builds MMonUsedPendingKeys 1/1.
func EncodeMonUsedPendingKeys(u cephmon.MonUsedPendingKeys, limit uint32) (message.Message, error) {
	if !codec.Ascending(u.Keys, func(a, b cephmon.MonUsedPendingKey) int { return compareEntityName(a.Entity, b.Entity) }) {
		return message.Message{}, fmt.Errorf("%w: entity names are not strictly ascending", ceph.ErrMonMessageContent)
	}
	e := codec.NewMonEncoder(limit)
	codec.PaxosPrefix(e, u.PaxosVersion)
	e.U32(uint32(len(u.Keys)))
	for _, k := range u.Keys {
		if len(k.Key.Secret) > 0xffff {
			return message.Message{}, fmt.Errorf("%w: secret longer than 65535 bytes", ceph.ErrMonMessageContent)
		}
		e.U32(k.Entity.Type)
		e.String(k.Entity.ID)
		e.U16(k.Key.Type)
		codec.EncodeUTime(e, k.Key.Created)
		e.U16(uint16(len(k.Key.Secret)))
		e.Raw(k.Key.Secret)
	}
	return e.Message(codec.Header{Type: ceph.MonUsedPendingKeysMessage, Version: 1, Compat: 1, Priority: codec.MonPriorityDefault}, nil, nil)
}

// DecodeMonUsedPendingKeys reads MMonUsedPendingKeys 1/1. Secrets alias m.
func DecodeMonUsedPendingKeys(m message.Message, limit uint32) (u cephmon.MonUsedPendingKeys, err error) {
	defer codec.AbortDecode("MMonUsedPendingKeys", &u, &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.MonUsedPendingKeysMessage, Version: 1, Compat: 1}, limit)
	if err != nil {
		return u, err
	}
	u.PaxosVersion = codec.DecodePaxos(d)
	n := d.Count(4+4+2+8+2, codec.MaxMonEntries)
	for i := 0; i < n && d.Err() == nil; i++ {
		k := cephmon.MonUsedPendingKey{Entity: ceph.EntityName{Type: d.U32(), ID: d.String()}}
		k.Key.Type = d.U16()
		k.Key.Created = codec.DecodeUTime(d)
		k.Key.Secret = d.Raw(uint32(d.U16()))
		u.Keys = append(u.Keys, k)
	}
	if !codec.Ascending(u.Keys, func(a, b cephmon.MonUsedPendingKey) int { return compareEntityName(a.Entity, b.Entity) }) {
		d.Fail(fmt.Errorf("%w: entity names are not strictly ascending", message.ErrFrame))
	}
	return u, d.Done()
}

// healthCheckMapVersion is health_check_map_t's structure version 1/1
// (mon/health_check.h).
const healthCheckMapVersion = 1

// EncodeMonHealthChecks builds MMonHealthChecks 1/1.
func EncodeMonHealthChecks(h cephmon.MonHealthChecks, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit)
	codec.PaxosPrefix(e, h.PaxosVersion)
	e.RawStructure("health_checks", h.HealthChecks, healthCheckMapVersion)
	return e.Message(codec.Header{Type: ceph.MonHealthChecksMessage, Version: 1, Compat: 1, Priority: codec.MonPriorityDefault}, nil, nil)
}

// DecodeMonHealthChecks reads MMonHealthChecks 1/1.
func DecodeMonHealthChecks(m message.Message, limit uint32) (h cephmon.MonHealthChecks, err error) {
	defer codec.AbortDecode("MMonHealthChecks", &h, &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.MonHealthChecksMessage, Version: 1, Compat: 1}, limit)
	if err != nil {
		return h, err
	}
	h.PaxosVersion = codec.DecodePaxos(d)
	h.HealthChecks = codec.RawStructure(d, healthCheckMapVersion)
	return h, d.Done()
}

// EncodeLogAck builds MLogAck 1/1; the pinned encoder always writes the
// channel.
func EncodeLogAck(a cephmon.LogAck, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit)
	e.Raw(a.FSID[:])
	e.U64(a.Last)
	e.String(a.Channel)
	return e.Message(codec.Header{Type: ceph.LogAckMessage, Version: 1, Compat: 1, Priority: codec.MonPriorityDefault}, nil, nil)
}

// DecodeLogAck reads MLogAck 1/1.
func DecodeLogAck(m message.Message, limit uint32) (a cephmon.LogAck, err error) {
	defer codec.AbortDecode("MLogAck", &a, &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.LogAckMessage, Version: 1, Compat: 1}, limit)
	if err != nil {
		return a, err
	}
	a.FSID = codec.DecodeFSID(d)
	a.Last = d.U64()
	if d.Err() == nil && d.Remaining() > 0 {
		a.Channel, a.HasChannel = d.String(), true
	}
	return a, d.Done()
}
