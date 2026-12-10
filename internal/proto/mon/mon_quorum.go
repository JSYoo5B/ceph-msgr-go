package mon

import (
	"cmp"
	"encoding/binary"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"strings"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// MON-to-MON messages (internal/monrole part 2, "MON-to-MON messages").
// Types are from ceph/ceph/blob/v20.2.4/src/msg/Message.h; layouts and
// header versions are the pinned message headers named on each type
// (ceph/ceph/blob/v20.2.4/src/messages/). Codec rules shared with the
// service messages are in mon_role_codec.go. Every message here is sent and
// received on a MON-peer session; its decoded fields are what the sender
// wrote, and none is checked against the receiver's state: the dispatch
// guards (caps, epochs, membership, synchronizing state) are the
// consumer's.
const (
	// MonProbeMessage is sent and received by the MON role: MMonProbe, header 8/5 (messages/MMonProbe.h); only 8
	// is admitted.
	MonProbeMessage uint16 = 67
	// MonSyncMessage is sent and received by the MON role: MMonSync, header 2/2 (messages/MMonSync.h).
	MonSyncMessage uint16 = 69
	// MonElectionMessage is sent and received by the MON role: MMonElection, header 9/5
	// (messages/MMonElection.h); only 9 is admitted.
	MonElectionMessage uint16 = 65
	// MonPingMessage is sent and received by the MON role: MMonPing, header 1/1 (messages/MMonPing.h).
	MonPingMessage uint16 = 140
	// MonPaxosMessage is sent and received by the MON role: MMonPaxos, header 4/3 (messages/MMonPaxos.h); only 4
	// is admitted.
	MonPaxosMessage uint16 = 66
	// MonJoinMessage is sent and received by the MON role: MMonJoin, header 3/2 (messages/MMonJoin.h); only 3 is
	// admitted (its pinned decoder asserts a version above 1).
	MonJoinMessage uint16 = 68
	// MonForwardMessage is sent and received by the MON role: MForward, header 4/4 (messages/MForward.h); the 3/3
	// form, written only to a peer without SERVER_NAUTILUS, is refused.
	MonForwardMessage uint16 = 46
	// MonRouteMessage is sent and received by the MON role: MRoute, header 3/3 (messages/MRoute.h).
	MonRouteMessage uint16 = 47
	// MonTimeCheck2Message is sent and received by the MON role: MTimeCheck2, header 1/1 (messages/MTimeCheck2.h).
	MonTimeCheck2Message uint16 = 0x609
	// MonScrubMessage is sent and received by the MON role: MMonScrub, header 2/2 (messages/MMonScrub.h).
	MonScrubMessage uint16 = 64
	// MonGlobalIDMessage is sent and received by the MON role: MMonGlobalID, header 1/1 on the wire (class 1/0,
	// compat replaced by Message::encode) (messages/MMonGlobalID.h).
	MonGlobalIDMessage uint16 = 60
	// MonUsedPendingKeysMessage is sent and received by the MON role: MMonUsedPendingKeys, header 1/1 on the
	// wire (class 1/0) (messages/MMonUsedPendingKeys.h).
	MonUsedPendingKeysMessage uint16 = 141
	// MonHealthChecksMessage is sent and received by the MON role: MMonHealthChecks, header 1/1 on the wire
	// (class 1/0: its constructor passes HEAD_VERSION as the Paxos
	// version, so the Paxos version field is 1)
	// (messages/MMonHealthChecks.h).
	MonHealthChecksMessage uint16 = 0x608
	// LogAckMessage is sent and received by the MON role: MLogAck, header 1/1 on the wire (class 1/0)
	// (messages/MLogAck.h); the MON sends it to a log sender and a MON peer
	// sends it back for the MON's own log.
	LogAckMessage uint16 = 53
)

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

// EntityInst is an entity_inst_t: an entity_name_t (type and number) and
// an address.
type EntityInst struct {
	Type    uint8
	Num     uint64
	Address ceph.Address
}

// EntityInst writes i. An address without an endpoint is written as a
// pinned encoder with MSG_ADDR2 writes an AF_UNSPEC entity_addr_t: its type
// and nonce, then sizeof(sockaddr_storage-union) zero bytes, the form
// DecodeAddress reads back as an address without an endpoint.
func encodeEntityInst(e *codec.MonEncoder, i EntityInst) {
	e.U8(i.Type)
	e.U64(i.Num)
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

func decodeEntityInst(d *wire.Decoder) EntityInst {
	return EntityInst{Type: d.U8(), Num: d.U64(), Address: ceph.DecodeAddress(d)}
}

// EntityName is a CephX EntityName as messages encode it: u32 type and the
// ID string.
type EntityName struct {
	Type uint32
	ID   string
}

func compareEntityName(a, b EntityName) int {
	return cmp.Or(cmp.Compare(a.Type, b.Type), strings.Compare(a.ID, b.ID))
}

// MonProbe is MMonProbe 8/5. MonMap is the consumer's MonMap encoding,
// carried unchanged (a pinned sender re-encodes it only for a peer without
// MONENC or MSG_ADDR2, both of which this role negotiates). Quorum is in
// ascending rank order. RequiredFeatures and MonRelease are the consumer's
// claims about its monitor.
type MonProbe struct {
	FSID                  [16]byte
	Op                    int32
	Name                  string
	Quorum                []int32
	MonMap                []byte
	HasEverJoined         bool
	PaxosFirst, PaxosLast uint64
	RequiredFeatures      uint64
	MonRelease            uint8
	Leader                int32
}

// EncodeMonProbe builds MMonProbe 8/5.
func EncodeMonProbe(p MonProbe, features uint64, limit uint32) (message.Message, error) {
	if len(p.MonMap) > 0 && features&(codec.MonFeatureMonEnc|codec.MonFeatureMsgAddr2) != codec.MonFeatureMonEnc|codec.MonFeatureMsgAddr2 {
		return message.Message{}, codec.ErrMonMessageFeature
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
	return e.Message(MonProbeMessage, 8, 5, codec.MonPriorityDefault, nil, nil, limit)
}

// DecodeMonProbe reads MMonProbe 8/5. Byte slices alias m.
func DecodeMonProbe(m message.Message, limit uint32) (p MonProbe, err error) {
	defer codec.MonWrap("MMonProbe", &err)
	d, err := codec.MonDecoder(m, MonProbeMessage, 8, 5, false, false, limit)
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
	return p, codec.MonDone(d)
}

// MonSync is MMonSync 2/2. Cookie is the provider's cursor (not a
// Messenger session cookie), LastCommitted a Paxos version and Chunk an
// encoded MonitorDBStore::Transaction, all carried as the sender wrote
// them. A GET_CHUNK with the same cookie advances the provider's stream
// (Monitor::handle_sync_get_chunk); sending it again is a new request, not
// a retransmission. ReplyTo is the entity_inst_t the sender names.
type MonSync struct {
	Op            uint32
	Cookie        uint64
	LastCommitted uint64
	LastKey       [2]string
	Chunk         []byte
	ReplyTo       EntityInst
}

// EncodeMonSync builds MMonSync 2/2.
func EncodeMonSync(s MonSync, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit)
	e.U32(s.Op)
	e.U64(s.Cookie)
	e.U64(s.LastCommitted)
	e.String(s.LastKey[0])
	e.String(s.LastKey[1])
	e.Bytes(s.Chunk)
	encodeEntityInst(e, s.ReplyTo)
	return e.Message(MonSyncMessage, 2, 2, codec.MonPriorityDefault, nil, nil, limit)
}

// DecodeMonSync reads MMonSync 2/2. Chunk aliases m.
func DecodeMonSync(m message.Message, limit uint32) (s MonSync, err error) {
	defer codec.MonWrap("MMonSync", &err)
	d, err := codec.MonDecoder(m, MonSyncMessage, 2, 2, false, false, limit)
	if err != nil {
		return s, err
	}
	s.Op, s.Cookie, s.LastCommitted = d.U32(), d.U64(), d.U64()
	s.LastKey = [2]string{d.String(), d.String()}
	s.Chunk = d.Bytes()
	s.ReplyTo = decodeEntityInst(d)
	return s, codec.MonDone(d)
}

// MonElection is MMonElection 9/5. MonMap, Sharing and Scoring are the
// consumer's bufferlists (a pinned sender re-encodes the MonMap for every
// peer whose features differ from CEPH_FEATURES_ALL, so the consumer
// encodes it for the session's features). Quorum is ascending. MonFeatures
// is the mon_feature_t (structure 1/1) and MonRelease the ceph_release_t
// the consumer claims. The two defunct version fields are written as zero
// and ignored on receipt, as the pinned decoder ignores them.
type MonElection struct {
	FSID           [16]byte
	Op             int32
	Epoch          uint32
	MonMap         []byte
	Quorum         []int32
	QuorumFeatures uint64
	Sharing        []byte
	MonFeatures    uint64
	Metadata       map[string]string
	MonRelease     uint8
	Scoring        []byte
	Strategy       uint8
}

// EncodeMonElection builds MMonElection 9/5.
func EncodeMonElection(m MonElection, limit uint32) (message.Message, error) {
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
	e.StringMap(m.Metadata)
	e.U8(m.MonRelease)
	e.Bytes(m.Scoring)
	e.U8(m.Strategy)
	return e.Message(MonElectionMessage, 9, 5, codec.MonPriorityDefault, nil, nil, limit)
}

// DecodeMonElection reads MMonElection 9/5. Byte slices alias m.
func DecodeMonElection(msg message.Message, limit uint32) (m MonElection, err error) {
	defer codec.MonWrap("MMonElection", &err)
	d, err := codec.MonDecoder(msg, MonElectionMessage, 9, 5, false, false, limit)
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
	m.Metadata = codec.DecodeSortedStringMap(d)
	m.MonRelease = d.U8()
	m.Scoring = d.Bytes()
	m.Strategy = d.U8()
	return m, codec.MonDone(d)
}

// MonPing is MMonPing 1/1. Tracker is the consumer's connection-tracker
// bufferlist. MinMessageSize asks the encoder to pad with zeros, as the
// pinned encoder does, until the front reaches it; a received ping reports
// the padding length it carried (the pinned decoder skips the padding
// without reading it, and so does this one).
type MonPing struct {
	Op             uint8
	Stamp          codec.UTime
	Tracker        []byte
	MinMessageSize uint32
	Padding        uint32
}

// EncodeMonPing builds MMonPing 1/1.
func EncodeMonPing(p MonPing, limit uint32) (message.Message, error) {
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
	e.UTime(p.Stamp)
	e.Bytes(p.Tracker)
	e.U32(uint32(pad))
	e.Raw(make([]byte, pad))
	return e.Message(MonPingMessage, 1, 1, codec.MonPriorityDefault, nil, nil, limit)
}

// DecodeMonPing reads MMonPing 1/1. Tracker aliases m.
func DecodeMonPing(m message.Message, limit uint32) (p MonPing, err error) {
	defer codec.MonWrap("MMonPing", &err)
	d, err := codec.MonDecoder(m, MonPingMessage, 1, 1, false, false, limit)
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
	return p, codec.MonDone(d)
}

// MonPaxosValue is one MMonPaxos values entry.
type MonPaxosValue struct {
	Version uint64
	Value   []byte
}

// MonPaxos is MMonPaxos 4/3 (only 4 admitted). Values are in ascending
// version order; LatestValue, every value and FeatureMap are the
// consumer's bufferlists.
type MonPaxos struct {
	Epoch                         uint32
	Op                            int32
	FirstCommitted, LastCommitted uint64
	PNFrom, PN, UncommittedPN     uint64
	LeaseTimestamp, SentTimestamp codec.UTime
	LatestVersion                 uint64
	LatestValue                   []byte
	Values                        []MonPaxosValue
	FeatureMap                    []byte
}

// EncodeMonPaxos builds MMonPaxos 4/3.
func EncodeMonPaxos(p MonPaxos, limit uint32) (message.Message, error) {
	if !codec.Ascending(p.Values, func(a, b MonPaxosValue) int { return cmp.Compare(a.Version, b.Version) }) {
		return message.Message{}, fmt.Errorf("%w: Paxos value versions are not strictly ascending", codec.ErrMonMessageContent)
	}
	e := codec.NewMonEncoder(limit)
	e.U32(p.Epoch)
	e.U32(uint32(p.Op))
	e.U64(p.FirstCommitted)
	e.U64(p.LastCommitted)
	e.U64(p.PNFrom)
	e.U64(p.PN)
	e.U64(p.UncommittedPN)
	e.UTime(p.LeaseTimestamp)
	e.UTime(p.SentTimestamp)
	e.U64(p.LatestVersion)
	e.Bytes(p.LatestValue)
	e.U32(uint32(len(p.Values)))
	for _, v := range p.Values {
		e.U64(v.Version)
		e.Bytes(v.Value)
	}
	e.Bytes(p.FeatureMap)
	return e.Message(MonPaxosMessage, 4, 3, codec.MonPriorityDefault, nil, nil, limit)
}

// DecodeMonPaxos reads MMonPaxos 4/3. Byte slices alias m.
func DecodeMonPaxos(m message.Message, limit uint32) (p MonPaxos, err error) {
	defer codec.MonWrap("MMonPaxos", &err)
	d, err := codec.MonDecoder(m, MonPaxosMessage, 4, 3, false, false, limit)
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
	p.Values = make([]MonPaxosValue, 0, n)
	for i := 0; i < n && d.Err() == nil; i++ {
		p.Values = append(p.Values, MonPaxosValue{Version: d.U64(), Value: d.Bytes()})
	}
	if !codec.Ascending(p.Values, func(a, b MonPaxosValue) int { return cmp.Compare(a.Version, b.Version) }) {
		d.Fail(fmt.Errorf("%w: Paxos value versions are not strictly ascending", message.ErrFrame))
	}
	p.FeatureMap = d.Bytes()
	return p, codec.MonDone(d)
}

// MonJoin is MMonJoin 3/2 (only 3 admitted), a PaxosServiceMessage.
type MonJoin struct {
	PaxosVersion uint64
	FSID         [16]byte
	Name         string
	Addresses    []ceph.Address
	CrushLoc     map[string]string
	ForceLoc     bool
}

// EncodeMonJoin builds MMonJoin 3/2; the pinned encoder asserts
// SERVER_NAUTILUS.
func EncodeMonJoin(j MonJoin, features uint64, limit uint32) (message.Message, error) {
	if features&codec.MonFeatureServerNautilus != codec.MonFeatureServerNautilus {
		return message.Message{}, codec.ErrMonMessageFeature
	}
	e := codec.NewMonEncoder(limit)
	e.Paxos(j.PaxosVersion)
	e.Raw(j.FSID[:])
	e.String(j.Name)
	e.Addresses(j.Addresses)
	e.StringMap(j.CrushLoc)
	e.Bool(j.ForceLoc)
	return e.Message(MonJoinMessage, 3, 2, codec.MonPriorityDefault, nil, nil, limit)
}

// DecodeMonJoin reads MMonJoin 3/2.
func DecodeMonJoin(m message.Message, limit uint32) (j MonJoin, err error) {
	defer codec.MonWrap("MMonJoin", &err)
	d, err := codec.MonDecoder(m, MonJoinMessage, 3, 2, false, false, limit)
	if err != nil {
		return j, err
	}
	j.PaxosVersion = codec.DecodePaxos(d)
	j.FSID = codec.DecodeFSID(d)
	j.Name = d.String()
	j.Addresses = ceph.DecodeAddresses(d)
	j.CrushLoc = codec.DecodeSortedStringMap(d)
	j.ForceLoc = d.Bool()
	return j, codec.MonDone(d)
}

// MonNestedMessage is a message carried inside MForward or MRoute
// (encode_message in ceph/ceph/blob/v20.2.4/src/msg/Message.cc): the legacy
// 53-byte ceph_msg_header (with its source entity name and header CRC),
// the 13-byte old footer and the three segments, each length-prefixed. It
// is delivered raw: the library does not decode it as a message. The CRCs
// are reported as received and not verified, as the pinned decode_message
// with no CRC flags does not verify them; the encoder computes them as
// Message::encode with MSG_CRC_ALL does. The header's segment lengths must
// equal the segments that follow (a local refusal; the pinned encoder
// always writes them equal).
type MonNestedMessage struct {
	Sequence, Transaction                   uint64
	Type, Priority, Version, CompatVersion  uint16
	DataOffset                              uint16
	SourceType                              uint8
	SourceNum                               uint64
	Flags                                   uint8
	HeaderCRC, FrontCRC, MiddleCRC, DataCRC uint32
	Front, Middle, Data                     []byte
}

const (
	nestedHeaderSize = 53
	nestedFooterSize = 13
)

func encodeNested(e *codec.MonEncoder, n MonNestedMessage) {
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
	binary.LittleEndian.PutUint64(h[37:], n.SourceNum)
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

func decodeNested(d *wire.Decoder) (n MonNestedMessage) {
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
	n.SourceNum = binary.LittleEndian.Uint64(h[37:])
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

// MonForward is MForward 4/4: a peon's forwarded client request. Caps is
// the MonCap text (structure 4/4), Message the nested request (raw), and
// ConFeatures, Entity and the client fields what the forwarding MON
// recorded of the client's session. The pinned receiver trusts the
// forwarded caps and entity name; whether to is the consumer's.
type MonForward struct {
	TID              uint64
	ClientType       uint8
	ClientAddrs      []ceph.Address
	ClientSocketAddr ceph.Address
	Caps             string
	Message          MonNestedMessage
	ConFeatures      uint64
	Entity           EntityName
}

// EncodeMonForward builds MForward 4/4; the pinned encoder writes it only
// to a peer with SERVER_NAUTILUS. The nested message is written as the
// consumer encoded it, for features & ConFeatures.
func EncodeMonForward(f MonForward, features uint64, limit uint32) (message.Message, error) {
	if features&codec.MonFeatureServerNautilus != codec.MonFeatureServerNautilus {
		return message.Message{}, codec.ErrMonMessageFeature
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
	return e.Message(MonForwardMessage, 4, 4, codec.MonPriorityDefault, nil, nil, limit)
}

// DecodeMonForward reads MForward 4/4. Byte slices alias m.
func DecodeMonForward(m message.Message, limit uint32) (f MonForward, err error) {
	defer codec.MonWrap("MForward", &err)
	d, err := codec.MonDecoder(m, MonForwardMessage, 4, 4, false, false, limit)
	if err != nil {
		return f, err
	}
	f.TID = d.U64()
	f.ClientType = d.U8()
	f.ClientAddrs = ceph.DecodeAddresses(d)
	f.ClientSocketAddr = ceph.DecodeAddress(d)
	v, p := d.Struct(4)
	f.Caps = p.String()
	codec.End(d, v, 4, p)
	f.Message = decodeNested(d)
	f.ConFeatures = d.U64()
	f.Entity = EntityName{Type: d.U32(), ID: d.String()}
	return f, codec.MonDone(d)
}

// MonRoute is MRoute 3/3: a reply the leader routes back through the
// forwarding peon. Message is nil for a route without a message. The
// unused destination entity_inst_t is written as the pinned encoder writes
// a default one and skipped on receipt.
type MonRoute struct {
	SessionMonTID   uint64
	Message         *MonNestedMessage
	SendOSDMapFirst uint32
}

// unsetEntityInst is a default entity_inst_t: entity_name_t type 0 and
// number 0 and an AF_UNSPEC address of type 0 and nonce 0.
func encodeUnsetEntityInst(e *codec.MonEncoder) {
	encodeEntityInst(e, EntityInst{})
}

// EncodeMonRoute builds MRoute 3/3.
func EncodeMonRoute(r MonRoute, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit)
	e.U64(r.SessionMonTID)
	encodeUnsetEntityInst(e)
	e.Bool(r.Message != nil)
	if r.Message != nil {
		encodeNested(e, *r.Message)
	}
	e.U32(r.SendOSDMapFirst)
	return e.Message(MonRouteMessage, 3, 3, codec.MonPriorityDefault, nil, nil, limit)
}

// DecodeMonRoute reads MRoute 3/3. Byte slices alias m.
func DecodeMonRoute(m message.Message, limit uint32) (r MonRoute, err error) {
	defer codec.MonWrap("MRoute", &err)
	d, err := codec.MonDecoder(m, MonRouteMessage, 3, 3, false, false, limit)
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
	return r, codec.MonDone(d)
}

// MonTimeValue is one rank's MTimeCheck2 skew or latency.
type MonTimeValue struct {
	Rank  int32
	Value float64
}

// MonTimeCheck2 is MTimeCheck2 1/1. Skews and Latencies are in ascending
// rank order.
type MonTimeCheck2 struct {
	Op               int32
	Epoch, Round     uint64
	Timestamp        codec.UTime
	Skews, Latencies []MonTimeValue
}

func byRank(a, b MonTimeValue) int { return cmp.Compare(a.Rank, b.Rank) }

// EncodeMonTimeCheck2 builds MTimeCheck2 1/1.
func EncodeMonTimeCheck2(t MonTimeCheck2, limit uint32) (message.Message, error) {
	if !codec.Ascending(t.Skews, byRank) || !codec.Ascending(t.Latencies, byRank) {
		return message.Message{}, fmt.Errorf("%w: ranks are not strictly ascending", codec.ErrMonMessageContent)
	}
	e := codec.NewMonEncoder(limit)
	e.U32(uint32(t.Op))
	e.U64(t.Epoch)
	e.U64(t.Round)
	e.UTime(t.Timestamp)
	for _, values := range [][]MonTimeValue{t.Skews, t.Latencies} {
		e.U32(uint32(len(values)))
		for _, v := range values {
			e.U32(uint32(v.Rank))
			codec.EncodeFloat64(e, v.Value)
		}
	}
	return e.Message(MonTimeCheck2Message, 1, 1, codec.MonPriorityDefault, nil, nil, limit)
}

// DecodeMonTimeCheck2 reads MTimeCheck2 1/1.
func DecodeMonTimeCheck2(m message.Message, limit uint32) (t MonTimeCheck2, err error) {
	defer codec.MonWrap("MTimeCheck2", &err)
	d, err := codec.MonDecoder(m, MonTimeCheck2Message, 1, 1, false, false, limit)
	if err != nil {
		return t, err
	}
	t.Op = int32(d.U32())
	t.Epoch, t.Round = d.U64(), d.U64()
	t.Timestamp = codec.DecodeUTime(d)
	for _, out := range []*[]MonTimeValue{&t.Skews, &t.Latencies} {
		n := d.Count(12, codec.MaxMonEntries)
		values := make([]MonTimeValue, 0, n)
		for i := 0; i < n && d.Err() == nil; i++ {
			values = append(values, MonTimeValue{Rank: int32(d.U32()), Value: codec.DecodeFloat64(d)})
		}
		if !codec.Ascending(values, byRank) {
			d.Fail(fmt.Errorf("%w: ranks are not strictly ascending", message.ErrFrame))
		}
		*out = values
	}
	return t, codec.MonDone(d)
}

// MonScrubCRC and MonScrubKeys are one ScrubResult prefix entry.
type MonScrubCRC struct {
	Prefix string
	CRC    uint32
}
type MonScrubKeys struct {
	Prefix string
	Keys   uint64
}

// MonScrub is MMonScrub 2/2. The result is the ScrubResult structure
// (1/1, mon/mon_types.h): per-prefix CRCs and key counts in ascending
// prefix order.
type MonScrub struct {
	Op         uint8
	Version    uint64
	PrefixCRC  []MonScrubCRC
	PrefixKeys []MonScrubKeys
	NumKeys    int32
	Key        [2]string
}

// EncodeMonScrub builds MMonScrub 2/2.
func EncodeMonScrub(s MonScrub, limit uint32) (message.Message, error) {
	if !codec.Ascending(s.PrefixCRC, func(a, b MonScrubCRC) int { return strings.Compare(a.Prefix, b.Prefix) }) ||
		!codec.Ascending(s.PrefixKeys, func(a, b MonScrubKeys) int { return strings.Compare(a.Prefix, b.Prefix) }) {
		return message.Message{}, fmt.Errorf("%w: scrub prefixes are not strictly ascending", codec.ErrMonMessageContent)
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
	return e.Message(MonScrubMessage, 2, 2, codec.MonPriorityDefault, nil, nil, limit)
}

// DecodeMonScrub reads MMonScrub 2/2.
func DecodeMonScrub(m message.Message, limit uint32) (s MonScrub, err error) {
	defer codec.MonWrap("MMonScrub", &err)
	d, err := codec.MonDecoder(m, MonScrubMessage, 2, 2, false, false, limit)
	if err != nil {
		return s, err
	}
	s.Op = d.U8()
	s.Version = d.U64()
	v, p := d.Struct(1)
	n := p.Count(8, codec.MaxMonEntries)
	for i := 0; i < n && p.Err() == nil; i++ {
		s.PrefixCRC = append(s.PrefixCRC, MonScrubCRC{Prefix: p.String(), CRC: p.U32()})
	}
	n = p.Count(12, codec.MaxMonEntries)
	for i := 0; i < n && p.Err() == nil; i++ {
		s.PrefixKeys = append(s.PrefixKeys, MonScrubKeys{Prefix: p.String(), Keys: p.U64()})
	}
	if !codec.Ascending(s.PrefixCRC, func(a, b MonScrubCRC) int { return strings.Compare(a.Prefix, b.Prefix) }) ||
		!codec.Ascending(s.PrefixKeys, func(a, b MonScrubKeys) int { return strings.Compare(a.Prefix, b.Prefix) }) {
		p.Fail(fmt.Errorf("%w: scrub prefixes are not strictly ascending", message.ErrFrame))
	}
	codec.End(d, v, 1, p)
	s.NumKeys = int32(d.U32())
	s.Key = [2]string{d.String(), d.String()}
	return s, codec.MonDone(d)
}

// MonGlobalID is MMonGlobalID 1/1: a peon's request for a new global-ID
// range above OldMaxID.
type MonGlobalID struct {
	PaxosVersion uint64
	OldMaxID     uint64
}

// EncodeMonGlobalID builds MMonGlobalID 1/1.
func EncodeMonGlobalID(g MonGlobalID, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit)
	e.Paxos(g.PaxosVersion)
	e.U64(g.OldMaxID)
	return e.Message(MonGlobalIDMessage, 1, 1, codec.MonPriorityDefault, nil, nil, limit)
}

// DecodeMonGlobalID reads MMonGlobalID 1/1.
func DecodeMonGlobalID(m message.Message, limit uint32) (g MonGlobalID, err error) {
	defer codec.MonWrap("MMonGlobalID", &err)
	d, err := codec.MonDecoder(m, MonGlobalIDMessage, 1, 1, false, false, limit)
	if err != nil {
		return g, err
	}
	g.PaxosVersion = codec.DecodePaxos(d)
	g.OldMaxID = d.U64()
	return g, codec.MonDone(d)
}

// CryptoKey is a CryptoKey as encoded (auth/Crypto.cc): key type,
// creation time and secret (u16 length).
type CryptoKey struct {
	Type    uint16
	Created codec.UTime
	Secret  []byte
}

// MonUsedPendingKey is one MMonUsedPendingKeys entry.
type MonUsedPendingKey struct {
	Entity EntityName
	Key    CryptoKey
}

// MonUsedPendingKeys is MMonUsedPendingKeys 1/1: entities that
// authenticated with their pending key, in ascending EntityName order. It
// carries secrets; the library never logs them.
type MonUsedPendingKeys struct {
	PaxosVersion uint64
	Keys         []MonUsedPendingKey
}

// EncodeMonUsedPendingKeys builds MMonUsedPendingKeys 1/1.
func EncodeMonUsedPendingKeys(u MonUsedPendingKeys, limit uint32) (message.Message, error) {
	if !codec.Ascending(u.Keys, func(a, b MonUsedPendingKey) int { return compareEntityName(a.Entity, b.Entity) }) {
		return message.Message{}, fmt.Errorf("%w: entity names are not strictly ascending", codec.ErrMonMessageContent)
	}
	e := codec.NewMonEncoder(limit)
	e.Paxos(u.PaxosVersion)
	e.U32(uint32(len(u.Keys)))
	for _, k := range u.Keys {
		if len(k.Key.Secret) > 0xffff {
			return message.Message{}, fmt.Errorf("%w: secret longer than 65535 bytes", codec.ErrMonMessageContent)
		}
		e.U32(k.Entity.Type)
		e.String(k.Entity.ID)
		e.U16(k.Key.Type)
		e.UTime(k.Key.Created)
		e.U16(uint16(len(k.Key.Secret)))
		e.Raw(k.Key.Secret)
	}
	return e.Message(MonUsedPendingKeysMessage, 1, 1, codec.MonPriorityDefault, nil, nil, limit)
}

// DecodeMonUsedPendingKeys reads MMonUsedPendingKeys 1/1. Secrets alias m.
func DecodeMonUsedPendingKeys(m message.Message, limit uint32) (u MonUsedPendingKeys, err error) {
	defer codec.MonWrap("MMonUsedPendingKeys", &err)
	d, err := codec.MonDecoder(m, MonUsedPendingKeysMessage, 1, 1, false, false, limit)
	if err != nil {
		return u, err
	}
	u.PaxosVersion = codec.DecodePaxos(d)
	n := d.Count(4+4+2+8+2, codec.MaxMonEntries)
	for i := 0; i < n && d.Err() == nil; i++ {
		k := MonUsedPendingKey{Entity: EntityName{Type: d.U32(), ID: d.String()}}
		k.Key.Type = d.U16()
		k.Key.Created = codec.DecodeUTime(d)
		k.Key.Secret = d.Raw(uint32(d.U16()))
		u.Keys = append(u.Keys, k)
	}
	if !codec.Ascending(u.Keys, func(a, b MonUsedPendingKey) int { return compareEntityName(a.Entity, b.Entity) }) {
		d.Fail(fmt.Errorf("%w: entity names are not strictly ascending", message.ErrFrame))
	}
	return u, codec.MonDone(d)
}

// healthCheckMapVersion is health_check_map_t's structure version 1/1
// (mon/health_check.h).
const healthCheckMapVersion = 1

// MonHealthChecks is MMonHealthChecks 1/1. HealthChecks is one complete
// health_check_map_t structure, the consumer's. PaxosVersion is 1 from a
// pinned sender.
type MonHealthChecks struct {
	PaxosVersion uint64
	HealthChecks []byte
}

// EncodeMonHealthChecks builds MMonHealthChecks 1/1.
func EncodeMonHealthChecks(h MonHealthChecks, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit)
	e.Paxos(h.PaxosVersion)
	e.RawStructure("health_checks", h.HealthChecks, healthCheckMapVersion)
	return e.Message(MonHealthChecksMessage, 1, 1, codec.MonPriorityDefault, nil, nil, limit)
}

// DecodeMonHealthChecks reads MMonHealthChecks 1/1.
func DecodeMonHealthChecks(m message.Message, limit uint32) (h MonHealthChecks, err error) {
	defer codec.MonWrap("MMonHealthChecks", &err)
	d, err := codec.MonDecoder(m, MonHealthChecksMessage, 1, 1, false, false, limit)
	if err != nil {
		return h, err
	}
	h.PaxosVersion = codec.DecodePaxos(d)
	h.HealthChecks = codec.DecodeMonRaw(d, healthCheckMapVersion)
	return h, codec.MonDone(d)
}

// LogAck is MLogAck 1/1: the last log entry the receiver of an MLog
// committed, for a channel. The pinned decoder reads the channel only when
// bytes remain; HasChannel reports whether it was present.
type LogAck struct {
	FSID       [16]byte
	Last       uint64
	Channel    string
	HasChannel bool
}

// EncodeLogAck builds MLogAck 1/1; the pinned encoder always writes the
// channel.
func EncodeLogAck(a LogAck, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit)
	e.Raw(a.FSID[:])
	e.U64(a.Last)
	e.String(a.Channel)
	return e.Message(LogAckMessage, 1, 1, codec.MonPriorityDefault, nil, nil, limit)
}

// DecodeLogAck reads MLogAck 1/1.
func DecodeLogAck(m message.Message, limit uint32) (a LogAck, err error) {
	defer codec.MonWrap("MLogAck", &err)
	d, err := codec.MonDecoder(m, LogAckMessage, 1, 1, false, false, limit)
	if err != nil {
		return a, err
	}
	a.FSID = codec.DecodeFSID(d)
	a.Last = d.U64()
	if d.Err() == nil && d.Remaining() > 0 {
		a.Channel, a.HasChannel = d.String(), true
	}
	return a, codec.MonDone(d)
}
