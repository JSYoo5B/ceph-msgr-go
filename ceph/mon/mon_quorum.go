package mon

import (
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

// EntityInst is an entity_inst_t: an entity_name_t (type and number) and
// an address.
type EntityInst struct {
	Type    uint8
	Num     uint64
	Address ceph.Address
}

// MonProbe is MMonProbe 8/5. MonMap is the consumer's MonMap encoding,
// carried unchanged (a pinned sender re-encodes it only for a peer without
// MONENC or MSG_ADDR2, both of which this role negotiates). Quorum is in
// ascending rank order. RequiredFeatures and MonRelease are the consumer's
// claims about its monitor.
type MonProbe struct {
	FSID                  ceph.FSID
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

// MonElection is MMonElection 9/5. MonMap, Sharing and Scoring are the
// consumer's bufferlists (a pinned sender re-encodes the MonMap for every
// peer whose features differ from CEPH_FEATURES_ALL, so the consumer
// encodes it for the session's features). Quorum is ascending. MonFeatures
// is the mon_feature_t (structure 1/1) and MonRelease the ceph_release_t
// the consumer claims. The two defunct version fields are written as zero
// and ignored on receipt, as the pinned decoder ignores them.
type MonElection struct {
	FSID           ceph.FSID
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

// MonPing is MMonPing 1/1. Tracker is the consumer's connection-tracker
// bufferlist. MinMessageSize asks the encoder to pad with zeros, as the
// pinned encoder does, until the front reaches it; a received ping reports
// the padding length it carried (the pinned decoder skips the padding
// without reading it, and so does this one).
type MonPing struct {
	Op             uint8
	Stamp          ceph.UTime
	Tracker        []byte
	MinMessageSize uint32
	Padding        uint32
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
	LeaseTimestamp, SentTimestamp ceph.UTime
	LatestVersion                 uint64
	LatestValue                   []byte
	Values                        []MonPaxosValue
	FeatureMap                    []byte
}

// MonJoin is MMonJoin 3/2 (only 3 admitted), a PaxosServiceMessage.
type MonJoin struct {
	PaxosVersion uint64
	FSID         ceph.FSID
	Name         string
	Addresses    []ceph.Address
	CrushLoc     map[string]string
	ForceLoc     bool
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
	Entity           ceph.EntityName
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
	Timestamp        ceph.UTime
	Skews, Latencies []MonTimeValue
}

// MonScrubCRC records the checksum for one prefix in a scrub result.
type MonScrubCRC struct {
	Prefix string
	CRC    uint32
}

// MonScrubKeys records the number of keys under one prefix in a scrub result.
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

// MonGlobalID is MMonGlobalID 1/1: a peon's request for a new global-ID
// range above OldMaxID.
type MonGlobalID struct {
	PaxosVersion uint64
	OldMaxID     uint64
}

// CryptoKey is a CryptoKey as encoded (auth/Crypto.cc): key type,
// creation time and secret (u16 length). Formatting shows only the key type.
type CryptoKey struct {
	Type    uint16
	Created ceph.UTime
	Secret  []byte
}

// String describes the key without exposing its secret.
func (k CryptoKey) String() string { return fmt.Sprintf("CephX key(type=%d)", k.Type) }

// GoString redacts the secret in Go syntax output.
func (k CryptoKey) GoString() string { return k.String() }

// MonUsedPendingKey is one MMonUsedPendingKeys entry.
type MonUsedPendingKey struct {
	Entity ceph.EntityName
	Key    CryptoKey
}

// MonUsedPendingKeys is MMonUsedPendingKeys 1/1: entities that
// authenticated with their pending key, in ascending ceph.EntityName order. It
// carries secrets; the library never logs them.
type MonUsedPendingKeys struct {
	PaxosVersion uint64
	Keys         []MonUsedPendingKey
}

// MonHealthChecks is MMonHealthChecks 1/1. HealthChecks is one complete
// health_check_map_t structure, the consumer's. PaxosVersion is 1 from a
// pinned sender.
type MonHealthChecks struct {
	PaxosVersion uint64
	HealthChecks []byte
}

// LogAck is MLogAck 1/1: the last log entry the receiver of an MLog
// committed, for a channel. The pinned decoder reads the channel only when
// bytes remain; HasChannel reports whether it was present.
type LogAck struct {
	FSID       ceph.FSID
	Last       uint64
	Channel    string
	HasChannel bool
}
