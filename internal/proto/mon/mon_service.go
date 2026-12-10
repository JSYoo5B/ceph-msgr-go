package mon

import (
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Client and daemon service messages at an accepting MON (internal/monrole
// part 3). Monitor::dispatch_op in ceph/ceph/blob/v20.2.4/src/mon/Monitor.cc
// routes the inbound types; the MON services in ceph/ceph/blob/v20.2.4/src/mon/
// build the outbound ones. Layouts and header versions are the pinned
// message headers named on each type; codec rules are in mon_role_codec.go.
// Types that already have a constant elsewhere in this package (MAuth,
// MPing, MMonGetMap, MMonGetOSDMap, MMonSubscribe and its ACK, MOSDMap, the
// command families, MStatfs, MPoolOp, MLog, MConfig, MGetConfig, MMgrMap,
// MMgrDigest, MServiceMap, MMonMgrReport, the OSD control messages and
// MMonGetVersion) keep it; their constant states the client-side rule, and
// the MON-side codec here states its own.
//
// Inbound decoders deliver what the peer wrote; nothing is checked against
// the MON's state (caps, map epochs, subscription policy). Outbound encoders
// write consumer content: maps, digests, configuration and log entries are
// consumer bytes encoded for the session's features, and no reply is ever
// built on the library's initiative.
const (
	// MDSMapMessage is sent by the MON role: MMDSMap, header 2/1 (messages/MMDSMap.h), MON to MDS
	// and clients.
	MDSMapMessage uint16 = 21
	// FSMapMessage is sent by the MON role: MFSMap, header 1/1 (messages/MFSMap.h).
	FSMapMessage uint16 = 45
	// FSMapUserMessage is sent by the MON role: MFSMapUser, header 1/1 (messages/MFSMapUser.h).
	FSMapUserMessage uint16 = 103
	// GetPoolStatsMessage is received by the MON role: MGetPoolStats, header 1/1
	// (messages/MGetPoolStats.h).
	GetPoolStatsMessage uint16 = 58
	// GetPoolStatsReplyMessage is sent by the MON role: MGetPoolStatsReply, header 2/1
	// (messages/MGetPoolStatsReply.h).
	GetPoolStatsReplyMessage uint16 = 59
	// MDSLoadTargetsMessage is received by the MON role: MMDSLoadTargets, header 1/1
	// (messages/MMDSLoadTargets.h).
	MDSLoadTargetsMessage uint16 = 0x20a
	// NVMeofGwBeaconMessage is received by the MON role: MNVMeofGwBeacon, header 1/1 or 2/2 by the
	// gateway's constructor argument (messages/MNVMeofGwBeacon.h);
	// delivered raw (see NVMeofGwBeacon).
	NVMeofGwBeaconMessage uint16 = 0x801
	// NVMeofGwMapMessage is sent by the MON role: MNVMeofGwMap, header 1/1
	// (messages/MNVMeofGwMap.h).
	NVMeofGwMapMessage uint16 = 0x800
	// RemoveSnapsMessage is sent and received by the MON role: MRemoveSnaps, header 1/1 (messages/MRemoveSnaps.h);
	// MDS to MON, and MON to OSD.
	RemoveSnapsMessage uint16 = 90
)

// MON-side rules for constants defined with the client codecs:
// MAuth 17 is received 1/1 (class 1/0); MAuthReply 18 sent 1/1; MPing 2
// received 1/1 and answered 1/0 (Monitor::handle_ping fills the payload
// before Message::encode); MMonGetMap 5 received 1/1, empty;
// MMonGetOSDMap 6 received 1/1; MMonSubscribe 15 received 3/1;
// MMonSubscribeAck 16 sent 1/1; MOSDMap 41 sent 4/3; MMonCommand 50
// received 1/1; MMonCommandAck 51 sent 1/1; MCommand 97 received 1/1;
// MCommandReply 98 sent 1/1; MStatfs 13 received 2/1; MStatfsReply 14 sent
// 1/1; MPoolOp 49 received 4/2; MPoolOpReply 48 sent 1/1; MLog 52 received
// and sent 1/1; MConfig 62 sent 1/1; MGetConfig 63 received 1/1; MMgrMap
// 0x704, MMgrDigest 0x705 and MServiceMap 0x707 sent 1/1; MMgrBeacon 0x703
// received 11/8; MMonMgrReport 0x706 received 3/1; MMonGetVersion 19
// received 1/1; MMonGetVersionReply 20 sent 2/2.

// MonAuth is a received MAuth 1/1: the CephX protocol and the auth payload
// (answered with MonPeer.CephX in this repository's API), and the MonMap
// epoch the client holds.
type MonAuth struct {
	PaxosVersion uint64
	Protocol     uint32
	Payload      []byte
	MonMapEpoch  uint32
}

// DecodeMonAuth reads MAuth 1/1.
func DecodeMonAuth(m message.Message, limit uint32) (a MonAuth, err error) {
	defer codec.MonWrap("MAuth", &err)
	d, err := codec.MonDecoder(m, ceph.AuthMessage, 1, 1, false, false, limit)
	if err != nil {
		return a, err
	}
	a.PaxosVersion = codec.DecodePaxos(d)
	a.Protocol = d.U32()
	a.Payload = d.Bytes()
	a.MonMapEpoch = d.U32()
	return a, codec.MonDone(d)
}

// MonAuthReply is MAuthReply 1/1. Result is the wire error code.
type MonAuthReply struct {
	Protocol uint32
	Result   int32
	GlobalID uint64
	Payload  []byte
	Message  string
}

// EncodeMonAuthReply builds MAuthReply 1/1.
func EncodeMonAuthReply(r MonAuthReply, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit)
	e.U32(r.Protocol)
	e.U32(uint32(r.Result))
	e.U64(r.GlobalID)
	e.Bytes(r.Payload)
	e.String(r.Message)
	return e.Message(ceph.AuthReplyMessage, 1, 1, codec.MonPriorityDefault, nil, nil, limit)
}

// DecodeMonPingRequest reads a received MPing 1/1, whose front is empty.
func DecodeMonPingRequest(m message.Message, limit uint32) (err error) {
	defer codec.MonWrap("MPing", &err)
	d, err := codec.MonDecoder(m, PingMessage, 1, 1, false, false, limit)
	if err != nil {
		return err
	}
	return codec.MonDone(d)
}

// EncodeMonPingReply builds the MON's MPing answer 1/0: the payload is one
// encoded string (Monitor::handle_ping writes its JSON status), the
// consumer's.
func EncodeMonPingReply(payload []byte, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit)
	e.Bytes(payload)
	return e.Message(PingMessage, 1, 0, codec.MonPriorityDefault, nil, nil, limit)
}

// DecodeMonGetMap reads MMonGetMap 1/1, whose front is empty.
func DecodeMonGetMap(m message.Message, limit uint32) (err error) {
	defer codec.MonWrap("MMonGetMap", &err)
	d, err := codec.MonDecoder(m, ceph.MonGetMapMessage, 1, 1, false, false, limit)
	if err != nil {
		return err
	}
	return codec.MonDone(d)
}

// MonGetOSDMap is a received MMonGetOSDMap 1/1: inclusive full and
// incremental epoch ranges (zero for none).
type MonGetOSDMap struct {
	PaxosVersion                      uint64
	FullFirst, FullLast               uint32
	IncrementalFirst, IncrementalLast uint32
}

// DecodeMonGetOSDMap reads MMonGetOSDMap 1/1.
func DecodeMonGetOSDMap(m message.Message, limit uint32) (g MonGetOSDMap, err error) {
	defer codec.MonWrap("MMonGetOSDMap", &err)
	d, err := codec.MonDecoder(m, ceph.MonGetOSDMapMessage, 1, 1, false, false, limit)
	if err != nil {
		return g, err
	}
	g.PaxosVersion = codec.DecodePaxos(d)
	g.FullFirst, g.FullLast, g.IncrementalFirst, g.IncrementalLast = d.U32(), d.U32(), d.U32(), d.U32()
	return g, codec.MonDone(d)
}

// MonSubscription is one MMonSubscribe entry: the topic, the requested
// start (0 for the latest full map, otherwise the next epoch wanted) and
// the raw flags (CEPH_SUBSCRIBE_ONETIME is 1).
type MonSubscription struct {
	Topic string
	Start uint64
	Flags uint8
}

// MonSubscribe is a received MMonSubscribe 3/1 (SUBSCRIBE2, which every
// session of this role negotiates): entries in ascending topic order and
// the sender's hostname. A stock MON adds or replaces only the named
// topics; an omitted topic is not an unsubscription.
type MonSubscribe struct {
	Entries  []MonSubscription
	Hostname string
}

// DecodeMonSubscribe reads MMonSubscribe 3/1.
func DecodeMonSubscribe(m message.Message, limit uint32) (s MonSubscribe, err error) {
	defer codec.MonWrap("MMonSubscribe", &err)
	d, err := codec.MonDecoder(m, ceph.SubscribeMessage, 3, 1, false, false, limit)
	if err != nil {
		return s, err
	}
	n := d.Count(4+9, codec.MaxMonEntries)
	s.Entries = make([]MonSubscription, 0, n)
	for i := 0; i < n && d.Err() == nil; i++ {
		e := MonSubscription{Topic: d.String(), Start: d.U64(), Flags: d.U8()}
		if i > 0 && e.Topic <= s.Entries[i-1].Topic {
			d.Fail(fmt.Errorf("%w: topics are not strictly ascending", message.ErrFrame))
		}
		s.Entries = append(s.Entries, e)
	}
	s.Hostname = d.String()
	return s, codec.MonDone(d)
}

// MonSubscribeAck is MMonSubscribeAck 1/1: the renewal interval in seconds
// and the FSID. It names no topic: it neither accepts nor refuses one.
type MonSubscribeAck struct {
	Interval uint32
	FSID     [16]byte
}

// EncodeMonSubscribeAck builds MMonSubscribeAck 1/1.
func EncodeMonSubscribeAck(a MonSubscribeAck, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit)
	e.U32(a.Interval)
	e.Raw(a.FSID[:])
	return e.Message(ceph.SubscribeAckMessage, 1, 1, codec.MonPriorityDefault, nil, nil, limit)
}

// MonCommandRequest is a received MMonCommand 1/1: the FSID, the command
// strings and the input (the data segment, which aliases m).
type MonCommandRequest struct {
	PaxosVersion uint64
	FSID         [16]byte
	Command      []string
	Input        []byte
}

// DecodeMonCommandRequest reads MMonCommand 1/1.
func DecodeMonCommandRequest(m message.Message, limit uint32) (c MonCommandRequest, err error) {
	defer codec.MonWrap("MMonCommand", &err)
	d, err := codec.MonDecoder(m, ceph.MonCommandMessage, 1, 1, false, true, limit)
	if err != nil {
		return c, err
	}
	c.PaxosVersion = codec.DecodePaxos(d)
	c.FSID = codec.DecodeFSID(d)
	c.Command = codec.DecodeStrings(d, codec.MaxMonEntries)
	c.Input = m.Data
	return c, codec.MonDone(d)
}

// MonCommandAck is MMonCommandAck 1/1: the result code and status string,
// the command echoed, and the output in the data segment. PaxosVersion is
// the version the MON reports with its answer.
type MonCommandAck struct {
	PaxosVersion uint64
	Result       int32
	Status       string
	Command      []string
	Output       []byte
}

// EncodeMonCommandAck builds MMonCommandAck 1/1.
func EncodeMonCommandAck(a MonCommandAck, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit, len(a.Output))
	e.Paxos(a.PaxosVersion)
	e.U32(uint32(a.Result))
	e.String(a.Status)
	e.Strings(a.Command)
	return e.Message(ceph.MonCommandReplyMessage, 1, 1, codec.MonPriorityDefault, nil, a.Output, limit)
}

// EncodeMonCommandReply builds MCommandReply 1/1 (the reply to MCommand),
// output in the data segment. The 41-byte message header is counted in
// limit.
func EncodeMonCommandReply(result int32, status string, output []byte, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit, len(output))
	e.U32(uint32(result))
	e.String(status)
	return e.Message(ceph.TellCommandReplyMessage, 1, 1, codec.MonPriorityDefault, nil, output, limit)
}

// MonStatfs is a received MStatfs 2/1: the FSID and an optional data pool.
type MonStatfs struct {
	PaxosVersion uint64
	FSID         [16]byte
	DataPool     *int64
}

// DecodeMonStatfs reads MStatfs 2/1.
func DecodeMonStatfs(m message.Message, limit uint32) (s MonStatfs, err error) {
	defer codec.MonWrap("MStatfs", &err)
	d, err := codec.MonDecoder(m, StatfsMessage, 2, 1, false, false, limit)
	if err != nil {
		return s, err
	}
	s.PaxosVersion = codec.DecodePaxos(d)
	s.FSID = codec.DecodeFSID(d)
	if d.Bool() {
		pool := int64(d.U64())
		s.DataPool = &pool
	}
	return s, codec.MonDone(d)
}

// EncodeMonStatfsReply builds MStatfsReply 1/1: the packed
// ceph_mon_statfs_reply (include/ceph_fs.h).
func EncodeMonStatfsReply(r StatfsReplyResult, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit)
	e.Raw(r.FSID[:])
	e.U64(r.Version)
	e.U64(r.KB)
	e.U64(r.KBUsed)
	e.U64(r.KBAvail)
	e.U64(r.Objects)
	return e.Message(StatfsReplyMessage, 1, 1, codec.MonPriorityDefault, nil, nil, limit)
}

// MonPoolOp is a received MPoolOp 4/2. The obsolete auid is ignored, as the
// pinned decoder ignores it, and the v4 padding byte skipped.
type MonPoolOp struct {
	PaxosVersion uint64
	FSID         [16]byte
	Pool, Op     uint32
	SnapID       uint64
	Name         string
	CrushRule    int16
}

// DecodeMonPoolOp reads MPoolOp 4/2.
func DecodeMonPoolOp(m message.Message, limit uint32) (p MonPoolOp, err error) {
	defer codec.MonWrap("MPoolOp", &err)
	d, err := codec.MonDecoder(m, PoolOpMessage, 4, 2, false, false, limit)
	if err != nil {
		return p, err
	}
	p.PaxosVersion = codec.DecodePaxos(d)
	p.FSID = codec.DecodeFSID(d)
	p.Pool, p.Op = d.U32(), d.U32()
	d.U64()
	p.SnapID = d.U64()
	p.Name = d.String()
	d.U8()
	p.CrushRule = int16(d.U16())
	return p, codec.MonDone(d)
}

// MonPoolOpReply is MPoolOpReply 1/1: the result code, the OSDMap epoch
// and optional response data (written only when nonempty, as the pinned
// encoder does).
type MonPoolOpReply struct {
	PaxosVersion uint64
	FSID         [16]byte
	Code         uint32
	Epoch        uint32
	Response     []byte
}

// EncodeMonPoolOpReply builds MPoolOpReply 1/1.
func EncodeMonPoolOpReply(r MonPoolOpReply, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit)
	e.Paxos(r.PaxosVersion)
	e.Raw(r.FSID[:])
	e.U32(r.Code)
	e.U32(r.Epoch)
	e.Bool(len(r.Response) > 0)
	if len(r.Response) > 0 {
		e.Bytes(r.Response)
	}
	return e.Message(PoolOpReplyMessage, 1, 1, codec.MonPriorityDefault, nil, nil, limit)
}

// MonGetPoolStats is a received MGetPoolStats 1/1.
type MonGetPoolStats struct {
	PaxosVersion uint64
	FSID         [16]byte
	Pools        []string
}

// DecodeMonGetPoolStats reads MGetPoolStats 1/1.
func DecodeMonGetPoolStats(m message.Message, limit uint32) (g MonGetPoolStats, err error) {
	defer codec.MonWrap("MGetPoolStats", &err)
	d, err := codec.MonDecoder(m, GetPoolStatsMessage, 1, 1, false, false, limit)
	if err != nil {
		return g, err
	}
	g.PaxosVersion = codec.DecodePaxos(d)
	g.FSID = codec.DecodeFSID(d)
	g.Pools = codec.DecodeStrings(d, codec.MaxMonEntries)
	return g, codec.MonDone(d)
}

// MonGetPoolStatsReply is MGetPoolStatsReply 2/1. PoolStats is the
// consumer's complete encoding of the pool name to pool_stat_t map (u32
// count, then each name and pool_stat_t structure, names ascending),
// encoded for the session's features as the pinned encoder encodes it.
type MonGetPoolStatsReply struct {
	PaxosVersion uint64
	FSID         [16]byte
	PoolStats    []byte
	PerPool      bool
}

// poolStatVersion is the newest pool_stat_t compat version admitted: the
// pinned encoder writes ENCODE_START(7, 5) (osd/osd_types.cc).
const poolStatVersion = 7

func checkPoolStats(b []byte) bool {
	d := wire.NewDecoder(b)
	n := d.Count(4+6, codec.MaxMonEntries)
	previous := ""
	for i := 0; i < n && d.Err() == nil; i++ {
		name := d.String()
		if i > 0 && name <= previous {
			return false
		}
		previous = name
		codec.RawStructure(d, poolStatVersion)
	}
	return d.Done() == nil
}

// EncodeMonGetPoolStatsReply builds MGetPoolStatsReply 2/1.
func EncodeMonGetPoolStatsReply(r MonGetPoolStatsReply, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit)
	e.Paxos(r.PaxosVersion)
	e.Raw(r.FSID[:])
	if e.Err() == nil && uint64(len(r.PoolStats)) <= e.Room() && !checkPoolStats(r.PoolStats) {
		return message.Message{}, fmt.Errorf("%w: pool stats are not one name to pool_stat_t map", codec.ErrMonMessageContent)
	}
	e.Raw(r.PoolStats)
	e.Bool(r.PerPool)
	return e.Message(GetPoolStatsReplyMessage, 2, 1, codec.MonPriorityDefault, nil, nil, limit)
}

// DecodeMonLog reads a received MLog 1/1 (the batch a daemon or client
// sends to its MON) with DecodeLog's entry rules.
func DecodeMonLog(m message.Message, limit uint32) (LogBatch, error) {
	if m.Type != LogMessage || m.Version != 1 || m.CompatVersion != 1 {
		return LogBatch{}, fmt.Errorf("MLog: %w: header %d/%d, admitted 1/1", codec.ErrMonMessageVersion, m.Version, m.CompatVersion)
	}
	if m.FrameSize() > uint64(limit) {
		return LogBatch{}, fmt.Errorf("MLog: %w", wire.ErrLimit)
	}
	if len(m.Middle) != 0 || len(m.Data) != 0 {
		return LogBatch{}, message.ErrFrame
	}
	return DecodeLog(m, limit)
}

// EncodeMonLog builds MLog 1/1: each entry is a LogEntry 5/5 (the encoding
// the pinned LogEntry::encode writes with SERVER_NAUTILUS, which this role
// negotiates).
func EncodeMonLog(b LogBatch, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit)
	e.Paxos(b.Version)
	e.Raw(b.FSID[:])
	e.U32(uint32(len(b.Entries)))
	for _, entry := range b.Entries {
		e.Struct(5, 5, func(p *codec.MonEncoder) {
			p.U32(entry.NameType)
			p.String(entry.NameID)
			p.U8(entry.RankType)
			p.U64(uint64(entry.RankNumber))
			p.Addresses(entry.Addresses)
			p.U32(entry.Seconds)
			p.U32(entry.Nanoseconds)
			p.U64(entry.Sequence)
			p.U16(entry.Priority)
			p.String(entry.Message)
			p.String(entry.Channel)
		})
	}
	return e.Message(LogMessage, 1, 1, codec.MonPriorityDefault, nil, nil, limit)
}

// MonGetConfig is a received MGetConfig 1/1: the entity, host and device
// class the sender asks configuration for.
type MonGetConfig struct {
	Entity      EntityName
	Host        string
	DeviceClass string
}

// DecodeMonGetConfig reads MGetConfig 1/1.
func DecodeMonGetConfig(m message.Message, limit uint32) (g MonGetConfig, err error) {
	defer codec.MonWrap("MGetConfig", &err)
	d, err := codec.MonDecoder(m, GetConfigMessage, 1, 1, false, false, limit)
	if err != nil {
		return g, err
	}
	g.Entity = EntityName{Type: d.U32(), ID: d.String()}
	g.Host, g.DeviceClass = d.String(), d.String()
	return g, codec.MonDone(d)
}

// EncodeMonConfig builds MConfig 1/1: the consumer's effective
// configuration, keys ascending.
func EncodeMonConfig(config map[string]string, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit)
	e.StringMap(config)
	return e.Message(ConfigMessage, 1, 1, codec.MonPriorityDefault, nil, nil, limit)
}

// MonGetVersionRequest is a received MMonGetVersion 1/1.
type MonGetVersionRequest struct {
	Handle uint64
	What   string
}

// DecodeMonGetVersion reads MMonGetVersion 1/1.
func DecodeMonGetVersion(m message.Message, limit uint32) (g MonGetVersionRequest, err error) {
	defer codec.MonWrap("MMonGetVersion", &err)
	d, err := codec.MonDecoder(m, MonGetVersionMessage, 1, 1, false, false, limit)
	if err != nil {
		return g, err
	}
	g.Handle, g.What = d.U64(), d.String()
	return g, codec.MonDone(d)
}

// EncodeMonGetVersionReply builds MMonGetVersionReply 2/2 (class 2/0).
func EncodeMonGetVersionReply(handle, version, oldest uint64, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit)
	e.U64(handle)
	e.U64(version)
	e.U64(oldest)
	return e.Message(MonGetVersionReplyMessage, 2, 2, codec.MonPriorityDefault, nil, nil, limit)
}

// EncodeMonMap builds MMonMap 1/1 around the consumer's MonMap encoding
// (the pinned encoder re-encodes it only for a peer without MONENC or
// MSG_ADDR2, which every session of this role negotiates; such a session
// is refused with ErrMonMessageFeature).
func EncodeMonMap(monmap []byte, features uint64, limit uint32) (message.Message, error) {
	if features&(codec.MonFeatureMonEnc|codec.MonFeatureMsgAddr2) != codec.MonFeatureMonEnc|codec.MonFeatureMsgAddr2 {
		return message.Message{}, codec.ErrMonMessageFeature
	}
	e := codec.NewMonEncoder(limit)
	e.Bytes(monmap)
	return e.Message(ceph.MonMapMessage, 1, 1, codec.MonPriorityDefault, nil, nil, limit)
}

// MonMDSMap is MMDSMap 2/1: the FSID, the epoch, the consumer's MDSMap
// encoding and the file system name. The pinned encoder re-encodes the map
// for a session without PGID64, MDSENC, MSG_ADDR2 or SERVER_NAUTILUS;
// such a session is refused with ErrMonMessageFeature.
type MonMDSMap struct {
	FSID   [16]byte
	Epoch  uint32
	Map    []byte
	FSName string
}

// EncodeMonMDSMap builds MMDSMap 2/1.
func EncodeMonMDSMap(m MonMDSMap, features uint64, limit uint32) (message.Message, error) {
	need := uint64(codec.MonFeaturePGID64 | codec.MonFeatureMDSEnc | codec.MonFeatureMsgAddr2 | codec.MonFeatureServerNautilus)
	if features&need != need {
		return message.Message{}, codec.ErrMonMessageFeature
	}
	e := codec.NewMonEncoder(limit)
	e.Raw(m.FSID[:])
	e.U32(m.Epoch)
	e.Bytes(m.Map)
	e.String(m.FSName)
	return e.Message(MDSMapMessage, 2, 1, codec.MonPriorityDefault, nil, nil, limit)
}

// EncodeMonFSMap builds MFSMap (user false) or MFSMapUser (user true) 1/1:
// the epoch and the consumer's FSMap or FSMapUser structure, encoded for
// the session's features.
func EncodeMonFSMap(user bool, epoch uint32, fsmap []byte, limit uint32) (message.Message, error) {
	typ := FSMapMessage
	if user {
		typ = FSMapUserMessage
	}
	e := codec.NewMonEncoder(limit)
	e.U32(epoch)
	e.RawStructure("fsmap", fsmap, 255)
	return e.Message(typ, 1, 1, codec.MonPriorityDefault, nil, nil, limit)
}

// EncodeMonMapStructure builds MMgrMap or MServiceMap 1/1 around the
// consumer's MgrMap or ServiceMap structure, encoded for the session's
// features.
func EncodeMonMapStructure(typ uint16, structure []byte, limit uint32) (message.Message, error) {
	if typ != ceph.MgrMapMessage && typ != mgr.ServiceMapMessage {
		return message.Message{}, message.ErrFrame
	}
	e := codec.NewMonEncoder(limit)
	e.RawStructure("map", structure, 255)
	return e.Message(typ, 1, 1, codec.MonPriorityDefault, nil, nil, limit)
}

// EncodeMonNVMeofGwMap builds MNVMeofGwMap 1/1: the message's own version
// (an int, 1), the gateway map epoch and the consumer's encoding of the
// group-key to client-states map for the session's features.
func EncodeMonNVMeofGwMap(epoch uint32, gwmap []byte, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit)
	e.U32(1)
	e.U32(epoch)
	e.Raw(gwmap)
	return e.Message(NVMeofGwMapMessage, 1, 1, codec.MonPriorityDefault, nil, nil, limit)
}

// NVMeofGwBeacon is a received MNVMeofGwBeacon. It is delivered raw: its
// gateway subsystem and availability state are mon/NVMeofGwTypes.h
// structures without a versioned envelope, whose layout the beacon's own
// header version (1 or 2, chosen by the gateway's constructor argument, not
// by session features) selects; the library decodes only the Paxos prefix
// and the gateway identity strings and keeps the rest as Body.
type NVMeofGwBeacon struct {
	Version                uint16
	PaxosVersion           uint64
	GatewayID, Pool, Group string
	Body                   []byte
}

// DecodeNVMeofGwBeacon reads MNVMeofGwBeacon 1/1 or 2/2.
func DecodeNVMeofGwBeacon(m message.Message, limit uint32) (b NVMeofGwBeacon, err error) {
	defer codec.MonWrap("MNVMeofGwBeacon", &err)
	version := m.Version
	if version != 1 && version != 2 {
		return b, fmt.Errorf("%w: header %d/%d, admitted 1/1 and 2/2", codec.ErrMonMessageVersion, m.Version, m.CompatVersion)
	}
	d, err := codec.MonDecoder(m, NVMeofGwBeaconMessage, version, version, false, false, limit)
	if err != nil {
		return b, err
	}
	b.Version = version
	b.PaxosVersion = codec.DecodePaxos(d)
	b.GatewayID, b.Pool, b.Group = d.String(), d.String(), d.String()
	if d.Err() == nil {
		b.Body = d.Raw(uint32(d.Remaining()))
	}
	return b, codec.MonDone(d)
}

// MonLoadTargets is a received MMDSLoadTargets 1/1: the sender's GID and
// its export targets, ranks ascending.
type MonLoadTargets struct {
	PaxosVersion uint64
	GlobalID     uint64
	Targets      []int32
}

// DecodeMonLoadTargets reads MMDSLoadTargets 1/1.
func DecodeMonLoadTargets(m message.Message, limit uint32) (t MonLoadTargets, err error) {
	defer codec.MonWrap("MMDSLoadTargets", &err)
	d, err := codec.MonDecoder(m, MDSLoadTargetsMessage, 1, 1, false, false, limit)
	if err != nil {
		return t, err
	}
	t.PaxosVersion = codec.DecodePaxos(d)
	t.GlobalID = d.U64()
	t.Targets = codec.DecodeInt32Set(d)
	return t, codec.MonDone(d)
}

// DecodeMonTellCommand reads an MCommand (97) sent to a MON: header 1/1
// exactly (the pinned encoder's), then the MCommand content
// DecodeMgrCommandRequest reads. Its data segment is the command input.
// Like every MON-role decoder it bounds the whole frame, the 41-byte
// header included, by limit before reading.
func DecodeMonTellCommand(m message.Message, limit uint32) (command.MgrCommandRequest, error) {
	if m.Type == ceph.TellCommandMessage && (m.Version != 1 || m.CompatVersion != 1) {
		return command.MgrCommandRequest{}, fmt.Errorf("MCommand %d/%d: %w", m.Version, m.CompatVersion, codec.ErrMonMessageVersion)
	}
	if m.Type != ceph.TellCommandMessage {
		return command.MgrCommandRequest{}, message.ErrFrame
	}
	if m.FrameSize() > uint64(limit) {
		return command.MgrCommandRequest{}, fmt.Errorf("MCommand: %w", wire.ErrLimit)
	}
	return command.DecodeMgrCommandRequest(m, limit)
}

// EncodeMonOSDMap admits an MOSDMap 4/3 built by encode (maps.EncodeOSDMessage)
// only on a session with PGID64, PGPOOL3 and OSDENC: without them a pinned
// MON writes 2/2 or 1/1 and re-encodes every map (messages/MOSDMap.h
// encode_payload), which the library does not do. The maps inside are the
// consumer's, encoded for the session's features.
func EncodeMonOSDMap(encode func(limit uint32) (message.Message, error), features uint64, limit uint32) (message.Message, error) {
	need := uint64(codec.MonFeaturePGID64 | codec.MonFeaturePGPool3 | codec.MonFeatureOSDEnc)
	if features&need != need {
		return message.Message{}, codec.ErrMonMessageFeature
	}
	m, err := encode(limit)
	if err != nil {
		return message.Message{}, err
	}
	if m.FrameSize() > uint64(limit) {
		return message.Message{}, wire.ErrLimit
	}
	return m, nil
}
