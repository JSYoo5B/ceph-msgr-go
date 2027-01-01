package mon

import (
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephcommand "github.com/JSYoo5B/ceph-msgr-go/ceph/command"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Client and daemon service messages at an accepting MON. Monitor::dispatch_op in ceph/ceph/blob/v20.2.4/src/mon/Monitor.cc
// routes the inbound types; the MON services in ceph/ceph/blob/v20.2.4/src/mon/
// build the outbound ones. Layouts and header versions are the pinned
// message headers named on each type; codec rules are in package
// internal/proto/codec. The message type constants are in package ceph; a
// type the client side also uses (MAuth, MPing, MMonGetMap, MMonGetOSDMap,
// MMonSubscribe and its ACK, MOSDMap, the command families, MStatfs,
// MPoolOp, MLog, MConfig, MGetConfig, MMgrMap, MMgrDigest, MServiceMap,
// MMonMgrReport, the OSD control messages and MMonGetVersion) has its
// client-side rule on its constant, and the MON-side codec here states its
// own.
//
// Inbound decoders deliver what the peer wrote; nothing is checked against
// the MON's state (caps, map epochs, subscription policy). Outbound encoders
// write consumer content: maps, digests, configuration and log entries are
// consumer bytes encoded for the session's features, and no reply is ever
// built on the library's initiative.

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

// DecodeMonAuth reads MAuth 1/1.
func DecodeMonAuth(m message.Message, limit uint32) (a cephmon.MonAuth, err error) {
	defer codec.AbortDecode("MAuth", &a, &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.AuthMessage, Version: 1, Compat: 1}, limit)
	if err != nil {
		return a, err
	}
	a.PaxosVersion = codec.DecodePaxos(d)
	a.Protocol = d.U32()
	a.Payload = d.Bytes()
	a.MonMapEpoch = d.U32()
	return a, d.Done()
}

// EncodeMonAuthReply builds MAuthReply 1/1.
func EncodeMonAuthReply(r cephmon.MonAuthReply, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit)
	e.U32(r.Protocol)
	e.U32(uint32(r.Result))
	e.U64(r.GlobalID)
	e.Bytes(r.Payload)
	e.String(r.Message)
	return e.Message(codec.Header{Type: ceph.AuthReplyMessage, Version: 1, Compat: 1, Priority: codec.MonPriorityDefault}, nil, nil)
}

// DecodeMonPingRequest reads a received MPing 1/1, whose front is empty.
func DecodeMonPingRequest(m message.Message, limit uint32) (err error) {
	defer codec.WrapDecode("MPing", &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.PingMessage, Version: 1, Compat: 1}, limit)
	if err != nil {
		return err
	}
	return d.Done()
}

// EncodeMonPingReply builds the MON's MPing answer 1/0: the payload is one
// encoded string (Monitor::handle_ping writes its JSON status), the
// consumer's.
func EncodeMonPingReply(payload []byte, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit)
	e.Bytes(payload)
	return e.Message(codec.Header{Type: ceph.PingMessage, Version: 1, Compat: 0, Priority: codec.MonPriorityDefault}, nil, nil)
}

// DecodeMonGetMap reads MMonGetMap 1/1, whose front is empty.
func DecodeMonGetMap(m message.Message, limit uint32) (err error) {
	defer codec.WrapDecode("MMonGetMap", &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.MonGetMapMessage, Version: 1, Compat: 1}, limit)
	if err != nil {
		return err
	}
	return d.Done()
}

// DecodeMonGetOSDMap reads MMonGetOSDMap 1/1.
func DecodeMonGetOSDMap(m message.Message, limit uint32) (g cephmon.MonGetOSDMap, err error) {
	defer codec.AbortDecode("MMonGetOSDMap", &g, &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.MonGetOSDMapMessage, Version: 1, Compat: 1}, limit)
	if err != nil {
		return g, err
	}
	g.PaxosVersion = codec.DecodePaxos(d)
	g.FullFirst, g.FullLast, g.IncrementalFirst, g.IncrementalLast = d.U32(), d.U32(), d.U32(), d.U32()
	return g, d.Done()
}

// DecodeMonSubscribe reads MMonSubscribe 3/1.
func DecodeMonSubscribe(m message.Message, limit uint32) (s cephmon.MonSubscribe, err error) {
	defer codec.AbortDecode("MMonSubscribe", &s, &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.SubscribeMessage, Version: 3, Compat: 1}, limit)
	if err != nil {
		return s, err
	}
	n := d.Count(4+9, codec.MaxMonEntries)
	s.Entries = make([]cephmon.MonSubscription, 0, n)
	for i := 0; i < n && d.Err() == nil; i++ {
		e := cephmon.MonSubscription{Topic: d.String(), Start: d.U64(), Flags: d.U8()}
		if i > 0 && e.Topic <= s.Entries[i-1].Topic {
			d.Fail(fmt.Errorf("%w: topics are not strictly ascending", message.ErrFrame))
		}
		s.Entries = append(s.Entries, e)
	}
	s.Hostname = d.String()
	return s, d.Done()
}

// EncodeMonSubscribeAck builds MMonSubscribeAck 1/1.
func EncodeMonSubscribeAck(a cephmon.MonSubscribeAck, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit)
	e.U32(a.Interval)
	e.Raw(a.FSID[:])
	return e.Message(codec.Header{Type: ceph.SubscribeAckMessage, Version: 1, Compat: 1, Priority: codec.MonPriorityDefault}, nil, nil)
}

// DecodeMonCommandRequest reads MMonCommand 1/1.
func DecodeMonCommandRequest(m message.Message, limit uint32) (c cephmon.MonCommandRequest, err error) {
	defer codec.AbortDecode("MMonCommand", &c, &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.MonCommandMessage, Version: 1, Compat: 1, Data: true}, limit)
	if err != nil {
		return c, err
	}
	c.PaxosVersion = codec.DecodePaxos(d)
	c.FSID = codec.DecodeFSID(d)
	c.Command = codec.DecodeStrings(d, codec.MaxMonEntries)
	c.Input = m.Data
	return c, d.Done()
}

// EncodeMonCommandAck builds MMonCommandAck 1/1.
func EncodeMonCommandAck(a cephmon.MonCommandAck, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit, len(a.Output))
	codec.PaxosPrefix(e, a.PaxosVersion)
	e.U32(uint32(a.Result))
	e.String(a.Status)
	e.Strings(a.Command)
	return e.Message(codec.Header{Type: ceph.MonCommandReplyMessage, Version: 1, Compat: 1, Priority: codec.MonPriorityDefault, Data: true}, nil, a.Output)
}

// EncodeMonCommandReply builds MCommandReply 1/1 (the reply to MCommand),
// output in the data segment. The 41-byte message header is counted in
// limit.
func EncodeMonCommandReply(result int32, status string, output []byte, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit, len(output))
	e.U32(uint32(result))
	e.String(status)
	return e.Message(codec.Header{Type: ceph.TellCommandReplyMessage, Version: 1, Compat: 1, Priority: codec.MonPriorityDefault, Data: true}, nil, output)
}

// DecodeMonStatfs reads MStatfs 2/1.
func DecodeMonStatfs(m message.Message, limit uint32) (s cephmon.MonStatfs, err error) {
	defer codec.AbortDecode("MStatfs", &s, &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.StatfsMessage, Version: 2, Compat: 1}, limit)
	if err != nil {
		return s, err
	}
	s.PaxosVersion = codec.DecodePaxos(d)
	s.FSID = codec.DecodeFSID(d)
	if d.Bool() {
		pool := int64(d.U64())
		s.DataPool = &pool
	}
	return s, d.Done()
}

// EncodeMonStatfsReply builds MStatfsReply 1/1: the packed
// ceph_mon_statfs_reply (include/ceph_fs.h).
func EncodeMonStatfsReply(r cephmon.StatfsReplyResult, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit)
	e.Raw(r.FSID[:])
	e.U64(r.Version)
	e.U64(r.KB)
	e.U64(r.KBUsed)
	e.U64(r.KBAvail)
	e.U64(r.Objects)
	return e.Message(codec.Header{Type: ceph.StatfsReplyMessage, Version: 1, Compat: 1, Priority: codec.MonPriorityDefault}, nil, nil)
}

// DecodeMonPoolOp reads MPoolOp 4/2.
func DecodeMonPoolOp(m message.Message, limit uint32) (p cephmon.MonPoolOp, err error) {
	defer codec.AbortDecode("MPoolOp", &p, &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.PoolOpMessage, Version: 4, Compat: 2}, limit)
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
	return p, d.Done()
}

// EncodeMonPoolOpReply builds MPoolOpReply 1/1.
func EncodeMonPoolOpReply(r cephmon.MonPoolOpReply, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit)
	codec.PaxosPrefix(e, r.PaxosVersion)
	e.Raw(r.FSID[:])
	e.U32(uint32(r.Code))
	e.U32(r.Epoch)
	e.Bool(len(r.Response) > 0)
	if len(r.Response) > 0 {
		e.Bytes(r.Response)
	}
	return e.Message(codec.Header{Type: ceph.PoolOpReplyMessage, Version: 1, Compat: 1, Priority: codec.MonPriorityDefault}, nil, nil)
}

// DecodeMonGetPoolStats reads MGetPoolStats 1/1.
func DecodeMonGetPoolStats(m message.Message, limit uint32) (g cephmon.MonGetPoolStats, err error) {
	defer codec.AbortDecode("MGetPoolStats", &g, &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.GetPoolStatsMessage, Version: 1, Compat: 1}, limit)
	if err != nil {
		return g, err
	}
	g.PaxosVersion = codec.DecodePaxos(d)
	g.FSID = codec.DecodeFSID(d)
	g.Pools = codec.DecodeStrings(d, codec.MaxMonEntries)
	return g, d.Done()
}

// poolStatVersion is the newest pool_stat_t compat version admitted: the
// pinned encoder writes ENCODE_START(7, 5) (osd/osd_types.cc).
const poolStatVersion = 7

func checkPoolStats(b []byte, limit uint32) bool {
	d := wire.NewDecoderLimit(b, codec.Limit(limit))
	n := d.Count(4+6, codec.MaxMonEntries)
	previous := ""
	for i := 0; i < n && d.Err() == nil; i++ {
		name := d.String()
		if i > 0 && name <= previous {
			return false
		}
		previous = name
		d.Struct(poolStatVersion)
	}
	return d.Done() == nil
}

// EncodeMonGetPoolStatsReply builds MGetPoolStatsReply 2/1.
func EncodeMonGetPoolStatsReply(r cephmon.MonGetPoolStatsReply, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit)
	codec.PaxosPrefix(e, r.PaxosVersion)
	e.Raw(r.FSID[:])
	if e.Err() == nil && uint64(len(r.PoolStats)) <= e.Room() && !checkPoolStats(r.PoolStats, limit) {
		return message.Message{}, fmt.Errorf("%w: pool stats are not one name to pool_stat_t map", ceph.ErrMonMessageContent)
	}
	e.Raw(r.PoolStats)
	e.Bool(r.PerPool)
	return e.Message(codec.Header{Type: ceph.GetPoolStatsReplyMessage, Version: 2, Compat: 1, Priority: codec.MonPriorityDefault}, nil, nil)
}

// DecodeMonLog reads a received MLog 1/1 (the batch a daemon or client
// sends to its MON) with DecodeLog's entry rules.
func DecodeMonLog(m message.Message, limit uint32) (decoded cephmon.LogBatch, decodeErr error) {
	defer codec.AbortDecode("MonLog", &decoded, &decodeErr)
	limit = codec.Limit(limit)
	if m.Type != ceph.LogMessage || m.Version != 1 || m.CompatVersion != 1 {
		return cephmon.LogBatch{}, fmt.Errorf("MLog: %w: header %d/%d, admitted 1/1", ceph.ErrMonMessageVersion, m.Version, m.CompatVersion)
	}
	if m.FrameSize() > uint64(limit) {
		return cephmon.LogBatch{}, fmt.Errorf("MLog: %w", wire.ErrLimit)
	}
	if len(m.Middle) != 0 || len(m.Data) != 0 {
		return cephmon.LogBatch{}, message.ErrFrame
	}
	return DecodeLog(m, limit)
}

// EncodeMonLog builds MLog 1/1: each entry is a LogEntry 5/5 (the encoding
// the pinned LogEntry::encode writes with SERVER_NAUTILUS, which this role
// negotiates).
func EncodeMonLog(b cephmon.LogBatch, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit)
	codec.PaxosPrefix(e, b.Version)
	e.Raw(b.FSID[:])
	e.U32(uint32(len(b.Entries)))
	for _, entry := range b.Entries {
		e.Struct(5, 5, func(p *codec.MonEncoder) {
			p.U32(entry.NameType)
			p.String(entry.NameID)
			p.U8(entry.RankType)
			p.U64(uint64(entry.RankNumber))
			p.Addresses(entry.Addresses)
			p.U32(entry.Stamp.Seconds)
			p.U32(entry.Stamp.Nanoseconds)
			p.U64(entry.Sequence)
			p.U16(entry.Priority)
			p.String(entry.Message)
			p.String(entry.Channel)
		})
	}
	return e.Message(codec.Header{Type: ceph.LogMessage, Version: 1, Compat: 1, Priority: codec.MonPriorityDefault}, nil, nil)
}

// DecodeMonGetConfig reads MGetConfig 1/1.
func DecodeMonGetConfig(m message.Message, limit uint32) (g cephmon.MonGetConfig, err error) {
	defer codec.AbortDecode("MGetConfig", &g, &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.GetConfigMessage, Version: 1, Compat: 1}, limit)
	if err != nil {
		return g, err
	}
	g.Entity = ceph.EntityName{Type: d.U32(), ID: d.String()}
	g.Host, g.DeviceClass = d.String(), d.String()
	return g, d.Done()
}

// EncodeMonConfig builds MConfig 1/1: the consumer's effective
// configuration, keys ascending.
func EncodeMonConfig(config map[string]string, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit)
	codec.EncodeSortedStringMap(e, config)
	return e.Message(codec.Header{Type: ceph.ConfigMessage, Version: 1, Compat: 1, Priority: codec.MonPriorityDefault}, nil, nil)
}

// DecodeMonGetVersion reads MMonGetVersion 1/1.
func DecodeMonGetVersion(m message.Message, limit uint32) (g cephmon.MonGetVersionRequest, err error) {
	defer codec.AbortDecode("MMonGetVersion", &g, &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.MonGetVersionMessage, Version: 1, Compat: 1}, limit)
	if err != nil {
		return g, err
	}
	g.Handle, g.What = d.U64(), d.String()
	return g, d.Done()
}

// EncodeMonGetVersionReply builds MMonGetVersionReply 2/2 (class 2/0).
func EncodeMonGetVersionReply(handle, version, oldest uint64, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit)
	e.U64(handle)
	e.U64(version)
	e.U64(oldest)
	return e.Message(codec.Header{Type: ceph.MonGetVersionReplyMessage, Version: 2, Compat: 2, Priority: codec.MonPriorityDefault}, nil, nil)
}

// EncodeMonMap builds MMonMap 1/1 around the consumer's MonMap encoding
// (the pinned encoder re-encodes it only for a peer without MONENC or
// MSG_ADDR2, which every session of this role negotiates; such a session
// is refused with ErrMonMessageFeature).
func EncodeMonMap(monmap []byte, features uint64, limit uint32) (message.Message, error) {
	if features&(codec.MonFeatureMonEnc|codec.MonFeatureMsgAddr2) != codec.MonFeatureMonEnc|codec.MonFeatureMsgAddr2 {
		return message.Message{}, ceph.ErrMonMessageFeature
	}
	e := codec.NewMonEncoder(limit)
	e.Bytes(monmap)
	return e.Message(codec.Header{Type: ceph.MonMapMessage, Version: 1, Compat: 1, Priority: codec.MonPriorityDefault}, nil, nil)
}

// EncodeMonMDSMap builds MMDSMap 2/1.
func EncodeMonMDSMap(m cephmon.MonMDSMap, features uint64, limit uint32) (message.Message, error) {
	need := uint64(codec.MonFeaturePGID64 | codec.MonFeatureMDSEnc | codec.MonFeatureMsgAddr2 | codec.MonFeatureServerNautilus)
	if features&need != need {
		return message.Message{}, ceph.ErrMonMessageFeature
	}
	e := codec.NewMonEncoder(limit)
	e.Raw(m.FSID[:])
	e.U32(m.Epoch)
	e.Bytes(m.Map)
	e.String(m.FSName)
	return e.Message(codec.Header{Type: ceph.MDSMapMessage, Version: 2, Compat: 1, Priority: codec.MonPriorityDefault}, nil, nil)
}

// EncodeMonFSMap builds MFSMap (user false) or MFSMapUser (user true) 1/1:
// the epoch and the consumer's FSMap or FSMapUser structure, encoded for
// the session's features.
func EncodeMonFSMap(user bool, epoch uint32, fsmap []byte, limit uint32) (message.Message, error) {
	typ := ceph.FSMapMessage
	if user {
		typ = ceph.FSMapUserMessage
	}
	e := codec.NewMonEncoder(limit)
	e.U32(epoch)
	e.RawStructure("fsmap", fsmap, 255)
	return e.Message(codec.Header{Type: typ, Version: 1, Compat: 1, Priority: codec.MonPriorityDefault}, nil, nil)
}

// EncodeMonMapStructure builds MMgrMap or MServiceMap 1/1 around the
// consumer's MgrMap or ServiceMap structure, encoded for the session's
// features.
func EncodeMonMapStructure(typ uint16, structure []byte, limit uint32) (message.Message, error) {
	if typ != ceph.MgrMapMessage && typ != ceph.ServiceMapMessage {
		return message.Message{}, message.ErrFrame
	}
	e := codec.NewMonEncoder(limit)
	e.RawStructure("map", structure, 255)
	return e.Message(codec.Header{Type: typ, Version: 1, Compat: 1, Priority: codec.MonPriorityDefault}, nil, nil)
}

// EncodeMonNVMeofGwMap builds MNVMeofGwMap 1/1: the message's own version
// (an int, 1), the gateway map epoch and the consumer's encoding of the
// group-key to client-states map for the session's features.
func EncodeMonNVMeofGwMap(epoch uint32, gwmap []byte, limit uint32) (message.Message, error) {
	e := codec.NewMonEncoder(limit)
	e.U32(1)
	e.U32(epoch)
	e.Raw(gwmap)
	return e.Message(codec.Header{Type: ceph.NVMeofGwMapMessage, Version: 1, Compat: 1, Priority: codec.MonPriorityDefault}, nil, nil)
}

// DecodeNVMeofGwBeacon reads MNVMeofGwBeacon 1/1 or 2/2.
func DecodeNVMeofGwBeacon(m message.Message, limit uint32) (b cephmon.NVMeofGwBeacon, err error) {
	defer codec.AbortDecode("MNVMeofGwBeacon", &b, &err)
	version := m.Version
	if version != 1 && version != 2 {
		return b, fmt.Errorf("%w: header %d/%d, admitted 1/1 and 2/2", ceph.ErrMonMessageVersion, m.Version, m.CompatVersion)
	}
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.NVMeofGwBeaconMessage, Version: version, Compat: version}, limit)
	if err != nil {
		return b, err
	}
	b.Version = version
	b.PaxosVersion = codec.DecodePaxos(d)
	b.GatewayID, b.Pool, b.Group = d.String(), d.String(), d.String()
	if d.Err() == nil {
		b.Body = d.Raw(uint32(d.Remaining()))
	}
	return b, d.Done()
}

// DecodeMonLoadTargets reads MMDSLoadTargets 1/1.
func DecodeMonLoadTargets(m message.Message, limit uint32) (t cephmon.MonLoadTargets, err error) {
	defer codec.AbortDecode("MMDSLoadTargets", &t, &err)
	d, err := codec.MonDecoder(m, codec.Header{Type: ceph.MDSLoadTargetsMessage, Version: 1, Compat: 1}, limit)
	if err != nil {
		return t, err
	}
	t.PaxosVersion = codec.DecodePaxos(d)
	t.GlobalID = d.U64()
	t.Targets = codec.DecodeInt32Set(d)
	return t, d.Done()
}

// DecodeMonTellCommand reads an MCommand (97) sent to a MON: header 1/1
// exactly (the pinned encoder's), then the MCommand content
// DecodeMgrCommandRequest reads. Its data segment is the command input.
// Like every MON-role decoder it bounds the whole frame, the 41-byte
// header included, by limit before reading.
func DecodeMonTellCommand(m message.Message, limit uint32) (request cephcommand.MgrCommandRequest, err error) {
	defer codec.AbortDecode("MCommand", &request, &err)
	limit = codec.Limit(limit)
	if m.Type == ceph.TellCommandMessage && (m.Version != 1 || m.CompatVersion != 1) {
		return cephcommand.MgrCommandRequest{}, fmt.Errorf("%w: MCommand %d/%d: %w", message.ErrFrame, m.Version, m.CompatVersion, ceph.ErrMonMessageVersion)
	}
	if m.Type != ceph.TellCommandMessage {
		return cephcommand.MgrCommandRequest{}, message.ErrFrame
	}
	if m.FrameSize() > uint64(limit) {
		return cephcommand.MgrCommandRequest{}, fmt.Errorf("%w: MCommand: %w", message.ErrFrame, wire.ErrLimit)
	}
	return command.DecodeMgrCommandRequest(m, limit)
}

// EncodeMonOSDMap admits an MOSDMap 4/3 built by encode (maps.EncodeOSDMessage)
// only on a session with PGID64, PGPOOL3 and OSDENC: without them a pinned
// MON writes 2/2 or 1/1 and re-encodes every map (messages/MOSDMap.h
// encode_payload), which the library does not do. The maps inside are the
// consumer's, encoded for the session's features.
func EncodeMonOSDMap(encode func(limit uint32) (message.Message, error), features uint64, limit uint32) (message.Message, error) {
	limit = codec.Limit(limit)
	need := uint64(codec.MonFeaturePGID64 | codec.MonFeaturePGPool3 | codec.MonFeatureOSDEnc)
	if features&need != need {
		return message.Message{}, ceph.ErrMonMessageFeature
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
