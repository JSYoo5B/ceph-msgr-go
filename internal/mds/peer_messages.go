package mds

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"strings"

	"github.com/JSYoo5B/ceph-msgr-go/internal/msgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/wire"
)

// MDS daemon-role inter-rank messages (part 2 of the internal/mdsrole
// contract): every message of the MDCache port (0x2xx) and the Migrator port
// (0x4xx) that MDSRank::handle_message dispatches, in both directions, and
// the MMDSMap a rank sends a peer before its first message.
//
// Independently written from the pinned Ceph v20.2.4 sources (commit
// 7f793731f1b39eb4f465e960113d2363c311b964, LGPL-2.1; no code copied):
// messages/MMDSResolve.h, MMDSResolveAck.h, MMDSCacheRejoin.h, MDiscover.h,
// MDiscoverReply.h, MDirUpdate.h, MCacheExpire.h, MDentryUnlink.h,
// MDentryLink.h, MMDSFragmentNotify.h, MMDSFragmentNotifyAck.h,
// MMDSFindIno.h, MMDSFindInoReply.h, MMDSOpenIno.h, MMDSOpenInoReply.h,
// MMDSSnapUpdate.h, MExportDirDiscover.h, MExportDirDiscoverAck.h,
// MExportDirCancel.h, MExportDirPrep.h, MExportDirPrepAck.h, MExportDir.h,
// MExportDirAck.h, MExportDirNotify.h, MExportDirNotifyAck.h,
// MExportDirFinish.h, MExportCaps.h, MExportCapsAck.h, MGatherCaps.h and
// MMDSMap.h; mds/mdstypes.{h,cc}, mds/inode_backtrace.cc, include/filepath.h,
// include/frag.h, msg/msg_types.h (entity_name_t, entity_inst_t,
// entity_addr_t) and msg/Message.cc, whose canonical encode turns a zero
// compat version into the head version, so the classes built on the Message
// defaults 1/0 are 1/1 on the wire.
//
// Envelope. Every encoder writes the pinned class's header version and compat
// (after that normalization), priority CEPH_MSG_PRIO_DEFAULT (127; no pinned
// MDS code changes it), the caller's header transaction ID (TID; the pinned
// senders set it through set_tid for MDiscover, MDiscoverReply,
// MMDSFragmentNotify(Ack), MMDSOpenIno(Reply), MMDSSnapUpdate and the
// export-dir messages, and leave it 0 otherwise) and the front segment only:
// no class writes a middle or data segment. Decoders admit only that header
// version and compat (anything else is ErrPeerMessageVersion, which wraps
// wire.ErrVersion), refuse a middle or data segment (msgr.ErrFrame), and
// count the 41-byte message header with every segment against the frame
// limit, as encoders do.
//
// Features. Only two encode_payload functions read the connection features:
// MMDSCacheRejoin and MExportCaps encode their std::map<client_t,
// entity_inst_t> client map with them, and entity_addr_t::encode writes the
// legacy address form without MSG_ADDR2 (59) and maps the address type ANY
// to LEGACY without the SERVER_NAUTILUS incarnation mask. An MDS-peer session
// always has both, so the address form these codecs admit is the marker-1
// versioned entity_addr_t. MMDSMap re-encodes the nested MDSMap without
// PGID64 (9), MDSENC (29), MSG_ADDR2 or SERVER_NAUTILUS; the MDS-peer session
// negotiates all four, so the map is carried as the sender encoded it.
//
// Ownership. A decoder copies the front once before reading it; every
// decoded byte field is a slice of that copy, capped at its own length, so
// the result never aliases the caller's message and appending to one field
// never writes another. Encoders copy every consumer slice into the front.
//
// Decoded and raw fields. Fields the contract decodes (dirfrags, ranks, inode
// numbers, request IDs, paths, flags) are typed; the bodies it names raw
// (bufferlists of inode, dirfrag, dentry, lock, capability, snap realm and
// client-map encodings, and the named sets of MMDSResolve, MMDSCacheRejoin
// and MExportCaps) stay consumer bytes. A raw bufferlist is its content
// without the length prefix. A raw collection (an encoded std::map, std::set
// or std::list) is its complete encoding, count included; it is nil when the
// collection is empty, and an encoder writes an empty collection for nil. A
// raw collection is walked to find its end: its counts are bounded by the
// remaining bytes and MaxPeerEntries, its keys must be strictly ascending as
// std::map and std::set encode them, fixed-size members must have their
// size, and nested ENCODE_START structures (string_snap_t 2/2,
// cap_reconnect_t 2/1, client_metadata_t 3/1, entity_addr_t 1/1,
// MMDSResolve::peer_request 1/1) must carry the pinned version and compat
// and a length that ends inside the collection. Their bodies are not
// interpreted beyond what the walk needs.
//
// Content the pinned encoder could not have written (unsorted or repeated
// std::map and std::set keys, a bool other than 0 or 1, an MMDSCacheRejoin
// op MDCache::handle_cache_rejoin aborts on, an MMDSMap whose map does not
// decode) is refused by encoders with ErrPeerMessageContent before anything
// is built, and by decoders with the same error.

// Cache port message types (msg/Message.h).
const (
	// ResolveMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	ResolveMessage uint16 = 0x200
	// ResolveAckMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	ResolveAckMessage uint16 = 0x201
	// CacheRejoinMessage is sent and received between MDS ranks; only header 2/1 is admitted.
	CacheRejoinMessage uint16 = 0x202
	// DiscoverMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	DiscoverMessage uint16 = 0x203
	// DiscoverReplyMessage is sent and received between MDS ranks; only header 2/2 is admitted.
	DiscoverReplyMessage uint16 = 0x204
	// DirUpdateMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	DirUpdateMessage uint16 = 0x206
	// CacheExpireMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	CacheExpireMessage uint16 = 0x207
	// DentryUnlinkMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	DentryUnlinkMessage uint16 = 0x208
	// FragmentNotifyMessage is sent and received between MDS ranks; only header 2/1 is admitted.
	FragmentNotifyMessage uint16 = 0x209
	// DentryLinkMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	DentryLinkMessage uint16 = 0x20c
	// FindInoMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	FindInoMessage uint16 = 0x20d
	// FindInoReplyMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	FindInoReplyMessage uint16 = 0x20e
	// OpenInoMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	OpenInoMessage uint16 = 0x20f
	// OpenInoReplyMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	OpenInoReplyMessage uint16 = 0x210
	// SnapUpdateMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	SnapUpdateMessage uint16 = 0x211
	// FragmentNotifyAckMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	FragmentNotifyAckMessage uint16 = 0x212
)

// Migrator port message types (msg/Message.h).
const (
	// ExportDirDiscoverMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	ExportDirDiscoverMessage uint16 = 0x449
	// ExportDirDiscoverAckMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	ExportDirDiscoverAckMessage uint16 = 0x450
	// ExportDirCancelMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	ExportDirCancelMessage uint16 = 0x451
	// ExportDirPrepMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	ExportDirPrepMessage uint16 = 0x452
	// ExportDirPrepAckMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	ExportDirPrepAckMessage uint16 = 0x453
	// ExportDirMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	ExportDirMessage uint16 = 0x456
	// ExportDirAckMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	ExportDirAckMessage uint16 = 0x457
	// ExportDirNotifyMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	ExportDirNotifyMessage uint16 = 0x458
	// ExportDirNotifyAckMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	ExportDirNotifyAckMessage uint16 = 0x459
	// ExportDirFinishMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	ExportDirFinishMessage uint16 = 0x460
	// ExportCapsMessage is sent and received between MDS ranks; only header 2/1 is admitted.
	ExportCapsMessage uint16 = 0x470
	// ExportCapsAckMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	ExportCapsAckMessage uint16 = 0x471
	// GatherCapsMessage is sent and received between MDS ranks; only header 1/1 is admitted.
	GatherCapsMessage uint16 = 0x472
)

// MaxPeerEntries bounds the entries of any one collection of a cache or
// migrator message, decoded or raw, nested ones included.
const MaxPeerEntries uint32 = 1 << 20

// peerPriority is CEPH_MSG_PRIO_DEFAULT, the priority of every message here.
const peerPriority uint16 = 127

var (
	// ErrPeerMessageContent refuses cache or migrator message content the
	// pinned encoder could not have written, or that would make the encoded
	// message exceed the frame limit. An encoder returning it built nothing;
	// a decoder returning it received such content.
	ErrPeerMessageContent = errors.New("ceph mds: invalid MDS peer message content")
	// ErrPeerMessageVersion refuses a cache or migrator message whose
	// header version or compat is not the one the pinned class writes. It
	// wraps wire.ErrVersion.
	ErrPeerMessageVersion = fmt.Errorf("ceph mds: MDS peer message header version not admitted: %w", wire.ErrVersion)
)

// peerHeaders holds each message's admitted header version and compat as
// they appear on the wire.
var peerHeaders = map[uint16][2]uint16{
	ResolveMessage: {1, 1}, ResolveAckMessage: {1, 1}, CacheRejoinMessage: {2, 1},
	DiscoverMessage: {1, 1}, DiscoverReplyMessage: {2, 2}, DirUpdateMessage: {1, 1},
	CacheExpireMessage: {1, 1}, DentryUnlinkMessage: {1, 1}, FragmentNotifyMessage: {2, 1},
	DentryLinkMessage: {1, 1}, FindInoMessage: {1, 1}, FindInoReplyMessage: {1, 1},
	OpenInoMessage: {1, 1}, OpenInoReplyMessage: {1, 1}, SnapUpdateMessage: {1, 1},
	FragmentNotifyAckMessage: {1, 1},
	ExportDirDiscoverMessage: {1, 1}, ExportDirDiscoverAckMessage: {1, 1}, ExportDirCancelMessage: {1, 1},
	ExportDirPrepMessage: {1, 1}, ExportDirPrepAckMessage: {1, 1}, ExportDirMessage: {1, 1},
	ExportDirAckMessage: {1, 1}, ExportDirNotifyMessage: {1, 1}, ExportDirNotifyAckMessage: {1, 1},
	ExportDirFinishMessage: {1, 1}, ExportCapsMessage: {2, 1}, ExportCapsAckMessage: {1, 1},
	GatherCapsMessage: {1, 1},
}

// DirFrag is a dirfrag_t: a directory inode number and an encoded frag_t
// (bit count in the top byte, value in the low 24 bits, include/ceph_frag.h).
// std::map and std::set order it by inode number, then as frag_t::operator<
// does (include/frag.h): by the frag's value, then by its bit count, which is
// not the order of the encoded word.
type DirFrag struct {
	// Ino is the directory's inode number.
	Ino uint64
	// Frag is the frag_t as encoded (_enc).
	Frag uint32
}

// EntityName is an entity_name_t: an entity type (CEPH_ENTITY_TYPE_*) and a
// number. std::map orders it by type, then by the signed number.
type EntityName struct {
	// Type is the entity type, for example 0x02 for an MDS or 0x08 for a
	// client.
	Type uint8
	// Num is the entity number: a rank, client or global ID.
	Num int64
}

// MetaReqID is a metareqid_t, the identity of a metadata request: the
// requesting entity and its transaction ID. std::map orders it by name, then
// by TID.
type MetaReqID struct {
	// Name is the entity that issued the request.
	Name EntityName
	// TID is the request's transaction ID at that entity.
	TID uint64
}

// Authority is an mds_authority_t (std::pair<mds_rank_t, mds_rank_t>): the
// authoritative rank and, during a migration, the second rank. -1 is
// CDIR_AUTH_PARENT's rank and -2 CDIR_AUTH_UNKNOWN's.
type Authority struct {
	// First is the authoritative rank.
	First int32
	// Second is the other rank of an ambiguous authority, or -2 (unknown).
	Second int32
}

// Backpointer is an inode_backpointer_t 2/2: one ancestor link of an inode.
type Backpointer struct {
	// DirIno is the containing directory's inode number.
	DirIno uint64
	// Name is the linking dentry name.
	Name string
	// Version is the child's version when the backpointer was created.
	Version uint64
}

// peerFront checks a received peer message's envelope and returns a decoder
// over an owned copy of its front.
func peerFront(m msgr.MessageData, typ uint16, limit uint32) (*wire.Decoder, []byte, error) {
	if limit == 0 {
		limit = wire.DefaultLimit
	}
	if m.FrameSize() > uint64(limit) {
		return nil, nil, wire.ErrLimit
	}
	if m.Type != typ || len(m.Middle) != 0 || len(m.Data) != 0 {
		return nil, nil, msgr.ErrFrame
	}
	if h := peerHeaders[typ]; m.Version != h[0] || m.CompatVersion != h[1] {
		return nil, nil, fmt.Errorf("%w: type %#x header %d/%d", ErrPeerMessageVersion, typ, m.Version, m.CompatVersion)
	}
	front := bytes.Clone(m.Front)
	return wire.NewDecoderLimit(front, limit), front, nil
}

// peerWithin refuses, before anything is built, consumer bytes that alone
// would make the framed message exceed the frame limit.
func peerWithin(limit uint32, parts ...[]byte) error {
	var size uint64
	for _, p := range parts {
		size += uint64(len(p))
	}
	return peerWithinSize(limit, size)
}

// peerWithinSize refuses a front of at least size bytes that, framed, would
// exceed the frame limit.
func peerWithinSize(limit uint32, size uint64) error {
	if limit == 0 {
		limit = wire.DefaultLimit
	}
	if size+41 > uint64(limit) {
		return fmt.Errorf("%w: %w", ErrPeerMessageContent, wire.ErrLimit)
	}
	return nil
}

// peerMessage frames an encoded front with typ's pinned header.
func peerMessage(typ uint16, tid uint64, front []byte, limit uint32) (msgr.MessageData, error) {
	if limit == 0 {
		limit = wire.DefaultLimit
	}
	if uint64(len(front))+41 > uint64(limit) {
		return msgr.MessageData{}, fmt.Errorf("%w: %w", ErrPeerMessageContent, wire.ErrLimit)
	}
	h := peerHeaders[typ]
	return msgr.MessageData{Type: typ, Transaction: tid, Version: h[0], CompatVersion: h[1], Priority: peerPriority, Front: front}, nil
}

func contentError(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrPeerMessageContent}, args...)...)
}

// orNil returns nil for an empty slice, so decoded empty bodies compare
// equal to the zero value, and otherwise b with its capacity cut to its
// length: decoded fields share one copy of the front, and appending to one
// must not overwrite the next.
func orNil(b []byte) []byte {
	if len(b) == 0 {
		return nil
	}
	return b[:len(b):len(b)]
}

func encodeDirFrag(e *wire.Encoder, f DirFrag) {
	e.U64(f.Ino)
	e.U32(f.Frag)
}

func decodeDirFrag(d *wire.Decoder) DirFrag { return DirFrag{Ino: d.U64(), Frag: d.U32()} }

func (f DirFrag) key() orderKey {
	return orderKey{a: f.Ino, b: uint64(f.Frag&0xffffff)<<8 | uint64(f.Frag>>24)}
}

func encodeReqID(e *wire.Encoder, r MetaReqID) {
	e.U8(r.Name.Type)
	e.U64(uint64(r.Name.Num))
	e.U64(r.TID)
}

func decodeReqID(d *wire.Decoder) MetaReqID {
	return MetaReqID{Name: EntityName{Type: d.U8(), Num: int64(d.U64())}, TID: d.U64()}
}

func (r MetaReqID) key() orderKey {
	return orderKey{a: uint64(r.Name.Type), b: uint64(r.Name.Num) ^ 1<<63, c: r.TID}
}

func encodeBool(e *wire.Encoder, v bool) {
	if v {
		e.U8(1)
	} else {
		e.U8(0)
	}
}

// decodeBool reads a bool the pinned encoder wrote: 0 or 1.
func decodeBool(d *wire.Decoder) bool {
	v := d.U8()
	if v > 1 {
		d.Fail(ErrPeerMessageContent)
	}
	return v == 1
}

func encodeDirFrags(e *wire.Encoder, frags []DirFrag) {
	e.U32(uint32(len(frags)))
	for _, f := range frags {
		encodeDirFrag(e, f)
	}
}

// decodeDirFrags reads a std::vector or std::list of dirfrag_t in order.
func decodeDirFrags(d *wire.Decoder) []DirFrag {
	n := d.Count(12, MaxPeerEntries)
	if n == 0 {
		return nil
	}
	out := make([]DirFrag, n)
	for i := range out {
		out[i] = decodeDirFrag(d)
	}
	return out
}

func checkCount(what string, n int) error {
	if uint64(n) > uint64(MaxPeerEntries) {
		return contentError("%d %s", n, what)
	}
	return nil
}

// checkAscending refuses keys that are not strictly ascending, which a
// std::map or std::set cannot encode.
func checkAscending(what string, n int, key func(int) orderKey) error {
	if err := checkCount(what, n); err != nil {
		return err
	}
	for i := 1; i < n; i++ {
		if compareKeys(key(i), key(i-1)) <= 0 {
			return contentError("%s out of order or repeated", what)
		}
	}
	return nil
}

func encodeRankSet(e *wire.Encoder, ranks []int32) {
	e.U32(uint32(len(ranks)))
	for _, r := range ranks {
		e.U32(uint32(r))
	}
}

func checkRankSet(what string, ranks []int32) error {
	return checkAscending(what, len(ranks), func(i int) orderKey { return s32Key(ranks[i]) })
}

// decodePeerRankSet reads a std::set<int32_t> in its strictly ascending
// order.
func decodePeerRankSet(d *wire.Decoder) []int32 {
	n := d.Count(4, MaxPeerEntries)
	if n == 0 {
		return nil
	}
	out := make([]int32, n)
	for i := range out {
		out[i] = int32(d.U32())
		if i > 0 && out[i] <= out[i-1] {
			d.Fail(ErrPeerMessageContent)
		}
	}
	return out
}

// orderKey orders std::map and std::set keys as their pinned operator<
// does: by a, then s, then b, then c. Signed fields are stored with their
// sign bit flipped so that unsigned comparison orders them.
type orderKey struct {
	a    uint64
	s    string
	b, c uint64
}

func compareKeys(x, y orderKey) int {
	if c := cmp.Compare(x.a, y.a); c != 0 {
		return c
	}
	if c := strings.Compare(x.s, y.s); c != 0 {
		return c
	}
	if c := cmp.Compare(x.b, y.b); c != 0 {
		return c
	}
	return cmp.Compare(x.c, y.c)
}

func s32Key(v int32) orderKey { return orderKey{a: uint64(uint32(v) ^ 1<<31)} }

// Walkers of raw collections. A key reader returns the key's order; a value
// reader consumes one value. Both fail the decoder on malformed input.
type keyReader func(*wire.Decoder) orderKey
type valueReader func(*wire.Decoder)

func readU64Key(d *wire.Decoder) orderKey { return orderKey{a: d.U64()} }
func readS64Key(d *wire.Decoder) orderKey { return orderKey{a: d.U64() ^ 1<<63} }
func readS32Key(d *wire.Decoder) orderKey { return s32Key(int32(d.U32())) }
func readVinoKey(d *wire.Decoder) orderKey {
	return orderKey{a: d.U64(), b: d.U64()}
}
func readDirFragKey(d *wire.Decoder) orderKey { return decodeDirFrag(d).key() }
func readReqIDKey(d *wire.Decoder) orderKey   { return decodeReqID(d).key() }

// readStringSnapKey reads a string_snap_t 2/2 (name, snapid).
func readStringSnapKey(d *wire.Decoder) orderKey {
	body := peerNested(d, 2, 2)
	k := orderKey{s: body.String(), b: body.U64()}
	d.Fail(body.Done())
	return k
}

// walkMap walks a std::map whose entries are at least minEntry bytes;
// value may be nil for a std::set.
func walkMap(d *wire.Decoder, minEntry uint32, key keyReader, value valueReader) {
	n := d.Count(minEntry, MaxPeerEntries)
	var previous orderKey
	for i := 0; i < n && d.Err() == nil; i++ {
		k := key(d)
		if i > 0 && compareKeys(k, previous) <= 0 {
			d.Fail(ErrPeerMessageContent)
		}
		previous = k
		if value != nil {
			value(d)
		}
	}
}

// walkList walks a std::list or std::vector of values of at least minEntry
// bytes.
func walkList(d *wire.Decoder, minEntry uint32, value valueReader) {
	n := d.Count(minEntry, MaxPeerEntries)
	for i := 0; i < n && d.Err() == nil; i++ {
		value(d)
	}
}

func mapOf(minEntry uint32, key keyReader, value valueReader) valueReader {
	return func(d *wire.Decoder) { walkMap(d, minEntry, key, value) }
}

func setOf(minEntry uint32, key keyReader) valueReader {
	return func(d *wire.Decoder) { walkMap(d, minEntry, key, nil) }
}

func listOf(minEntry uint32, value valueReader) valueReader {
	return func(d *wire.Decoder) { walkList(d, minEntry, value) }
}

func fixed(n uint32) valueReader { return func(d *wire.Decoder) { d.Raw(n) } }

func skipBytes(d *wire.Decoder) { d.Bytes() }

// errNestedVersion refuses a nested structure whose version or compat is not
// the pinned one; it is content, so it wraps ErrPeerMessageContent as well
// as wire.ErrVersion.
var errNestedVersion = fmt.Errorf("%w: nested structure version: %w", ErrPeerMessageContent, wire.ErrVersion)

// peerNested reads a nested ENCODE_START envelope that must carry exactly
// version and compat and returns a decoder over its body.
func peerNested(d *wire.Decoder, version, compat uint8) *wire.Decoder {
	v, c := d.U8(), d.U8()
	data := d.Bytes()
	body := wire.NewDecoderLimit(data, uint32(len(data)))
	body.Fail(d.Err())
	if v != version || c != compat {
		body.Fail(errNestedVersion)
	}
	return body
}

// decodePeerFilePath reads a filepath, whose encoder writes struct_v 1.
func decodePeerFilePath(d *wire.Decoder) FilePath {
	if d.U8() != 1 {
		d.Fail(errNestedVersion)
	}
	return FilePath{Ino: d.U64(), Path: d.String()}
}

// structOf checks a nested ENCODE_START envelope with the pinned version and
// compat; body, if not nil, must consume the structure exactly.
func structOf(version, compat uint8, body valueReader) valueReader {
	return func(d *wire.Decoder) {
		b := peerNested(d, version, compat)
		if body != nil {
			body(b)
			d.Fail(b.Done())
		}
		d.Fail(b.Err())
	}
}

// skipEntityInst walks an entity_inst_t as an MDS-peer session encodes it:
// entity_name_t, then the marker-1 entity_addr_t 1/1.
func skipEntityInst(d *wire.Decoder) {
	d.Raw(9)
	if d.U8() != 1 {
		d.Fail(ErrPeerMessageContent)
	}
	structOf(1, 1, nil)(d)
}

// Fixed sizes: metareqid_t (17), MMDSCacheRejoin::peer_reqid (21).
const (
	reqIDBytes     = 17
	peerReqIDBytes = reqIDBytes + 4
)

var (
	// std::map<client_t, entity_inst_t> encoded with an MDS-peer
	// session's features.
	walkClientMap = mapOf(8+9+1+6, readS64Key, skipEntityInst)
	// std::map<client_t, client_metadata_t 3/1>.
	walkClientMetadataMap = mapOf(8+6, readS64Key, structOf(3, 1, nil))
)

// rawCollection reads one raw collection with walk and returns its bytes,
// a slice of src (the decoder's owned copy of the front) capped at its own
// length, or nil when it is empty.
func rawCollection(d *wire.Decoder, src []byte, walk valueReader) []byte {
	start := len(src) - d.Remaining()
	walk(d)
	if d.Err() != nil {
		return nil
	}
	end := len(src) - d.Remaining()
	raw := src[start:end:end]
	if len(raw) == 4 && raw[0]|raw[1]|raw[2]|raw[3] == 0 {
		return nil
	}
	return raw
}

// putCollection writes a raw collection after walking it: nil writes an
// empty collection.
func putCollection(e *wire.Encoder, what string, raw []byte, walk valueReader) error {
	if len(raw) == 0 {
		e.U32(0)
		return nil
	}
	d := wire.NewDecoderLimit(raw, uint32(len(raw)))
	walk(d)
	if err := d.Done(); err != nil {
		return contentError("%s: %w", what, err)
	}
	e.Raw(raw)
	return nil
}

// PeerMessage holds exactly one decoded cache or migrator message.
type PeerMessage struct {
	// Cache port.
	Resolve           *Resolve
	ResolveAck        *ResolveAck
	CacheRejoin       *CacheRejoin
	Discover          *Discover
	DiscoverReply     *DiscoverReply
	DirUpdate         *DirUpdate
	CacheExpire       *CacheExpire
	DentryUnlink      *DentryUnlink
	DentryLink        *DentryLink
	FragmentNotify    *FragmentNotify
	FragmentNotifyAck *FragmentNotifyAck
	FindIno           *FindIno
	FindInoReply      *FindInoReply
	OpenIno           *OpenIno
	OpenInoReply      *OpenInoReply
	SnapUpdate        *SnapUpdate
	// Migrator port.
	ExportDirDiscover    *ExportDirDiscover
	ExportDirDiscoverAck *ExportDirDiscoverAck
	ExportDirCancel      *ExportDirCancel
	ExportDirPrep        *ExportDirPrep
	ExportDirPrepAck     *ExportDirPrepAck
	ExportDir            *ExportDir
	ExportDirAck         *ExportDirAck
	ExportDirNotify      *ExportDirNotify
	ExportDirNotifyAck   *ExportDirNotifyAck
	ExportDirFinish      *ExportDirFinish
	ExportCaps           *ExportCaps
	ExportCapsAck        *ExportCapsAck
	GatherCaps           *GatherCaps
}

func decodeInto[T any](dst **T, decode func(msgr.MessageData, uint32) (T, error), m msgr.MessageData, limit uint32) error {
	v, err := decode(m, limit)
	if err != nil {
		return err
	}
	*dst = &v
	return nil
}

// DecodePeerMessage decodes m when its type is one of the cache or migrator
// port messages above; known=false (and no error) for any other type, which
// the caller delivers raw. MMDSMap is not part of this inventory: it is
// decoded by DecodeMDSMapMessage.
func DecodePeerMessage(m msgr.MessageData, limit uint32) (p PeerMessage, known bool, err error) {
	switch m.Type {
	case ResolveMessage:
		err = decodeInto(&p.Resolve, DecodeResolve, m, limit)
	case ResolveAckMessage:
		err = decodeInto(&p.ResolveAck, DecodeResolveAck, m, limit)
	case CacheRejoinMessage:
		err = decodeInto(&p.CacheRejoin, DecodeCacheRejoin, m, limit)
	case DiscoverMessage:
		err = decodeInto(&p.Discover, DecodeDiscover, m, limit)
	case DiscoverReplyMessage:
		err = decodeInto(&p.DiscoverReply, DecodeDiscoverReply, m, limit)
	case DirUpdateMessage:
		err = decodeInto(&p.DirUpdate, DecodeDirUpdate, m, limit)
	case CacheExpireMessage:
		err = decodeInto(&p.CacheExpire, DecodeCacheExpire, m, limit)
	case DentryUnlinkMessage:
		err = decodeInto(&p.DentryUnlink, DecodeDentryUnlink, m, limit)
	case DentryLinkMessage:
		err = decodeInto(&p.DentryLink, DecodeDentryLink, m, limit)
	case FragmentNotifyMessage:
		err = decodeInto(&p.FragmentNotify, DecodeFragmentNotify, m, limit)
	case FragmentNotifyAckMessage:
		err = decodeInto(&p.FragmentNotifyAck, DecodeFragmentNotifyAck, m, limit)
	case FindInoMessage:
		err = decodeInto(&p.FindIno, DecodeFindIno, m, limit)
	case FindInoReplyMessage:
		err = decodeInto(&p.FindInoReply, DecodeFindInoReply, m, limit)
	case OpenInoMessage:
		err = decodeInto(&p.OpenIno, DecodeOpenIno, m, limit)
	case OpenInoReplyMessage:
		err = decodeInto(&p.OpenInoReply, DecodeOpenInoReply, m, limit)
	case SnapUpdateMessage:
		err = decodeInto(&p.SnapUpdate, DecodeSnapUpdate, m, limit)
	case ExportDirDiscoverMessage:
		err = decodeInto(&p.ExportDirDiscover, DecodeExportDirDiscover, m, limit)
	case ExportDirDiscoverAckMessage:
		err = decodeInto(&p.ExportDirDiscoverAck, DecodeExportDirDiscoverAck, m, limit)
	case ExportDirCancelMessage:
		err = decodeInto(&p.ExportDirCancel, DecodeExportDirCancel, m, limit)
	case ExportDirPrepMessage:
		err = decodeInto(&p.ExportDirPrep, DecodeExportDirPrep, m, limit)
	case ExportDirPrepAckMessage:
		err = decodeInto(&p.ExportDirPrepAck, DecodeExportDirPrepAck, m, limit)
	case ExportDirMessage:
		err = decodeInto(&p.ExportDir, DecodeExportDir, m, limit)
	case ExportDirAckMessage:
		err = decodeInto(&p.ExportDirAck, DecodeExportDirAck, m, limit)
	case ExportDirNotifyMessage:
		err = decodeInto(&p.ExportDirNotify, DecodeExportDirNotify, m, limit)
	case ExportDirNotifyAckMessage:
		err = decodeInto(&p.ExportDirNotifyAck, DecodeExportDirNotifyAck, m, limit)
	case ExportDirFinishMessage:
		err = decodeInto(&p.ExportDirFinish, DecodeExportDirFinish, m, limit)
	case ExportCapsMessage:
		err = decodeInto(&p.ExportCaps, DecodeExportCaps, m, limit)
	case ExportCapsAckMessage:
		err = decodeInto(&p.ExportCapsAck, DecodeExportCapsAck, m, limit)
	case GatherCapsMessage:
		err = decodeInto(&p.GatherCaps, DecodeGatherCaps, m, limit)
	default:
		return PeerMessage{}, false, nil
	}
	if err != nil {
		return PeerMessage{}, true, err
	}
	return p, true, nil
}

// EncodePeerMessage encodes the one set field of p with its message's
// encoder; a PeerMessage with no field or more than one set is refused with
// ErrPeerMessageContent.
func EncodePeerMessage(p PeerMessage, limit uint32) (msgr.MessageData, error) {
	var set []func() (msgr.MessageData, error)
	add := func(present bool, encode func() (msgr.MessageData, error)) {
		if present {
			set = append(set, encode)
		}
	}
	add(p.Resolve != nil, func() (msgr.MessageData, error) { return EncodeResolve(*p.Resolve, limit) })
	add(p.ResolveAck != nil, func() (msgr.MessageData, error) { return EncodeResolveAck(*p.ResolveAck, limit) })
	add(p.CacheRejoin != nil, func() (msgr.MessageData, error) { return EncodeCacheRejoin(*p.CacheRejoin, limit) })
	add(p.Discover != nil, func() (msgr.MessageData, error) { return EncodeDiscover(*p.Discover, limit) })
	add(p.DiscoverReply != nil, func() (msgr.MessageData, error) { return EncodeDiscoverReply(*p.DiscoverReply, limit) })
	add(p.DirUpdate != nil, func() (msgr.MessageData, error) { return EncodeDirUpdate(*p.DirUpdate, limit) })
	add(p.CacheExpire != nil, func() (msgr.MessageData, error) { return EncodeCacheExpire(*p.CacheExpire, limit) })
	add(p.DentryUnlink != nil, func() (msgr.MessageData, error) { return EncodeDentryUnlink(*p.DentryUnlink, limit) })
	add(p.DentryLink != nil, func() (msgr.MessageData, error) { return EncodeDentryLink(*p.DentryLink, limit) })
	add(p.FragmentNotify != nil, func() (msgr.MessageData, error) { return EncodeFragmentNotify(*p.FragmentNotify, limit) })
	add(p.FragmentNotifyAck != nil, func() (msgr.MessageData, error) {
		return EncodeFragmentNotifyAck(*p.FragmentNotifyAck, limit)
	})
	add(p.FindIno != nil, func() (msgr.MessageData, error) { return EncodeFindIno(*p.FindIno, limit) })
	add(p.FindInoReply != nil, func() (msgr.MessageData, error) { return EncodeFindInoReply(*p.FindInoReply, limit) })
	add(p.OpenIno != nil, func() (msgr.MessageData, error) { return EncodeOpenIno(*p.OpenIno, limit) })
	add(p.OpenInoReply != nil, func() (msgr.MessageData, error) { return EncodeOpenInoReply(*p.OpenInoReply, limit) })
	add(p.SnapUpdate != nil, func() (msgr.MessageData, error) { return EncodeSnapUpdate(*p.SnapUpdate, limit) })
	add(p.ExportDirDiscover != nil, func() (msgr.MessageData, error) {
		return EncodeExportDirDiscover(*p.ExportDirDiscover, limit)
	})
	add(p.ExportDirDiscoverAck != nil, func() (msgr.MessageData, error) {
		return EncodeExportDirDiscoverAck(*p.ExportDirDiscoverAck, limit)
	})
	add(p.ExportDirCancel != nil, func() (msgr.MessageData, error) { return EncodeExportDirCancel(*p.ExportDirCancel, limit) })
	add(p.ExportDirPrep != nil, func() (msgr.MessageData, error) { return EncodeExportDirPrep(*p.ExportDirPrep, limit) })
	add(p.ExportDirPrepAck != nil, func() (msgr.MessageData, error) {
		return EncodeExportDirPrepAck(*p.ExportDirPrepAck, limit)
	})
	add(p.ExportDir != nil, func() (msgr.MessageData, error) { return EncodeExportDir(*p.ExportDir, limit) })
	add(p.ExportDirAck != nil, func() (msgr.MessageData, error) { return EncodeExportDirAck(*p.ExportDirAck, limit) })
	add(p.ExportDirNotify != nil, func() (msgr.MessageData, error) { return EncodeExportDirNotify(*p.ExportDirNotify, limit) })
	add(p.ExportDirNotifyAck != nil, func() (msgr.MessageData, error) {
		return EncodeExportDirNotifyAck(*p.ExportDirNotifyAck, limit)
	})
	add(p.ExportDirFinish != nil, func() (msgr.MessageData, error) { return EncodeExportDirFinish(*p.ExportDirFinish, limit) })
	add(p.ExportCaps != nil, func() (msgr.MessageData, error) { return EncodeExportCaps(*p.ExportCaps, limit) })
	add(p.ExportCapsAck != nil, func() (msgr.MessageData, error) { return EncodeExportCapsAck(*p.ExportCapsAck, limit) })
	add(p.GatherCaps != nil, func() (msgr.MessageData, error) { return EncodeGatherCaps(*p.GatherCaps, limit) })
	if len(set) != 1 {
		return msgr.MessageData{}, contentError("%d messages set in one PeerMessage", len(set))
	}
	return set[0]()
}

// EncodeMDSMapMessage builds MMDSMap 2/1 as a rank sends it to a peer
// (MDSRank::send_message_mds): fsid, the epoch of rawMap, rawMap as the
// encoded MDSMap, and mapFSName, which a stock rank leaves empty. The header
// is 2/1 at priority 127 with TID 0. rawMap must be an MDSMap that
// DecodeMDSMap admits (the current 5/4 form MDSMap::encode writes for an
// MDS-peer session, which negotiates PGID64, MDSENC, MSG_ADDR2 and the
// SERVER_NAUTILUS mask, so MMDSMap::encode_payload does not re-encode it);
// anything else is refused with ErrPeerMessageContent. DecodeMDSMapMessage
// reads the result.
func EncodeMDSMapMessage(fsid [16]byte, rawMap []byte, mapFSName string, limit uint32) (msgr.MessageData, error) {
	if err := peerWithin(limit, rawMap, []byte(mapFSName)); err != nil {
		return msgr.MessageData{}, err
	}
	m, err := DecodeMDSMap(rawMap, limit)
	if err != nil {
		return msgr.MessageData{}, contentError("MDSMap: %w", err)
	}
	e := wire.Encoder{}
	e.Raw(fsid[:])
	e.U32(m.Epoch)
	e.Bytes(rawMap)
	e.String(mapFSName)
	if limit == 0 {
		limit = wire.DefaultLimit
	}
	if uint64(len(e.Data))+41 > uint64(limit) {
		return msgr.MessageData{}, contentError("%w", wire.ErrLimit)
	}
	return msgr.MessageData{Type: MDSMapMessageType, Version: 2, CompatVersion: 1, Priority: peerPriority, Front: e.Data}, nil
}
