package mds

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// MDCache port codecs (peer_messages.go states the shared envelope, feature
// and raw-field rules). Each message keeps the field order of its pinned
// encode_payload.

// MMDSCacheRejoin ops (MMDSCacheRejoin::OP_*); MDCache::handle_cache_rejoin
// aborts on any other.
const (
	CacheRejoinWeak   int32 = 1
	CacheRejoinStrong int32 = 2
	CacheRejoinAck    int32 = 3
)

// SubtreeBounds is one entry of an MMDSResolve subtree map
// (std::map<dirfrag_t, std::vector<dirfrag_t>>).
type SubtreeBounds struct {
	// Root is the subtree root; entries are strictly ascending by it.
	Root DirFrag
	// Bounds are the subtree's bound dirfrags in the order given.
	Bounds []DirFrag
}

// Resolve is one MMDSResolve 1/1, which a rank sends every peer when it
// enters resolve.
type Resolve struct {
	// TID is the header transaction ID; stock senders leave it 0.
	TID uint64
	// Subtrees are the sender's subtrees and their bounds.
	Subtrees []SubtreeBounds
	// AmbiguousImports are the imports the sender has not yet resolved.
	AmbiguousImports []SubtreeBounds
	// PeerRequests is the raw std::map<metareqid_t,
	// MMDSResolve::peer_request>: each entry a request ID and a peer_request
	// 1/1 (an inode-caps bufferlist and a committing bool).
	PeerRequests []byte
	// TableClients is the raw std::list<MMDSResolve::table_client>: each a
	// table type (u8) and a std::set<version_t> of pending commits.
	TableClients []byte
}

var (
	walkPeerRequests = mapOf(reqIDBytes+6, readReqIDKey, structOf(1, 1, func(d *wire.Decoder) {
		d.Bytes()
		decodeBool(d)
	}))
	walkTableClients = listOf(5, func(d *wire.Decoder) {
		d.U8()
		walkMap(d, 8, readU64Key, nil)
	})
)

func encodeSubtrees(e *wire.Encoder, subtrees []SubtreeBounds) {
	e.U32(uint32(len(subtrees)))
	for _, s := range subtrees {
		encodeDirFrag(e, s.Root)
		encodeDirFrags(e, s.Bounds)
	}
}

func checkSubtrees(what string, subtrees []SubtreeBounds) error {
	for _, s := range subtrees {
		if err := checkCount(what+" bounds", len(s.Bounds)); err != nil {
			return err
		}
	}
	return checkAscending(what, len(subtrees), func(i int) orderKey { return dirFragKey(subtrees[i].Root) })
}

func decodeSubtrees(d *wire.Decoder) []SubtreeBounds {
	n := d.Count(16, MaxPeerEntries)
	if n == 0 {
		return nil
	}
	out := make([]SubtreeBounds, n)
	for i := range out {
		out[i] = SubtreeBounds{Root: decodeDirFrag(d), Bounds: decodeDirFrags(d)}
		if i > 0 && compareKeys(dirFragKey(out[i].Root), dirFragKey(out[i-1].Root)) <= 0 {
			d.Fail(ErrPeerMessageContent)
		}
	}
	return out
}

// subtreesSize is the encoded size of a subtree map.
func subtreesSize(subtrees []SubtreeBounds) uint64 {
	size := uint64(4)
	for _, s := range subtrees {
		size += 16 + 12*uint64(len(s.Bounds))
	}
	return size
}

// collectionSize is the encoded size of a raw collection: its bytes, or the
// empty collection's count for nil.
func collectionSize(raw []byte) uint64 { return max(uint64(len(raw)), 4) }

// EncodeResolve builds MMDSResolve 1/1.
func EncodeResolve(r Resolve, limit uint32) (message.Message, error) {
	size := subtreesSize(r.Subtrees) + subtreesSize(r.AmbiguousImports)
	if err := peerWithinSize(limit, size+collectionSize(r.PeerRequests)+collectionSize(r.TableClients)); err != nil {
		return message.Message{}, err
	}
	if err := checkSubtrees("subtrees", r.Subtrees); err != nil {
		return message.Message{}, err
	}
	if err := checkSubtrees("ambiguous imports", r.AmbiguousImports); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	encodeSubtrees(&e, r.Subtrees)
	encodeSubtrees(&e, r.AmbiguousImports)
	if err := putCollection(&e, "peer requests", r.PeerRequests, walkPeerRequests); err != nil {
		return message.Message{}, err
	}
	if err := putCollection(&e, "table clients", r.TableClients, walkTableClients); err != nil {
		return message.Message{}, err
	}
	return peerMessage(ceph.MDSResolveMessage, r.TID, e.Data, limit)
}

// DecodeResolve reads an MMDSResolve 1/1.
func DecodeResolve(m message.Message, limit uint32) (Resolve, error) {
	d, front, err := peerFront(m, ceph.MDSResolveMessage, limit)
	if err != nil {
		return Resolve{}, err
	}
	r := Resolve{TID: m.Transaction, Subtrees: decodeSubtrees(d), AmbiguousImports: decodeSubtrees(d)}
	r.PeerRequests = rawCollection(d, front, walkPeerRequests)
	r.TableClients = rawCollection(d, front, walkTableClients)
	if err := d.Done(); err != nil {
		return Resolve{}, err
	}
	return r, nil
}

// ResolveCommit is one entry of an MMDSResolveAck commit map
// (std::map<metareqid_t, bufferlist>).
type ResolveCommit struct {
	// ReqID is the peer request to commit; entries are strictly ascending
	// by it.
	ReqID MetaReqID
	// Data is the raw bufferlist content (the rollback the peer sends back,
	// empty in MDCache::add_commit).
	Data []byte
}

// ResolveAck is one MMDSResolveAck 1/1.
type ResolveAck struct {
	// TID is the header transaction ID; stock senders leave it 0.
	TID uint64
	// Commit are the peer requests to commit.
	Commit []ResolveCommit
	// Abort are the peer requests to abort, in the order given (a
	// std::vector).
	Abort []MetaReqID
}

// EncodeResolveAck builds MMDSResolveAck 1/1.
func EncodeResolveAck(r ResolveAck, limit uint32) (message.Message, error) {
	size := uint64(8)
	for _, c := range r.Commit {
		size += reqIDBytes + 4 + uint64(len(c.Data))
	}
	if err := peerWithinSize(limit, size+reqIDBytes*uint64(len(r.Abort))); err != nil {
		return message.Message{}, err
	}
	if err := checkAscending("commits", len(r.Commit), func(i int) orderKey { return reqIDKey(r.Commit[i].ReqID) }); err != nil {
		return message.Message{}, err
	}
	if err := checkCount("aborts", len(r.Abort)); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	e.U32(uint32(len(r.Commit)))
	for _, c := range r.Commit {
		encodeReqID(&e, c.ReqID)
		e.Bytes(c.Data)
	}
	e.U32(uint32(len(r.Abort)))
	for _, a := range r.Abort {
		encodeReqID(&e, a)
	}
	return peerMessage(ceph.MDSResolveAckMessage, r.TID, e.Data, limit)
}

// DecodeResolveAck reads an MMDSResolveAck 1/1.
func DecodeResolveAck(m message.Message, limit uint32) (ResolveAck, error) {
	d, _, err := peerFront(m, ceph.MDSResolveAckMessage, limit)
	if err != nil {
		return ResolveAck{}, err
	}
	r := ResolveAck{TID: m.Transaction}
	if n := d.Count(reqIDBytes+4, MaxPeerEntries); n > 0 {
		r.Commit = make([]ResolveCommit, n)
		for i := range r.Commit {
			r.Commit[i] = ResolveCommit{ReqID: decodeReqID(d), Data: orNil(d.Bytes())}
			if i > 0 && compareKeys(reqIDKey(r.Commit[i].ReqID), reqIDKey(r.Commit[i-1].ReqID)) <= 0 {
				d.Fail(ErrPeerMessageContent)
			}
		}
	}
	if n := d.Count(reqIDBytes, MaxPeerEntries); n > 0 {
		r.Abort = make([]MetaReqID, n)
		for i := range r.Abort {
			r.Abort[i] = decodeReqID(d)
		}
	}
	if err := d.Done(); err != nil {
		return ResolveAck{}, err
	}
	return r, nil
}

// CacheRejoin is one MMDSCacheRejoin 2/1. Op is decoded; every set is raw,
// in the field order of encode_payload. InodeBase, InodeLocks and
// ImportedCaps are bufferlist contents; every other field is a raw
// collection (peer_messages.go). ClientMap is encoded with the session's
// features (the stock sender's MDS-peer session; MDCache fills it from
// clients whose sessions use the up features).
type CacheRejoin struct {
	// TID is the header transaction ID; stock senders leave it 0.
	TID uint64
	// Op is CacheRejoinWeak, CacheRejoinStrong or CacheRejoinAck.
	Op int32
	// StrongInodes: std::map<vinodeno_t, inode_strong> (nonce, caps
	// wanted, file, nest and dft lock states).
	StrongInodes []byte
	// InodeBase: bufferlist of (ino, last, encoded inode base) records.
	InodeBase []byte
	// InodeLocks: bufferlist of (ino, last, nonce, lock state) records.
	InodeLocks []byte
	// InodeScatterlocks: std::map<inodeno_t, lock_bls> (file, nest and dft
	// lock state bufferlists).
	InodeScatterlocks []byte
	// AuthpinnedInodes: std::map<vinodeno_t, std::list<peer_reqid>>.
	AuthpinnedInodes []byte
	// FrozenAuthpinInodes: std::map<vinodeno_t, peer_reqid>.
	FrozenAuthpinInodes []byte
	// XlockedInodes: std::map<vinodeno_t, std::map<__s32, peer_reqid>>.
	XlockedInodes []byte
	// WrlockedInodes: std::map<vinodeno_t, std::map<__s32,
	// std::list<peer_reqid>>>.
	WrlockedInodes []byte
	// CapExports: std::map<inodeno_t, std::map<client_t, cap_reconnect_t>>.
	CapExports []byte
	// ClientMap: std::map<client_t, entity_inst_t>.
	ClientMap []byte
	// ImportedCaps: bufferlist of the imported capability map.
	ImportedCaps []byte
	// StrongDirfrags: std::map<dirfrag_t, dirfrag_strong> (nonce, dir_rep).
	StrongDirfrags []byte
	// DirfragBases: std::map<dirfrag_t, bufferlist>.
	DirfragBases []byte
	// Weak: std::map<inodeno_t, std::map<string_snap_t, dn_weak>>.
	Weak []byte
	// WeakDirfrags: std::set<dirfrag_t>.
	WeakDirfrags []byte
	// WeakInodes: std::set<vinodeno_t>.
	WeakInodes []byte
	// StrongDentries: std::map<dirfrag_t, std::map<string_snap_t,
	// dn_strong>>.
	StrongDentries []byte
	// AuthpinnedDentries: std::map<dirfrag_t, std::map<string_snap_t,
	// std::list<peer_reqid>>>.
	AuthpinnedDentries []byte
	// XlockedDentries: std::map<dirfrag_t, std::map<string_snap_t,
	// peer_reqid>>.
	XlockedDentries []byte
	// ClientMetadataMap: std::map<client_t, client_metadata_t>.
	ClientMetadataMap []byte
}

// rejoinField is one set of MMDSCacheRejoin: a bufferlist when walk is nil,
// otherwise a raw collection.
type rejoinField struct {
	name string
	walk valueReader
}

var (
	skipPeerReqID = fixed(peerReqIDBytes)
	// dn_strong: first, ino, remote_ino, remote_d_type, nonce, lock,
	// alternate_name.
	skipDentryStrong = func(d *wire.Decoder) {
		d.Raw(8 + 8 + 8 + 1 + 4 + 4)
		d.Bytes()
	}
	stringSnapBytes uint32 = 6 + 4 + 8
	rejoinFields           = []rejoinField{
		{"strong inodes", mapOf(16+20, readVinoKey, fixed(20))},
		{"inode base", nil},
		{"inode locks", nil},
		{"inode scatterlocks", mapOf(8+12, readU64Key, func(d *wire.Decoder) { d.Bytes(); d.Bytes(); d.Bytes() })},
		{"authpinned inodes", mapOf(16+4, readVinoKey, listOf(peerReqIDBytes, skipPeerReqID))},
		{"frozen authpin inodes", mapOf(16+peerReqIDBytes, readVinoKey, skipPeerReqID)},
		{"xlocked inodes", mapOf(16+4, readVinoKey, mapOf(4+peerReqIDBytes, readS32Key, skipPeerReqID))},
		{"wrlocked inodes", mapOf(16+4, readVinoKey, mapOf(4+4, readS32Key, listOf(peerReqIDBytes, skipPeerReqID)))},
		{"cap exports", mapOf(8+4, readU64Key, mapOf(8+6, readS64Key, structOf(2, 1, nil)))},
		{"client map", walkClientMap},
		{"imported caps", nil},
		{"strong dirfrags", mapOf(12+5, readDirFragKey, fixed(5))},
		{"dirfrag bases", mapOf(12+4, readDirFragKey, skipBytes)},
		{"weak", mapOf(8+4, readU64Key, mapOf(stringSnapBytes+16, readStringSnapKey, fixed(16)))},
		{"weak dirfrags", setOf(12, readDirFragKey)},
		{"weak inodes", setOf(16, readVinoKey)},
		{"strong dentries", mapOf(12+4, readDirFragKey, mapOf(stringSnapBytes+37, readStringSnapKey, skipDentryStrong))},
		{"authpinned dentries", mapOf(12+4, readDirFragKey, mapOf(stringSnapBytes+4, readStringSnapKey, listOf(peerReqIDBytes, skipPeerReqID)))},
		{"xlocked dentries", mapOf(12+4, readDirFragKey, mapOf(stringSnapBytes+peerReqIDBytes, readStringSnapKey, skipPeerReqID))},
		{"client metadata map", walkClientMetadataMap},
	}
)

// sets returns the sets of c in rejoinFields order.
func cacheRejoinSets(c *CacheRejoin) []*[]byte {
	return []*[]byte{&c.StrongInodes, &c.InodeBase, &c.InodeLocks, &c.InodeScatterlocks, &c.AuthpinnedInodes,
		&c.FrozenAuthpinInodes, &c.XlockedInodes, &c.WrlockedInodes, &c.CapExports, &c.ClientMap, &c.ImportedCaps,
		&c.StrongDirfrags, &c.DirfragBases, &c.Weak, &c.WeakDirfrags, &c.WeakInodes, &c.StrongDentries,
		&c.AuthpinnedDentries, &c.XlockedDentries, &c.ClientMetadataMap}
}

// EncodeCacheRejoin builds MMDSCacheRejoin 2/1 from c's op and raw sets.
func EncodeCacheRejoin(c CacheRejoin, limit uint32) (message.Message, error) {
	sets := cacheRejoinSets(&c)
	parts := make([][]byte, len(sets))
	for i, s := range sets {
		parts[i] = *s
	}
	if err := peerWithin(limit, parts...); err != nil {
		return message.Message{}, err
	}
	if c.Op < CacheRejoinWeak || c.Op > CacheRejoinAck {
		return message.Message{}, contentError("cache rejoin op %d", c.Op)
	}
	e := wire.Encoder{}
	e.U32(uint32(c.Op))
	for i, f := range rejoinFields {
		if f.walk == nil {
			e.Bytes(parts[i])
			continue
		}
		if err := putCollection(&e, f.name, parts[i], f.walk); err != nil {
			return message.Message{}, err
		}
	}
	return peerMessage(ceph.MDSCacheRejoinMessage, c.TID, e.Data, limit)
}

// DecodeCacheRejoin reads an MMDSCacheRejoin 2/1.
func DecodeCacheRejoin(m message.Message, limit uint32) (CacheRejoin, error) {
	d, front, err := peerFront(m, ceph.MDSCacheRejoinMessage, limit)
	if err != nil {
		return CacheRejoin{}, err
	}
	c := CacheRejoin{TID: m.Transaction, Op: int32(d.U32())}
	if c.Op < CacheRejoinWeak || c.Op > CacheRejoinAck {
		d.Fail(ErrPeerMessageContent)
	}
	for i, s := range cacheRejoinSets(&c) {
		if f := rejoinFields[i]; f.walk == nil {
			*s = orNil(d.Bytes())
		} else {
			*s = rawCollection(d, front, f.walk)
		}
	}
	if err := d.Done(); err != nil {
		return CacheRejoin{}, err
	}
	return c, nil
}

// Discover is one MDiscover 1/1: a request for the replicas along a path.
type Discover struct {
	// TID is the header transaction ID (MDCache's discover tid), which the
	// reply repeats.
	TID uint64
	// BaseIno is the inode the path starts from (1 is the root).
	BaseIno uint64
	// BaseFrag is the base directory's frag_t as encoded.
	BaseFrag uint32
	// SnapID is the snapshot the path is resolved in.
	SnapID uint64
	// Want is the wanted path relative to the base.
	Want FilePath
	// WantBaseDir asks for the base directory too.
	WantBaseDir bool
	// PathLocked tells the auth the path is locked by the requester.
	PathLocked bool
}

// EncodeDiscover builds MDiscover 1/1.
func EncodeDiscover(v Discover, limit uint32) (message.Message, error) {
	if err := peerWithin(limit, []byte(v.Want.Path)); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	e.U64(v.BaseIno)
	e.U32(v.BaseFrag)
	e.U64(v.SnapID)
	encodeFilePath(&e, v.Want)
	encodeBool(&e, v.WantBaseDir)
	encodeBool(&e, v.PathLocked)
	return peerMessage(ceph.MDSDiscoverMessage, v.TID, e.Data, limit)
}

// DecodeDiscover reads an MDiscover 1/1.
func DecodeDiscover(m message.Message, limit uint32) (Discover, error) {
	d, _, err := peerFront(m, ceph.MDSDiscoverMessage, limit)
	if err != nil {
		return Discover{}, err
	}
	v := Discover{TID: m.Transaction, BaseIno: d.U64(), BaseFrag: d.U32(), SnapID: d.U64(), Want: decodePeerFilePath(d)}
	v.WantBaseDir = decodeBool(d)
	v.PathLocked = decodeBool(d)
	if err := d.Done(); err != nil {
		return Discover{}, err
	}
	return v, nil
}

// DiscoverReply is one MDiscoverReply 2/2.
type DiscoverReply struct {
	// TID is the header transaction ID: the MDiscover's, or 0 for an
	// unsolicited reply.
	TID uint64
	// BaseIno is the inode the trace starts from.
	BaseIno uint64
	// BaseFrag is the base directory's frag_t as encoded.
	BaseFrag uint32
	// WantedBaseDir and PathLocked repeat the request's flags.
	WantedBaseDir, PathLocked bool
	// WantedSnapID is the request's snapshot.
	WantedSnapID uint64
	// ErrorDentry flags a missing dentry, named by ErrorDentryName.
	ErrorDentry bool
	// ErrorDir flags a missing directory.
	ErrorDir bool
	// ErrorDentryName is the dentry that was not found.
	ErrorDentryName string
	// DirAuthHint is the rank believed authoritative for the next
	// directory, or -2 (CDIR_AUTH_UNKNOWN).
	DirAuthHint int32
	// Unsolicited marks a reply not answering an MDiscover.
	Unsolicited bool
	// StartsWith is what Trace starts with: 0 a dirfrag, 1 a dentry, 2 an
	// inode (MDiscoverReply::DIR, DENTRY, INODE).
	StartsWith uint8
	// Trace is the raw bufferlist of replica encodings.
	Trace []byte
}

// EncodeDiscoverReply builds MDiscoverReply 2/2.
func EncodeDiscoverReply(v DiscoverReply, limit uint32) (message.Message, error) {
	if err := peerWithin(limit, v.Trace, []byte(v.ErrorDentryName)); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	e.U64(v.BaseIno)
	e.U32(v.BaseFrag)
	encodeBool(&e, v.WantedBaseDir)
	encodeBool(&e, v.PathLocked)
	e.U64(v.WantedSnapID)
	encodeBool(&e, v.ErrorDentry)
	encodeBool(&e, v.ErrorDir)
	e.String(v.ErrorDentryName)
	e.U32(uint32(v.DirAuthHint))
	encodeBool(&e, v.Unsolicited)
	e.U8(v.StartsWith)
	e.Bytes(v.Trace)
	return peerMessage(ceph.MDSDiscoverReplyMessage, v.TID, e.Data, limit)
}

// DecodeDiscoverReply reads an MDiscoverReply 2/2.
func DecodeDiscoverReply(m message.Message, limit uint32) (DiscoverReply, error) {
	d, _, err := peerFront(m, ceph.MDSDiscoverReplyMessage, limit)
	if err != nil {
		return DiscoverReply{}, err
	}
	v := DiscoverReply{TID: m.Transaction, BaseIno: d.U64(), BaseFrag: d.U32()}
	v.WantedBaseDir = decodeBool(d)
	v.PathLocked = decodeBool(d)
	v.WantedSnapID = d.U64()
	v.ErrorDentry = decodeBool(d)
	v.ErrorDir = decodeBool(d)
	v.ErrorDentryName = d.String()
	v.DirAuthHint = int32(d.U32())
	v.Unsolicited = decodeBool(d)
	v.StartsWith = d.U8()
	v.Trace = orNil(d.Bytes())
	if err := d.Done(); err != nil {
		return DiscoverReply{}, err
	}
	return v, nil
}

// DirUpdate is one MDirUpdate 1/1: a directory's replication state.
type DirUpdate struct {
	// TID is the header transaction ID; stock senders leave it 0.
	TID uint64
	// FromMDS is the sending rank.
	FromMDS int32
	// DirFrag is the updated directory fragment.
	DirFrag DirFrag
	// DirRep is the replication mode (CDir::REP_NONE 0, REP_ALL 1, REP_LIST
	// 2).
	DirRep int32
	// Discover is 5 when the receiver should discover the path, else 0.
	Discover int32
	// DirRepBy are the ranks replicating it, strictly ascending (a
	// std::set).
	DirRepBy []int32
	// Path is the directory's path.
	Path FilePath
}

// EncodeDirUpdate builds MDirUpdate 1/1.
func EncodeDirUpdate(v DirUpdate, limit uint32) (message.Message, error) {
	if err := peerWithinSize(limit, 41+4*uint64(len(v.DirRepBy))+uint64(len(v.Path.Path))); err != nil {
		return message.Message{}, err
	}
	if err := checkRankSet("dir_rep_by", v.DirRepBy); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	e.U32(uint32(v.FromMDS))
	encodeDirFrag(&e, v.DirFrag)
	e.U32(uint32(v.DirRep))
	e.U32(uint32(v.Discover))
	encodeRankSet(&e, v.DirRepBy)
	encodeFilePath(&e, v.Path)
	return peerMessage(ceph.MDSDirUpdateMessage, v.TID, e.Data, limit)
}

// DecodeDirUpdate reads an MDirUpdate 1/1.
func DecodeDirUpdate(m message.Message, limit uint32) (DirUpdate, error) {
	d, _, err := peerFront(m, ceph.MDSDirUpdateMessage, limit)
	if err != nil {
		return DirUpdate{}, err
	}
	v := DirUpdate{TID: m.Transaction, FromMDS: int32(d.U32()), DirFrag: decodeDirFrag(d), DirRep: int32(d.U32()), Discover: int32(d.U32())}
	v.DirRepBy = decodePeerRankSet(d)
	v.Path = decodePeerFilePath(d)
	if err := d.Done(); err != nil {
		return DirUpdate{}, err
	}
	return v, nil
}

// ExpireInode is one inode expiry: a vinodeno_t and the replica nonce.
type ExpireInode struct {
	// Ino and Snap are the vinodeno_t; entries are strictly ascending by
	// them.
	Ino, Snap uint64
	// Nonce is the expired replica's nonce.
	Nonce uint32
}

// ExpireDir is one dirfrag expiry.
type ExpireDir struct {
	// DirFrag is the expired dirfrag; entries are strictly ascending by it.
	DirFrag DirFrag
	// Nonce is the expired replica's nonce.
	Nonce uint32
}

// ExpireDentry is one dentry expiry.
type ExpireDentry struct {
	// Name and Last are the dentry name and last snapshot
	// (std::pair<std::string, snapid_t>); entries are strictly ascending by
	// them.
	Name string
	Last uint64
	// Nonce is the expired replica's nonce.
	Nonce uint32
}

// ExpireDentries are the dentry expiries of one dirfrag.
type ExpireDentries struct {
	// DirFrag is the dentries' directory fragment; entries are strictly
	// ascending by it.
	DirFrag DirFrag
	// Dentries are the expiries.
	Dentries []ExpireDentry
}

// ExpireRealm is one MCacheExpire::realm, the expiries under one subtree
// root.
type ExpireRealm struct {
	// Root is the realm's subtree root; realms are strictly ascending by it.
	Root DirFrag
	// Inodes, Dirs and Dentries are the realm's expiries.
	Inodes   []ExpireInode
	Dirs     []ExpireDir
	Dentries []ExpireDentries
}

// CacheExpire is one MCacheExpire, header 1/1 on the wire (the class
// defaults to 1/0).
type CacheExpire struct {
	// TID is the header transaction ID; stock senders leave it 0.
	TID uint64
	// From is the sending rank.
	From int32
	// Realms are the expiries by realm.
	Realms []ExpireRealm
}

func checkCacheExpire(v CacheExpire) error {
	if err := checkAscending("realms", len(v.Realms), func(i int) orderKey { return dirFragKey(v.Realms[i].Root) }); err != nil {
		return err
	}
	for _, r := range v.Realms {
		if err := checkAscending("expired inodes", len(r.Inodes), func(i int) orderKey {
			return orderKey{a: r.Inodes[i].Ino, b: r.Inodes[i].Snap}
		}); err != nil {
			return err
		}
		if err := checkAscending("expired dirs", len(r.Dirs), func(i int) orderKey { return dirFragKey(r.Dirs[i].DirFrag) }); err != nil {
			return err
		}
		if err := checkAscending("expired dentry dirs", len(r.Dentries), func(i int) orderKey { return dirFragKey(r.Dentries[i].DirFrag) }); err != nil {
			return err
		}
		for _, ds := range r.Dentries {
			if err := checkAscending("expired dentries", len(ds.Dentries), func(i int) orderKey {
				return orderKey{s: ds.Dentries[i].Name, b: ds.Dentries[i].Last}
			}); err != nil {
				return err
			}
		}
	}
	return nil
}

// EncodeCacheExpire builds MCacheExpire 1/1.
func EncodeCacheExpire(v CacheExpire, limit uint32) (message.Message, error) {
	if err := checkCacheExpire(v); err != nil {
		return message.Message{}, err
	}
	size := uint64(8)
	for _, r := range v.Realms {
		size += 24 + 20*uint64(len(r.Inodes)) + 16*uint64(len(r.Dirs))
		for _, ds := range r.Dentries {
			size += 16
			for _, dn := range ds.Dentries {
				size += 16 + uint64(len(dn.Name))
			}
		}
	}
	if err := peerWithinSize(limit, size); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	e.U32(uint32(v.From))
	e.U32(uint32(len(v.Realms)))
	for _, r := range v.Realms {
		encodeDirFrag(&e, r.Root)
		e.U32(uint32(len(r.Inodes)))
		for _, in := range r.Inodes {
			e.U64(in.Ino)
			e.U64(in.Snap)
			e.U32(in.Nonce)
		}
		e.U32(uint32(len(r.Dirs)))
		for _, dir := range r.Dirs {
			encodeDirFrag(&e, dir.DirFrag)
			e.U32(dir.Nonce)
		}
		e.U32(uint32(len(r.Dentries)))
		for _, ds := range r.Dentries {
			encodeDirFrag(&e, ds.DirFrag)
			e.U32(uint32(len(ds.Dentries)))
			for _, dn := range ds.Dentries {
				e.String(dn.Name)
				e.U64(dn.Last)
				e.U32(dn.Nonce)
			}
		}
	}
	return peerMessage(ceph.MDSCacheExpireMessage, v.TID, e.Data, limit)
}

// DecodeCacheExpire reads an MCacheExpire 1/1.
func DecodeCacheExpire(m message.Message, limit uint32) (CacheExpire, error) {
	d, _, err := peerFront(m, ceph.MDSCacheExpireMessage, limit)
	if err != nil {
		return CacheExpire{}, err
	}
	v := CacheExpire{TID: m.Transaction, From: int32(d.U32())}
	if n := d.Count(12+12, MaxPeerEntries); n > 0 {
		v.Realms = make([]ExpireRealm, n)
	}
	for i := range v.Realms {
		r := ExpireRealm{Root: decodeDirFrag(d)}
		if n := d.Count(20, MaxPeerEntries); n > 0 {
			r.Inodes = make([]ExpireInode, n)
			for j := range r.Inodes {
				r.Inodes[j] = ExpireInode{Ino: d.U64(), Snap: d.U64(), Nonce: d.U32()}
			}
		}
		if n := d.Count(16, MaxPeerEntries); n > 0 {
			r.Dirs = make([]ExpireDir, n)
			for j := range r.Dirs {
				r.Dirs[j] = ExpireDir{DirFrag: decodeDirFrag(d), Nonce: d.U32()}
			}
		}
		if n := d.Count(16, MaxPeerEntries); n > 0 {
			r.Dentries = make([]ExpireDentries, n)
			for j := range r.Dentries {
				ds := ExpireDentries{DirFrag: decodeDirFrag(d)}
				if k := d.Count(16, MaxPeerEntries); k > 0 {
					ds.Dentries = make([]ExpireDentry, k)
					for l := range ds.Dentries {
						ds.Dentries[l] = ExpireDentry{Name: d.String(), Last: d.U64(), Nonce: d.U32()}
					}
				}
				r.Dentries[j] = ds
			}
		}
		v.Realms[i] = r
		if d.Err() != nil {
			break
		}
	}
	if d.Err() == nil && checkCacheExpire(v) != nil {
		d.Fail(ErrPeerMessageContent)
	}
	if err := d.Done(); err != nil {
		return CacheExpire{}, err
	}
	return v, nil
}

// DentryUnlink is one MDentryUnlink 1/1.
type DentryUnlink struct {
	// TID is the header transaction ID; stock senders leave it 0.
	TID uint64
	// DirFrag and Name identify the unlinked dentry.
	DirFrag DirFrag
	Name    string
	// Stray is the raw bufferlist of the stray dentry and inode replicas
	// (straybl; snapbl is not encoded).
	Stray []byte
}

// EncodeDentryUnlink builds MDentryUnlink 1/1.
func EncodeDentryUnlink(v DentryUnlink, limit uint32) (message.Message, error) {
	if err := peerWithin(limit, v.Stray, []byte(v.Name)); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	encodeDirFrag(&e, v.DirFrag)
	e.String(v.Name)
	e.Bytes(v.Stray)
	return peerMessage(ceph.MDSDentryUnlinkMessage, v.TID, e.Data, limit)
}

// DecodeDentryUnlink reads an MDentryUnlink 1/1.
func DecodeDentryUnlink(m message.Message, limit uint32) (DentryUnlink, error) {
	d, _, err := peerFront(m, ceph.MDSDentryUnlinkMessage, limit)
	if err != nil {
		return DentryUnlink{}, err
	}
	v := DentryUnlink{TID: m.Transaction, DirFrag: decodeDirFrag(d), Name: d.String(), Stray: orNil(d.Bytes())}
	if err := d.Done(); err != nil {
		return DentryUnlink{}, err
	}
	return v, nil
}

// DentryLink is one MDentryLink 1/1.
type DentryLink struct {
	// TID is the header transaction ID; stock senders leave it 0.
	TID uint64
	// Subtree is the subtree root the dentry lies under.
	Subtree DirFrag
	// DirFrag and Name identify the linked dentry.
	DirFrag DirFrag
	Name    string
	// IsPrimary marks a primary link (Replica holds an inode replica)
	// rather than a remote one.
	IsPrimary bool
	// Replica is the raw bufferlist of the dentry link replica.
	Replica []byte
}

// EncodeDentryLink builds MDentryLink 1/1.
func EncodeDentryLink(v DentryLink, limit uint32) (message.Message, error) {
	if err := peerWithin(limit, v.Replica, []byte(v.Name)); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	encodeDirFrag(&e, v.Subtree)
	encodeDirFrag(&e, v.DirFrag)
	e.String(v.Name)
	encodeBool(&e, v.IsPrimary)
	e.Bytes(v.Replica)
	return peerMessage(ceph.MDSDentryLinkMessage, v.TID, e.Data, limit)
}

// DecodeDentryLink reads an MDentryLink 1/1.
func DecodeDentryLink(m message.Message, limit uint32) (DentryLink, error) {
	d, _, err := peerFront(m, ceph.MDSDentryLinkMessage, limit)
	if err != nil {
		return DentryLink{}, err
	}
	v := DentryLink{TID: m.Transaction, Subtree: decodeDirFrag(d), DirFrag: decodeDirFrag(d), Name: d.String()}
	v.IsPrimary = decodeBool(d)
	v.Replica = orNil(d.Bytes())
	if err := d.Done(); err != nil {
		return DentryLink{}, err
	}
	return v, nil
}

// FragmentNotify is one MMDSFragmentNotify 2/1.
type FragmentNotify struct {
	// TID is the header transaction ID (the fragmenting operation's), which
	// the ack repeats.
	TID uint64
	// BaseDirFrag is the fragment being split or merged.
	BaseDirFrag DirFrag
	// Bits is the split (positive) or merge (negative) bit count.
	Bits int8
	// Base is the raw bufferlist of the resulting dirfrag replicas.
	Base []byte
	// AckWanted asks for an MMDSFragmentNotifyAck.
	AckWanted bool
}

// EncodeFragmentNotify builds MMDSFragmentNotify 2/1.
func EncodeFragmentNotify(v FragmentNotify, limit uint32) (message.Message, error) {
	if err := peerWithin(limit, v.Base); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	encodeDirFrag(&e, v.BaseDirFrag)
	e.U8(uint8(v.Bits))
	e.Bytes(v.Base)
	encodeBool(&e, v.AckWanted)
	return peerMessage(ceph.MDSFragmentNotifyMessage, v.TID, e.Data, limit)
}

// DecodeFragmentNotify reads an MMDSFragmentNotify 2/1.
func DecodeFragmentNotify(m message.Message, limit uint32) (FragmentNotify, error) {
	d, _, err := peerFront(m, ceph.MDSFragmentNotifyMessage, limit)
	if err != nil {
		return FragmentNotify{}, err
	}
	v := FragmentNotify{TID: m.Transaction, BaseDirFrag: decodeDirFrag(d), Bits: int8(d.U8()), Base: orNil(d.Bytes())}
	v.AckWanted = decodeBool(d)
	if err := d.Done(); err != nil {
		return FragmentNotify{}, err
	}
	return v, nil
}

// FragmentNotifyAck is one MMDSFragmentNotifyAck, header 1/1 on the wire
// (the class defaults to 1/0).
type FragmentNotifyAck struct {
	// TID is the header transaction ID, the MMDSFragmentNotify's.
	TID uint64
	// BaseDirFrag and Bits repeat the notify's.
	BaseDirFrag DirFrag
	Bits        int8
}

// EncodeFragmentNotifyAck builds MMDSFragmentNotifyAck 1/1.
func EncodeFragmentNotifyAck(v FragmentNotifyAck, limit uint32) (message.Message, error) {
	e := wire.Encoder{}
	encodeDirFrag(&e, v.BaseDirFrag)
	e.U8(uint8(v.Bits))
	return peerMessage(ceph.MDSFragmentNotifyAckMessage, v.TID, e.Data, limit)
}

// DecodeFragmentNotifyAck reads an MMDSFragmentNotifyAck 1/1.
func DecodeFragmentNotifyAck(m message.Message, limit uint32) (FragmentNotifyAck, error) {
	d, _, err := peerFront(m, ceph.MDSFragmentNotifyAckMessage, limit)
	if err != nil {
		return FragmentNotifyAck{}, err
	}
	v := FragmentNotifyAck{TID: m.Transaction, BaseDirFrag: decodeDirFrag(d), Bits: int8(d.U8())}
	if err := d.Done(); err != nil {
		return FragmentNotifyAck{}, err
	}
	return v, nil
}

// FindIno is one MMDSFindIno 1/1. Its request ID is a payload field; the
// header TID stays 0 at stock senders.
type FindIno struct {
	// TID is the header transaction ID; stock senders leave it 0.
	TID uint64
	// RequestTID is the payload tid the reply repeats.
	RequestTID uint64
	// Ino is the inode searched for.
	Ino uint64
}

// EncodeFindIno builds MMDSFindIno 1/1.
func EncodeFindIno(v FindIno, limit uint32) (message.Message, error) {
	e := wire.Encoder{}
	e.U64(v.RequestTID)
	e.U64(v.Ino)
	return peerMessage(ceph.MDSFindInoMessage, v.TID, e.Data, limit)
}

// DecodeFindIno reads an MMDSFindIno 1/1.
func DecodeFindIno(m message.Message, limit uint32) (FindIno, error) {
	d, _, err := peerFront(m, ceph.MDSFindInoMessage, limit)
	if err != nil {
		return FindIno{}, err
	}
	v := FindIno{TID: m.Transaction, RequestTID: d.U64(), Ino: d.U64()}
	if err := d.Done(); err != nil {
		return FindIno{}, err
	}
	return v, nil
}

// FindInoReply is one MMDSFindInoReply 1/1.
type FindInoReply struct {
	// TID is the header transaction ID; stock senders leave it 0.
	TID uint64
	// RequestTID is the MMDSFindIno's payload tid.
	RequestTID uint64
	// Path is the inode's path, empty when not found.
	Path FilePath
}

// EncodeFindInoReply builds MMDSFindInoReply 1/1.
func EncodeFindInoReply(v FindInoReply, limit uint32) (message.Message, error) {
	if err := peerWithin(limit, []byte(v.Path.Path)); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	e.U64(v.RequestTID)
	encodeFilePath(&e, v.Path)
	return peerMessage(ceph.MDSFindInoReplyMessage, v.TID, e.Data, limit)
}

// DecodeFindInoReply reads an MMDSFindInoReply 1/1.
func DecodeFindInoReply(m message.Message, limit uint32) (FindInoReply, error) {
	d, _, err := peerFront(m, ceph.MDSFindInoReplyMessage, limit)
	if err != nil {
		return FindInoReply{}, err
	}
	v := FindInoReply{TID: m.Transaction, RequestTID: d.U64(), Path: decodePeerFilePath(d)}
	if err := d.Done(); err != nil {
		return FindInoReply{}, err
	}
	return v, nil
}

func encodeBackpointers(e *wire.Encoder, ancestors []Backpointer) {
	e.U32(uint32(len(ancestors)))
	for _, a := range ancestors {
		body := wire.Encoder{}
		body.U64(a.DirIno)
		body.String(a.Name)
		body.U64(a.Version)
		e.Struct(2, 2, body.Data)
	}
}

func backpointersWithin(limit uint32, ancestors []Backpointer) error {
	if err := checkCount("ancestors", len(ancestors)); err != nil {
		return err
	}
	size := uint64(12)
	for _, a := range ancestors {
		size += 6 + 20 + uint64(len(a.Name))
	}
	return peerWithinSize(limit, size)
}

// decodeBackpointers reads a std::vector<inode_backpointer_t 2/2>.
func decodeBackpointers(d *wire.Decoder) []Backpointer {
	n := d.Count(6+20, MaxPeerEntries)
	if n == 0 {
		return nil
	}
	out := make([]Backpointer, n)
	for i := range out {
		body := peerNested(d, 2, 2)
		out[i] = Backpointer{DirIno: body.U64(), Name: body.String(), Version: body.U64()}
		d.Fail(body.Done())
	}
	return out
}

// OpenIno is one MMDSOpenIno 1/1.
type OpenIno struct {
	// TID is the header transaction ID (the open request's), which the
	// reply repeats.
	TID uint64
	// Ino is the inode to open.
	Ino uint64
	// Ancestors are the inode's known backtrace, nearest first.
	Ancestors []Backpointer
}

// EncodeOpenIno builds MMDSOpenIno 1/1.
func EncodeOpenIno(v OpenIno, limit uint32) (message.Message, error) {
	if err := backpointersWithin(limit, v.Ancestors); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	e.U64(v.Ino)
	encodeBackpointers(&e, v.Ancestors)
	return peerMessage(ceph.MDSOpenInoMessage, v.TID, e.Data, limit)
}

// DecodeOpenIno reads an MMDSOpenIno 1/1.
func DecodeOpenIno(m message.Message, limit uint32) (OpenIno, error) {
	d, _, err := peerFront(m, ceph.MDSOpenInoMessage, limit)
	if err != nil {
		return OpenIno{}, err
	}
	v := OpenIno{TID: m.Transaction, Ino: d.U64(), Ancestors: decodeBackpointers(d)}
	if err := d.Done(); err != nil {
		return OpenIno{}, err
	}
	return v, nil
}

// OpenInoReply is one MMDSOpenInoReply 1/1.
type OpenInoReply struct {
	// TID is the header transaction ID, the MMDSOpenIno's.
	TID uint64
	// Ino is the inode asked for.
	Ino uint64
	// Ancestors are the backtrace the replier found.
	Ancestors []Backpointer
	// Hint is the rank to ask next, or -1 (MDS_RANK_NONE).
	Hint int32
	// Error is 0 or a negative errno.
	Error int32
}

// EncodeOpenInoReply builds MMDSOpenInoReply 1/1.
func EncodeOpenInoReply(v OpenInoReply, limit uint32) (message.Message, error) {
	if err := backpointersWithin(limit, v.Ancestors); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	e.U64(v.Ino)
	encodeBackpointers(&e, v.Ancestors)
	e.U32(uint32(v.Hint))
	e.U32(uint32(v.Error))
	return peerMessage(ceph.MDSOpenInoReplyMessage, v.TID, e.Data, limit)
}

// DecodeOpenInoReply reads an MMDSOpenInoReply 1/1.
func DecodeOpenInoReply(m message.Message, limit uint32) (OpenInoReply, error) {
	d, _, err := peerFront(m, ceph.MDSOpenInoReplyMessage, limit)
	if err != nil {
		return OpenInoReply{}, err
	}
	v := OpenInoReply{TID: m.Transaction, Ino: d.U64(), Ancestors: decodeBackpointers(d), Hint: int32(d.U32()), Error: int32(d.U32())}
	if err := d.Done(); err != nil {
		return OpenInoReply{}, err
	}
	return v, nil
}

// SnapUpdate is one MMDSSnapUpdate, header 1/1 on the wire (the class
// defaults to 1/0).
type SnapUpdate struct {
	// TID is the header transaction ID: the snap table transaction, or 0.
	TID uint64
	// Ino is the snap realm's inode.
	Ino uint64
	// SnapOp is the CEPH_SNAP_OP_* operation.
	SnapOp int16
	// SnapBlob is the raw bufferlist of the encoded snap realm.
	SnapBlob []byte
}

// EncodeSnapUpdate builds MMDSSnapUpdate 1/1.
func EncodeSnapUpdate(v SnapUpdate, limit uint32) (message.Message, error) {
	if err := peerWithin(limit, v.SnapBlob); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	e.U64(v.Ino)
	e.U16(uint16(v.SnapOp))
	e.Bytes(v.SnapBlob)
	return peerMessage(ceph.MDSSnapUpdateMessage, v.TID, e.Data, limit)
}

// DecodeSnapUpdate reads an MMDSSnapUpdate 1/1.
func DecodeSnapUpdate(m message.Message, limit uint32) (SnapUpdate, error) {
	d, _, err := peerFront(m, ceph.MDSSnapUpdateMessage, limit)
	if err != nil {
		return SnapUpdate{}, err
	}
	v := SnapUpdate{TID: m.Transaction, Ino: d.U64(), SnapOp: int16(d.U16()), SnapBlob: orNil(d.Bytes())}
	if err := d.Done(); err != nil {
		return SnapUpdate{}, err
	}
	return v, nil
}
