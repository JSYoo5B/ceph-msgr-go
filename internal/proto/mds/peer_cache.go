package mds

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// MDCache port codecs (the peer message contract states the shared envelope, feature
// and raw-field rules). Each message keeps the field order of its pinned
// encode_payload.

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

func encodeSubtrees(e *wire.Encoder, subtrees []cephmds.SubtreeBounds) {
	e.U32(uint32(len(subtrees)))
	for _, s := range subtrees {
		encodeDirFrag(e, s.Root)
		encodeDirFrags(e, s.Bounds)
	}
}

func checkSubtrees(what string, subtrees []cephmds.SubtreeBounds) error {
	for _, s := range subtrees {
		if err := checkCount(what+" bounds", len(s.Bounds)); err != nil {
			return err
		}
	}
	return checkAscending(what, len(subtrees), func(i int) orderKey { return dirFragKey(subtrees[i].Root) })
}

func decodeSubtrees(d *wire.Decoder) []cephmds.SubtreeBounds {
	n := d.Count(16, MaxPeerEntries)
	if n == 0 {
		return nil
	}
	out := make([]cephmds.SubtreeBounds, n)
	for i := range out {
		out[i] = cephmds.SubtreeBounds{Root: decodeDirFrag(d), Bounds: decodeDirFrags(d)}
		if i > 0 && compareKeys(dirFragKey(out[i].Root), dirFragKey(out[i-1].Root)) <= 0 {
			d.Fail(cephmds.ErrPeerMessageContent)
		}
	}
	return out
}

// subtreesSize is the encoded size of a subtree map.
func subtreesSize(subtrees []cephmds.SubtreeBounds) uint64 {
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
func EncodeResolve(r cephmds.Resolve, limit uint32) (message.Message, error) {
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
func DecodeResolve(m message.Message, limit uint32) (decoded cephmds.Resolve, decodeErr error) {
	defer codec.WrapDecode("Resolve", &decodeErr)
	d, front, err := peerFront(m, ceph.MDSResolveMessage, limit)
	if err != nil {
		return cephmds.Resolve{}, err
	}
	r := cephmds.Resolve{TID: m.Transaction, Subtrees: decodeSubtrees(d), AmbiguousImports: decodeSubtrees(d)}
	r.PeerRequests = rawCollection(d, front, walkPeerRequests)
	r.TableClients = rawCollection(d, front, walkTableClients)
	if err := d.Done(); err != nil {
		return cephmds.Resolve{}, err
	}
	return r, nil
}

// EncodeResolveAck builds MMDSResolveAck 1/1.
func EncodeResolveAck(r cephmds.ResolveAck, limit uint32) (message.Message, error) {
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
func DecodeResolveAck(m message.Message, limit uint32) (decoded cephmds.ResolveAck, decodeErr error) {
	defer codec.WrapDecode("ResolveAck", &decodeErr)
	d, _, err := peerFront(m, ceph.MDSResolveAckMessage, limit)
	if err != nil {
		return cephmds.ResolveAck{}, err
	}
	r := cephmds.ResolveAck{TID: m.Transaction}
	if n := d.Count(reqIDBytes+4, MaxPeerEntries); n > 0 {
		r.Commit = make([]cephmds.ResolveCommit, n)
		for i := range r.Commit {
			r.Commit[i] = cephmds.ResolveCommit{ReqID: decodeReqID(d), Data: orNil(d.Bytes())}
			if i > 0 && compareKeys(reqIDKey(r.Commit[i].ReqID), reqIDKey(r.Commit[i-1].ReqID)) <= 0 {
				d.Fail(cephmds.ErrPeerMessageContent)
			}
		}
	}
	if n := d.Count(reqIDBytes, MaxPeerEntries); n > 0 {
		r.Abort = make([]cephmds.MetaReqID, n)
		for i := range r.Abort {
			r.Abort[i] = decodeReqID(d)
		}
	}
	if err := d.Done(); err != nil {
		return cephmds.ResolveAck{}, err
	}
	return r, nil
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
func cacheRejoinSets(c *cephmds.CacheRejoin) []*[]byte {
	return []*[]byte{&c.StrongInodes, &c.InodeBase, &c.InodeLocks, &c.InodeScatterlocks, &c.AuthpinnedInodes,
		&c.FrozenAuthpinInodes, &c.XlockedInodes, &c.WrlockedInodes, &c.CapExports, &c.ClientMap, &c.ImportedCaps,
		&c.StrongDirfrags, &c.DirfragBases, &c.Weak, &c.WeakDirfrags, &c.WeakInodes, &c.StrongDentries,
		&c.AuthpinnedDentries, &c.XlockedDentries, &c.ClientMetadataMap}
}

// EncodeCacheRejoin builds MMDSCacheRejoin 2/1 from c's op and raw sets.
func EncodeCacheRejoin(c cephmds.CacheRejoin, limit uint32) (message.Message, error) {
	sets := cacheRejoinSets(&c)
	parts := make([][]byte, len(sets))
	for i, s := range sets {
		parts[i] = *s
	}
	if err := peerWithin(limit, parts...); err != nil {
		return message.Message{}, err
	}
	if c.Op < cephmds.CacheRejoinWeak || c.Op > cephmds.CacheRejoinAck {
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
func DecodeCacheRejoin(m message.Message, limit uint32) (decoded cephmds.CacheRejoin, decodeErr error) {
	defer codec.WrapDecode("CacheRejoin", &decodeErr)
	d, front, err := peerFront(m, ceph.MDSCacheRejoinMessage, limit)
	if err != nil {
		return cephmds.CacheRejoin{}, err
	}
	c := cephmds.CacheRejoin{TID: m.Transaction, Op: int32(d.U32())}
	if c.Op < cephmds.CacheRejoinWeak || c.Op > cephmds.CacheRejoinAck {
		d.Fail(cephmds.ErrPeerMessageContent)
	}
	for i, s := range cacheRejoinSets(&c) {
		if f := rejoinFields[i]; f.walk == nil {
			*s = orNil(d.Bytes())
		} else {
			*s = rawCollection(d, front, f.walk)
		}
	}
	if err := d.Done(); err != nil {
		return cephmds.CacheRejoin{}, err
	}
	return c, nil
}

// EncodeDiscover builds MDiscover 1/1.
func EncodeDiscover(v cephmds.Discover, limit uint32) (message.Message, error) {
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
func DecodeDiscover(m message.Message, limit uint32) (decoded cephmds.Discover, decodeErr error) {
	defer codec.WrapDecode("Discover", &decodeErr)
	d, _, err := peerFront(m, ceph.MDSDiscoverMessage, limit)
	if err != nil {
		return cephmds.Discover{}, err
	}
	v := cephmds.Discover{TID: m.Transaction, BaseIno: d.U64(), BaseFrag: d.U32(), SnapID: d.U64(), Want: decodePeerFilePath(d)}
	v.WantBaseDir = decodeBool(d)
	v.PathLocked = decodeBool(d)
	if err := d.Done(); err != nil {
		return cephmds.Discover{}, err
	}
	return v, nil
}

// EncodeDiscoverReply builds MDiscoverReply 2/2.
func EncodeDiscoverReply(v cephmds.DiscoverReply, limit uint32) (message.Message, error) {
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
func DecodeDiscoverReply(m message.Message, limit uint32) (decoded cephmds.DiscoverReply, decodeErr error) {
	defer codec.WrapDecode("DiscoverReply", &decodeErr)
	d, _, err := peerFront(m, ceph.MDSDiscoverReplyMessage, limit)
	if err != nil {
		return cephmds.DiscoverReply{}, err
	}
	v := cephmds.DiscoverReply{TID: m.Transaction, BaseIno: d.U64(), BaseFrag: d.U32()}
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
		return cephmds.DiscoverReply{}, err
	}
	return v, nil
}

// EncodeDirUpdate builds MDirUpdate 1/1.
func EncodeDirUpdate(v cephmds.DirUpdate, limit uint32) (message.Message, error) {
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
func DecodeDirUpdate(m message.Message, limit uint32) (decoded cephmds.DirUpdate, decodeErr error) {
	defer codec.WrapDecode("DirUpdate", &decodeErr)
	d, _, err := peerFront(m, ceph.MDSDirUpdateMessage, limit)
	if err != nil {
		return cephmds.DirUpdate{}, err
	}
	v := cephmds.DirUpdate{TID: m.Transaction, FromMDS: int32(d.U32()), DirFrag: decodeDirFrag(d), DirRep: int32(d.U32()), Discover: int32(d.U32())}
	v.DirRepBy = decodePeerRankSet(d)
	v.Path = decodePeerFilePath(d)
	if err := d.Done(); err != nil {
		return cephmds.DirUpdate{}, err
	}
	return v, nil
}

func checkCacheExpire(v cephmds.CacheExpire) error {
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
func EncodeCacheExpire(v cephmds.CacheExpire, limit uint32) (message.Message, error) {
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
func DecodeCacheExpire(m message.Message, limit uint32) (decoded cephmds.CacheExpire, decodeErr error) {
	defer codec.WrapDecode("CacheExpire", &decodeErr)
	d, _, err := peerFront(m, ceph.MDSCacheExpireMessage, limit)
	if err != nil {
		return cephmds.CacheExpire{}, err
	}
	v := cephmds.CacheExpire{TID: m.Transaction, From: int32(d.U32())}
	if n := d.Count(12+12, MaxPeerEntries); n > 0 {
		v.Realms = make([]cephmds.ExpireRealm, n)
	}
	for i := range v.Realms {
		r := cephmds.ExpireRealm{Root: decodeDirFrag(d)}
		if n := d.Count(20, MaxPeerEntries); n > 0 {
			r.Inodes = make([]cephmds.ExpireInode, n)
			for j := range r.Inodes {
				r.Inodes[j] = cephmds.ExpireInode{Ino: d.U64(), Snap: d.U64(), Nonce: d.U32()}
			}
		}
		if n := d.Count(16, MaxPeerEntries); n > 0 {
			r.Dirs = make([]cephmds.ExpireDir, n)
			for j := range r.Dirs {
				r.Dirs[j] = cephmds.ExpireDir{DirFrag: decodeDirFrag(d), Nonce: d.U32()}
			}
		}
		if n := d.Count(16, MaxPeerEntries); n > 0 {
			r.Dentries = make([]cephmds.ExpireDentries, n)
			for j := range r.Dentries {
				ds := cephmds.ExpireDentries{DirFrag: decodeDirFrag(d)}
				if k := d.Count(16, MaxPeerEntries); k > 0 {
					ds.Dentries = make([]cephmds.ExpireDentry, k)
					for l := range ds.Dentries {
						ds.Dentries[l] = cephmds.ExpireDentry{Name: d.String(), Last: d.U64(), Nonce: d.U32()}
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
		d.Fail(cephmds.ErrPeerMessageContent)
	}
	if err := d.Done(); err != nil {
		return cephmds.CacheExpire{}, err
	}
	return v, nil
}

// EncodeDentryUnlink builds MDentryUnlink 1/1.
func EncodeDentryUnlink(v cephmds.DentryUnlink, limit uint32) (message.Message, error) {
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
func DecodeDentryUnlink(m message.Message, limit uint32) (decoded cephmds.DentryUnlink, decodeErr error) {
	defer codec.WrapDecode("DentryUnlink", &decodeErr)
	d, _, err := peerFront(m, ceph.MDSDentryUnlinkMessage, limit)
	if err != nil {
		return cephmds.DentryUnlink{}, err
	}
	v := cephmds.DentryUnlink{TID: m.Transaction, DirFrag: decodeDirFrag(d), Name: d.String(), Stray: orNil(d.Bytes())}
	if err := d.Done(); err != nil {
		return cephmds.DentryUnlink{}, err
	}
	return v, nil
}

// EncodeDentryLink builds MDentryLink 1/1.
func EncodeDentryLink(v cephmds.DentryLink, limit uint32) (message.Message, error) {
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
func DecodeDentryLink(m message.Message, limit uint32) (decoded cephmds.DentryLink, decodeErr error) {
	defer codec.WrapDecode("DentryLink", &decodeErr)
	d, _, err := peerFront(m, ceph.MDSDentryLinkMessage, limit)
	if err != nil {
		return cephmds.DentryLink{}, err
	}
	v := cephmds.DentryLink{TID: m.Transaction, Subtree: decodeDirFrag(d), DirFrag: decodeDirFrag(d), Name: d.String()}
	v.IsPrimary = decodeBool(d)
	v.Replica = orNil(d.Bytes())
	if err := d.Done(); err != nil {
		return cephmds.DentryLink{}, err
	}
	return v, nil
}

// EncodeFragmentNotify builds MMDSFragmentNotify 2/1.
func EncodeFragmentNotify(v cephmds.FragmentNotify, limit uint32) (message.Message, error) {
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
func DecodeFragmentNotify(m message.Message, limit uint32) (decoded cephmds.FragmentNotify, decodeErr error) {
	defer codec.WrapDecode("FragmentNotify", &decodeErr)
	d, _, err := peerFront(m, ceph.MDSFragmentNotifyMessage, limit)
	if err != nil {
		return cephmds.FragmentNotify{}, err
	}
	v := cephmds.FragmentNotify{TID: m.Transaction, BaseDirFrag: decodeDirFrag(d), Bits: int8(d.U8()), Base: orNil(d.Bytes())}
	v.AckWanted = decodeBool(d)
	if err := d.Done(); err != nil {
		return cephmds.FragmentNotify{}, err
	}
	return v, nil
}

// EncodeFragmentNotifyAck builds MMDSFragmentNotifyAck 1/1.
func EncodeFragmentNotifyAck(v cephmds.FragmentNotifyAck, limit uint32) (message.Message, error) {
	e := wire.Encoder{}
	encodeDirFrag(&e, v.BaseDirFrag)
	e.U8(uint8(v.Bits))
	return peerMessage(ceph.MDSFragmentNotifyAckMessage, v.TID, e.Data, limit)
}

// DecodeFragmentNotifyAck reads an MMDSFragmentNotifyAck 1/1.
func DecodeFragmentNotifyAck(m message.Message, limit uint32) (decoded cephmds.FragmentNotifyAck, decodeErr error) {
	defer codec.WrapDecode("FragmentNotifyAck", &decodeErr)
	d, _, err := peerFront(m, ceph.MDSFragmentNotifyAckMessage, limit)
	if err != nil {
		return cephmds.FragmentNotifyAck{}, err
	}
	v := cephmds.FragmentNotifyAck{TID: m.Transaction, BaseDirFrag: decodeDirFrag(d), Bits: int8(d.U8())}
	if err := d.Done(); err != nil {
		return cephmds.FragmentNotifyAck{}, err
	}
	return v, nil
}

// EncodeFindIno builds MMDSFindIno 1/1.
func EncodeFindIno(v cephmds.FindIno, limit uint32) (message.Message, error) {
	e := wire.Encoder{}
	e.U64(v.RequestTID)
	e.U64(v.Ino)
	return peerMessage(ceph.MDSFindInoMessage, v.TID, e.Data, limit)
}

// DecodeFindIno reads an MMDSFindIno 1/1.
func DecodeFindIno(m message.Message, limit uint32) (decoded cephmds.FindIno, decodeErr error) {
	defer codec.WrapDecode("FindIno", &decodeErr)
	d, _, err := peerFront(m, ceph.MDSFindInoMessage, limit)
	if err != nil {
		return cephmds.FindIno{}, err
	}
	v := cephmds.FindIno{TID: m.Transaction, RequestTID: d.U64(), Ino: d.U64()}
	if err := d.Done(); err != nil {
		return cephmds.FindIno{}, err
	}
	return v, nil
}

// EncodeFindInoReply builds MMDSFindInoReply 1/1.
func EncodeFindInoReply(v cephmds.FindInoReply, limit uint32) (message.Message, error) {
	if err := peerWithin(limit, []byte(v.Path.Path)); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	e.U64(v.RequestTID)
	encodeFilePath(&e, v.Path)
	return peerMessage(ceph.MDSFindInoReplyMessage, v.TID, e.Data, limit)
}

// DecodeFindInoReply reads an MMDSFindInoReply 1/1.
func DecodeFindInoReply(m message.Message, limit uint32) (decoded cephmds.FindInoReply, decodeErr error) {
	defer codec.WrapDecode("FindInoReply", &decodeErr)
	d, _, err := peerFront(m, ceph.MDSFindInoReplyMessage, limit)
	if err != nil {
		return cephmds.FindInoReply{}, err
	}
	v := cephmds.FindInoReply{TID: m.Transaction, RequestTID: d.U64(), Path: decodePeerFilePath(d)}
	if err := d.Done(); err != nil {
		return cephmds.FindInoReply{}, err
	}
	return v, nil
}

func encodeBackpointers(e *wire.Encoder, ancestors []cephmds.Backpointer) {
	e.U32(uint32(len(ancestors)))
	for _, a := range ancestors {
		body := wire.Encoder{}
		body.U64(a.DirIno)
		body.String(a.Name)
		body.U64(a.Version)
		e.Struct(2, 2, body.Data)
	}
}

func backpointersWithin(limit uint32, ancestors []cephmds.Backpointer) error {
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
func decodeBackpointers(d *wire.Decoder) []cephmds.Backpointer {
	n := d.Count(6+20, MaxPeerEntries)
	if n == 0 {
		return nil
	}
	out := make([]cephmds.Backpointer, n)
	for i := range out {
		body := peerNested(d, 2, 2)
		out[i] = cephmds.Backpointer{DirIno: body.U64(), Name: body.String(), Version: body.U64()}
		d.Fail(body.Done())
	}
	return out
}

// EncodeOpenIno builds MMDSOpenIno 1/1.
func EncodeOpenIno(v cephmds.OpenIno, limit uint32) (message.Message, error) {
	if err := backpointersWithin(limit, v.Ancestors); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	e.U64(v.Ino)
	encodeBackpointers(&e, v.Ancestors)
	return peerMessage(ceph.MDSOpenInoMessage, v.TID, e.Data, limit)
}

// DecodeOpenIno reads an MMDSOpenIno 1/1.
func DecodeOpenIno(m message.Message, limit uint32) (decoded cephmds.OpenIno, decodeErr error) {
	defer codec.WrapDecode("OpenIno", &decodeErr)
	d, _, err := peerFront(m, ceph.MDSOpenInoMessage, limit)
	if err != nil {
		return cephmds.OpenIno{}, err
	}
	v := cephmds.OpenIno{TID: m.Transaction, Ino: d.U64(), Ancestors: decodeBackpointers(d)}
	if err := d.Done(); err != nil {
		return cephmds.OpenIno{}, err
	}
	return v, nil
}

// EncodeOpenInoReply builds MMDSOpenInoReply 1/1.
func EncodeOpenInoReply(v cephmds.OpenInoReply, limit uint32) (message.Message, error) {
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
func DecodeOpenInoReply(m message.Message, limit uint32) (decoded cephmds.OpenInoReply, decodeErr error) {
	defer codec.WrapDecode("OpenInoReply", &decodeErr)
	d, _, err := peerFront(m, ceph.MDSOpenInoReplyMessage, limit)
	if err != nil {
		return cephmds.OpenInoReply{}, err
	}
	v := cephmds.OpenInoReply{TID: m.Transaction, Ino: d.U64(), Ancestors: decodeBackpointers(d), Hint: int32(d.U32()), Error: int32(d.U32())}
	if err := d.Done(); err != nil {
		return cephmds.OpenInoReply{}, err
	}
	return v, nil
}

// EncodeSnapUpdate builds MMDSSnapUpdate 1/1.
func EncodeSnapUpdate(v cephmds.SnapUpdate, limit uint32) (message.Message, error) {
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
func DecodeSnapUpdate(m message.Message, limit uint32) (decoded cephmds.SnapUpdate, decodeErr error) {
	defer codec.WrapDecode("SnapUpdate", &decodeErr)
	d, _, err := peerFront(m, ceph.MDSSnapUpdateMessage, limit)
	if err != nil {
		return cephmds.SnapUpdate{}, err
	}
	v := cephmds.SnapUpdate{TID: m.Transaction, Ino: d.U64(), SnapOp: int16(d.U16()), SnapBlob: orNil(d.Bytes())}
	if err := d.Done(); err != nil {
		return cephmds.SnapUpdate{}, err
	}
	return v, nil
}
