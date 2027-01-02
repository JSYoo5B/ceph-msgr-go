package mds

import (
	"bytes"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Independently written from pinned Ceph v20.2.4 commit
// 7f793731f1b39eb4f465e960113d2363c311b964: messages/MClientCaps.h,
// messages/MClientCapRelease.h, messages/MClientLease.h,
// messages/MClientSnap.h, messages/MClientQuota.h and include/ceph_fs.h
// (ceph_mds_caps_head, bodies, cap peer/item, lease, snap head).
// LGPL-2.1 sources; no code copied.

const (

	// capsVersion is MClientCaps HEAD_VERSION, emitted when the connection
	// negotiated FLOCK and EXPORT_PEER.
	capsVersion         = 12
	capsHeadBytes       = 92
	capsBodyBytes       = 84
	capPeerBytes        = 21
	capItemBytes        = 24
	leaseHeadBytes      = 35
	snapHeadBytes       = 24
	MaxCapReleaseItems  = 1 << 16
	MaxSnapSplitEntries = 1 << 20
)

func encodeTime(e *wire.Encoder, t cephmds.Time) { e.U32(t.Seconds); e.U32(t.Nanoseconds) }

func encodeLegacyLayout(e *wire.Encoder, l cephmds.FileLayout) {
	for _, v := range []uint32{l.StripeUnit, l.StripeCount, l.ObjectSize, l.CASHash, l.ObjectStripeUnit, l.Unused, uint32(l.Pool)} {
		e.U32(v)
	}
}

func encodePeer(e *wire.Encoder, p cephmds.CapPeer) {
	e.U64(p.CapID)
	e.U32(p.IssueSeq)
	e.U32(p.MSeq)
	e.U32(uint32(p.MDS))
	e.U8(p.Flags)
}

func decodePeer(d *wire.Decoder) cephmds.CapPeer {
	return cephmds.CapPeer{CapID: d.U64(), IssueSeq: d.U32(), MSeq: d.U32(), MDS: int32(d.U32()), Flags: d.U8()}
}

// capsHeader follows the v21.2.2 MClientCaps.h trailer presence.
func capsHeader(c cephmds.Caps) uint16 {
	if c.SubvolumeID != nil {
		return 13
	}
	return capsVersion
}

var (
	capsBase         = EncodeCaps(cephmds.Caps{}, 0).FrameSize()
	capsBaseExtended = EncodeCaps(cephmds.Caps{SubvolumeID: new(uint64)}, 0).FrameSize()
)

// CapsFrameBytes counts the complete client capability frame before allocating
// the front and copying the xattr middle. The encoder defines both fixed sizes.
func CapsFrameBytes(c cephmds.Caps) uint64 {
	base := capsBase
	if c.SubvolumeID != nil {
		base = capsBaseExtended
	}
	return base + uint64(len(c.SnapTrace)) + uint64(len(c.Xattrs)) + uint64(len(c.Flock)) + uint64(len(c.InlineData)) +
		uint64(len(c.Layout.PoolNamespace)) + uint64(len(c.FscryptAuth)) + uint64(len(c.FscryptFile))
}

// EncodeCaps builds the v12 or v13 MClientCaps a FLOCK/EXPORT_PEER/MDS_INLINE_DATA
// connection carries. tid is the client flush TID (zero when none).
func EncodeCaps(c cephmds.Caps, tid uint64) message.Message {
	version := capsHeader(c)
	return message.Message{Type: ceph.ClientCapsMessage, Priority: 127, Version: version, CompatVersion: 1, Transaction: tid, Front: encodeCapsFront(c, version), Middle: bytes.Clone(c.Xattrs)}
}

// encodeCapsFront writes the v11, v12 or v13 MClientCaps front: the head, the export or
// non-export body, the snap trace, the v2-v12 trailer fields and, for v13,
// the subvolume ID.
func encodeCapsFront(c cephmds.Caps, version uint16) []byte {
	e := wire.Encoder{}
	e.U32(c.Op)
	e.U64(c.Ino)
	e.U64(c.Realm)
	e.U64(c.CapID)
	e.U32(c.Seq)
	e.U32(c.IssueSeq)
	e.U32(c.Caps)
	e.U32(c.Wanted)
	e.U32(c.Dirty)
	e.U32(c.MigrateSeq)
	e.U64(c.SnapFollows)
	e.U32(uint32(len(c.SnapTrace)))
	e.U32(c.UID)
	e.U32(c.GID)
	e.U32(c.Mode)
	e.U32(c.NLink)
	e.U32(uint32(len(c.Xattrs)))
	e.U64(c.XattrVersion)
	if c.Op == cephmds.CapOpExport {
		encodePeer(&e, c.Peer)
		e.Raw(make([]byte, capsBodyBytes-capPeerBytes))
	} else {
		e.U64(c.Size)
		e.U64(c.MaxSize)
		e.U64(c.TruncateSize)
		e.U32(c.TruncateSeq)
		encodeTime(&e, c.MTime)
		encodeTime(&e, c.ATime)
		encodeTime(&e, c.CTime)
		encodeLegacyLayout(&e, c.Layout)
		e.U32(c.TimeWarpSeq)
	}
	e.Raw(c.SnapTrace)
	e.Bytes(c.Flock)
	if c.Op == cephmds.CapOpImport {
		encodePeer(&e, c.Peer)
	}
	e.U64(c.InlineVersion)
	e.Bytes(c.InlineData)
	e.U32(c.OSDEpochBarrier)
	e.U64(c.OldestFlushTID)
	e.U32(c.CallerUID)
	e.U32(c.CallerGID)
	e.String(c.Layout.PoolNamespace)
	encodeTime(&e, c.BTime)
	e.U64(c.ChangeAttr)
	e.U32(c.Flags)
	e.U64(uint64(c.Files))
	e.U64(uint64(c.Subdirs))
	if version >= capsVersion {
		e.Bytes(c.FscryptAuth)
		e.Bytes(c.FscryptFile)
	}
	if c.SubvolumeID != nil {
		e.U64(*c.SubvolumeID)
	}
	return e.Data
}

// DecodeCaps reads MClientCaps v11 through v13 and compatible extensions.
// The xattr blob must exactly fill the middle segment. Version 11 ends
// before the fscrypt fields and leaves them nil. Older versions lack
// required fields such as the OSD epoch barrier.
func DecodeCaps(m message.Message, limit uint32) (decoded cephmds.Caps, decodeErr error) {
	defer codec.WrapDecode("Caps", &decodeErr)
	var c cephmds.Caps
	limit = codec.Limit(limit)
	if err := codec.CheckFrame(m, codec.Header{Type: ceph.ClientCapsMessage, Middle: true}, limit); err != nil {
		return c, err
	}
	if err := codec.Compatible(m, 11, 13); err != nil {
		return c, err
	}
	front := bytes.Clone(m.Front)
	d := wire.NewDecoderLimit(front, uint32(len(front)))
	c.Op, c.Ino, c.Realm, c.CapID = d.U32(), d.U64(), d.U64(), d.U64()
	c.Seq, c.IssueSeq, c.Caps, c.Wanted, c.Dirty, c.MigrateSeq = d.U32(), d.U32(), d.U32(), d.U32(), d.U32(), d.U32()
	c.SnapFollows = d.U64()
	snapLen := d.U32()
	c.UID, c.GID, c.Mode, c.NLink = d.U32(), d.U32(), d.U32(), d.U32()
	xattrLen := d.U32()
	c.XattrVersion = d.U64()
	if c.Op == cephmds.CapOpExport {
		c.Peer = decodePeer(d)
		if pad := d.Raw(capsBodyBytes - capPeerBytes); pad != nil && !bytes.Equal(pad, make([]byte, len(pad))) {
			d.Fail(ErrRequest)
		}
	} else {
		c.Size, c.MaxSize, c.TruncateSize, c.TruncateSeq = d.U64(), d.U64(), d.U64(), d.U32()
		c.MTime, c.ATime, c.CTime = decodeTime(d), decodeTime(d), decodeTime(d)
		c.Layout = cephmds.FileLayout{StripeUnit: d.U32(), StripeCount: d.U32(), ObjectSize: d.U32(), CASHash: d.U32(), ObjectStripeUnit: d.U32(), Unused: d.U32(), Pool: int32(d.U32())}
		c.TimeWarpSeq = d.U32()
	}
	c.SnapTrace = cloneOrNil(d.Raw(snapLen))
	if uint64(xattrLen) != uint64(len(m.Middle)) {
		d.Fail(message.ErrFrame)
	}
	c.Xattrs = cloneOrNil(m.Middle)
	c.Flock = cloneOrNil(d.Bytes())
	if c.Op == cephmds.CapOpImport {
		c.Peer = decodePeer(d)
	}
	c.InlineVersion, c.InlineData = d.U64(), cloneOrNil(d.Bytes())
	c.OSDEpochBarrier, c.OldestFlushTID, c.CallerUID, c.CallerGID = d.U32(), d.U64(), d.U32(), d.U32()
	c.Layout.PoolNamespace = d.String()
	c.BTime, c.ChangeAttr, c.Flags = decodeTime(d), d.U64(), d.U32()
	c.Files, c.Subdirs = int64(d.U64()), int64(d.U64())
	if m.Version >= 12 {
		c.FscryptAuth, c.FscryptFile = cloneOrNil(d.Bytes()), cloneOrNil(d.Bytes())
	}
	if m.Version >= 13 {
		id := d.U64()
		c.SubvolumeID = &id
	}
	if err := codec.FinishFront(d, m.Version, 13); err != nil {
		return cephmds.Caps{}, err
	}
	return c, nil
}

// EncodeCapRelease builds MClientCapRelease v2/compat1.
func EncodeCapRelease(items []cephmds.CapItem, osdEpochBarrier uint32) (message.Message, error) {
	if len(items) > MaxCapReleaseItems {
		return message.Message{}, wire.ErrLimit
	}
	e := wire.Encoder{}
	e.U32(uint32(len(items)))
	for _, item := range items {
		e.U64(item.Ino)
		e.U64(item.CapID)
		e.U32(item.MigrateSeq)
		e.U32(item.IssueSeq)
	}
	e.U32(osdEpochBarrier)
	return message.Message{Type: ceph.ClientCapReleaseMessage, Priority: 127, Version: 2, CompatVersion: 1, Front: e.Data}, nil
}

// DecodeCapRelease decodes the exact v2 layout (vector comparison and peers).
func DecodeCapRelease(m message.Message, limit uint32) (items []cephmds.CapItem, osdEpochBarrier uint32, decodeErr error) {
	defer codec.WrapDecode("CapRelease", &decodeErr)
	raw, err := frameFront(m, codec.Header{Type: ceph.ClientCapReleaseMessage, Version: 2, Compat: 1}, limit)
	if err != nil {
		return nil, 0, err
	}
	d := wire.NewDecoderLimit(raw, uint32(len(raw)))
	n := d.U32()
	if n > MaxCapReleaseItems || uint64(n)*capItemBytes > uint64(d.Remaining()) {
		d.Fail(wire.ErrLimit)
		n = 0
	}
	items = make([]cephmds.CapItem, n)
	for i := range items {
		items[i] = cephmds.CapItem{Ino: d.U64(), CapID: d.U64(), MigrateSeq: d.U32(), IssueSeq: d.U32()}
	}
	barrier := d.U32()
	if err := d.Done(); err != nil {
		return nil, 0, err
	}
	return items, barrier, nil
}

// EncodeLease builds MClientLease (header 1/1).
func EncodeLease(l cephmds.Lease) message.Message {
	e := wire.Encoder{}
	e.U8(l.Action)
	e.U16(l.Mask)
	e.U64(l.Ino)
	e.U64(l.First)
	e.U64(l.Last)
	e.U32(l.Seq)
	e.U32(l.DurationMS)
	e.String(l.DentryName)
	return message.Message{Type: ceph.ClientLeaseMessage, Priority: 127, Version: 1, CompatVersion: 1, Front: e.Data}
}

func DecodeLease(m message.Message, limit uint32) (decoded cephmds.Lease, decodeErr error) {
	defer codec.WrapDecode("Lease", &decodeErr)
	raw, err := frameFront(m, codec.Header{Type: ceph.ClientLeaseMessage, Version: 1, Compat: 1}, limit)
	if err != nil {
		return cephmds.Lease{}, err
	}
	d := wire.NewDecoderLimit(raw, uint32(len(raw)))
	l := cephmds.Lease{Action: d.U8(), Mask: d.U16(), Ino: d.U64(), First: d.U64(), Last: d.U64(), Seq: d.U32(), DurationMS: d.U32(), DentryName: d.String()}
	if err := d.Done(); err != nil {
		return cephmds.Lease{}, err
	}
	return l, nil
}

func DecodeSnap(m message.Message, limit uint32) (decoded cephmds.Snap, decodeErr error) {
	defer codec.WrapDecode("Snap", &decodeErr)
	raw, err := frameFront(m, codec.Header{Type: ceph.ClientSnapMessage, Version: 1, Compat: 1}, limit)
	if err != nil {
		return cephmds.Snap{}, err
	}
	d := wire.NewDecoderLimit(raw, uint32(len(raw)))
	s := cephmds.Snap{Op: d.U32(), Split: d.U64()}
	inos, realms, trace := d.U32(), d.U32(), d.U32()
	if inos > MaxSnapSplitEntries || realms > MaxSnapSplitEntries || (uint64(inos)+uint64(realms))*8+uint64(trace) > uint64(d.Remaining()) {
		d.Fail(wire.ErrLimit)
		inos, realms, trace = 0, 0, 0
	}
	s.SplitInos, s.SplitRealms = readU64s(d, inos), readU64s(d, realms)
	s.Trace = cloneOrNil(d.Raw(trace))
	if err := d.Done(); err != nil {
		return cephmds.Snap{}, err
	}
	return s, nil
}

func DecodeQuota(m message.Message, limit uint32) (decoded cephmds.Quota, decodeErr error) {
	defer codec.WrapDecode("Quota", &decodeErr)
	raw, err := frameFront(m, codec.Header{Type: ceph.ClientQuotaMessage, Version: 1, Compat: 1}, limit)
	if err != nil {
		return cephmds.Quota{}, err
	}
	d := wire.NewDecoderLimit(raw, uint32(len(raw)))
	q := cephmds.Quota{Ino: d.U64(), RCTime: decodeTime(d), RBytes: int64(d.U64()), RFiles: int64(d.U64()), RSubdirs: int64(d.U64())}
	bVersion, b := clientStruct(d, 1, 1, 1)
	q.MaxBytes, q.MaxFiles = int64(b.U64()), int64(b.U64())
	codec.End(d, bVersion, 1, b)
	if err := d.Done(); err != nil {
		return cephmds.Quota{}, err
	}
	return q, nil
}
