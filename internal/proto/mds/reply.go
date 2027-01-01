package mds

import (
	"bytes"

	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Independently written from pinned Ceph v20.2.4 commit
// 7f793731f1b39eb4f465e960113d2363c311b964: messages/MClientReply.h
// (LeaseStat, DirStat, InodeStat), mds/CInode.cc encode_inodestat,
// mds/Locker.cc encode_lease, mds/CDir.cc encode_dirstat, mds/Server.cc
// _finalize_readdir, common/snap_types.{h,cc}, include/frag.h,
// include/cephfs/types.h and include/ceph_fs.h. Only the REPLY_ENCODING
// (versioned) forms are implemented. LGPL-2.1 sources; no code copied.

const (
	MaxTraceFragSplits   uint32 = 1 << 16
	MaxTraceDistribution uint32 = 1 << 16
	MaxSnapMetadata      uint32 = 4096
	MaxReaddirEntries    uint32 = 1 << 20
	MaxSnapRealms        uint32 = 1 << 16
	MaxRealmSnaps        uint32 = 1 << 20
	inodeStatVersion            = 8
)

// TraceShape selects the optional sections carried in a reply trace.
type TraceShape struct{ Dentry, Target bool }

// DecodeTrace decodes a REPLY_ENCODING trace blob in the native client order.
// An empty trace is valid when neither record is present.
func DecodeTrace(raw []byte, shape TraceShape) (cephmds.Trace, error) {
	var t cephmds.Trace
	d := wire.NewDecoderLimit(raw, uint32(len(raw)))
	if shape.Dentry {
		dir := decodeInodeStat(d)
		stat := decodeDirStat(d)
		t.DirInode, t.Dir = &dir, &stat
		t.DentryName = d.String()
		lease := decodeLeaseStat(d)
		t.Lease = &lease
	}
	if shape.Target {
		target := decodeInodeStat(d)
		t.Target = &target
	}
	if err := d.Done(); err != nil {
		return cephmds.Trace{}, err
	}
	return t, nil
}

// DecodeReaddir decodes a readdir/snapdiff reply extra blob: DirStat, entry
// count, u16 flags, then name/LeaseStat/InodeStat per entry.
func DecodeReaddir(raw []byte) (cephmds.Readdir, error) {
	var r cephmds.Readdir
	d := wire.NewDecoderLimit(raw, uint32(len(raw)))
	r.Dir = decodeDirStat(d)
	// Each entry has at least a name length, a lease and an inode envelope.
	n := d.Count(4+6+6, MaxReaddirEntries)
	r.Flags = d.U16()
	// A count alone cannot justify allocating all the decoded inodes.
	for i := 0; i < n && d.Err() == nil; i++ {
		entry := cephmds.ReaddirEntry{Name: d.String()}
		if d.Err() != nil {
			break
		}
		entry.Lease = decodeLeaseStat(d)
		if d.Err() != nil {
			break
		}
		entry.Inode = decodeInodeStat(d)
		if d.Err() != nil {
			break
		}
		if i == 0 {
			// A minimal v6 entry occupies over 300 bytes. Use this only as a
			// capacity hint so the wire layout remains defined by the decoders.
			r.Entries = make([]cephmds.ReaddirEntry, 0, min(n, len(raw)/300))
		}
		r.Entries = append(r.Entries, entry)
	}
	if err := d.Done(); err != nil {
		return cephmds.Readdir{}, err
	}
	return r, nil
}

func decodeInodeStat(d *wire.Decoder) cephmds.InodeStat {
	var s cephmds.InodeStat
	version, compat := d.U8(), d.U8()
	payload := d.Bytes()
	b := wire.NewDecoderLimit(payload, uint32(len(payload)))
	b.Fail(d.Err())
	if (version < 6 || version > 9) || compat != 1 {
		b.Fail(wire.ErrVersion)
	}
	s.Ino, s.SnapID, s.Rdev, s.Version, s.XattrVersion = b.U64(), b.U64(), b.U32(), b.U64(), b.U64()
	s.Cap = cephmds.ReplyCap{Caps: b.U32(), Wanted: b.U32(), CapID: b.U64(), Seq: b.U32(), MSeq: b.U32(), Realm: b.U64(), Flags: b.U8()}
	s.Layout = cephmds.FileLayout{StripeUnit: b.U32(), StripeCount: b.U32(), ObjectSize: b.U32(), CASHash: b.U32(), ObjectStripeUnit: b.U32(), Unused: b.U32(), Pool: int32(b.U32())}
	s.CTime, s.MTime, s.ATime = decodeTime(b), decodeTime(b), decodeTime(b)
	s.TimeWarpSeq, s.Size, s.MaxSize, s.TruncateSize, s.TruncateSeq = b.U32(), b.U64(), b.U64(), b.U64(), b.U32()
	s.Mode, s.UID, s.GID, s.NLink = b.U32(), b.U32(), b.U32(), b.U32()
	s.Files, s.Subdirs = int64(b.U64()), int64(b.U64())
	s.RBytes, s.RFiles, s.RSubdirs = int64(b.U64()), int64(b.U64()), int64(b.U64())
	s.RCTime = decodeTime(b)
	n := b.Count(8, MaxTraceFragSplits)
	if n != 0 {
		s.FragTree = make([]cephmds.FragSplit, n)
	}
	for i := 0; i < len(s.FragTree) && b.Err() == nil; i++ {
		s.FragTree[i] = cephmds.FragSplit{Frag: b.U32(), Bits: int32(b.U32())}
	}
	s.Symlink = b.String()
	copy(s.DirLayout[:], b.Raw(8))
	s.DirHash = s.DirLayout[0]
	s.Xattrs = cloneOrNil(b.Bytes())
	s.InlineVersion = b.U64()
	s.InlineData = cloneOrNil(b.Bytes())
	quota := currentStruct(b, 1, 1)
	s.QuotaMaxBytes, s.QuotaMaxFiles = int64(quota.U64()), int64(quota.U64())
	b.Fail(quota.Done())
	s.Layout.PoolNamespace = b.String()
	s.BTime, s.ChangeAttr = decodeTime(b), b.U64()
	s.DirPin = int32(b.U32())
	s.SnapBTime = decodeTime(b)
	s.RSnaps = int64(b.U64())
	if metadata := codec.DecodeSortedStringMap(b, MaxSnapMetadata, ErrRequest); len(metadata) != 0 {
		s.SnapMetadata = metadata
	}
	s.Fscrypt = b.Bool()
	if version >= 7 {
		// CInode.cc of v17.2.8 ends version 6 after the flag.
		s.FscryptAuth, s.FscryptFile = cloneOrNil(b.Bytes()), cloneOrNil(b.Bytes())
	}
	if version >= inodeStatVersion {
		// optmetadata_multiton: a v1/compat1 envelope around the option vector.
		// Its payload is preserved raw; DecodeOptionalMetadata interprets it.
		if version := b.U8(); version != 1 || b.U8() != 1 {
			b.Fail(wire.ErrVersion)
		}
		s.OptionalMetadata = cloneOrNil(b.Bytes())
		if version == 9 {
			id := b.U64()
			s.SubvolumeID = &id
		}
	}
	d.Fail(b.Done())
	return s
}

func decodeDirStat(d *wire.Decoder) cephmds.DirStat {
	b := currentStruct(d, 1, 1)
	s := cephmds.DirStat{Frag: b.U32(), Auth: int32(b.U32())}
	n := b.Count(4, MaxTraceDistribution)
	if n != 0 {
		s.Distribution = make([]int32, n)
	}
	for i := 0; i < len(s.Distribution) && b.Err() == nil; i++ {
		s.Distribution[i] = int32(b.U32())
		if i > 0 && s.Distribution[i] <= s.Distribution[i-1] {
			b.Fail(ErrRequest) // std::set is strictly ordered
		}
	}
	d.Fail(b.Done())
	return s
}

func decodeLeaseStat(d *wire.Decoder) cephmds.LeaseStat {
	b := currentStruct(d, 2, 1)
	s := cephmds.LeaseStat{Mask: b.U16(), DurationMS: b.U32(), Seq: b.U32(), AlternateName: cloneOrNil(b.Bytes())}
	d.Fail(b.Done())
	return s
}

// DecodeSnapTrace decodes a NEW_SNAPREALM_INFO snap trace: a concatenation of
// SnapRealmInfoNew records, child realm first.
func DecodeSnapTrace(raw []byte) ([]cephmds.SnapRealm, error) {
	var realms []cephmds.SnapRealm
	d := wire.NewDecoderLimit(raw, uint32(len(raw)))
	for d.Remaining() > 0 && d.Err() == nil {
		if uint32(len(realms)) >= MaxSnapRealms {
			d.Fail(wire.ErrLimit)
			break
		}
		// src/common/snap_types.cc in v21.2.2 appends a flags word.
		version, compat := d.U8(), d.U8()
		payload := d.Bytes()
		b := wire.NewDecoderLimit(payload, uint32(len(payload)))
		b.Fail(d.Err())
		if (version != 1 && version != 2) || compat != 1 {
			b.Fail(wire.ErrVersion)
		}
		r := cephmds.SnapRealm{Ino: b.U64(), Created: b.U64(), Parent: b.U64(), ParentSince: b.U64(), Seq: b.U64()}
		snaps, prior := b.U32(), b.U32()
		if snaps > MaxRealmSnaps || prior > MaxRealmSnaps || (uint64(snaps)+uint64(prior))*8 > uint64(b.Remaining()) {
			b.Fail(wire.ErrLimit)
			snaps, prior = 0, 0
		}
		r.Snaps, r.PriorParentSnaps = readU64s(b, snaps), readU64s(b, prior)
		r.LastModified, r.ChangeAttr = decodeTime(b), b.U64()
		if version == 2 {
			flags := b.U32()
			r.Flags = &flags
		}
		d.Fail(b.Done())
		realms = append(realms, r)
	}
	if err := d.Done(); err != nil {
		return nil, err
	}
	return realms, nil
}

func readU64s(d *wire.Decoder, n uint32) []uint64 {
	if n == 0 {
		return nil
	}
	out := make([]uint64, n)
	for i := range out {
		out[i] = d.U64()
	}
	return out
}

// DecodeXattrs decodes an InodeStat xattr blob: a u32 count followed by
// name/value byte strings (map<string,bufferptr>). Names are unique.
func DecodeXattrs(raw []byte) (map[string][]byte, error) {
	if len(raw) == 0 {
		// The MDS sends an empty blob when xattrs were not requested.
		return nil, nil
	}
	d := wire.NewDecoderLimit(raw, uint32(len(raw)))
	n := d.Count(8, 1<<20)
	out := make(map[string][]byte, n)
	for i := 0; i < n && d.Err() == nil; i++ {
		k, v := d.String(), d.Bytes()
		if _, exists := out[k]; exists {
			d.Fail(ErrRequest)
		}
		out[k] = bytes.Clone(v)
	}
	if err := d.Done(); err != nil {
		return nil, err
	}
	return out, nil
}
