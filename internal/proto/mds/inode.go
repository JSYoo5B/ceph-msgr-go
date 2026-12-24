package mds

import (
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// EncodeInodeStat builds the versioned record for a reply trace. A non-nil
// subvolume selects v9, including a zero ID. The caller supplies an encoded
// option vector for v8 and v9. Reef has neither field.
// Wire order determined from v18.2.7, v20.2.4 and v21.2.2 src/mds/CInode.cc.
func EncodeInodeStat(s cephmds.InodeStat) ([]byte, error) {
	if len(s.FragTree) > int(MaxTraceFragSplits) || len(s.SnapMetadata) > int(MaxSnapMetadata) {
		return nil, wire.ErrLimit
	}
	version := uint8(7)
	if s.OptionalMetadata != nil || s.SubvolumeID != nil {
		if _, err := DecodeOptionalMetadata(s.OptionalMetadata); err != nil {
			return nil, err
		}
		version = 8
		if s.SubvolumeID != nil {
			version = 9
		}
	}
	var b wire.Encoder
	b.U64(s.Ino)
	b.U64(s.SnapID)
	b.U32(s.Rdev)
	b.U64(s.Version)
	b.U64(s.XattrVersion)
	c := s.Cap
	b.U32(c.Caps)
	b.U32(c.Wanted)
	b.U64(c.CapID)
	b.U32(c.Seq)
	b.U32(c.MSeq)
	b.U64(c.Realm)
	b.U8(c.Flags)
	encodeLegacyLayout(&b, s.Layout)
	encodeTime(&b, s.CTime)
	encodeTime(&b, s.MTime)
	encodeTime(&b, s.ATime)
	b.U32(s.TimeWarpSeq)
	b.U64(s.Size)
	b.U64(s.MaxSize)
	b.U64(s.TruncateSize)
	b.U32(s.TruncateSeq)
	b.U32(s.Mode)
	b.U32(s.UID)
	b.U32(s.GID)
	b.U32(s.NLink)
	for _, v := range []int64{s.Files, s.Subdirs, s.RBytes, s.RFiles, s.RSubdirs} {
		b.U64(uint64(v))
	}
	encodeTime(&b, s.RCTime)
	b.U32(uint32(len(s.FragTree)))
	for _, f := range s.FragTree {
		b.U32(f.Frag)
		b.U32(uint32(f.Bits))
	}
	b.String(s.Symlink)
	b.Raw(s.DirLayout[:])
	b.Bytes(s.Xattrs)
	b.U64(s.InlineVersion)
	b.Bytes(s.InlineData)
	var quota wire.Encoder
	quota.U64(uint64(s.QuotaMaxBytes))
	quota.U64(uint64(s.QuotaMaxFiles))
	b.Struct(1, 1, quota.Data)
	b.String(s.Layout.PoolNamespace)
	encodeTime(&b, s.BTime)
	b.U64(s.ChangeAttr)
	b.U32(uint32(s.DirPin))
	encodeTime(&b, s.SnapBTime)
	b.U64(uint64(s.RSnaps))
	codec.EncodeSortedStringMap(&b, s.SnapMetadata)
	encodeBool(&b, s.Fscrypt)
	b.Bytes(s.FscryptAuth)
	b.Bytes(s.FscryptFile)
	if version >= 8 {
		b.Struct(1, 1, s.OptionalMetadata)
	}
	if version == 9 {
		b.U64(*s.SubvolumeID)
	}
	var e wire.Encoder
	e.Struct(version, 1, b.Data)
	return e.Data, nil
}
