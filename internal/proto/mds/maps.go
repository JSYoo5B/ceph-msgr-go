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
// 7f793731f1b39eb4f465e960113d2363c311b964: messages/MFSMapUser.h,
// messages/MMDSMap.h, mds/{FSMapUser,MDSMap}.{h,cc}, include/CompatSet.h,
// mds/mdstypes.cc and include/cephfs/types.h. LGPL-2.1 sources; no code copied.

func frameFront(m message.Message, h codec.Header, limit uint32) ([]byte, error) {
	raw, err := frameFrontView(m, h, limit)
	return bytes.Clone(raw), err
}

// frameFrontView validates the envelope without taking ownership of the front.
func frameFrontView(m message.Message, h codec.Header, limit uint32) ([]byte, error) {
	if limit == 0 {
		limit = wire.DefaultLimit
	}
	if uint64(len(m.Front))+uint64(len(m.Middle))+uint64(len(m.Data))+41 > uint64(limit) {
		return nil, wire.ErrLimit
	}
	if m.Type != h.Type || len(m.Middle) != 0 || len(m.Data) != 0 {
		return nil, message.ErrFrame
	}
	if m.Version != h.Version || m.CompatVersion != h.Compat {
		return nil, wire.ErrVersion
	}
	return m.Front, nil
}

// clientStruct bounds the child before reading any fields. Known layouts
// keep their canonical compat. Only a later layout can raise it.
func clientStruct(d *wire.Decoder, first, known, compat uint8) (uint8, *wire.Decoder) {
	v, c := d.U8(), d.U8()
	payload := d.Bytes()
	b := wire.NewDecoderLimit(payload, uint32(len(payload)))
	b.Fail(d.Err())
	if v < first || c < compat || c > known || v <= known && c != compat {
		b.Fail(wire.ErrVersion)
	}
	return v, b
}

// currentStruct keeps daemon input exact where missing state cannot be ignored.
func currentStruct(d *wire.Decoder, version, compat uint8) *wire.Decoder {
	v, c := d.U8(), d.U8()
	data := d.Bytes()
	body := wire.NewDecoderLimit(data, uint32(len(data)))
	body.Fail(d.Err())
	if v != version || c != compat {
		body.Fail(wire.ErrVersion)
	}
	return body
}

func decodeTime(d *wire.Decoder) cephmds.Time {
	return cephmds.Time{Seconds: d.U32(), Nanoseconds: d.U32()}
}

func DecodeFSMapUser(m message.Message, limit uint32) (decoded FSMapUser, decodeErr error) {
	defer codec.WrapDecode("FSMapUser", &decodeErr)
	var result FSMapUser
	raw, err := frameFront(m, codec.Header{Type: ceph.FSMapUserMessage, Version: 1, Compat: 1}, limit)
	if err != nil {
		return result, err
	}
	if limit == 0 {
		limit = wire.DefaultLimit
	}
	d := wire.NewDecoderLimit(raw, limit)
	result.Epoch = d.U32()
	result.RawMap = raw[len(raw)-d.Remaining():]
	bodyVersion, body := clientStruct(d, 1, 1, 1)
	innerEpoch := body.U32()
	result.LegacyClientFSCID = int32(body.U32())
	n := body.Count(14, MaxMapEntries)
	result.Filesystems = make([]cephmds.Filesystem, n)
	seen := make(map[int32]struct{}, n)
	for i := range result.Filesystems {
		entryVersion, entry := clientStruct(body, 1, 1, 1)
		fs := cephmds.Filesystem{ID: int32(entry.U32()), Name: entry.String()}
		if _, exists := seen[fs.ID]; exists {
			entry.Fail(ErrMap)
		}
		seen[fs.ID] = struct{}{}
		codec.End(body, entryVersion, 1, entry)
		result.Filesystems[i] = fs
	}
	if innerEpoch != result.Epoch {
		body.Fail(ErrMap)
	}
	codec.End(d, bodyVersion, 1, body)
	if err := d.Done(); err != nil {
		return FSMapUser{}, err
	}
	result.RawFront = raw
	return result, nil
}

// DecodeMDSMapMessage owns the full incoming front and nested raw map view.
// Epoch consistency is checked; session FSID matching and epoch policy belong
// to the receiving connection, not this standalone wire decoder.
func DecodeMDSMapMessage(m message.Message, limit uint32) (decoded MDSMapMessage, decodeErr error) {
	defer codec.WrapDecode("MDSMapMessage", &decodeErr)
	var result MDSMapMessage
	if err := codec.Compatible(m, 2, 2); err != nil {
		return result, err
	}
	raw, err := frameFront(m, codec.Header{Type: ceph.MDSMapMessage, Version: m.Version, Compat: m.CompatVersion}, limit)
	if err != nil {
		return result, err
	}
	if limit == 0 {
		limit = wire.DefaultLimit
	}
	d := wire.NewDecoderLimit(raw, limit)
	copy(result.FSID[:], d.Raw(16))
	result.Epoch = d.U32()
	mapBytes := d.Bytes()
	result.MapFSName = d.String()
	if err := codec.FinishFront(d, m.Version, 2); err != nil {
		return MDSMapMessage{}, err
	}
	result.Map, err = decodeMDSMap(mapBytes, limit)
	if err != nil {
		return MDSMapMessage{}, err
	}
	if result.Map.Epoch != result.Epoch {
		return MDSMapMessage{}, ErrMap
	}
	result.RawFront, result.RawMap = raw, mapBytes
	return result, nil
}

// DecodeMDSMap owns one raw MDSMap blob. Extensions 16 through 19 and the
// known prefix of later extensions are accepted. A
// field that an extension lacks keeps its zero value. It does not sanitize pool IDs, infer
// rank availability, normalize compatibility masks or apply map transitions.
func DecodeMDSMap(data []byte, limit uint32) (cephmds.MDSMap, error) {
	if limit == 0 {
		limit = wire.DefaultLimit
	}
	if uint64(len(data)) > uint64(limit) {
		return cephmds.MDSMap{}, wire.ErrLimit
	}
	return decodeMDSMap(bytes.Clone(data), limit)
}

func decodeMDSMap(data []byte, limit uint32) (cephmds.MDSMap, error) {
	var result cephmds.MDSMap
	d := wire.NewDecoderLimit(data, limit)
	bodyVersion, body := clientStruct(d, 5, 5, 4)
	result.Epoch = body.U32()
	result.Flags = body.U32()
	result.LastFailure = body.U32()
	result.Root = int32(body.U32())
	result.SessionTimeout = body.U32()
	result.SessionAutoclose = body.U32()
	result.MaxFileSize = body.U64()
	result.MaxMDS = int32(body.U32())
	// Map key + current info envelope and all mandatory empty collections.
	// Refuse impossible daemon counts before allocating the decoded table.
	n := body.Count(128, MaxMapEntries)
	result.Daemons = make([]cephmds.Daemon, n)
	var previousGID uint64
	for i := range result.Daemons {
		gid := body.U64()
		daemon := decodeDaemon(body)
		if daemon.GID != gid || i > 0 && gid <= previousGID {
			body.Fail(ErrMap)
		}
		previousGID = gid
		result.Daemons[i] = daemon
	}
	pools := body.Count(8, MaxMapEntries)
	result.DataPools = make([]int64, pools)
	for i := range result.DataPools {
		result.DataPools[i] = int64(body.U64())
	}
	result.CASPool = int64(body.U64())
	extension := body.U16()
	if extension < 16 {
		body.Fail(wire.ErrVersion)
	}
	result.Compat = decodeCompat(body)
	result.MetadataPool = int64(body.U64())
	result.Created = decodeTime(body)
	result.Modified = decodeTime(body)
	result.TableServer = int32(body.U32())
	result.In = decodeRankSet(body)
	n = body.Count(8, MaxMapEntries)
	result.Incarnations = make([]cephmds.RankIncarnation, n)
	for i := range result.Incarnations {
		entry := cephmds.RankIncarnation{Rank: int32(body.U32()), Incarnation: int32(body.U32())}
		if i > 0 && entry.Rank <= result.Incarnations[i-1].Rank {
			body.Fail(ErrMap)
		}
		result.Incarnations[i] = entry
	}
	n = body.Count(12, MaxMapEntries)
	result.Up = make([]cephmds.RankGID, n)
	for i := range result.Up {
		entry := cephmds.RankGID{Rank: int32(body.U32()), GID: body.U64()}
		if i > 0 && entry.Rank <= result.Up[i-1].Rank {
			body.Fail(ErrMap)
		}
		result.Up[i] = entry
	}
	result.Failed = decodeRankSet(body)
	result.Stopped = decodeRankSet(body)
	result.LastFailureOSDEpoch = body.U32()
	result.EverAllowedFeatures = body.U8()
	result.ExplicitlyAllowedFeatures = body.U8()
	result.InlineDataEnabled = body.Bool()
	result.Enabled = body.Bool()
	result.Name = body.String()
	result.Damaged = decodeRankSet(body)
	result.Balancer = body.String()
	result.StandbyCountWanted = int32(body.U32())
	result.OldMaxMDS = int32(body.U32())
	result.RetiredMinimumClientRelease = body.U8()
	featureBytes := body.U32()
	if featureBytes > MaxClientFeatureBytes || featureBytes%8 != 0 {
		body.Fail(wire.ErrLimit)
	}
	result.RequiredClientFeatures = body.Raw(featureBytes)
	// Reef v18.2.2 src/mds/MDSMap.cc MDSMap::encode ends after the mask.
	if extension >= 17 {
		result.BalanceRankMask = body.String()
	}
	if extension >= 18 {
		result.MaxXattrSize = body.U64()
	}
	if extension >= 19 {
		result.QuiesceLeader = body.U64()
		n = body.Count(8, MaxMapEntries)
		result.QuiesceMembers = make([]uint64, n)
		seen := make(map[uint64]struct{}, n)
		for i := range result.QuiesceMembers {
			gid := body.U64()
			if _, exists := seen[gid]; exists {
				body.Fail(ErrMap)
			}
			seen[gid] = struct{}{}
			result.QuiesceMembers[i] = gid
		}
	}
	if extension > 19 {
		d.Fail(body.Err())
	} else {
		codec.End(d, bodyVersion, 5, body)
	}
	if err := d.Done(); err != nil {
		return cephmds.MDSMap{}, err
	}
	return result, nil
}

func decodeDaemon(d *wire.Decoder) cephmds.Daemon {
	bodyVersion, body := clientStruct(d, 10, 10, 4)
	result := cephmds.Daemon{GID: body.U64(), Name: body.String(), Rank: int32(body.U32()), Incarnation: int32(body.U32()), State: int32(body.U32()), StateSequence: body.U64()}
	result.Addresses = codec.DecodeAddresses(body)
	result.LaggySince = decodeTime(body)
	result.StandbyForRank = int32(body.U32())
	result.StandbyForName = body.String()
	result.ExportTargets = decodeRankSet(body)
	result.MDSFeatures = body.U64()
	result.JoinFSCID = int32(body.U32())
	result.StandbyReplay = body.Bool()
	result.Flags = body.U64()
	result.Compat = decodeCompat(body)
	codec.End(d, bodyVersion, 10, body)
	return result
}

func decodeRankSet(d *wire.Decoder) []int32 {
	n := d.Count(4, MaxMapEntries)
	ranks := make([]int32, n)
	for i := range ranks {
		rank := int32(d.U32())
		if i > 0 && rank <= ranks[i-1] {
			d.Fail(ErrMap)
		}
		ranks[i] = rank
	}
	return ranks
}
func decodeCompat(d *wire.Decoder) cephmds.CompatSet {
	return cephmds.CompatSet{Compatible: decodeFeatureSet(d), ReadOnlyCompatible: decodeFeatureSet(d), Incompatible: decodeFeatureSet(d)}
}
func decodeFeatureSet(d *wire.Decoder) cephmds.FeatureSet {
	result := cephmds.FeatureSet{Mask: d.U64()}
	n := d.Count(12, MaxFeatureNames)
	result.Names = make([]cephmds.NamedFeature, n)
	for i := range result.Names {
		entry := cephmds.NamedFeature{ID: d.U64(), Name: d.String()}
		if i > 0 && entry.ID <= result.Names[i-1].ID {
			d.Fail(ErrMap)
		}
		result.Names[i] = entry
	}
	return result
}
