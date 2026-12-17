package mds

import (
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"maps"
	"slices"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// MDS daemon-role control messages between an MDS and its MON (part 1 of the
// daemon/mds contract). Independently written from the pinned Ceph
// v20.2.4 sources (LGPL-2.1; no code copied): messages/MMDSBeacon.h,
// messages/MMDSLoadTargets.h, messages/MRemoveSnaps.h,
// messages/PaxosServiceMessage.h, include/CompatSet.h and msg/Message.cc,
// whose canonical encode turns a zero compat version into the head version,
// so the PaxosServiceMessage classes that default to 1/0 are 1/1 on the wire.
//
// Every message here is a PaxosServiceMessage: its front starts with the
// version (u64), deprecated_session_mon (s16, always -1) and
// deprecated_session_mon_tid (u64, always 0). The encoders write the pinned
// head version and the decoders admit only it; content the pinned encoder
// could not have written is refused with ErrDaemonControlContent before
// anything is sent, and on receipt with ErrMap.

// Fixed fields of MMDSBeacon::encode_payload: standby_for_rank is
// MDS_RANK_NONE, standby_for_name empty, standby_for_fscid
// FS_CLUSTER_ID_NONE and standby_replay false in every pinned encoding.
const (
	beaconVersion, beaconCompat uint16 = 8, 6
	// beaconPriority is CEPH_MSG_PRIO_HIGH, which the MMDSBeacon
	// constructors set.
	beaconPriority uint16 = 196
	rankNone       uint32 = 0xffffffff // MDS_RANK_NONE, -1 as mds_rank_t
	fsClusterNone  uint32 = 0xffffffff // FS_CLUSTER_ID_NONE, -1 as fs_cluster_id_t
	// MaxHealthMetrics bounds the health metrics of one beacon, and
	// MaxSnapEntries the pools and snapshot IDs of one MRemoveSnaps.
	MaxHealthMetrics uint32 = 1024
	MaxSnapEntries   uint32 = 1 << 16
)

func encodePaxos(e *wire.Encoder, version uint64) {
	e.U64(version)
	e.U16(0xffff)
	e.U64(0)
}

func decodePaxos(d *wire.Decoder) uint64 {
	version := d.U64()
	if d.U16() != 0xffff || d.U64() != 0 {
		d.Fail(ErrMap)
	}
	return version
}

func encodeStringMap(e *wire.Encoder, m map[string]string) {
	e.U32(uint32(len(m)))
	for _, k := range slices.Sorted(maps.Keys(m)) {
		e.String(k)
		e.String(m[k])
	}
}

func decodeStringMap(d *wire.Decoder) map[string]string {
	n := d.Count(8, MaxMapEntries)
	out := make(map[string]string, n)
	previous := ""
	for i := range n {
		k, v := d.String(), d.String()
		if i > 0 && k <= previous {
			d.Fail(ErrMap)
		}
		previous = k
		out[k] = v
	}
	return out
}

func checkStringMap(m map[string]string) error {
	if uint32(len(m)) > MaxMapEntries {
		return fmt.Errorf("%w: map of %d entries", cephmds.ErrDaemonControlContent, len(m))
	}
	return nil
}

func encodeFeatureSet(e *wire.Encoder, f cephmds.FeatureSet) {
	e.U64(f.Mask)
	e.U32(uint32(len(f.Names)))
	for _, n := range f.Names {
		e.U64(n.ID)
		e.String(n.Name)
	}
}

// checkFeatureSet refuses a set the pinned encoder could not write: a mask
// with its lowest bit set (CompatSet::FeatureSet::encode clears it) or names
// that are not strictly ascending by ID (a std::map).
func checkFeatureSet(f cephmds.FeatureSet) error {
	if f.Mask&1 != 0 || uint32(len(f.Names)) > MaxFeatureNames {
		return fmt.Errorf("%w: compat feature set mask or size", cephmds.ErrDaemonControlContent)
	}
	for i := 1; i < len(f.Names); i++ {
		if f.Names[i].ID <= f.Names[i-1].ID {
			return fmt.Errorf("%w: compat feature names out of order", cephmds.ErrDaemonControlContent)
		}
	}
	return nil
}

// checkBeacon applies the content rules of EncodeBeacon.
func checkBeacon(b cephmds.Beacon) error {
	for _, f := range []cephmds.FeatureSet{b.Compat.Compatible, b.Compat.ReadOnlyCompatible, b.Compat.Incompatible} {
		if err := checkFeatureSet(f); err != nil {
			return err
		}
	}
	if uint32(len(b.Health)) > MaxHealthMetrics {
		return fmt.Errorf("%w: %d health metrics", cephmds.ErrDaemonControlContent, len(b.Health))
	}
	for _, h := range b.Health {
		if h.Type == 0 || h.Severity > cephmds.HealthOK {
			return fmt.Errorf("%w: health metric type %d severity %d", cephmds.ErrDaemonControlContent, h.Type, h.Severity)
		}
		if err := checkStringMap(h.Metadata); err != nil {
			return err
		}
	}
	if b.State != cephmds.StateBoot && len(b.SysInfo) != 0 {
		return fmt.Errorf("%w: sys_info outside the boot state", cephmds.ErrDaemonControlContent)
	}
	return checkStringMap(b.SysInfo)
}

// EncodeBeacon builds MMDSBeacon 8/6 from b as MMDSBeacon::encode_payload
// writes it. Every field is the caller's and is carried unchanged; the
// standby fields are the pinned constants.
func EncodeBeacon(b cephmds.Beacon, limit uint32) (message.Message, error) {
	if err := checkBeacon(b); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	encodePaxos(&e, uint64(b.LastEpochSeen))
	e.Raw(b.FSID[:])
	e.U64(b.GlobalID)
	e.U32(uint32(b.State))
	e.U64(b.Seq)
	e.String(b.Name)
	e.U32(rankNone)
	e.String("")
	for _, f := range []cephmds.FeatureSet{b.Compat.Compatible, b.Compat.ReadOnlyCompatible, b.Compat.Incompatible} {
		encodeFeatureSet(&e, f)
	}
	health := wire.Encoder{}
	health.U32(uint32(len(b.Health)))
	for _, h := range b.Health {
		metric := wire.Encoder{}
		metric.U16(h.Type)
		metric.U8(h.Severity)
		metric.String(h.Message)
		encodeStringMap(&metric, h.Metadata)
		health.Struct(1, 1, metric.Data)
	}
	e.Struct(1, 1, health.Data)
	if b.State == cephmds.StateBoot {
		encodeStringMap(&e, b.SysInfo)
	}
	e.U64(b.MDSFeatures)
	e.U32(fsClusterNone)
	e.U8(0)
	e.String(b.FS)
	if err := fitsLimit(e.Data, limit); err != nil {
		return message.Message{}, err
	}
	return message.Message{Type: ceph.MDSBeaconMessage, Version: beaconVersion, CompatVersion: beaconCompat, Priority: beaconPriority, Front: e.Data}, nil
}

// fitsLimit refuses a front that, framed, would exceed the frame limit
// (zero selects wire.DefaultLimit), as frameFront refuses it on receipt.
func fitsLimit(front []byte, limit uint32) error {
	if limit == 0 {
		limit = wire.DefaultLimit
	}
	if uint64(len(front))+41 > uint64(limit) {
		return fmt.Errorf("%w: %w", cephmds.ErrDaemonControlContent, wire.ErrLimit)
	}
	return nil
}

// controlFront checks the envelope of a received control message: its type,
// the one admitted header, no middle or data segment, and the frame limit.
func controlFront(m message.Message, h codec.Header, limit uint32) (*wire.Decoder, error) {
	raw, err := frameFront(m, h, limit)
	if err != nil {
		return nil, err
	}
	if limit == 0 {
		limit = wire.DefaultLimit
	}
	return wire.NewDecoderLimit(raw, limit), nil
}

// DecodeBeacon reads an MMDSBeacon 8/6, the form a MON reply takes. The
// standby fields must hold the pinned constants, the epoch fit an epoch_t,
// and each health metric be a 1/1 structure with a type other than
// MDS_HEALTH_NULL.
func DecodeBeacon(m message.Message, limit uint32) (decoded cephmds.Beacon, decodeErr error) {
	defer codec.WrapDecode("Beacon", &decodeErr)
	d, err := controlFront(m, codec.Header{Type: ceph.MDSBeaconMessage, Version: beaconVersion, Compat: beaconCompat}, limit)
	if err != nil {
		return cephmds.Beacon{}, err
	}
	var b cephmds.Beacon
	version := decodePaxos(d)
	if version > 0xffffffff {
		d.Fail(ErrMap)
	}
	b.LastEpochSeen = uint32(version)
	copy(b.FSID[:], d.Raw(16))
	b.GlobalID = d.U64()
	b.State = int32(d.U32())
	b.Seq = d.U64()
	b.Name = d.String()
	if d.U32() != rankNone || d.String() != "" {
		d.Fail(ErrMap)
	}
	b.Compat = decodeCompat(d)
	health := currentStruct(d, 1, 1)
	n := health.Count(6, MaxHealthMetrics)
	for range n {
		metric := currentStruct(health, 1, 1)
		h := cephmds.HealthMetric{Type: metric.U16(), Severity: metric.U8(), Message: metric.String(), Metadata: decodeStringMap(metric)}
		if h.Type == 0 || h.Severity > cephmds.HealthOK {
			metric.Fail(ErrMap)
		}
		health.Fail(metric.Done())
		b.Health = append(b.Health, h)
	}
	d.Fail(health.Done())
	if b.State == cephmds.StateBoot {
		b.SysInfo = decodeStringMap(d)
	}
	b.MDSFeatures = d.U64()
	if d.U32() != fsClusterNone || d.U8() != 0 {
		d.Fail(ErrMap)
	}
	b.FS = d.String()
	if err := d.Done(); err != nil {
		return cephmds.Beacon{}, err
	}
	return b, nil
}

// EncodeLoadTargets builds MMDSLoadTargets 1/1 with version 0.
func EncodeLoadTargets(t cephmds.LoadTargets, limit uint32) (message.Message, error) {
	if uint32(len(t.Targets)) > MaxMapEntries {
		return message.Message{}, fmt.Errorf("%w: %d load targets", cephmds.ErrDaemonControlContent, len(t.Targets))
	}
	for i := 1; i < len(t.Targets); i++ {
		if t.Targets[i] <= t.Targets[i-1] {
			return message.Message{}, fmt.Errorf("%w: load targets out of order or repeated", cephmds.ErrDaemonControlContent)
		}
	}
	e := wire.Encoder{}
	encodePaxos(&e, 0)
	e.U64(t.GlobalID)
	e.U32(uint32(len(t.Targets)))
	for _, rank := range t.Targets {
		e.U32(uint32(rank))
	}
	if err := fitsLimit(e.Data, limit); err != nil {
		return message.Message{}, err
	}
	return message.Message{Type: ceph.MDSLoadTargetsMessage, Version: 1, CompatVersion: 1, Priority: 127, Front: e.Data}, nil
}

// EncodeRemoveSnaps builds MRemoveSnaps 1/1 with version 0.
func EncodeRemoveSnaps(r cephmds.RemoveSnaps, limit uint32) (message.Message, error) {
	total := uint64(len(r.Snaps))
	for _, snaps := range r.Snaps {
		total += uint64(len(snaps))
	}
	if uint32(len(r.Snaps)) > MaxSnapEntries || total > uint64(MaxSnapEntries) {
		return message.Message{}, fmt.Errorf("%w: %d snapshot entries", cephmds.ErrDaemonControlContent, total)
	}
	e := wire.Encoder{}
	encodePaxos(&e, 0)
	e.U32(uint32(len(r.Snaps)))
	for _, pool := range slices.Sorted(maps.Keys(r.Snaps)) {
		e.U32(uint32(pool))
		e.U32(uint32(len(r.Snaps[pool])))
		for _, snap := range r.Snaps[pool] {
			e.U64(snap)
		}
	}
	if err := fitsLimit(e.Data, limit); err != nil {
		return message.Message{}, err
	}
	return message.Message{Type: ceph.RemoveSnapsMessage, Version: 1, CompatVersion: 1, Priority: 127, Front: e.Data}, nil
}

// DecodeRemoveSnaps reads an MRemoveSnaps 1/1: pools strictly ascending, as
// a std::map encodes them. The answering MON copies the request's map.
func DecodeRemoveSnaps(m message.Message, limit uint32) (snaps cephmds.RemoveSnaps, version uint64, decodeErr error) {
	defer codec.WrapDecode("RemoveSnaps", &decodeErr)
	d, err := controlFront(m, codec.Header{Type: ceph.RemoveSnapsMessage, Version: 1, Compat: 1}, limit)
	if err != nil {
		return cephmds.RemoveSnaps{}, 0, err
	}
	version = decodePaxos(d)
	n := d.Count(8, MaxSnapEntries)
	r := cephmds.RemoveSnaps{Snaps: make(map[int32][]uint64, n)}
	var previous int32
	for i := range n {
		pool := int32(d.U32())
		if i > 0 && pool <= previous {
			d.Fail(ErrMap)
		}
		previous = pool
		count := d.Count(8, MaxSnapEntries)
		snaps := make([]uint64, count)
		for j := range snaps {
			snaps[j] = d.U64()
		}
		r.Snaps[pool] = snaps
	}
	if err := d.Done(); err != nil {
		return cephmds.RemoveSnaps{}, 0, err
	}
	return r, version, nil
}
