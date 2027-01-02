package osd

import (
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	c "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// A push, pull or range completion can advance a recovery cursor. Keep
// progress, extent and range layouts exact. Forward ObjectRecoveryInfo
// only in the understood shapes because a receiver must act on its state.

// Wire layout determined from Ceph v20.2.4 src/messages/MOSDPG{Pull,
// Push,PushReply,Scan,Backfill}.h and src/osd/osd_types.cc.
var (
	pullHeader      = codec.Header{Type: ceph.OSDPGPullMessage, Version: 3, Compat: 2}
	pushHeader      = codec.Header{Type: ceph.OSDPGPushMessage, Version: 4, Compat: 2}
	pushReplyHeader = codec.Header{Type: ceph.OSDPGPushReplyMessage, Version: 3, Compat: 2}
	scanHeader      = codec.Header{Type: ceph.OSDPGScanMessage, Version: 2, Compat: 2, Data: true}
	backfillHeader  = codec.Header{Type: ceph.OSDPGBackfillMessage, Version: 3, Compat: 3}
)

func readProgress(d *wire.Decoder) c.RecoveryProgress {
	p := exactStructure(d, 1, 1)
	v := c.RecoveryProgress{First: p.Bool(), DataComplete: p.Bool(), DataTo: p.U64(), OmapTo: p.String(), OmapComplete: p.Bool()}
	exactEnd(d, p)
	return v
}
func writeProgress(e *wire.Encoder, v c.RecoveryProgress) {
	encodeStructure(e, 1, 1, func(p *wire.Encoder) {
		encodeBool(p, v.First)
		encodeBool(p, v.DataComplete)
		p.U64(v.DataTo)
		p.String(v.OmapTo)
		encodeBool(p, v.OmapComplete)
	})
}

// recoveryInfo accepts ObjectRecoveryInfo 3/1 and the 4/1 that a v21.2.2 OSD
// sends to every peer, with num_omap_keys (u64) after the fields of version 3
// (src/osd/osd_types.cc).
func recoveryInfo(d *wire.Decoder) []byte {
	b := codec.RawStructure(d, 4)
	if len(b) >= 2 && (b[0] != 3 && b[0] != 4 || b[1] != 1) {
		d.Fail(fmt.Errorf("%w: ObjectRecoveryInfo %d/%d, admitted 3/1 or 4/1", wire.ErrVersion, b[0], b[1]))
	}
	return b
}

func readBatch[T any](m message.Message, h codec.Header, limit uint32, b *c.RecoveryBatch, read func(*wire.Decoder) T, repair *bool) ([]T, error) {
	d, err := osdPeerDecoder(m, h, limit)
	if err != nil {
		return nil, err
	}
	b.PG.PG = DecodePGID(d)
	b.MapEpoch = d.U32()
	count := d.U32()
	if h == pushHeader && count > maxPushCount {
		return nil, fmt.Errorf("%w: %w", wire.ErrLimit, c.ErrRecoveryPushCount)
	}
	if count > maxOSDPeerEntries || uint64(count)*45 > uint64(d.Remaining()) {
		return nil, wire.ErrLimit
	}
	n := int(count)
	var ops []T
	for range n {
		p := exactStructure(d, 1, 1)
		v := read(p)
		exactEnd(d, p)
		if d.Err() != nil {
			return nil, d.Err()
		}
		ops = append(ops, v)
	}
	b.Cost = d.U64()
	b.PG.Shard = int8(d.U8())
	b.From = decodeExactPGShard(d)
	b.MinEpoch = d.U32()
	if repair != nil {
		*repair = d.Bool()
	}
	return ops, d.Done()
}

const maxPushCount = 1 << 16

type pushLimits struct{ omap, attrs int }

func (l *pushLimits) addOmap(n int) error {
	if n > maxOSDPeerEntries-l.omap {
		return fmt.Errorf("%w: %w", wire.ErrLimit, c.ErrRecoveryOmapCount)
	}
	l.omap += n
	return nil
}
func (l *pushLimits) addAttribute(k, v int) error {
	n := 8 + uint64(k) + uint64(v)
	if n > uint64((16<<20)-l.attrs) {
		return fmt.Errorf("%w: %w", wire.ErrLimit, c.ErrRecoveryAttributes)
	}
	l.attrs += int(n)
	return nil
}
func (l *pushLimits) readEntries(d *wire.Decoder, attributes bool) []c.RecoveryEntry {
	var out []c.RecoveryEntry
	count := d.U32()
	if !attributes && count > uint32(maxOSDPeerEntries-l.omap) {
		d.Fail(fmt.Errorf("%w: %w", wire.ErrLimit, c.ErrRecoveryOmapCount))
		return nil
	}
	if count > maxOSDPeerEntries || uint64(count)*8 > uint64(d.Remaining()) {
		d.Fail(wire.ErrLimit)
		return nil
	}
	if !attributes {
		l.omap += int(count)
	}
	for range count {
		k := d.Bytes()
		v := d.Bytes()
		if d.Err() != nil {
			break
		}
		if attributes {
			if err := l.addAttribute(len(k), len(v)); err != nil {
				d.Fail(err)
				break
			}
		}
		out = append(out, c.RecoveryEntry{Key: string(k), Value: v})
	}
	return out
}

func validExtents(v c.RecoveryPush) bool {
	left := uint64(len(v.Data))
	var end uint64
	for _, x := range v.Included {
		if x.Length == 0 || x.Length > left || x.Offset < end || x.Offset+x.Length < x.Offset {
			return false
		}
		end = x.Offset + x.Length
		left -= x.Length
	}
	return left == 0
}

func (l *pushLimits) readPush(p *wire.Decoder) c.RecoveryPush {
	v := c.RecoveryPush{Object: decodeHObject(p), Version: DecodeEVersion(p), Data: p.Bytes()}
	for range p.Count(16, maxOSDPeerEntries) {
		v.Included = append(v.Included, c.RecoveryExtent{Offset: p.U64(), Length: p.U64()})
	}
	if !validExtents(v) {
		p.Fail(message.ErrFrame)
	}
	v.OmapHeader = p.Bytes()
	v.Omap = l.readEntries(p, false)
	v.Attributes = l.readEntries(p, true)
	v.Info = recoveryInfo(p)
	v.After = readProgress(p)
	v.Before = readProgress(p)
	return v
}

// DecodeOSDPGPush reads MOSDPGPush 4/2 and returns a zero value on failure.
func DecodeOSDPGPush(m message.Message, l uint32) (v c.OSDPGPush, err error) {
	defer codec.AbortDecode("MOSDPGPush", &v, &err)
	var limits pushLimits
	v.Pushes, err = readBatch(m, pushHeader, l, &v.RecoveryBatch, limits.readPush, &v.Repair)
	return
}

// DecodeOSDPGPull reads MOSDPGPull 3/2 and returns a zero value on failure.
func DecodeOSDPGPull(m message.Message, l uint32) (v c.OSDPGPull, err error) {
	defer codec.AbortDecode("MOSDPGPull", &v, &err)
	v.Pulls, err = readBatch(m, pullHeader, l, &v.RecoveryBatch, func(p *wire.Decoder) c.RecoveryPull {
		return c.RecoveryPull{Object: decodeHObject(p), Info: recoveryInfo(p), Progress: readProgress(p)}
	}, nil)
	return
}

// DecodeOSDPGPushReply reads MOSDPGPushReply 3/2 and returns a zero value on failure.
func DecodeOSDPGPushReply(m message.Message, l uint32) (v c.OSDPGPushReply, err error) {
	defer codec.AbortDecode("MOSDPGPushReply", &v, &err)
	v.Objects, err = readBatch(m, pushReplyHeader, l, &v.RecoveryBatch, decodeHObject, nil)
	return
}

// Account for each variable field before constructing any operation.
type recoveryBudget struct {
	remaining uint64
	err       error
}

func (b *recoveryBudget) take(n int) {
	if uint64(n) > b.remaining {
		b.err = wire.ErrLimit
		return
	}
	b.remaining -= uint64(n)
}

// info admits only ObjectRecoveryInfo 3/1 for sending. Both releases read it.
func (b *recoveryBudget) info(raw []byte) {
	b.take(len(raw))
	if b.err == nil && (len(raw) < 6 || raw[0] != 3 || raw[1] != 1 || !codec.CheckRawStructure(raw, 3)) {
		b.err = c.ErrOSDPeerContent
	}
}

func writeBatch[T any](h codec.Header, l uint32, b c.RecoveryBatch, ops []T, check func(*recoveryBudget, T), write func(*wire.Encoder, T), repair *bool) (message.Message, error) {
	budget := recoveryBudget{remaining: uint64(codec.Limit(l))}
	budget.take(message.HeaderSize + 17 + 4 + 4 + 8 + 1 + 11 + 4)
	if repair != nil {
		budget.take(1)
	}
	if len(ops) > maxOSDPeerEntries {
		return message.Message{}, wire.ErrLimit
	}
	for _, op := range ops {
		budget.take(6)
		check(&budget, op)
		if budget.err != nil {
			return message.Message{}, budget.err
		}
	}
	e := new(wire.Encoder)
	EncodePGID(e, b.PG.PG)
	e.U32(b.MapEpoch)
	e.U32(uint32(len(ops)))
	for _, op := range ops {
		encodeStructure(e, 1, 1, func(p *wire.Encoder) { write(p, op) })
	}
	e.U64(b.Cost)
	e.U8(uint8(b.PG.Shard))
	encodePGShard(e, b.From)
	e.U32(b.MinEpoch)
	if repair != nil {
		encodeBool(e, *repair)
	}
	return osdPeerMessage(h, osdPeerPriorityDefault, 0, e, nil, nil, l)
}

func (limits *pushLimits) checkPush(b *recoveryBudget, v c.RecoveryPush) {
	if err := limits.addOmap(len(v.Omap)); err != nil {
		b.err = err
		return
	}
	if len(v.Attributes) > maxOSDPeerEntries {
		b.err = wire.ErrLimit
		return
	}
	for _, entry := range v.Attributes {
		if err := limits.addAttribute(len(entry.Key), len(entry.Value)); err != nil {
			b.err = err
			return
		}
	}
	b.take(hobjectWireSize(v.Object) + 12 + 20 + 42)
	b.take(len(v.Data))
	b.take(len(v.OmapHeader))
	b.take(len(v.Before.OmapTo))
	b.take(len(v.After.OmapTo))
	b.info(v.Info)
	if len(v.Included) > maxOSDPeerEntries {
		b.err = wire.ErrLimit
		return
	}
	b.take(16 * len(v.Included))
	if b.err != nil {
		return
	}
	if !validExtents(v) {
		b.err = c.ErrOSDPeerContent
		return
	}
	for _, entries := range [][]c.RecoveryEntry{v.Omap, v.Attributes} {
		if len(entries) > maxOSDPeerEntries {
			b.err = wire.ErrLimit
			return
		}
		for _, entry := range entries {
			b.take(8)
			b.take(len(entry.Key))
			b.take(len(entry.Value))
			if b.err != nil {
				return
			}
		}
	}
}
func writePush(p *wire.Encoder, v c.RecoveryPush) {
	encodeHObject(p, v.Object)
	encodeEVersion(p, v.Version)
	p.Bytes(v.Data)
	p.U32(uint32(len(v.Included)))
	for _, x := range v.Included {
		p.U64(x.Offset)
		p.U64(x.Length)
	}
	p.Bytes(v.OmapHeader)
	for _, entries := range [][]c.RecoveryEntry{v.Omap, v.Attributes} {
		p.U32(uint32(len(entries)))
		for _, entry := range entries {
			p.String(entry.Key)
			p.Bytes(entry.Value)
		}
	}
	p.Raw(v.Info)
	writeProgress(p, v.After)
	writeProgress(p, v.Before)
}

// EncodeOSDPGPush writes MOSDPGPush 4/2 within the frame limit.
func EncodeOSDPGPush(v c.OSDPGPush, l uint32) (message.Message, error) {
	if len(v.Pushes) > maxPushCount {
		return message.Message{}, fmt.Errorf("%w: %w", wire.ErrLimit, c.ErrRecoveryPushCount)
	}
	var limits pushLimits
	return writeBatch(pushHeader, l, v.RecoveryBatch, v.Pushes, limits.checkPush, writePush, &v.Repair)
}

// EncodeOSDPGPull writes MOSDPGPull 3/2 within the frame limit.
func EncodeOSDPGPull(v c.OSDPGPull, l uint32) (message.Message, error) {
	return writeBatch(pullHeader, l, v.RecoveryBatch, v.Pulls, func(b *recoveryBudget, x c.RecoveryPull) {
		b.take(hobjectWireSize(x.Object) + 21)
		b.take(len(x.Progress.OmapTo))
		b.info(x.Info)
	}, writePull, nil)
}
func writePull(p *wire.Encoder, x c.RecoveryPull) {
	encodeHObject(p, x.Object)
	p.Raw(x.Info)
	writeProgress(p, x.Progress)
}

// EncodeOSDPGPushReply writes MOSDPGPushReply 3/2 within the frame limit.
func EncodeOSDPGPushReply(v c.OSDPGPushReply, l uint32) (message.Message, error) {
	return writeBatch(pushReplyHeader, l, v.RecoveryBatch, v.Objects, func(b *recoveryBudget, x c.HObject) { b.take(hobjectWireSize(x)) }, encodeHObject, nil)
}

func rangePrefix(op, epoch, query uint32, pg c.SPGID) *wire.Encoder {
	e := new(wire.Encoder)
	e.U32(op)
	e.U32(epoch)
	e.U32(query)
	EncodePGID(e, pg.PG)
	return e
}

// EncodeOSDPGScan writes MOSDPGScan 2/2 within the frame limit.
func EncodeOSDPGScan(v c.OSDPGScan, l uint32) (message.Message, error) {
	if v.Op != 2 && (v.Op != 1 || len(v.Digest) != 0) {
		return message.Message{}, c.ErrOSDPeerContent
	}
	if err := osdPeerBound(l, hobjectWireSize(v.Begin), hobjectWireSize(v.End), len(v.Digest)); err != nil {
		return message.Message{}, err
	}
	e := rangePrefix(v.Op, v.MapEpoch, v.QueryEpoch, v.PG)
	encodeHObject(e, v.Begin)
	encodeHObject(e, v.End)
	encodePGShard(e, v.From)
	e.U8(uint8(v.PG.Shard))
	return osdPeerMessage(scanHeader, osdPeerPriorityDefault, 0, e, nil, v.Digest, l)
}

// DecodeOSDPGScan reads MOSDPGScan 2/2 and returns a zero value on failure.
func DecodeOSDPGScan(m message.Message, l uint32) (v c.OSDPGScan, err error) {
	defer codec.AbortDecode("MOSDPGScan", &v, &err)
	d, err := osdPeerDecoder(m, scanHeader, l)
	if err != nil {
		return v, err
	}
	v.Op = d.U32()
	v.MapEpoch = d.U32()
	v.QueryEpoch = d.U32()
	v.PG.PG = DecodePGID(d)
	v.Begin = decodeHObject(d)
	v.End = decodeHObject(d)
	v.From = decodeExactPGShard(d)
	v.PG.Shard = int8(d.U8())
	v.Digest = m.Data
	if v.Op != 2 && (v.Op != 1 || len(v.Digest) != 0) {
		d.Fail(message.ErrFrame)
	}
	return v, d.Done()
}

// EncodeOSDPGBackfill writes MOSDPGBackfill 3/3 within the frame limit.
func EncodeOSDPGBackfill(v c.OSDPGBackfill, l uint32) (message.Message, error) {
	if err := osdPeerBound(l, hobjectWireSize(v.Last), len(v.LegacyStats), len(v.Stats)); err != nil {
		return message.Message{}, err
	}
	if v.Op < 2 || v.Op > 4 || !codec.CheckRawStructure(v.LegacyStats, 2) || !codec.CheckRawStructure(v.Stats, 30) {
		return message.Message{}, c.ErrOSDPeerContent
	}
	e := rangePrefix(v.Op, v.MapEpoch, v.QueryEpoch, v.PG)
	encodeHObject(e, v.Last)
	e.Raw(v.LegacyStats)
	e.Raw(v.Stats)
	e.U8(uint8(v.PG.Shard))
	return osdPeerMessage(backfillHeader, osdPeerPriorityDefault, 0, e, nil, nil, l)
}

// DecodeOSDPGBackfill reads MOSDPGBackfill 3/3 and returns a zero value on failure.
func DecodeOSDPGBackfill(m message.Message, l uint32) (v c.OSDPGBackfill, err error) {
	defer codec.AbortDecode("MOSDPGBackfill", &v, &err)
	d, err := osdPeerDecoder(m, backfillHeader, l)
	if err != nil {
		return v, err
	}
	v.Op = d.U32()
	v.MapEpoch = d.U32()
	v.QueryEpoch = d.U32()
	v.PG.PG = DecodePGID(d)
	v.Last = decodeHObject(d)
	v.LegacyStats = codec.RawStructure(d, 2)
	v.Stats = codec.RawStructure(d, 30)
	v.PG.Shard = int8(d.U8())
	if v.Op < 2 || v.Op > 4 {
		d.Fail(message.ErrFrame)
	}
	return v, d.Done()
}
