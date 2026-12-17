package mon

import (
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// DecodeLog decodes a bounded Tentacle MLog front. Our negotiated
// SERVER_NAUTILUS feature selects LogEntry v5; older entry layouts are not
// implemented. Newer compatible envelopes may append fields. A batch contains
// at most 65536 entries; malformed input returns no partially decoded entries.
func DecodeLog(m message.Message, limit uint32) (batch cephmon.LogBatch, err error) {
	limit = codec.Limit(limit)
	defer func() {
		if err != nil {
			batch = cephmon.LogBatch{}
			err = fmt.Errorf("%w: invalid MON log: %w", message.ErrFrame, err)
		}
	}()
	if m.Type != ceph.LogMessage {
		return batch, message.ErrFrame
	}
	if m.CompatVersion > 1 {
		return batch, wire.ErrVersion
	}
	d := wire.NewDecoderLimit(m.Front, limit)
	batch.Version = d.U64()
	d.U16() // Deprecated session monitor.
	d.U64() // Deprecated session monitor transaction.
	copy(batch.FSID[:], d.Raw(16))
	// An empty v5 entry occupies 54 bytes including its versioned envelope.
	// Validate both count and remaining bytes before allocating the entry list.
	n := d.Count(54, 65536)
	batch.Entries = make([]cephmon.LogEntry, 0, n)
	for i := 0; i < n && d.Err() == nil; i++ {
		version, p := d.Struct(5)
		if version < 5 {
			p.Fail(wire.ErrVersion)
		}
		entry := cephmon.LogEntry{
			NameType: p.U32(), NameID: p.String(),
			RankType: p.U8(), RankNumber: int64(p.U64()),
		}
		// An entry without addresses, like an empty batch, decodes as nil.
		if entry.Addresses = codec.DecodeAddresses(p); len(entry.Addresses) == 0 {
			entry.Addresses = nil
		}
		entry.Stamp.Seconds, entry.Stamp.Nanoseconds = p.U32(), p.U32()
		entry.Sequence = p.U64()
		entry.Priority = p.U16()
		entry.Message, entry.Channel = p.String(), p.String()
		if p.Err() != nil {
			d.Fail(p.Err())
			break
		}
		// Ceph's versioned envelope permits appended fields; the parent has
		// already consumed its exact length, so they cannot swallow a sibling.
		batch.Entries = append(batch.Entries, entry)
	}
	if len(batch.Entries) == 0 {
		batch.Entries = nil
	}
	err = d.Done()
	return batch, err
}
