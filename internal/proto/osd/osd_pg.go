package osd

import (
	"cmp"
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// PGID is a pg_t: pool and placement seed.
type PGID struct {
	Pool uint64
	Seed uint32
}

// EVersion is an eversion_t: version and epoch.
type EVersion struct {
	Version uint64
	Epoch   uint32
}

// PGShard is a pg_shard_t: OSD and shard (-1 for a replicated PG).
type PGShard struct {
	OSD   int32
	Shard int8
}

// SnapInterval is one interval_set<snapid_t> entry: start and length.
type SnapInterval struct{ Start, Length uint64 }

func DecodePGID(d *wire.Decoder) PGID {
	if v := d.U8(); d.Err() == nil && v != 1 {
		d.Fail(fmt.Errorf("%w: pg_t version %d", wire.ErrVersion, v))
	}
	pg := PGID{Pool: d.U64(), Seed: d.U32()}
	d.U32() // the removed "preferred" field, always -1
	return pg
}

func DecodeEVersion(d *wire.Decoder) EVersion { return EVersion{Version: d.U64(), Epoch: d.U32()} }

func EncodePGID(e *wire.Encoder, pg PGID) { e.U8(1); e.U64(pg.Pool); e.U32(pg.Seed); e.U32(0xffffffff) }

func ComparePGID(a, b PGID) int {
	return cmp.Or(cmp.Compare(a.Pool, b.Pool), cmp.Compare(a.Seed, b.Seed))
}

// PGStatVersion is the pinned pg_stat_t structure version (30/22,
// osd/osd_types.cc); a raw pg_stat_t is admitted when its compat is at most it.
const PGStatVersion = 30
