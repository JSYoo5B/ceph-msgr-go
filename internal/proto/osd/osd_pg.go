package osd

import (
	"cmp"
	"fmt"
	"math"

	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// DecodePGID reads the daemon pg_t layout, ignoring the retired preferred OSD.
func DecodePGID(d *wire.Decoder) ceph.PGID {
	return readPGID(d, false)
}

func readPGID(d *wire.Decoder, requireNoPreferred bool) ceph.PGID {
	if v := d.U8(); d.Err() == nil && v != 1 {
		d.Fail(fmt.Errorf("%w: pg_t version %d", wire.ErrVersion, v))
	}
	pg := ceph.PGID{Pool: d.U64(), Seed: d.U32()}
	if preferred := d.U32(); requireNoPreferred && preferred != math.MaxUint32 {
		d.Fail(message.ErrFrame)
	}
	return pg
}

// DecodeEVersion reads the version before the epoch, as in eversion_t.
func DecodeEVersion(d *wire.Decoder) ceph.EVersion {
	return ceph.EVersion{Version: d.U64(), Epoch: d.U32()}
}

// EncodePGID writes pg_t with no preferred OSD.
func EncodePGID(e *wire.Encoder, pg ceph.PGID) {
	e.U8(1)
	e.U64(pg.Pool)
	e.U32(pg.Seed)
	e.U32(0xffffffff)
}

// ComparePGID orders placement groups by pool and seed.
func ComparePGID(a, b ceph.PGID) int {
	return cmp.Or(cmp.Compare(a.Pool, b.Pool), cmp.Compare(a.Seed, b.Seed))
}

// PGStatVersion is the pinned pg_stat_t structure version (30/22,
// osd/osd_types.cc); a raw pg_stat_t is admitted when its compat is at most it.
const PGStatVersion = 30
