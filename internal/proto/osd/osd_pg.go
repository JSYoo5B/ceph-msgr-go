package osd

import (
	"cmp"
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func DecodePGID(d *wire.Decoder) ceph.PGID {
	if v := d.U8(); d.Err() == nil && v != 1 {
		d.Fail(fmt.Errorf("%w: pg_t version %d", wire.ErrVersion, v))
	}
	pg := ceph.PGID{Pool: d.U64(), Seed: d.U32()}
	d.U32() // the removed "preferred" field, always -1
	return pg
}

func DecodeEVersion(d *wire.Decoder) ceph.EVersion {
	return ceph.EVersion{Version: d.U64(), Epoch: d.U32()}
}

func EncodePGID(e *wire.Encoder, pg ceph.PGID) {
	e.U8(1)
	e.U64(pg.Pool)
	e.U32(pg.Seed)
	e.U32(0xffffffff)
}

func ComparePGID(a, b ceph.PGID) int {
	return cmp.Or(cmp.Compare(a.Pool, b.Pool), cmp.Compare(a.Seed, b.Seed))
}

// PGStatVersion is the pinned pg_stat_t structure version (30/22,
// osd/osd_types.cc); a raw pg_stat_t is admitted when its compat is at most it.
const PGStatVersion = 30
