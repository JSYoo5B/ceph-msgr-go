package osd

import (
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	c "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestPurgedSnapshotKeyOrder(t *testing.T) {
	makeReply := func() c.MonGetPurgedSnapsReply {
		intervals := []ceph.SnapInterval{{Start: 1, Length: 1}, {Start: 2, Length: 1}}
		pools := []c.PurgedSnapsPool{{Pool: 1, Snaps: intervals}, {Pool: 2}}
		return c.MonGetPurgedSnapsReply{Epochs: []c.PurgedSnapsEpoch{{Epoch: 1, Pools: pools}, {Epoch: 2}}}
	}
	if _, err := EncodeMonGetPurgedSnapsReply(makeReply(), 0); err != nil {
		t.Fatal(err)
	}
	for level, change := range map[string]func([]c.PurgedSnapsEpoch){
		"epoch":    func(v []c.PurgedSnapsEpoch) { v[1].Epoch = 1 },
		"pool":     func(v []c.PurgedSnapsEpoch) { v[0].Pools[1].Pool = 1 },
		"interval": func(v []c.PurgedSnapsEpoch) { v[0].Pools[0].Snaps[1].Start = 1 },
	} {
		t.Run(level, func(t *testing.T) {
			r := makeReply()
			change(r.Epochs)
			if _, err := EncodeMonGetPurgedSnapsReply(r, 0); !errors.Is(err, ceph.ErrMonMessageContent) {
				t.Fatal(err)
			}
		})
	}
}

func TestPGCreationFrameLimit(t *testing.T) {
	req := c.OSDPGCreate2{PGs: []c.PGCreate{{PG: c.SPGID{PG: ceph.PGID{Pool: 3, Seed: 4}, Shard: -1}}}}
	m, err := EncodeOSDPGCreate2(req, 0)
	if err != nil {
		t.Fatal(err)
	}
	size := uint32(m.FrameSize())
	if _, err := EncodeOSDPGCreate2(req, size); err != nil {
		t.Fatal("exact limit", err)
	}
	if _, err := EncodeOSDPGCreate2(req, size-1); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("one byte short", err)
	}
}

func TestPGCreationKeyOrder(t *testing.T) {
	first := c.SPGID{PG: ceph.PGID{Pool: 1}}
	second := first
	second.Shard = 1
	extra := func(id c.SPGID) c.PGCreateExtra {
		return c.PGCreateExtra{PG: id, History: []byte{10, 4, 0, 0, 0, 0}, PastIntervals: []byte{1, 1, 0, 0, 0, 0}}
	}
	req := c.OSDPGCreate2{PGs: []c.PGCreate{{PG: first}, {PG: second}}, Extra: []c.PGCreateExtra{extra(first), extra(second)}}
	if _, err := EncodeOSDPGCreate2(req, 0); err != nil {
		t.Fatal(err)
	}
	req.PGs[1].PG = first
	if _, err := EncodeOSDPGCreate2(req, 0); !errors.Is(err, ceph.ErrMonMessageContent) {
		t.Fatal("duplicate PG", err)
	}
	req.PGs[1].PG = second
	req.Extra[1].PG = first
	if _, err := EncodeOSDPGCreate2(req, 0); !errors.Is(err, ceph.ErrMonMessageContent) {
		t.Fatal("duplicate extra", err)
	}
}
