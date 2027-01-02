package mon

import (
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Wire facts determined from Ceph v20.2.4 (7f793731f1b39eb4f465e960113d2363c311b964),
// src/messages/MGetPoolStats.h, src/messages/MGetPoolStatsReply.h,
// src/osd/osd_types.cc and src/mon/MgrStatMonitor.cc (LGPL-2.1).
// Implemented independently in Go.

// EncodeGetPoolStats preserves request order. The session assigns the TID.
func EncodeGetPoolStats(req cephmon.MonGetPoolStats, limit uint32) (message.Message, error) {
	if len(req.Pools) > codec.MaxMonEntries {
		return message.Message{}, wire.ErrLimit
	}
	if len(req.Pools) == 0 {
		return message.Message{}, fmt.Errorf("%w: no pool names", ceph.ErrMonMessageContent)
	}
	e := codec.NewMonEncoder(limit)
	codec.PaxosPrefix(e, req.PaxosVersion)
	e.Raw(req.FSID[:])
	e.U32(uint32(len(req.Pools)))
	for _, name := range req.Pools {
		if name == "" {
			return message.Message{}, fmt.Errorf("%w: empty pool name", ceph.ErrMonMessageContent)
		}
		e.String(name)
		if e.Err() != nil {
			return message.Message{}, e.Err()
		}
	}
	return e.Message(codec.Header{Type: ceph.GetPoolStatsMessage, Version: 1, Compat: 1, Priority: codec.MonPriorityDefault}, nil, nil)
}

// DecodeGetPoolStatsReply checks the reply against its request. Missing
// entries are normal. Each returned name must occur once in wire map order.
func DecodeGetPoolStatsReply(m message.Message, req cephmon.MonGetPoolStats, limit uint32) (result cephmon.PoolStatsResult, err error) {
	defer codec.AbortDecode("MGetPoolStatsReply", &result, &err)
	d, err := codec.ClientDecoder(m, codec.Header{Type: ceph.GetPoolStatsReplyMessage, Version: 2, Compat: 1}, 2, limit)
	if err != nil {
		return result, err
	}
	version := codec.DecodePaxos(d)
	fsid := codec.DecodeFSID(d)
	n := d.Count(4+1, codec.MaxMonEntries)
	if d.Err() != nil {
		return result, d.Err()
	}
	if fsid != req.FSID || n > len(req.Pools) {
		return result, fmt.Errorf("%w: wrong cluster or excess pool statistics", ceph.ErrMonMessageContent)
	}
	requested := make(map[string]bool, len(req.Pools))
	for _, name := range req.Pools {
		requested[name] = true
	}
	pools := make(map[string]cephmon.PoolStat)
	previous := ""
	for range n {
		name := d.String()
		if d.Err() != nil {
			return result, d.Err()
		}
		if !requested[name] || name <= previous {
			return result, fmt.Errorf("%w: unexpected or unordered pool name", ceph.ErrMonMessageContent)
		}
		previous = name
		start := len(m.Front) - d.Remaining()
		legacy := d.Remaining() > 0 && m.Front[start] == 4
		decoded := mgr.DecodePoolStat(d, legacy)
		if d.Err() != nil {
			return result, d.Err()
		}
		end := len(m.Front) - d.Remaining()
		stat := cephmon.PoolStat{Bytes: decoded.Sum.NumBytes, Objects: decoded.Sum.NumObjects, Sum: decoded.Sum, Raw: m.Front[start:end:end]}
		if !legacy {
			stat.Store, stat.NumStoreStats = &decoded.Store, decoded.NumStoreStats
		}
		pools[name] = stat
	}
	perPool := d.Bool()
	if err := codec.FinishFront(d, m.Version, 2); err != nil {
		return result, err
	}
	return cephmon.PoolStatsResult{Version: version, PerPool: perPool, Pools: pools}, nil
}
