package integration_test

import (
	"encoding/binary"
	"hash/crc32"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Independently written fixture payloads. Layouts determined from Ceph
// v20.2.4 (7f793731f1b39eb4f465e960113d2363c311b964, LGPL-2.1),
// os/Transaction.h, common/hobject.cc, osd/osd_types.cc and osd/ECMsgTypes.cc.
// Only the first write to a new head in PG zero is represented.
func primaryHead(o cephosd.HObject) []byte {
	var b, e wire.Encoder
	b.String("")
	b.String(o.Name)
	b.U64(o.Snap)
	b.U32(o.Hash)
	b.U8(0)
	b.String("")
	b.U64(uint64(o.Pool))
	e.Struct(4, 3, b.Data)
	return e.Data
}

// Version 9 keeps the write buffer inline. Both indexes have a single
// entry at zero and the packed WRITE starts at offset zero.
func primaryTransaction(head []byte, pg cephosd.SPGID, data, hashes []byte) []byte {
	var b, e, spg, gh, bulk wire.Encoder
	bulk.Bytes(data)

	op := make([]byte, 72)
	binary.LittleEndian.PutUint32(op, 10)
	binary.LittleEndian.PutUint64(op[20:], uint64(len(data)))
	count := uint64(1)
	if hashes != nil {
		attr := make([]byte, 72)
		binary.LittleEndian.PutUint32(attr, 14) // SETATTR
		bulk.String("hinfo_key")
		bulk.Bytes(hashes)
		op = append(op, attr...)
		count++
	}
	b.Bytes(bulk.Data)
	b.Bytes(op)
	b.U32(1)
	b.Raw([]byte{2, 2})
	spg.U8(1)
	spg.U64(pg.PG.Pool)
	spg.U32(pg.PG.Seed)
	spg.U32(^uint32(0))
	spg.U8(uint8(pg.Shard))
	b.Struct(1, 1, spg.Data)
	b.U64(cephosd.NoSnap)
	b.U32(0)
	b.U32(1)
	gh.Raw(head[6:])
	gh.U64(^uint64(0))
	gh.U8(uint8(pg.Shard))
	gh.U8(0)
	b.Struct(6, 3, gh.Data)
	b.U32(0)
	b.U64(count)
	b.Raw(make([]byte, 16))
	e.Struct(9, 9, b.Data)
	return e.Data
}

func primaryLog(head []byte, req cephosd.OSDReqID, v ceph.EVersion) []byte {
	var e, b, id wire.Encoder
	b.U32(1) // MODIFY
	b.Raw(head)
	b.U64(v.Version)
	b.U32(v.Epoch)
	b.Raw(make([]byte, 12))
	id.U8(req.NameType)
	id.U64(uint64(req.NameNum))
	id.U64(req.TID)
	id.U32(uint32(req.Inc))
	b.Struct(2, 2, id.Data)
	b.U64(0)
	b.U32(0)
	b.U64(v.Version)
	b.Struct(1, 1, make([]byte, 6)) // no rollback data
	b.U32(0)
	b.Struct(1, 1, make([]byte, 6)) // no clean intervals
	b.U32(0)
	b.U32(0)
	b.U16(0) // written_shards
	b.U16(0) // reserved shard set
	e.U32(1)
	e.Struct(15, 4, b.Data)
	return e.Data
}

// The version 4 write embeds the transaction. No temporary objects,
// hit-set history or prior committed versions exist for this stripe.
func primaryECWrite(head, stats, tx, log []byte, v ceph.EVersion) []byte {
	var b wire.Encoder
	b.Raw(head)
	b.Raw(stats)
	b.Raw(tx)
	b.U64(v.Version)
	b.U32(v.Epoch)
	b.Raw(make([]byte, 12))
	b.Raw(log)
	b.Raw(make([]byte, 8+1+12+1))
	return b.Data
}

// One extent on a single-subchunk shard, no attributes.
func primaryECRead(head []byte, length uint64) []byte {
	var b wire.Encoder
	b.U32(1)
	b.Raw(head)
	b.U32(1)
	b.U64(0)
	b.U64(length)
	b.U32(0)
	b.U32(0)
	b.U32(1)
	b.Raw(head)
	b.U32(1)
	b.U32(0)
	b.U32(1)
	return b.Data
}

func primaryECResult(head []byte, length uint32) []byte {
	var b wire.Encoder
	b.U32(1)
	b.Raw(head)
	b.U32(1)
	b.U64(0)
	b.U32(length)
	b.U32(0)
	b.U32(0)
	return b.Data
}

// Ceph v20.2.4 osd/ECUtilL.cc stores the raw CRC32C accumulator
// starting at all ones for each shard. BlueStore replicas on a pool
// without overwrites check this attribute on a complete chunk read.
func primaryHashes(chunks ...[]byte) []byte {
	var b, e wire.Encoder
	b.U64(uint64(len(chunks[0])))
	b.U32(uint32(len(chunks)))
	table := crc32.MakeTable(crc32.Castagnoli)
	for _, chunk := range chunks {
		b.U32(^crc32.Checksum(chunk, table))
	}
	e.Struct(1, 1, b.Data)
	return e.Data
}
