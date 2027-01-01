package osd

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// OpCopyGet is the daemon-only COPY_GET from Tentacle include/rados.h.
const OpCopyGet uint16 = 0x121e

func copyGetBytes(g cephosd.CopyGet) uint64 { return 29 + uint64(len(g.Cursor.OmapOffset)) }

func appendCopyGet(data []byte, g cephosd.CopyGet) []byte {
	e := wire.Encoder{Data: data}
	c := g.Cursor
	flag := func(v bool) { e.U8(boolByte(v)) }
	e.U8(1)
	e.U8(1)
	e.U32(15 + uint32(len(c.OmapOffset)))
	flag(c.AttrComplete)
	e.U64(c.DataOffset)
	flag(c.DataComplete)
	e.String(c.OmapOffset)
	flag(c.OmapComplete)
	e.U64(uint64(g.MaxBytes))
	return e.Data
}

// DecodeCopyData reads the exact Tentacle 8/5 output and its 1/1 cursor.
// The layout is determined from v20.2.4 osd/osd_types.cc.
func DecodeCopyData(data []byte) (cephosd.CopyData, error) {
	d := wire.NewDecoderLimit(data, uint32(len(data)))
	p := exactStructure(d, 8, 5)
	out := cephosd.CopyData{Size: p.U64(), ModificationTime: ceph.UTime{Seconds: p.U32(), Nanoseconds: p.U32()}, Attributes: make(map[string][]byte)}
	for range p.Count(8, uint32(len(data)/8)) {
		k := p.String()
		if _, ok := out.Attributes[k]; ok {
			return cephosd.CopyData{}, ErrRequest
		}
		out.Attributes[k] = p.Bytes()
	}
	out.Data, out.OmapData = p.Bytes(), p.Bytes()
	c := exactStructure(p, 1, 1)
	out.Cursor = cephosd.CopyCursor{AttrComplete: c.Bool(), DataOffset: c.U64(), DataComplete: c.Bool(), OmapOffset: c.String(), OmapComplete: c.Bool()}
	exactEnd(p, c)
	out.OmapHeader = p.Bytes()
	out.Snapshots = make([]uint64, p.Count(8, uint32(len(data)/8)))
	for i := range out.Snapshots {
		out.Snapshots[i] = p.U64()
	}
	out.SnapshotSequence = p.U64()
	out.Flags, out.DataDigest, out.OmapDigest = p.U32(), p.U32(), p.U32()
	for range p.Count(35, 10) {
		out.ReqIDs = append(out.ReqIDs, cephosd.CopyReqID{ReqID: decodeOSDReqID(p), Version: p.U64()})
	}
	out.TruncateSequence, out.TruncateSize = p.U64(), p.U64()
	out.ReturnCodes = make(map[uint32]int32)
	for range p.Count(8, uint32(len(out.ReqIDs))) {
		i := p.U32()
		if _, ok := out.ReturnCodes[i]; ok || i >= uint32(len(out.ReqIDs)) {
			return cephosd.CopyData{}, ErrRequest
		}
		out.ReturnCodes[i] = int32(p.U32())
	}
	exactEnd(d, p)
	if err := d.Done(); err != nil {
		return cephosd.CopyData{}, err
	}
	return out, nil
}
