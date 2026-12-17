package mds

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Migrator port codecs (the peer message contract states the shared envelope, feature
// and raw-field rules). Migrator sets the header TID of every export-dir
// message to the export's tid, and the replies repeat it.

// EncodeExportDirDiscover builds MExportDirDiscover 1/1.
func EncodeExportDirDiscover(v cephmds.ExportDirDiscover, limit uint32) (message.Message, error) {
	if err := peerWithin(limit, []byte(v.Path.Path)); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	e.U32(uint32(v.From))
	encodeDirFrag(&e, v.DirFrag)
	encodeFilePath(&e, v.Path)
	return peerMessage(ceph.MDSExportDirDiscoverMessage, v.TID, e.Data, limit)
}

// DecodeExportDirDiscover reads an MExportDirDiscover 1/1.
func DecodeExportDirDiscover(m message.Message, limit uint32) (decoded cephmds.ExportDirDiscover, decodeErr error) {
	defer codec.WrapDecode("ExportDirDiscover", &decodeErr)
	d, _, err := peerFront(m, ceph.MDSExportDirDiscoverMessage, limit)
	if err != nil {
		return cephmds.ExportDirDiscover{}, err
	}
	v := cephmds.ExportDirDiscover{TID: m.Transaction, From: int32(d.U32()), DirFrag: decodeDirFrag(d), Path: decodePeerFilePath(d)}
	if err := d.Done(); err != nil {
		return cephmds.ExportDirDiscover{}, err
	}
	return v, nil
}

// EncodeExportDirDiscoverAck builds MExportDirDiscoverAck 1/1.
func EncodeExportDirDiscoverAck(v cephmds.ExportDirDiscoverAck, limit uint32) (message.Message, error) {
	e := wire.Encoder{}
	encodeDirFrag(&e, v.DirFrag)
	encodeBool(&e, v.Success)
	return peerMessage(ceph.MDSExportDirDiscoverAckMessage, v.TID, e.Data, limit)
}

// DecodeExportDirDiscoverAck reads an MExportDirDiscoverAck 1/1.
func DecodeExportDirDiscoverAck(m message.Message, limit uint32) (decoded cephmds.ExportDirDiscoverAck, decodeErr error) {
	defer codec.WrapDecode("ExportDirDiscoverAck", &decodeErr)
	d, _, err := peerFront(m, ceph.MDSExportDirDiscoverAckMessage, limit)
	if err != nil {
		return cephmds.ExportDirDiscoverAck{}, err
	}
	v := cephmds.ExportDirDiscoverAck{TID: m.Transaction, DirFrag: decodeDirFrag(d)}
	v.Success = decodeBool(d)
	if err := d.Done(); err != nil {
		return cephmds.ExportDirDiscoverAck{}, err
	}
	return v, nil
}

// EncodeExportDirCancel builds MExportDirCancel 1/1.
func EncodeExportDirCancel(v cephmds.ExportDirCancel, limit uint32) (message.Message, error) {
	e := wire.Encoder{}
	encodeDirFrag(&e, v.DirFrag)
	return peerMessage(ceph.MDSExportDirCancelMessage, v.TID, e.Data, limit)
}

// DecodeExportDirCancel reads an MExportDirCancel 1/1.
func DecodeExportDirCancel(m message.Message, limit uint32) (decoded cephmds.ExportDirCancel, decodeErr error) {
	defer codec.WrapDecode("ExportDirCancel", &decodeErr)
	d, _, err := peerFront(m, ceph.MDSExportDirCancelMessage, limit)
	if err != nil {
		return cephmds.ExportDirCancel{}, err
	}
	v := cephmds.ExportDirCancel{TID: m.Transaction, DirFrag: decodeDirFrag(d)}
	if err := d.Done(); err != nil {
		return cephmds.ExportDirCancel{}, err
	}
	return v, nil
}

// EncodeExportDirPrep builds MExportDirPrep 1/1.
func EncodeExportDirPrep(v cephmds.ExportDirPrep, limit uint32) (message.Message, error) {
	size := uint64(len(v.BaseDir)) + 4*uint64(len(v.Traces))
	for _, t := range v.Traces {
		size += uint64(len(t))
	}
	if err := peerWithinSize(limit, size+12*uint64(len(v.Bounds))+4*uint64(len(v.Bystanders))); err != nil {
		return message.Message{}, err
	}
	if err := checkCount("bounds", len(v.Bounds)); err != nil {
		return message.Message{}, err
	}
	if err := checkCount("traces", len(v.Traces)); err != nil {
		return message.Message{}, err
	}
	if err := checkRankSet("bystanders", v.Bystanders); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	encodeDirFrag(&e, v.DirFrag)
	e.Bytes(v.BaseDir)
	encodeDirFrags(&e, v.Bounds)
	e.U32(uint32(len(v.Traces)))
	for _, t := range v.Traces {
		e.Bytes(t)
	}
	encodeRankSet(&e, v.Bystanders)
	return peerMessage(ceph.MDSExportDirPrepMessage, v.TID, e.Data, limit)
}

// DecodeExportDirPrep reads an MExportDirPrep 1/1.
func DecodeExportDirPrep(m message.Message, limit uint32) (decoded cephmds.ExportDirPrep, decodeErr error) {
	defer codec.WrapDecode("ExportDirPrep", &decodeErr)
	d, _, err := peerFront(m, ceph.MDSExportDirPrepMessage, limit)
	if err != nil {
		return cephmds.ExportDirPrep{}, err
	}
	v := cephmds.ExportDirPrep{TID: m.Transaction, DirFrag: decodeDirFrag(d), BaseDir: orNil(d.Bytes()), Bounds: decodeDirFrags(d)}
	if n := d.Count(4, MaxPeerEntries); n > 0 {
		v.Traces = make([][]byte, n)
		for i := range v.Traces {
			v.Traces[i] = orNil(d.Bytes())
		}
	}
	v.Bystanders = decodePeerRankSet(d)
	if err := d.Done(); err != nil {
		return cephmds.ExportDirPrep{}, err
	}
	return v, nil
}

// EncodeExportDirPrepAck builds MExportDirPrepAck 1/1.
func EncodeExportDirPrepAck(v cephmds.ExportDirPrepAck, limit uint32) (message.Message, error) {
	e := wire.Encoder{}
	encodeDirFrag(&e, v.DirFrag)
	encodeBool(&e, v.Success)
	return peerMessage(ceph.MDSExportDirPrepAckMessage, v.TID, e.Data, limit)
}

// DecodeExportDirPrepAck reads an MExportDirPrepAck 1/1.
func DecodeExportDirPrepAck(m message.Message, limit uint32) (decoded cephmds.ExportDirPrepAck, decodeErr error) {
	defer codec.WrapDecode("ExportDirPrepAck", &decodeErr)
	d, _, err := peerFront(m, ceph.MDSExportDirPrepAckMessage, limit)
	if err != nil {
		return cephmds.ExportDirPrepAck{}, err
	}
	v := cephmds.ExportDirPrepAck{TID: m.Transaction, DirFrag: decodeDirFrag(d)}
	v.Success = decodeBool(d)
	if err := d.Done(); err != nil {
		return cephmds.ExportDirPrepAck{}, err
	}
	return v, nil
}

// EncodeExportDir builds MExportDir 1/1.
func EncodeExportDir(v cephmds.ExportDir, limit uint32) (message.Message, error) {
	if err := peerWithinSize(limit, uint64(len(v.ExportData))+uint64(len(v.ClientMap))+12*uint64(len(v.Bounds))); err != nil {
		return message.Message{}, err
	}
	if err := checkCount("bounds", len(v.Bounds)); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	encodeDirFrag(&e, v.DirFrag)
	encodeDirFrags(&e, v.Bounds)
	e.Bytes(v.ExportData)
	e.Bytes(v.ClientMap)
	return peerMessage(ceph.MDSExportDirMessage, v.TID, e.Data, limit)
}

// DecodeExportDir reads an MExportDir 1/1.
func DecodeExportDir(m message.Message, limit uint32) (decoded cephmds.ExportDir, decodeErr error) {
	defer codec.WrapDecode("ExportDir", &decodeErr)
	d, _, err := peerFront(m, ceph.MDSExportDirMessage, limit)
	if err != nil {
		return cephmds.ExportDir{}, err
	}
	v := cephmds.ExportDir{TID: m.Transaction, DirFrag: decodeDirFrag(d), Bounds: decodeDirFrags(d), ExportData: orNil(d.Bytes()), ClientMap: orNil(d.Bytes())}
	if err := d.Done(); err != nil {
		return cephmds.ExportDir{}, err
	}
	return v, nil
}

// EncodeExportDirAck builds MExportDirAck 1/1.
func EncodeExportDirAck(v cephmds.ExportDirAck, limit uint32) (message.Message, error) {
	if err := peerWithin(limit, v.ImportedCaps); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	encodeDirFrag(&e, v.DirFrag)
	e.Bytes(v.ImportedCaps)
	return peerMessage(ceph.MDSExportDirAckMessage, v.TID, e.Data, limit)
}

// DecodeExportDirAck reads an MExportDirAck 1/1.
func DecodeExportDirAck(m message.Message, limit uint32) (decoded cephmds.ExportDirAck, decodeErr error) {
	defer codec.WrapDecode("ExportDirAck", &decodeErr)
	d, _, err := peerFront(m, ceph.MDSExportDirAckMessage, limit)
	if err != nil {
		return cephmds.ExportDirAck{}, err
	}
	v := cephmds.ExportDirAck{TID: m.Transaction, DirFrag: decodeDirFrag(d), ImportedCaps: orNil(d.Bytes())}
	if err := d.Done(); err != nil {
		return cephmds.ExportDirAck{}, err
	}
	return v, nil
}

func encodeAuthority(e *wire.Encoder, a cephmds.Authority) {
	e.U32(uint32(a.First))
	e.U32(uint32(a.Second))
}

func decodeAuthority(d *wire.Decoder) cephmds.Authority {
	return cephmds.Authority{First: int32(d.U32()), Second: int32(d.U32())}
}

// EncodeExportDirNotify builds MExportDirNotify 1/1.
func EncodeExportDirNotify(v cephmds.ExportDirNotify, limit uint32) (message.Message, error) {
	if err := peerWithinSize(limit, 12*uint64(len(v.Bounds))); err != nil {
		return message.Message{}, err
	}
	if err := checkCount("bounds", len(v.Bounds)); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	encodeDirFrag(&e, v.Base)
	encodeBool(&e, v.Ack)
	encodeAuthority(&e, v.OldAuth)
	encodeAuthority(&e, v.NewAuth)
	encodeDirFrags(&e, v.Bounds)
	return peerMessage(ceph.MDSExportDirNotifyMessage, v.TID, e.Data, limit)
}

// DecodeExportDirNotify reads an MExportDirNotify 1/1.
func DecodeExportDirNotify(m message.Message, limit uint32) (decoded cephmds.ExportDirNotify, decodeErr error) {
	defer codec.WrapDecode("ExportDirNotify", &decodeErr)
	d, _, err := peerFront(m, ceph.MDSExportDirNotifyMessage, limit)
	if err != nil {
		return cephmds.ExportDirNotify{}, err
	}
	v := cephmds.ExportDirNotify{TID: m.Transaction, Base: decodeDirFrag(d)}
	v.Ack = decodeBool(d)
	v.OldAuth = decodeAuthority(d)
	v.NewAuth = decodeAuthority(d)
	v.Bounds = decodeDirFrags(d)
	if err := d.Done(); err != nil {
		return cephmds.ExportDirNotify{}, err
	}
	return v, nil
}

// EncodeExportDirNotifyAck builds MExportDirNotifyAck 1/1.
func EncodeExportDirNotifyAck(v cephmds.ExportDirNotifyAck, limit uint32) (message.Message, error) {
	e := wire.Encoder{}
	encodeDirFrag(&e, v.DirFrag)
	encodeAuthority(&e, v.NewAuth)
	return peerMessage(ceph.MDSExportDirNotifyAckMessage, v.TID, e.Data, limit)
}

// DecodeExportDirNotifyAck reads an MExportDirNotifyAck 1/1.
func DecodeExportDirNotifyAck(m message.Message, limit uint32) (decoded cephmds.ExportDirNotifyAck, decodeErr error) {
	defer codec.WrapDecode("ExportDirNotifyAck", &decodeErr)
	d, _, err := peerFront(m, ceph.MDSExportDirNotifyAckMessage, limit)
	if err != nil {
		return cephmds.ExportDirNotifyAck{}, err
	}
	v := cephmds.ExportDirNotifyAck{TID: m.Transaction, DirFrag: decodeDirFrag(d), NewAuth: decodeAuthority(d)}
	if err := d.Done(); err != nil {
		return cephmds.ExportDirNotifyAck{}, err
	}
	return v, nil
}

// EncodeExportDirFinish builds MExportDirFinish 1/1.
func EncodeExportDirFinish(v cephmds.ExportDirFinish, limit uint32) (message.Message, error) {
	e := wire.Encoder{}
	encodeDirFrag(&e, v.DirFrag)
	encodeBool(&e, v.Last)
	return peerMessage(ceph.MDSExportDirFinishMessage, v.TID, e.Data, limit)
}

// DecodeExportDirFinish reads an MExportDirFinish 1/1.
func DecodeExportDirFinish(m message.Message, limit uint32) (decoded cephmds.ExportDirFinish, decodeErr error) {
	defer codec.WrapDecode("ExportDirFinish", &decodeErr)
	d, _, err := peerFront(m, ceph.MDSExportDirFinishMessage, limit)
	if err != nil {
		return cephmds.ExportDirFinish{}, err
	}
	v := cephmds.ExportDirFinish{TID: m.Transaction, DirFrag: decodeDirFrag(d)}
	v.Last = decodeBool(d)
	if err := d.Done(); err != nil {
		return cephmds.ExportDirFinish{}, err
	}
	return v, nil
}

// EncodeExportCaps builds MExportCaps 2/1.
func EncodeExportCaps(v cephmds.ExportCaps, limit uint32) (message.Message, error) {
	if err := peerWithin(limit, v.Caps, v.ClientMap, v.ClientMetadata); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	e.U64(v.Ino)
	e.Bytes(v.Caps)
	if err := putCollection(&e, "client map", v.ClientMap, walkClientMap); err != nil {
		return message.Message{}, err
	}
	if err := putCollection(&e, "client metadata map", v.ClientMetadata, walkClientMetadataMap); err != nil {
		return message.Message{}, err
	}
	return peerMessage(ceph.MDSExportCapsMessage, v.TID, e.Data, limit)
}

// DecodeExportCaps reads an MExportCaps 2/1.
func DecodeExportCaps(m message.Message, limit uint32) (decoded cephmds.ExportCaps, decodeErr error) {
	defer codec.WrapDecode("ExportCaps", &decodeErr)
	d, front, err := peerFront(m, ceph.MDSExportCapsMessage, limit)
	if err != nil {
		return cephmds.ExportCaps{}, err
	}
	v := cephmds.ExportCaps{TID: m.Transaction, Ino: d.U64(), Caps: orNil(d.Bytes())}
	v.ClientMap = rawCollection(d, front, walkClientMap)
	v.ClientMetadata = rawCollection(d, front, walkClientMetadataMap)
	if err := d.Done(); err != nil {
		return cephmds.ExportCaps{}, err
	}
	return v, nil
}

// EncodeExportCapsAck builds MExportCapsAck 1/1.
func EncodeExportCapsAck(v cephmds.ExportCapsAck, limit uint32) (message.Message, error) {
	if err := peerWithin(limit, v.Caps); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	e.U64(v.Ino)
	e.Bytes(v.Caps)
	return peerMessage(ceph.MDSExportCapsAckMessage, v.TID, e.Data, limit)
}

// DecodeExportCapsAck reads an MExportCapsAck 1/1.
func DecodeExportCapsAck(m message.Message, limit uint32) (decoded cephmds.ExportCapsAck, decodeErr error) {
	defer codec.WrapDecode("ExportCapsAck", &decodeErr)
	d, _, err := peerFront(m, ceph.MDSExportCapsAckMessage, limit)
	if err != nil {
		return cephmds.ExportCapsAck{}, err
	}
	v := cephmds.ExportCapsAck{TID: m.Transaction, Ino: d.U64(), Caps: orNil(d.Bytes())}
	if err := d.Done(); err != nil {
		return cephmds.ExportCapsAck{}, err
	}
	return v, nil
}

// EncodeGatherCaps builds MGatherCaps 1/1.
func EncodeGatherCaps(v cephmds.GatherCaps, limit uint32) (message.Message, error) {
	e := wire.Encoder{}
	e.U64(v.Ino)
	return peerMessage(ceph.MDSGatherCapsMessage, v.TID, e.Data, limit)
}

// DecodeGatherCaps reads an MGatherCaps 1/1.
func DecodeGatherCaps(m message.Message, limit uint32) (decoded cephmds.GatherCaps, decodeErr error) {
	defer codec.WrapDecode("GatherCaps", &decodeErr)
	d, _, err := peerFront(m, ceph.MDSGatherCapsMessage, limit)
	if err != nil {
		return cephmds.GatherCaps{}, err
	}
	v := cephmds.GatherCaps{TID: m.Transaction, Ino: d.U64()}
	if err := d.Done(); err != nil {
		return cephmds.GatherCaps{}, err
	}
	return v, nil
}
