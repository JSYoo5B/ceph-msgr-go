package mds

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Migrator port codecs (peer_messages.go states the shared envelope, feature
// and raw-field rules). Migrator sets the header TID of every export-dir
// message to the export's tid, and the replies repeat it.

// ExportDirDiscover is one MExportDirDiscover 1/1, the first step of an
// export.
type ExportDirDiscover struct {
	// TID is the header transaction ID, the export's tid.
	TID uint64
	// From is the exporting rank.
	From int32
	// DirFrag is the exported directory fragment.
	DirFrag DirFrag
	// Path is the exported directory's path.
	Path FilePath
}

// EncodeExportDirDiscover builds MExportDirDiscover 1/1.
func EncodeExportDirDiscover(v ExportDirDiscover, limit uint32) (message.Message, error) {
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
func DecodeExportDirDiscover(m message.Message, limit uint32) (ExportDirDiscover, error) {
	d, _, err := peerFront(m, ceph.MDSExportDirDiscoverMessage, limit)
	if err != nil {
		return ExportDirDiscover{}, err
	}
	v := ExportDirDiscover{TID: m.Transaction, From: int32(d.U32()), DirFrag: decodeDirFrag(d), Path: decodePeerFilePath(d)}
	if err := d.Done(); err != nil {
		return ExportDirDiscover{}, err
	}
	return v, nil
}

// ExportDirDiscoverAck is one MExportDirDiscoverAck 1/1.
type ExportDirDiscoverAck struct {
	// TID is the header transaction ID, the discover's.
	TID uint64
	// DirFrag is the exported directory fragment.
	DirFrag DirFrag
	// Success is false when the importer refuses.
	Success bool
}

// EncodeExportDirDiscoverAck builds MExportDirDiscoverAck 1/1.
func EncodeExportDirDiscoverAck(v ExportDirDiscoverAck, limit uint32) (message.Message, error) {
	e := wire.Encoder{}
	encodeDirFrag(&e, v.DirFrag)
	encodeBool(&e, v.Success)
	return peerMessage(ceph.MDSExportDirDiscoverAckMessage, v.TID, e.Data, limit)
}

// DecodeExportDirDiscoverAck reads an MExportDirDiscoverAck 1/1.
func DecodeExportDirDiscoverAck(m message.Message, limit uint32) (ExportDirDiscoverAck, error) {
	d, _, err := peerFront(m, ceph.MDSExportDirDiscoverAckMessage, limit)
	if err != nil {
		return ExportDirDiscoverAck{}, err
	}
	v := ExportDirDiscoverAck{TID: m.Transaction, DirFrag: decodeDirFrag(d)}
	v.Success = decodeBool(d)
	if err := d.Done(); err != nil {
		return ExportDirDiscoverAck{}, err
	}
	return v, nil
}

// ExportDirCancel is one MExportDirCancel 1/1.
type ExportDirCancel struct {
	// TID is the header transaction ID, the export's tid.
	TID uint64
	// DirFrag is the directory fragment whose export is cancelled.
	DirFrag DirFrag
}

// EncodeExportDirCancel builds MExportDirCancel 1/1.
func EncodeExportDirCancel(v ExportDirCancel, limit uint32) (message.Message, error) {
	e := wire.Encoder{}
	encodeDirFrag(&e, v.DirFrag)
	return peerMessage(ceph.MDSExportDirCancelMessage, v.TID, e.Data, limit)
}

// DecodeExportDirCancel reads an MExportDirCancel 1/1.
func DecodeExportDirCancel(m message.Message, limit uint32) (ExportDirCancel, error) {
	d, _, err := peerFront(m, ceph.MDSExportDirCancelMessage, limit)
	if err != nil {
		return ExportDirCancel{}, err
	}
	v := ExportDirCancel{TID: m.Transaction, DirFrag: decodeDirFrag(d)}
	if err := d.Done(); err != nil {
		return ExportDirCancel{}, err
	}
	return v, nil
}

// ExportDirPrep is one MExportDirPrep 1/1.
type ExportDirPrep struct {
	// TID is the header transaction ID, the export's tid.
	TID uint64
	// DirFrag is the exported directory fragment.
	DirFrag DirFrag
	// BaseDir is the raw bufferlist of the base directory replica.
	BaseDir []byte
	// Bounds are the export's bound dirfrags in the order given (a
	// std::list).
	Bounds []DirFrag
	// Traces are the raw bufferlists of the bounds' replica traces, in
	// order.
	Traces [][]byte
	// Bystanders are the other ranks replicating the directory, strictly
	// ascending (a std::set).
	Bystanders []int32
}

// EncodeExportDirPrep builds MExportDirPrep 1/1.
func EncodeExportDirPrep(v ExportDirPrep, limit uint32) (message.Message, error) {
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
func DecodeExportDirPrep(m message.Message, limit uint32) (ExportDirPrep, error) {
	d, _, err := peerFront(m, ceph.MDSExportDirPrepMessage, limit)
	if err != nil {
		return ExportDirPrep{}, err
	}
	v := ExportDirPrep{TID: m.Transaction, DirFrag: decodeDirFrag(d), BaseDir: orNil(d.Bytes()), Bounds: decodeDirFrags(d)}
	if n := d.Count(4, MaxPeerEntries); n > 0 {
		v.Traces = make([][]byte, n)
		for i := range v.Traces {
			v.Traces[i] = orNil(d.Bytes())
		}
	}
	v.Bystanders = decodePeerRankSet(d)
	if err := d.Done(); err != nil {
		return ExportDirPrep{}, err
	}
	return v, nil
}

// ExportDirPrepAck is one MExportDirPrepAck 1/1.
type ExportDirPrepAck struct {
	// TID is the header transaction ID, the prep's.
	TID uint64
	// DirFrag is the exported directory fragment.
	DirFrag DirFrag
	// Success is false when the importer failed the prep.
	Success bool
}

// EncodeExportDirPrepAck builds MExportDirPrepAck 1/1.
func EncodeExportDirPrepAck(v ExportDirPrepAck, limit uint32) (message.Message, error) {
	e := wire.Encoder{}
	encodeDirFrag(&e, v.DirFrag)
	encodeBool(&e, v.Success)
	return peerMessage(ceph.MDSExportDirPrepAckMessage, v.TID, e.Data, limit)
}

// DecodeExportDirPrepAck reads an MExportDirPrepAck 1/1.
func DecodeExportDirPrepAck(m message.Message, limit uint32) (ExportDirPrepAck, error) {
	d, _, err := peerFront(m, ceph.MDSExportDirPrepAckMessage, limit)
	if err != nil {
		return ExportDirPrepAck{}, err
	}
	v := ExportDirPrepAck{TID: m.Transaction, DirFrag: decodeDirFrag(d)}
	v.Success = decodeBool(d)
	if err := d.Done(); err != nil {
		return ExportDirPrepAck{}, err
	}
	return v, nil
}

// ExportDir is one MExportDir, header 1/1 on the wire (the class defaults
// to 1/0): the exported metadata.
type ExportDir struct {
	// TID is the header transaction ID, the export's tid.
	TID uint64
	// DirFrag is the exported directory fragment.
	DirFrag DirFrag
	// Bounds are the export's bound dirfrags in the order given (a
	// std::vector).
	Bounds []DirFrag
	// ExportData is the raw bufferlist of the exported dirfrags, dentries,
	// inodes and capabilities.
	ExportData []byte
	// ClientMap is the raw bufferlist of the exported client map and client
	// metadata map, which Migrator encodes with the MDSMap's up features.
	ClientMap []byte
}

// EncodeExportDir builds MExportDir 1/1.
func EncodeExportDir(v ExportDir, limit uint32) (message.Message, error) {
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
func DecodeExportDir(m message.Message, limit uint32) (ExportDir, error) {
	d, _, err := peerFront(m, ceph.MDSExportDirMessage, limit)
	if err != nil {
		return ExportDir{}, err
	}
	v := ExportDir{TID: m.Transaction, DirFrag: decodeDirFrag(d), Bounds: decodeDirFrags(d), ExportData: orNil(d.Bytes()), ClientMap: orNil(d.Bytes())}
	if err := d.Done(); err != nil {
		return ExportDir{}, err
	}
	return v, nil
}

// ExportDirAck is one MExportDirAck, header 1/1 on the wire (the class
// defaults to 1/0).
type ExportDirAck struct {
	// TID is the header transaction ID, the export's tid.
	TID uint64
	// DirFrag is the imported directory fragment.
	DirFrag DirFrag
	// ImportedCaps is the raw bufferlist of the imported capability map.
	ImportedCaps []byte
}

// EncodeExportDirAck builds MExportDirAck 1/1.
func EncodeExportDirAck(v ExportDirAck, limit uint32) (message.Message, error) {
	if err := peerWithin(limit, v.ImportedCaps); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	encodeDirFrag(&e, v.DirFrag)
	e.Bytes(v.ImportedCaps)
	return peerMessage(ceph.MDSExportDirAckMessage, v.TID, e.Data, limit)
}

// DecodeExportDirAck reads an MExportDirAck 1/1.
func DecodeExportDirAck(m message.Message, limit uint32) (ExportDirAck, error) {
	d, _, err := peerFront(m, ceph.MDSExportDirAckMessage, limit)
	if err != nil {
		return ExportDirAck{}, err
	}
	v := ExportDirAck{TID: m.Transaction, DirFrag: decodeDirFrag(d), ImportedCaps: orNil(d.Bytes())}
	if err := d.Done(); err != nil {
		return ExportDirAck{}, err
	}
	return v, nil
}

// ExportDirNotify is one MExportDirNotify 1/1, sent to bystanders.
type ExportDirNotify struct {
	// TID is the header transaction ID, the export's tid.
	TID uint64
	// Base is the exported directory fragment.
	Base DirFrag
	// Ack asks for an MExportDirNotifyAck.
	Ack bool
	// OldAuth and NewAuth are the authority before and after.
	OldAuth, NewAuth Authority
	// Bounds are the export's bound dirfrags in the order given (a
	// std::list).
	Bounds []DirFrag
}

func encodeAuthority(e *wire.Encoder, a Authority) {
	e.U32(uint32(a.First))
	e.U32(uint32(a.Second))
}

func decodeAuthority(d *wire.Decoder) Authority {
	return Authority{First: int32(d.U32()), Second: int32(d.U32())}
}

// EncodeExportDirNotify builds MExportDirNotify 1/1.
func EncodeExportDirNotify(v ExportDirNotify, limit uint32) (message.Message, error) {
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
func DecodeExportDirNotify(m message.Message, limit uint32) (ExportDirNotify, error) {
	d, _, err := peerFront(m, ceph.MDSExportDirNotifyMessage, limit)
	if err != nil {
		return ExportDirNotify{}, err
	}
	v := ExportDirNotify{TID: m.Transaction, Base: decodeDirFrag(d)}
	v.Ack = decodeBool(d)
	v.OldAuth = decodeAuthority(d)
	v.NewAuth = decodeAuthority(d)
	v.Bounds = decodeDirFrags(d)
	if err := d.Done(); err != nil {
		return ExportDirNotify{}, err
	}
	return v, nil
}

// ExportDirNotifyAck is one MExportDirNotifyAck 1/1.
type ExportDirNotifyAck struct {
	// TID is the header transaction ID, the notify's.
	TID uint64
	// DirFrag is the exported directory fragment.
	DirFrag DirFrag
	// NewAuth repeats the notify's new authority.
	NewAuth Authority
}

// EncodeExportDirNotifyAck builds MExportDirNotifyAck 1/1.
func EncodeExportDirNotifyAck(v ExportDirNotifyAck, limit uint32) (message.Message, error) {
	e := wire.Encoder{}
	encodeDirFrag(&e, v.DirFrag)
	encodeAuthority(&e, v.NewAuth)
	return peerMessage(ceph.MDSExportDirNotifyAckMessage, v.TID, e.Data, limit)
}

// DecodeExportDirNotifyAck reads an MExportDirNotifyAck 1/1.
func DecodeExportDirNotifyAck(m message.Message, limit uint32) (ExportDirNotifyAck, error) {
	d, _, err := peerFront(m, ceph.MDSExportDirNotifyAckMessage, limit)
	if err != nil {
		return ExportDirNotifyAck{}, err
	}
	v := ExportDirNotifyAck{TID: m.Transaction, DirFrag: decodeDirFrag(d), NewAuth: decodeAuthority(d)}
	if err := d.Done(); err != nil {
		return ExportDirNotifyAck{}, err
	}
	return v, nil
}

// ExportDirFinish is one MExportDirFinish 1/1.
type ExportDirFinish struct {
	// TID is the header transaction ID, the export's tid.
	TID uint64
	// DirFrag is the exported directory fragment.
	DirFrag DirFrag
	// Last marks the final finish of the export.
	Last bool
}

// EncodeExportDirFinish builds MExportDirFinish 1/1.
func EncodeExportDirFinish(v ExportDirFinish, limit uint32) (message.Message, error) {
	e := wire.Encoder{}
	encodeDirFrag(&e, v.DirFrag)
	encodeBool(&e, v.Last)
	return peerMessage(ceph.MDSExportDirFinishMessage, v.TID, e.Data, limit)
}

// DecodeExportDirFinish reads an MExportDirFinish 1/1.
func DecodeExportDirFinish(m message.Message, limit uint32) (ExportDirFinish, error) {
	d, _, err := peerFront(m, ceph.MDSExportDirFinishMessage, limit)
	if err != nil {
		return ExportDirFinish{}, err
	}
	v := ExportDirFinish{TID: m.Transaction, DirFrag: decodeDirFrag(d)}
	v.Last = decodeBool(d)
	if err := d.Done(); err != nil {
		return ExportDirFinish{}, err
	}
	return v, nil
}

// ExportCaps is one MExportCaps 2/1: the capabilities of one inode moved to
// its auth rank.
type ExportCaps struct {
	// TID is the header transaction ID; stock senders leave it 0.
	TID uint64
	// Ino is the inode whose capabilities move.
	Ino uint64
	// Caps is the raw bufferlist of the exported capabilities.
	Caps []byte
	// ClientMap is the raw std::map<client_t, entity_inst_t>, encoded with
	// the session's features.
	ClientMap []byte
	// ClientMetadata is the raw std::map<client_t, client_metadata_t>.
	ClientMetadata []byte
}

// EncodeExportCaps builds MExportCaps 2/1.
func EncodeExportCaps(v ExportCaps, limit uint32) (message.Message, error) {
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
func DecodeExportCaps(m message.Message, limit uint32) (ExportCaps, error) {
	d, front, err := peerFront(m, ceph.MDSExportCapsMessage, limit)
	if err != nil {
		return ExportCaps{}, err
	}
	v := ExportCaps{TID: m.Transaction, Ino: d.U64(), Caps: orNil(d.Bytes())}
	v.ClientMap = rawCollection(d, front, walkClientMap)
	v.ClientMetadata = rawCollection(d, front, walkClientMetadataMap)
	if err := d.Done(); err != nil {
		return ExportCaps{}, err
	}
	return v, nil
}

// ExportCapsAck is one MExportCapsAck 1/1.
type ExportCapsAck struct {
	// TID is the header transaction ID; stock senders leave it 0.
	TID uint64
	// Ino is the inode whose capabilities moved.
	Ino uint64
	// Caps is the raw bufferlist of the imported capabilities.
	Caps []byte
}

// EncodeExportCapsAck builds MExportCapsAck 1/1.
func EncodeExportCapsAck(v ExportCapsAck, limit uint32) (message.Message, error) {
	if err := peerWithin(limit, v.Caps); err != nil {
		return message.Message{}, err
	}
	e := wire.Encoder{}
	e.U64(v.Ino)
	e.Bytes(v.Caps)
	return peerMessage(ceph.MDSExportCapsAckMessage, v.TID, e.Data, limit)
}

// DecodeExportCapsAck reads an MExportCapsAck 1/1.
func DecodeExportCapsAck(m message.Message, limit uint32) (ExportCapsAck, error) {
	d, _, err := peerFront(m, ceph.MDSExportCapsAckMessage, limit)
	if err != nil {
		return ExportCapsAck{}, err
	}
	v := ExportCapsAck{TID: m.Transaction, Ino: d.U64(), Caps: orNil(d.Bytes())}
	if err := d.Done(); err != nil {
		return ExportCapsAck{}, err
	}
	return v, nil
}

// GatherCaps is one MGatherCaps 1/1, which an inode's auth rank sends each
// replica holder to make it export the capabilities it holds
// (Migrator::handle_gather_caps).
type GatherCaps struct {
	// TID is the header transaction ID; stock senders leave it 0.
	TID uint64
	// Ino is the inode whose capabilities are gathered.
	Ino uint64
}

// EncodeGatherCaps builds MGatherCaps 1/1.
func EncodeGatherCaps(v GatherCaps, limit uint32) (message.Message, error) {
	e := wire.Encoder{}
	e.U64(v.Ino)
	return peerMessage(ceph.MDSGatherCapsMessage, v.TID, e.Data, limit)
}

// DecodeGatherCaps reads an MGatherCaps 1/1.
func DecodeGatherCaps(m message.Message, limit uint32) (GatherCaps, error) {
	d, _, err := peerFront(m, ceph.MDSGatherCapsMessage, limit)
	if err != nil {
		return GatherCaps{}, err
	}
	v := GatherCaps{TID: m.Transaction, Ino: d.U64()}
	if err := d.Done(); err != nil {
		return GatherCaps{}, err
	}
	return v, nil
}
