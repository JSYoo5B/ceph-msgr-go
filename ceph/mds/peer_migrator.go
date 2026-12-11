package mds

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

// ExportDirDiscoverAck is one MExportDirDiscoverAck 1/1.
type ExportDirDiscoverAck struct {
	// TID is the header transaction ID, the discover's.
	TID uint64
	// DirFrag is the exported directory fragment.
	DirFrag DirFrag
	// Success is false when the importer refuses.
	Success bool
}

// ExportDirCancel is one MExportDirCancel 1/1.
type ExportDirCancel struct {
	// TID is the header transaction ID, the export's tid.
	TID uint64
	// DirFrag is the directory fragment whose export is cancelled.
	DirFrag DirFrag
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

// ExportDirPrepAck is one MExportDirPrepAck 1/1.
type ExportDirPrepAck struct {
	// TID is the header transaction ID, the prep's.
	TID uint64
	// DirFrag is the exported directory fragment.
	DirFrag DirFrag
	// Success is false when the importer failed the prep.
	Success bool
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

// ExportDirNotifyAck is one MExportDirNotifyAck 1/1.
type ExportDirNotifyAck struct {
	// TID is the header transaction ID, the notify's.
	TID uint64
	// DirFrag is the exported directory fragment.
	DirFrag DirFrag
	// NewAuth repeats the notify's new authority.
	NewAuth Authority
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

// ExportCapsAck is one MExportCapsAck 1/1.
type ExportCapsAck struct {
	// TID is the header transaction ID; stock senders leave it 0.
	TID uint64
	// Ino is the inode whose capabilities moved.
	Ino uint64
	// Caps is the raw bufferlist of the imported capabilities.
	Caps []byte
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
