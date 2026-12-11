package mds

// OptionalMetadataCharmap is optmetadata_client_t::CHARMAP, the option kind
// the MDS adds to the InodeStat of a directory that has a charmap.
// OptionalMetadataCharmap is optmetadata_client_t::CHARMAP, the option kind
// the MDS adds to the InodeStat of a directory that has a charmap. Reading it
// needs no CHARMAP client feature: the MDS reports a charmap to every
// REPLY_ENCODING session, and refuses only the creation of an entry in such a
// directory (-EPERM) by a session without that feature, which only
// control.Options.EnableCephFSCharmap declares. Name validation,
// normalization and folding stay with the caller.
const OptionalMetadataCharmap uint64 = 1

// OptionalMetadataOption is one entry of the option vector, in wire order:
// its u64 kind and its versioned envelope, kept raw. Payload is the envelope
// body after the struct version, compat and length.
type OptionalMetadataOption struct {
	Kind            uint64
	Version, Compat uint8
	Payload         []byte
}

// Charmap is charmap_md_t, a directory's name policy as the MDS reports it:
// whether names are compared case-sensitively, and the normalization and
// encoding the stock client applies before it sends a name. These are raw
// server values; this library validates, normalizes and folds no name.
type Charmap struct {
	CaseSensitive bool
	Normalization string
	Encoding      string
}

// OptionalMetadata is the decoded option vector of an InodeStat. Options
// keeps every option raw in wire order, known or not. Charmap is the typed
// view of the CHARMAP option, nil when the inode has none.
type OptionalMetadata struct {
	Options []OptionalMetadataOption
	Charmap *Charmap
}
