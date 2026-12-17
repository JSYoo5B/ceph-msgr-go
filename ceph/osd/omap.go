package osd

// Implemented independently in Go. Wire format and semantics were
// determined from Ceph v20.2.4 7f793731f1b39eb4f465e960113d2363c311b964,
// include/rados.h and osd/osd_types.h. Upstream sources are LGPL-2.1; no
// implementation is copied.

// OmapEntry is one SetOmapValues key/value pair. Key holds length-aware
// wire bytes. A nil or empty Value stores an empty value; it never removes
// the key.
type OmapEntry struct {
	Key   string
	Value []byte
}

// OmapComparison is a native OMAP_CMP identifier. Unlike
// client/osd.XattrComparison, the stored value is the LEFT operand: OmapLess
// asserts stored < Value. Ordering follows the pinned server's bufferlist
// comparison, which compares bytes as signed char (Tentacle builds with
// -fsigned-char), then length; it is not bytes.Compare order.
type OmapComparison int32

// The OMAP_CMP identifiers the OSD accepts (CEPH_OSD_CMPXATTR_OP_EQ, _GT
// and _LT).
const (
	// OmapEqual requires the stored value to be equal to the supplied value.
	OmapEqual OmapComparison = 1
	// OmapGreater requires the stored value to be greater than the supplied value.
	OmapGreater OmapComparison = 3
	// OmapLess requires the stored value to be less than the supplied value.
	OmapLess OmapComparison = 5
)

// OmapAssertion is one CompareOmap assertion. Key holds length-aware wire
// bytes. A missing key is compared as an empty value by the server.
// The server compares stored bytes on the left (0x80 sorts below 0x7f).
// Success is zero. The first mismatch in key order returns -ECANCELED.
type OmapAssertion struct {
	Key        string
	Value      []byte
	Comparison OmapComparison
}

// OmapInput selects one raw OMAP read page, one explicit key set, one
// header read, one comparison set or one OMAP mutation. Each opcode admits only its own fields;
// StartAfter, Prefix, Keys and entry keys contain length-aware wire bytes and
// no text normalization occurs.
//
// Page reads start strictly after StartAfter and MaxEntries may be zero.
// GetOmapKeys accepts no Prefix. GetOmapValuesByKeys accepts only Keys.
// RemoveOmapKeys accepts only Keys; SetOmapValues accepts only Entries;
// SetOmapHeader accepts only Header; CompareOmap accepts only Assertions;
// RemoveOmapKeyRange accepts only RangeBegin (inclusive) and RangeEnd
// (exclusive) byte strings, and refuses a reversed range before transmission;
// GetOmapHeader and ClearOmap accept no input. Duplicate keys are rejected and
// encoding sorts copies of Keys, Entries and Assertions in native byte order. For the opcode's own field, nil and empty
// Keys, Entries, Assertions and Header are explicit empty inputs: an empty
// assertion set only checks object existence, an empty header is not
// ClearOmap, and an empty SetOmapValues or RemoveOmapKeys is still transmitted
// as a mutation. Any other opcode rejects even an empty non-nil slice.
// ClearOmap removes the server's header as well as its values.
//
// The server evaluates assertions in that key order and stops at the first
// failure with -ECANCELED; a missing object is -ENOENT. Only OmapEqual,
// OmapGreater and OmapLess are sent; other identifiers are rejected
// with ErrOperation. CompareOmap returns no output.
//
// MaxOutputBytes is a positive local receipt budget for the four reads and
// zero for comparisons and mutations; it is not a remote byte limit. Page output is a native
// set/map followed by a bool more byte; ByKeys output is only a native map;
// header output is the raw header bytes. Operation Data and RawData preserve
// those bytes. Callers interpret outputs and choose subsequent pages. A page
// can hold fewer than MaxEntries entries with more set: the OSD clamps the
// count to osd_max_omap_entries_per_request and stops before the next entry
// once the page holds osd_max_omap_bytes_per_request bytes, so one entry can
// exceed that cap; GetOmapValuesByKeys is not capped. There is no automatic
// pagination or consistency guarantee across separate requests.
// An OMAP read or comparison after any OMAP mutation or Delete in the same
// vector, including FAILOK, is rejected with ErrOperation;
// compare-before-write is supported. In a vector containing a
// mutation, Tentacle refuses any per-op output above its configured
// osd_max_write_op_reply_len (64 bytes by default) with -EOVERFLOW and does not
// commit the transaction; the client returns that server code unchanged.
//
// Keys can contain NUL and non-UTF-8 bytes. The extent length measures
// encoded input bytes. GetOmapValues seeks to the greater of Prefix and
// the position after StartAfter. An empty StartAfter skips the empty key.
// The more byte refers to the prefix. Explicit key reads omit missing keys.
// SetOmapValues and SetOmapHeader can create a head. Clear and removal
// operations return -ENOENT for a missing object or whiteout. Writes need
// pool OMAP support. Staged changes are invisible to backend reads, and
// a failed writing vector can report a newer user version and mtime.
type OmapInput struct {
	StartAfter, Prefix string
	MaxEntries         uint64
	Keys               []string
	Entries            []OmapEntry
	Assertions         []OmapAssertion
	Header             []byte
	// RangeBegin is inclusive and RangeEnd exclusive for OMAPRMKEYRANGE.
	RangeBegin, RangeEnd string
	MaxOutputBytes       uint32
}
