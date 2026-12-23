package mds

// InodeRange is one interval of an interval_set<inodeno_t>: Length inode
// numbers starting at Start.
type InodeRange struct {
	Start, Length uint64
}

// CreateExtra is the extra blob of a reply to an inode-creating request.
// Delegation reports the form the MDS chose: false for the bare 8-byte
// created inode, true for openc_response_t (struct v1/compat1), which the MDS
// sends when mds_allow_async_dirops is set and the session declared DELEG_INO.
// Delegated holds the raw ranges of that form in wire order; it is empty when
// the MDS delegated nothing with this reply. The ranges are a server grant
// for asynchronous creates. The caller allocates from them only during the
// granting session and tracks which numbers it has consumed.
type CreateExtra struct {
	Ino        uint64
	Delegation bool
	Delegated  []InodeRange
}
