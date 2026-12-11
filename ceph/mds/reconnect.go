package mds

// CapReconnect is one cap_reconnect_t: the caller's capability on a head
// inode, its short path (base inode and relative path), the snap realm, the
// first pending cap snap and an opaque encoded file-lock blob.
type CapReconnect struct {
	Ino, CapID     uint64
	Wanted, Issued uint32
	SnapRealm      uint64
	PathBase       uint64
	Path           string
	SnapFollows    uint64
	Flock          []byte
}

// RealmReconnect is one snaprealm_reconnect_t.
type RealmReconnect struct {
	Ino, Seq, Parent uint64
}
