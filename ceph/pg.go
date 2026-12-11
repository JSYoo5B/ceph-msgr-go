package ceph

// PGID is a pg_t: pool and placement seed.
type PGID struct {
	Pool uint64
	Seed uint32
}

// EVersion is an eversion_t: version and epoch.
type EVersion struct {
	Version uint64
	Epoch   uint32
}

// PGShard is a pg_shard_t: OSD and shard (-1 for a replicated PG).
type PGShard struct {
	OSD   int32
	Shard int8
}

// SnapInterval is one interval_set<snapid_t> entry: start and length.
type SnapInterval struct{ Start, Length uint64 }
