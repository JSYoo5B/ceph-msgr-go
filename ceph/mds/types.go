package mds

// MDS daemon states of a beacon and an MDSMap entry (MDSMap::DaemonState).
const (
	StateBoot          int32 = -4
	StateStandby       int32 = -5
	StateStandbyReplay int32 = -8
)

// Time is a ceph_timespec: seconds and nanoseconds, without host-time
// conversion.
type Time struct{ Seconds, Nanoseconds uint32 }

// Filesystem is one FSMapUser entry: the signed filesystem ID
// (fs_cluster_id_t, independent of the cluster UUID) and its name.
type Filesystem struct {
	ID   int32
	Name string
}

// NamedFeature is one CompatSet feature: its encoded ID and wire name.
type NamedFeature struct {
	ID   uint64
	Name string
}

// FeatureSet retains the encoded mask and names, without native decoder
// compatibility fixups or assuming any unknown feature is implemented.
type FeatureSet struct {
	Mask  uint64
	Names []NamedFeature
}

// CompatSet holds a map's or daemon's raw compatible, read-only compatible
// and incompatible feature sets. They are independent of Messenger
// negotiation and do not advertise support.
type CompatSet struct{ Compatible, ReadOnlyCompatible, Incompatible FeatureSet }

// RankIncarnation is one rank's wire incarnation in an MDSMap.
type RankIncarnation struct{ Rank, Incarnation int32 }

// RankGID is one MDSMap rank-to-daemon assignment.
type RankGID struct {
	Rank int32
	GID  uint64
}
