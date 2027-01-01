package mds

import "github.com/JSYoo5B/ceph-msgr-go/ceph"

// MDS daemon states of a beacon and an MDSMap entry (MDSMap::DaemonState).
const (
	// StateDNE means the rank does not exist.
	StateDNE int32 = 0
	// StateStopped means the rank has stopped.
	StateStopped int32 = -1
	// StateBoot means the daemon announces itself.
	StateBoot int32 = -4
	// StateStandby means the daemon awaits a rank.
	StateStandby int32 = -5
	// StateCreating means the daemon initializes a new rank.
	StateCreating int32 = -6
	// StateStarting means the daemon starts a stopped rank.
	StateStarting int32 = -7
	// StateStandbyReplay means a standby follows the active journal.
	StateStandbyReplay int32 = -8
	// StateReplayOnce means the legacy one-shot replay state is set.
	StateReplayOnce int32 = -9
	// StateNull means no daemon state is set.
	StateNull int32 = -10
	// StateReplay means the rank replays its journal.
	StateReplay int32 = 8
	// StateResolve means the rank resolves distributed transactions.
	StateResolve int32 = 9
	// StateReconnect means the rank accepts client reconnections.
	StateReconnect int32 = 10
	// StateRejoin means the rank rebuilds its shared cache state.
	StateRejoin int32 = 11
	// StateClientReplay means the rank replays client requests.
	StateClientReplay int32 = 12
	// StateActive means the rank serves requests.
	StateActive int32 = 13
	// StateStopping means the rank sheds its subtrees before stopping.
	StateStopping int32 = 14
	// StateDamaged means the rank requires repair.
	StateDamaged int32 = 15
)

// Time is a ceph_timespec: seconds and nanoseconds, without host-time
// conversion. It models the packed CephFS field separately from
// ceph.UTime, which represents a utime_t.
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

// Daemon is one MDSMap daemon record (mds_info_t). Unknown states, flags
// and feature bits are kept as observed. Its presence does not establish
// reachability or readiness.
type Daemon struct {
	GID                      uint64
	Name                     string
	Rank, Incarnation, State int32
	StateSequence            uint64
	Addresses                []ceph.Address
	LaggySince               Time
	StandbyForRank           int32
	StandbyForName           string
	ExportTargets            []int32
	MDSFeatures              uint64
	JoinFSCID                int32
	StandbyReplay            bool
	Flags                    uint64
	Compat                   CompatSet
}

// MDSMap retains all fields of the current MDSMap (struct 5/compat 4,
// extension 19) or an earlier supported one without applying transitions or interpreting availability.
// Unknown flags, daemon states and feature bits remain raw observations.
// RequiredClientFeatures is the little-endian feature_bitset_t byte vector;
// it neither advertises implemented CephFS features nor replaces the
// distinct Compat and Messenger feature contracts. A decoded map's slice
// fields can share the received encoding; treat them as read-only.
//
// Fields that the release of the MON does not send stay zero. Reef sends
// extension 18, without QuiesceLeader and QuiesceMembers. Quincy sends extension
// 16, which also lacks BalanceRankMask and MaxXattrSize. A zero MaxXattrSize
// from Quincy therefore does not state a limit.
type MDSMap struct {
	Epoch, Flags, LastFailure                      uint32
	Root                                           int32
	SessionTimeout, SessionAutoclose               uint32
	MaxFileSize                                    uint64
	MaxMDS                                         int32
	Daemons                                        []Daemon
	DataPools                                      []int64
	CASPool                                        int64
	Compat                                         CompatSet
	MetadataPool                                   int64
	Created, Modified                              Time
	TableServer                                    int32
	In                                             []int32
	Incarnations                                   []RankIncarnation
	Up                                             []RankGID
	Failed, Stopped                                []int32
	LastFailureOSDEpoch                            uint32
	EverAllowedFeatures, ExplicitlyAllowedFeatures uint8
	InlineDataEnabled, Enabled                     bool
	Name                                           string
	Damaged                                        []int32
	Balancer                                       string
	StandbyCountWanted, OldMaxMDS                  int32
	RetiredMinimumClientRelease                    uint8
	RequiredClientFeatures                         []byte
	BalanceRankMask                                string
	MaxXattrSize                                   uint64
	QuiesceLeader                                  uint64
	QuiesceMembers                                 []uint64
}

// FilesystemMap pairs a filesystem ID with its complete MDSMap in an FSMap.
// Map.Name identifies the filesystem. Map.Daemons includes assigned daemons.
type FilesystemMap struct {
	ID  int32
	Map MDSMap
}
