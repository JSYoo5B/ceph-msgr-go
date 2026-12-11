package mds

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"

	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
)

// FSMapUserUpdate is a decoded MON filesystem directory observation. Its wire
// format carries no cluster UUID. RawFront and RawMap retain the complete
// message front and nested map encoding; treat their bytes as read-only.
type FSMapUserUpdate struct {
	Epoch             uint32
	LegacyClientFSCID int32
	Filesystems       []cephmds.Filesystem
	// SourceGeneration identifies the local delivery session, not a native
	// Ceph map generation or proof a notification followed a new subscription.
	// Late same-topic frames may satisfy a later watch's StartEpoch.
	SourceGeneration uint64
	RawFront, RawMap []byte
}

// MapUpdate preserves a decoded MON MDS map observation. It does not select
// an MDS, establish an MDS session, or implement CephFS operations.
type MapUpdate struct {
	FSID ceph.FSID
	// FilesystemID is the locally requested subscription binding. It is not
	// encoded in the MDSMap message; MapFSName is the received wire name.
	FilesystemID int32
	Epoch        uint32
	MapFSName    string
	Map          MapMetadata
	// SourceGeneration identifies the local delivery session, not a native
	// Ceph map generation, MDS session recovery generation, or proof that a
	// notification followed a new subscription.
	SourceGeneration uint64
	// RawFront and RawMap are retained complete wire encodings. Treat their
	// bytes, and map slice fields backed by them, as read-only.
	RawFront, RawMap []byte
}

// MapDaemon preserves one daemon record, including unknown states, flags
// and feature bits. Its presence does not establish reachability or readiness.
type MapDaemon struct {
	GID                      uint64
	Name                     string
	Rank, Incarnation, State int32
	StateSequence            uint64
	Addresses                []control.MDSMapAddress
	LaggySince               control.MDSMapTime
	StandbyForRank           int32
	StandbyForName           string
	ExportTargets            []int32
	MDSFeatures              uint64
	JoinFSCID                int32
	StandbyReplay            bool
	Flags                    uint64
	Compat                   cephmds.CompatSet
}

// MapMetadata preserves the current Tentacle map fields without applying
// transitions or interpreting availability. Unknown flags, states and feature
// bytes remain raw observations. RequiredClientFeatures is the little-endian
// feature_bitset_t byte vector; it neither advertises implemented CephFS
// features nor replaces the distinct Compat and Messenger feature contracts.
type MapMetadata struct {
	Epoch, Flags, LastFailure                      uint32
	Root                                           int32
	SessionTimeout, SessionAutoclose               uint32
	MaxFileSize                                    uint64
	MaxMDS                                         int32
	Daemons                                        []MapDaemon
	DataPools                                      []int64
	CASPool                                        int64
	Compat                                         cephmds.CompatSet
	MetadataPool                                   int64
	Created, Modified                              control.MDSMapTime
	TableServer                                    int32
	In                                             []int32
	Incarnations                                   []cephmds.RankIncarnation
	Up                                             []cephmds.RankGID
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

// publicFSMapUser adds the delivering MON session's generation, which the
// FSMapUser message does not carry.
func publicFSMapUser(m mdsproto.FSMapUser, generation uint64) FSMapUserUpdate {
	return FSMapUserUpdate{
		Epoch: m.Epoch, LegacyClientFSCID: m.LegacyClientFSCID,
		Filesystems: m.Filesystems, SourceGeneration: generation, RawFront: m.RawFront, RawMap: m.RawMap,
	}
}

// publicMDSMap adds the requested filesystem ID and the delivering MON
// session's generation, which the MMDSMap message does not carry, moves the
// map's raw encoding beside the message's, and gives daemon records the
// control address and time types the other client map views use.
func publicMDSMap(m mdsproto.MDSMapMessage, filesystemID int32, generation uint64) MapUpdate {
	w := m.Map
	result := MapUpdate{
		FSID: m.FSID, FilesystemID: filesystemID,
		Epoch: m.Epoch, MapFSName: m.MapFSName, SourceGeneration: generation,
		RawFront: m.RawFront, RawMap: w.Raw,
		Map: MapMetadata{
			Epoch: w.Epoch, Flags: w.Flags, LastFailure: w.LastFailure, Root: w.Root,
			SessionTimeout: w.SessionTimeout, SessionAutoclose: w.SessionAutoclose,
			MaxFileSize: w.MaxFileSize, MaxMDS: w.MaxMDS,
			DataPools: w.DataPools, CASPool: w.CASPool, Compat: w.Compat,
			MetadataPool: w.MetadataPool, Created: control.MDSMapTime(w.Created), Modified: control.MDSMapTime(w.Modified),
			TableServer: w.TableServer, In: w.In, Incarnations: w.Incarnations, Up: w.Up, Failed: w.Failed, Stopped: w.Stopped,
			LastFailureOSDEpoch: w.LastFailureOSDEpoch, EverAllowedFeatures: w.EverAllowedFeatures,
			ExplicitlyAllowedFeatures: w.ExplicitlyAllowedFeatures, InlineDataEnabled: w.InlineDataEnabled,
			Enabled: w.Enabled, Name: w.Name, Damaged: w.Damaged, Balancer: w.Balancer,
			StandbyCountWanted: w.StandbyCountWanted, OldMaxMDS: w.OldMaxMDS,
			RetiredMinimumClientRelease: w.RetiredMinimumClientRelease, RequiredClientFeatures: w.RequiredClientFeatures,
			BalanceRankMask: w.BalanceRankMask, MaxXattrSize: w.MaxXattrSize,
			QuiesceLeader: w.QuiesceLeader, QuiesceMembers: w.QuiesceMembers,
		},
	}
	if w.Daemons != nil {
		result.Map.Daemons = make([]MapDaemon, len(w.Daemons))
		for i, d := range w.Daemons {
			p := MapDaemon{
				GID: d.GID, Name: d.Name, Rank: d.Rank, Incarnation: d.Incarnation,
				State: d.State, StateSequence: d.StateSequence, LaggySince: control.MDSMapTime(d.LaggySince),
				StandbyForRank: d.StandbyForRank, StandbyForName: d.StandbyForName, ExportTargets: d.ExportTargets,
				MDSFeatures: d.MDSFeatures, JoinFSCID: d.JoinFSCID, StandbyReplay: d.StandbyReplay,
				Flags: d.Flags, Compat: d.Compat,
			}
			if d.Addresses != nil {
				p.Addresses = make([]control.MDSMapAddress, len(d.Addresses))
				for j, a := range d.Addresses {
					p.Addresses[j] = control.MDSMapAddress{Type: a.Type, Nonce: a.Nonce, Endpoint: a.Endpoint, FlowInfo: a.FlowInfo, ScopeID: a.ScopeID}
				}
			}
			result.Map.Daemons[i] = p
		}
	}
	return result
}
