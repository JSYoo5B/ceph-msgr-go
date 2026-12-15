package mds

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
)

const (
	MaxMapEntries         uint32 = 4096
	MaxFeatureNames       uint32 = 1024
	MaxClientFeatureBytes uint32 = 64 << 10
)

// ErrMap is ceph/mds ErrMap.
var ErrMap = cephmds.ErrMap

const (
	StateDNE          int32 = 0
	StateStopped      int32 = -1
	StateCreating     int32 = -6
	StateStarting     int32 = -7
	StateNull         int32 = -10
	StateReplay       int32 = 8
	StateResolve      int32 = 9
	StateReconnect    int32 = 10
	StateRejoin       int32 = 11
	StateClientReplay int32 = 12
	StateActive       int32 = 13
	StateStopping     int32 = 14
	StateDamaged      int32 = 15
)

const (
	MapNotJoinable               uint32 = 1 << 0
	MapAllowSnaps                uint32 = 1 << 1
	MapAllowMultiMDSSnaps        uint32 = 1 << 4
	MapAllowStandbyReplay        uint32 = 1 << 5
	MapRefuseClientSession       uint32 = 1 << 6
	MapRefuseStandbyForAnotherFS uint32 = 1 << 7
	MapBalanceAutomate           uint32 = 1 << 8
	DaemonFrozen                 uint64 = 1
)

// FSMapUser has no cluster FSID on its wire. IDs are signed fs_cluster_id_t,
// independent of the UUID carried by an MDSMapMessage. Filesystems keep order.
type FSMapUser struct {
	Epoch             uint32
	LegacyClientFSCID int32
	Filesystems       []cephmds.Filesystem
	RawFront, RawMap  []byte
}

type MDSMapMessage struct {
	FSID      ceph.FSID
	Epoch     uint32
	Map       cephmds.MDSMap
	MapFSName string
	// RawFront is the complete message front and RawMap the encoded map
	// within it.
	RawFront, RawMap []byte
}
