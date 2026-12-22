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
