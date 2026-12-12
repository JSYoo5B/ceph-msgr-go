package mds

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"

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
	Map          cephmds.MDSMap
	// SourceGeneration identifies the local delivery session, not a native
	// Ceph map generation, MDS session recovery generation, or proof that a
	// notification followed a new subscription.
	SourceGeneration uint64
	// RawFront and RawMap are retained complete wire encodings. Treat their
	// bytes, and map slice fields backed by them, as read-only.
	RawFront, RawMap []byte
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
// session's generation, which the MMDSMap message does not carry, and moves
// the map's raw encoding beside the message's.
func publicMDSMap(m mdsproto.MDSMapMessage, filesystemID int32, generation uint64) MapUpdate {
	return MapUpdate{
		FSID: m.FSID, FilesystemID: filesystemID,
		Epoch: m.Epoch, MapFSName: m.MapFSName, Map: m.Map, SourceGeneration: generation,
		RawFront: m.RawFront, RawMap: m.RawMap,
	}
}
