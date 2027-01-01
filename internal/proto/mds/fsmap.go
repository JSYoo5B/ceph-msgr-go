package mds

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// FSMap retains the native envelope and the filesystem and standby views.
type FSMap struct {
	Epoch            uint32
	Filesystems      []cephmds.FilesystemMap
	Standbys         []cephmds.Daemon
	RawFront, RawMap []byte
}

// DecodeFSMap owns the full MFSMap front. Wire layout determined from
// Ceph v20.2.4 (7f793731f1b39eb4f465e960113d2363c311b964),
// src/messages/MFSMap.h and src/mds/FSMap.{h,cc} (LGPL-2.1).
// Independently written in Go. Mirror metadata is checked but retained only in RawMap.
//
// Read versions 7 and 8 with compat 6 and compatible extensions. Version 8 appends btime,
// as determined from the same files of v18.2.7
// (6b0e988052ec84cf2d4a54ff9bbbc5e720b621ad), which write version 7.
func DecodeFSMap(m message.Message, limit uint32) (decoded FSMap, decodeErr error) {
	defer codec.WrapDecode("FSMap", &decodeErr)
	if limit == 0 {
		limit = wire.DefaultLimit
	}
	raw, err := frameFront(m, codec.Header{Type: ceph.FSMapMessage, Version: 1, Compat: 1}, limit)
	if err != nil {
		return FSMap{}, err
	}
	d := wire.NewDecoderLimit(raw, limit)
	epoch := d.U32()
	version, body := clientStruct(d, 7, 8, 6)
	if body.U32() != epoch {
		body.Fail(ErrMap)
	}
	body.U64() // next filesystem ID
	body.U32() // default filesystem ID
	decodeCompat(body)
	body.Bool()
	n := body.Count(31, MaxMapEntries)
	filesystems := make([]cephmds.FilesystemMap, n)
	seen := make(map[int32]bool, n)
	for i := range filesystems {
		entryVersion, entry := clientStruct(body, 2, 2, 1)
		id := int32(entry.U32())
		blob := entry.Bytes()
		skipMirrorInfo(entry)
		codec.End(body, entryVersion, 2, entry)
		if body.Err() != nil {
			return FSMap{}, body.Err()
		}
		if seen[id] {
			return FSMap{}, ErrMap
		}
		seen[id] = true
		fs, err := clientMap.decodeMDSMap(blob, limit)
		if err != nil {
			return FSMap{}, err
		}
		filesystems[i] = cephmds.FilesystemMap{ID: id, Map: fs}
	}
	skipGIDTable(body) // daemon roles
	n = body.Count(128, MaxMapEntries)
	standbys := make([]cephmds.Daemon, n)
	for i := range standbys {
		gid := body.U64()
		standbys[i] = clientMap.decodeDaemon(body)
		if standbys[i].GID != gid || i > 0 && gid <= standbys[i-1].GID {
			body.Fail(ErrMap)
		}
	}
	skipGIDTable(body) // standby epochs
	body.Bool()        // multiple filesystems were enabled once
	if version >= 8 {
		decodeTime(body) // btime
	}
	codec.End(d, version, 8, body)
	if err := d.Done(); err != nil {
		return FSMap{}, err
	}
	return FSMap{Epoch: epoch, Filesystems: filesystems, Standbys: standbys, RawFront: raw, RawMap: raw[4:]}, nil
}

func skipGIDTable(d *wire.Decoder) {
	n := d.Count(12, MaxMapEntries)
	d.Raw(uint32(n) * 12)
}

// Check the bounded Peer and ClusterInfo records without retaining strings.
func skipMirrorInfo(entry *wire.Decoder) {
	mirrorVersion, mirror := clientStruct(entry, 1, 1, 1)
	mirror.Bool()
	n := mirror.Count(28, MaxMapEntries)
	for range n {
		peerVersion, peer := clientStruct(mirror, 1, 1, 1)
		peer.Bytes()
		remoteVersion, remote := clientStruct(peer, 1, 1, 1)
		remote.Bytes()
		remote.Bytes()
		remote.Bytes()
		codec.End(peer, remoteVersion, 1, remote)
		codec.End(mirror, peerVersion, 1, peer)
	}
	codec.End(entry, mirrorVersion, 1, mirror)
}
