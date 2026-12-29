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
// Structure versions 7 and 8 with compat 6 are accepted. Version 8 appends btime,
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
	version := uint8(8)
	if len(raw) > 4 && raw[4] == 7 {
		version = 7
	}
	body := currentStruct(d, version, 6)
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
		entry := currentStruct(body, 2, 1)
		id := int32(entry.U32())
		blob := entry.Bytes()
		skipMirrorInfo(entry)
		if err := entry.Done(); err != nil {
			return FSMap{}, err
		}
		if seen[id] {
			return FSMap{}, ErrMap
		}
		seen[id] = true
		fs, err := decodeMDSMap(blob, limit)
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
		standbys[i] = decodeDaemon(body)
		if standbys[i].GID != gid || i > 0 && gid <= standbys[i-1].GID {
			body.Fail(ErrMap)
		}
	}
	skipGIDTable(body) // standby epochs
	body.Bool()        // multiple filesystems were enabled once
	if version >= 8 {
		decodeTime(body) // btime
	}
	d.Fail(body.Done())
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
	mirror := currentStruct(entry, 1, 1)
	mirror.Bool()
	n := mirror.Count(28, MaxMapEntries)
	for range n {
		peer := currentStruct(mirror, 1, 1)
		peer.Bytes()
		remote := currentStruct(peer, 1, 1)
		remote.Bytes()
		remote.Bytes()
		remote.Bytes()
		peer.Fail(remote.Done())
		mirror.Fail(peer.Done())
	}
	entry.Fail(mirror.Done())
}
