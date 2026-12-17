package mds

import (
	"bytes"
	"slices"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Independently written from pinned Ceph v20.2.4 commit
// 7f793731f1b39eb4f465e960113d2363c311b964: messages/MClientReconnect.h,
// mds/mdstypes.{h,cc} (cap_reconnect_t, snaprealm_reconnect_t) and
// include/ceph_fs.h (ceph_mds_cap_reconnect, ceph_mds_snaprealm_reconnect).
// LGPL-2.1 sources; no code copied.

const (
	reconnectVersion      = 5
	reconnectCompat       = 4
	capReconnectInfoBytes = 36
	MaxReconnectCaps      = 1 << 20
	MaxReconnectRealms    = 1 << 16
)

// EncodeReconnect builds one MClientReconnect v5/compat4. The payload is in
// the data segment, as natively; caps are ordered by inode (std::map).
// Duplicate inodes are refused.
func EncodeReconnect(caps []cephmds.CapReconnect, realms []cephmds.RealmReconnect, more bool) (message.Message, error) {
	if len(caps) > MaxReconnectCaps || len(realms) > MaxReconnectRealms {
		return message.Message{}, wire.ErrLimit
	}
	ordered := slices.Clone(caps)
	slices.SortFunc(ordered, func(a, b cephmds.CapReconnect) int {
		switch {
		case a.Ino < b.Ino:
			return -1
		case a.Ino > b.Ino:
			return 1
		}
		return 0
	})
	for i := 1; i < len(ordered); i++ {
		if ordered[i-1].Ino == ordered[i].Ino {
			return message.Message{}, ErrRequest
		}
	}
	return EncodeOrderedReconnect(ordered, realms, more)
}

// EncodeOrderedReconnect writes a chunk of a globally sorted, unique inode list.
// The caller checks ordering and uniqueness across all chunks before splitting.
func EncodeOrderedReconnect(ordered []cephmds.CapReconnect, realms []cephmds.RealmReconnect, more bool) (message.Message, error) {
	if len(ordered) > MaxReconnectCaps || len(realms) > MaxReconnectRealms {
		return message.Message{}, wire.ErrLimit
	}
	e := wire.Encoder{}
	encodeReconnectCaps(&e, ordered)
	e.U32(uint32(len(realms)))
	for _, r := range realms {
		body := wire.Encoder{}
		body.U64(r.Ino)
		body.U64(r.Seq)
		body.U64(r.Parent)
		e.Struct(1, 1, body.Data)
	}
	if more {
		e.U8(1)
	} else {
		e.U8(0)
	}
	return message.Message{Type: ceph.ClientReconnectMessage, Priority: 127, Version: reconnectVersion, CompatVersion: reconnectCompat, Data: e.Data}, nil
}

// DecodeReconnect decodes the exact v5 layout EncodeReconnect produces
// (vector comparison and synthetic MDS peers).
func DecodeReconnect(m message.Message, limit uint32) (caps []cephmds.CapReconnect, realms []cephmds.RealmReconnect, more bool, decodeErr error) {
	defer codec.WrapDecode("Reconnect", &decodeErr)
	if limit == 0 {
		limit = wire.DefaultLimit
	}
	if uint64(len(m.Front))+uint64(len(m.Middle))+uint64(len(m.Data))+41 > uint64(limit) {
		return nil, nil, false, wire.ErrLimit
	}
	if m.Type != ceph.ClientReconnectMessage || len(m.Front) != 0 || len(m.Middle) != 0 {
		return nil, nil, false, message.ErrFrame
	}
	if m.Version != reconnectVersion || m.CompatVersion != reconnectCompat {
		return nil, nil, false, wire.ErrVersion
	}
	raw := bytes.Clone(m.Data)
	d := wire.NewDecoderLimit(raw, uint32(len(raw)))
	caps = decodeReconnectCaps(d)
	n := d.Count(6+24, MaxReconnectRealms)

	if n != 0 {
		realms = make([]cephmds.RealmReconnect, n)
	}
	for i := range realms {
		b := currentStruct(d, 1, 1)
		realms[i] = cephmds.RealmReconnect{Ino: b.U64(), Seq: b.U64(), Parent: b.U64()}
		d.Fail(b.Done())
	}
	more = d.Bool()
	if err := d.Done(); err != nil {
		return nil, nil, false, err
	}
	return caps, realms, more, nil
}

// decodeReconnectCaps reads the std::map<inodeno_t, cap_reconnect_t> both
// the v5 and the v3 forms start with: ascending unique inodes, each with a
// cap_reconnect_t 2/1.
func decodeReconnectCaps(d *wire.Decoder) []cephmds.CapReconnect {
	n := d.Count(8+6+4+capReconnectInfoBytes+8, MaxReconnectCaps)
	var caps []cephmds.CapReconnect
	if n != 0 {
		caps = make([]cephmds.CapReconnect, n)
	}
	for i := range caps {
		c := cephmds.CapReconnect{Ino: d.U64()}
		if i > 0 && c.Ino <= caps[i-1].Ino {
			d.Fail(ErrRequest) // std::map keys are unique and ordered
		}
		b := currentStruct(d, 2, 1)
		c.Path = b.String()
		c.CapID, c.Wanted, c.Issued, c.SnapRealm, c.PathBase = b.U64(), b.U32(), b.U32(), b.U64(), b.U64()
		c.Flock = cloneOrNil(b.Raw(b.U32()))
		c.SnapFollows = b.U64()
		d.Fail(b.Done())
		caps[i] = c
	}
	return caps
}

// encodeReconnectCaps writes caps, already ordered by unique inode, as the
// std::map<inodeno_t, cap_reconnect_t> both the v5 and v3 forms start with.
func encodeReconnectCaps(e *wire.Encoder, caps []cephmds.CapReconnect) {
	e.U32(uint32(len(caps)))
	for _, c := range caps {
		e.U64(c.Ino)
		body := wire.Encoder{}
		body.String(c.Path)
		body.U64(c.CapID)
		body.U32(c.Wanted)
		body.U32(c.Issued)
		body.U64(c.SnapRealm)
		body.U64(c.PathBase)
		body.U32(uint32(len(c.Flock)))
		body.Raw(c.Flock)
		body.U64(c.SnapFollows)
		e.Struct(2, 1, body.Data)
	}
}
