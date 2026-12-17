package mds

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// MClientReclaim and MClientReclaimReply are implemented independently in Go.
// Wire format and semantics were determined from Ceph v20.2.4 commit
// 7f793731f1b39eb4f465e960113d2363c311b964:
// messages/MClientReclaim.h, messages/MClientReclaimReply.h,
// include/ceph_fs.h:161-162 and 377, mds/Server.cc handle_client_reclaim/reclaim_session/
// finish_reclaim_session and client/Client.cc start_reclaim/finish_reclaim
// (LGPL-2.1; no code copied).
const (

	// ReclaimReset is CEPH_RECLAIM_RESET, the only flag the MDS honors.
	ReclaimReset uint32 = 1
	// ReclaimFinish is MClientReclaim::FLAG_FINISH and must travel alone.
	ReclaimFinish uint32 = 1 << 31

	// MaxReclaimUUID bounds the uuid string; native sends a printable UUID.
	MaxReclaimUUID = 256
)

// EncodeReclaim builds one MClientReclaim (header v1/compat 1). A RESET
// reclaim needs a nonempty uuid; the FINISH form carries an empty uuid and
// only that flag, as Client::finish_reclaim sends it.
func EncodeReclaim(uuid string, flags uint32) (message.Message, error) {
	switch flags {
	case ReclaimReset:
		if uuid == "" || len(uuid) > MaxReclaimUUID {
			return message.Message{}, ErrSession
		}
	case ReclaimFinish:
		if uuid != "" {
			return message.Message{}, ErrSession
		}
	default:
		return message.Message{}, ErrSession
	}
	e := wire.Encoder{}
	e.String(uuid)
	e.U32(flags)
	return message.Message{Type: ceph.ClientReclaimMessage, Priority: 127, Version: 1, CompatVersion: 1, Front: e.Data}, nil
}

// DecodeReclaimReply decodes one server reply and refuses trailing bytes.
func DecodeReclaimReply(m message.Message, limit uint32) (decoded cephmds.ReclaimReply, decodeErr error) {
	defer codec.WrapDecode("ReclaimReply", &decodeErr)
	var r cephmds.ReclaimReply
	if limit == 0 {
		limit = wire.DefaultLimit
	}
	if uint64(len(m.Front))+uint64(len(m.Middle))+uint64(len(m.Data))+41 > uint64(limit) {
		return r, wire.ErrLimit
	}
	if m.Type != ceph.ClientReclaimReplyMessage || m.Version != 1 || m.CompatVersion != 1 || len(m.Middle) != 0 || len(m.Data) != 0 {
		return r, message.ErrFrame
	}
	d := wire.NewDecoderLimit(m.Front, limit)
	r.Result = int32(d.U32())
	r.Epoch = d.U32()
	// No target addresses decode as nil.
	if r.Addresses = codec.DecodeAddresses(d); len(r.Addresses) == 0 {
		r.Addresses = nil
	}
	if err := d.Done(); err != nil {
		return cephmds.ReclaimReply{}, err
	}
	return r, nil
}
