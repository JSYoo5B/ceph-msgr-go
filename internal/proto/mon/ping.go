package mon

import (
	"bytes"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Ping requests one MON ping without a payload. Message::encode normalizes
// the native fresh empty request's default compat zero to version one.
func Ping() message.Message {
	return message.Message{Type: ceph.PingMessage, Version: 1, CompatVersion: 1, Priority: 127}
}

// PingReply decodes the MON's length-prefixed raw string, without interpreting
// its JSON. Monitor::handle_ping sets that payload before Message::encode, so
// the native reply retains compat zero (the empty-payload normalization does
// not run). Only that current producer envelope is accepted. The limit covers
// the 41-byte message header and all segments before the returned copy is made.
func PingReply(m message.Message, limit uint32) (decoded []byte, decodeErr error) {
	defer codec.WrapDecode("PingReply", &decodeErr)
	if limit == 0 {
		limit = wire.DefaultLimit
	}
	if m.Type != ceph.PingMessage || m.Transaction != 0 || m.Version != 1 || m.CompatVersion != 0 || len(m.Middle) != 0 || len(m.Data) != 0 {
		return nil, message.ErrFrame
	}
	if uint64(41)+uint64(len(m.Front))+uint64(len(m.Middle))+uint64(len(m.Data)) > uint64(limit) {
		return nil, wire.ErrLimit
	}
	d := wire.NewDecoderLimit(m.Front, limit)
	raw := d.Bytes()
	if err := d.Done(); err != nil {
		return nil, err
	}
	return bytes.Clone(raw), nil
}
