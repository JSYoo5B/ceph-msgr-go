package mon

import (
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// MMonGetVersion and MMonGetVersionReply are implemented independently in Go.
// Wire format and semantics were determined from Ceph v20.2.4 commit
// 7f793731f1b39eb4f465e960113d2363c311b964:
// messages/MMonGetVersion.h, messages/MMonGetVersionReply.h and
// mon/Monitor.cc handle_get_version (LGPL-2.1; no code copied). The MON copies
// the request's header TID and payload handle into the reply.

// MonGetVersion encodes one request for a map's committed version range.
func MonGetVersion(handle uint64, what string) message.Message {
	e := wire.Encoder{}
	e.U64(handle)
	e.String(what)
	return message.Message{Type: ceph.MonGetVersionMessage, Version: 1, CompatVersion: 1, Front: e.Data, Priority: 127}
}

// MonGetVersionReplyResult is the decoded reply: the echoed handle, the
// newest committed version and (header version 2) the oldest one.
type MonGetVersionReplyResult struct {
	Handle, Newest, Oldest uint64
}

// DecodeMonGetVersionReply decodes a v1 or v2 reply and refuses trailing bytes.
func DecodeMonGetVersionReply(m message.Message, limit uint32) (decoded MonGetVersionReplyResult, decodeErr error) {
	defer codec.AbortDecode("MonGetVersionReply", &decoded, &decodeErr)
	var r MonGetVersionReplyResult
	if limit == 0 {
		limit = wire.DefaultLimit
	}
	if m.Version != 1 && m.Version != 2 {
		return r, fmt.Errorf("%w: MMonGetVersionReply %d/%d, admitted 1/1 or 2/2", wire.ErrVersion, m.Version, m.CompatVersion)
	}
	d, err := codec.ExactDecoder(m, codec.Header{Type: ceph.MonGetVersionReplyMessage, Version: m.Version, Compat: m.Version}, limit)
	if err != nil {
		return r, err
	}
	r.Handle, r.Newest = d.U64(), d.U64()
	if m.Version >= 2 {
		r.Oldest = d.U64()
	}
	if err := d.Done(); err != nil {
		return MonGetVersionReplyResult{}, err
	}
	return r, nil
}
