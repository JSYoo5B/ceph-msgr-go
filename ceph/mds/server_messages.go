package mds

import (
	"errors"
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

var (
	// ErrServerMessageContent refuses client-traffic content the pinned
	// encoder could not have written, content the selected form would drop,
	// or content that would make the encoded message exceed the frame limit.
	// An encoder returning it built nothing.
	ErrServerMessageContent = errors.New("ceph mds: invalid client traffic content at an accepting MDS")
	// ErrServerMessageVersion refuses a client-traffic header version or
	// compat the pinned encoder does not write for the session's features
	// and the message's content, or a form those features select that is not
	// implemented. It wraps wire.ErrVersion.
	ErrServerMessageVersion = fmt.Errorf("ceph mds: client traffic header version not admitted at an accepting MDS: %w", wire.ErrVersion)
)

// ClientOutbound holds exactly one message an MDS sends a client.
type ClientOutbound struct {
	// TID is the header transaction ID: the request's TID for Reply and
	// Forward, the client's flush TID (or 0) for Caps. It must be 0 for every
	// other message, whose pinned senders set none.
	TID uint64

	Session      *ClientSession
	Reply        *ClientReply
	Forward      *RequestForward
	Caps         *Caps
	Lease        *Lease
	Snap         *Snap
	Quota        *Quota
	ReclaimReply *ReclaimReply
}
