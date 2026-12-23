package presence

import (
	"context"

	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// LinkState is a local snapshot of a daemon session without transport cookies.
type LinkState struct {
	Closed, Ready bool
	Err           error
	Generation    uint64
	// Resumes counts resumptions (RECONNECT_OK), Resets session resets.
	Resumes, Resets uint64
	// Queued and Unacked are the messages not yet written and those
	// written and not acknowledged.
	Queued, Unacked int
	InSeq, OutSeq   uint64
	// Compression is the current transport's onwire method.
	Compression messenger.Compression
}

// Send tracks a message through its final transport outcome.
// An acknowledgement establishes receipt, not execution. A stateless
// write has no acknowledgement and ends with an unknown outcome.
type Send interface {
	// Generation identifies the intended session.
	Generation() uint64
	// State returns the current outcome and any terminal cause.
	State() (messenger.SendState, error)
	// Done closes once the outcome is final.
	Done() <-chan struct{}
	// Result waits under ctx for acknowledgement or the final error.
	Result(context.Context) error
	// WrittenIn lists up to 32 written generations and counts later ones.
	// For a stateless MON client send it records only a completed write.
	// An empty list with SendUncertain does not rule out a partial write.
	WrittenIn() ([]uint64, uint64)
	// AcknowledgedIn is zero until the peer acknowledges receipt.
	AcknowledgedIn() uint64
}

// OutboundMessage is one message to send on a daemon session (the raw
// form every role accepts); the library assigns its sequence.
type OutboundMessage struct {
	Transaction                            uint64
	Type, Priority, Version, CompatVersion uint16
	Front, Middle, Data                    []byte
}
