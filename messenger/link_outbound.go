package messenger

import (
	"context"
	"slices"
	"sync"

	"github.com/JSYoo5B/ceph-msgr-go/message"
)

// SendState is a send's outcome so far.
type SendState uint8

const (
	// SendQueued: not yet written.
	SendQueued SendState = iota
	// SendWritten: written at least once, not acknowledged.
	SendWritten
	// SendAcknowledged: the peer's messenger received it (final).
	SendAcknowledged
	// SendNotSent: discarded before any write (final).
	SendNotSent
	// SendUncertain: written, then discarded unacknowledged (final).
	SendUncertain
)

// maxWrittenGenerations bounds Outbound.WrittenIn: one entry per session a
// carried message was written in.
const maxWrittenGenerations = 32

// Outbound is one queued message's send handle. A write starts the
// period of uncertain delivery, even if it fails before the first byte.
// WrittenIn tracks attempts across generations. AcknowledgedIn identifies
// the acknowledging generation and cannot settle earlier attempts.
type Outbound struct {
	// Link writers take the link lock first. Observers need only mu,
	// so retaining a result cannot pin the link or its other messages.
	mu         sync.Mutex
	charge     uint64
	message    message.Message
	generation uint64
	seq        uint64
	written    bool
	state      SendState
	cause      error
	done       chan struct{}
	// writtenIn lists the generations the message was written in, in
	// order; writtenMore counts later ones beyond the bound. lastWritten
	// is the generation of the latest write, kept apart from the bounded
	// list so a rewrite in that generation is not counted again once the
	// list is full. ackedIn is the generation of the acknowledgement.
	writtenIn   []uint64
	writtenMore uint64
	lastWritten uint64
	ackedIn     uint64
}

func (l *Link) finishLocked(o *Outbound, state SendState, cause error) { // link mu held
	if o.state >= SendAcknowledged {
		return
	}
	l.queuedBytes -= o.charge
	o.message = message.Message{}
	o.mu.Lock()
	defer o.mu.Unlock()
	if state == SendAcknowledged {
		o.ackedIn = l.identity.Generation
	}
	o.state, o.cause = state, cause
	close(o.done)
}

func (o *Outbound) noteWrittenLocked(generation uint64) {
	if len(o.writtenIn) > 0 && o.lastWritten == generation {
		return
	}
	o.lastWritten = generation
	if len(o.writtenIn) < maxWrittenGenerations {
		o.writtenIn = append(o.writtenIn, generation)
	} else {
		o.writtenMore++
	}
}

// Generation is the session generation the message was sent for.
func (o *Outbound) Generation() uint64 { return o.generation }

// WrittenIn returns the generations the message was written in, in order
// (the first one is Generation unless it was carried before its first
// write), at most 32 of them; more counts the later ones not listed. A
// write in a generation other than AcknowledgedIn stays uncertain: that
// session's peer instance may have received the message.
func (o *Outbound) WrittenIn() (generations []uint64, more uint64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Clone(o.writtenIn), o.writtenMore
}

// AcknowledgedIn is the generation whose peer acknowledged the message,
// zero unless the outcome is SendAcknowledged.
func (o *Outbound) AcknowledgedIn() uint64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.ackedIn
}

// Done is closed once the outcome is final.
func (o *Outbound) Done() <-chan struct{} { return o.done }

// State returns the outcome so far and, when final and not acknowledged,
// its cause.
func (o *Outbound) State() (SendState, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.state, o.cause
}

// Result returns nil once acknowledged, an error wrapping ErrNotSent when
// discarded before any write, or an *OutcomeUnknownError when written and
// then discarded. ctx bounds only this wait.
func (o *Outbound) Result(ctx context.Context) error {
	select {
	case <-o.done:
	case <-ctx.Done():
		return ctx.Err()
	}
	state, cause := o.State()
	switch state {
	case SendAcknowledged:
		return nil
	case SendNotSent:
		return notSent(cause)
	}
	return &OutcomeUnknownError{Cause: cause}
}
