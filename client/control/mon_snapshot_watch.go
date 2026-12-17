package control

import (
	"context"
	"errors"

	"github.com/JSYoo5B/ceph-msgr-go/internal/client"

	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// monSnapshotWatch owns the lifecycle shared by the MON full-snapshot watches
// (ConfigStream, DigestStream and ServiceMapStream): the first terminal cause,
// the registered and observed MON sessions, release of the client slot that
// still names this watch, the waiter signal and the registration worker that
// follows MON recovery. Each stream keeps its typed unread value, registration
// payload, decoding, publication and errors. The FIFO log and OSDMap streams
// have different queue and cursor semantics and do not use this type.
//
// Error inspection, cancellation and Send may invoke caller code, so none of
// them runs under client.mu.
type monSnapshotWatch[S any] struct {
	client *Client
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	limit  uint64
	// slot is the client field that names the active watch of this kind and
	// self is the stream that owns this state. Only a watch still named by
	// its slot releases it, so a stale callback cannot stop a replacement.
	slot **S
	self *S
	// register sends the stream's subscription payload on an admitted MON.
	// identity is the authenticated client name captured with the decision.
	register func(ctx context.Context, mon *messenger.Session, identity string) error

	// All fields below are protected by client.mu.
	source   *messenger.Session // admitted MON this watch registered on; nil requests registration
	observed *messenger.Session // last registered MON, retained until terminal for failure attribution
	terminal error
	changed  chan struct{}
}

func newMonSnapshotWatch[S any](c *Client, ctx context.Context, cancel context.CancelFunc, limit uint64, slot **S, self *S, register func(context.Context, *messenger.Session, string) error) monSnapshotWatch[S] {
	return monSnapshotWatch[S]{client: c, ctx: ctx, cancel: cancel, done: make(chan struct{}), limit: limit, slot: slot, self: self, register: register, changed: make(chan struct{})}
}

// monSnapshotLifecycle lets the client coordinate every active snapshot watch
// without knowing its typed unread value.
type monSnapshotLifecycle interface {
	stopLocked(error) bool
	failSourceLocked(*messenger.Session, error) bool
	resetSourceLocked()
	cancelWatch()
}

// monSnapshotWatchesLocked returns the active snapshot watches. mu held.
func (c *Client) monSnapshotWatchesLocked() []monSnapshotLifecycle {
	watches := make([]monSnapshotLifecycle, 0, 3)
	if c.monWatches().config != nil {
		watches = append(watches, &c.monWatches().config.watch)
	}
	if c.monWatches().digest != nil {
		watches = append(watches, &c.monWatches().digest.watch)
	}
	if c.monWatches().serviceMap != nil {
		watches = append(watches, &c.monWatches().serviceMap.watch)
	}
	return watches
}

// stopMonSnapshotsLocked records err as the terminal cause of every active
// snapshot watch that has none and returns the watches to cancel after mu is
// released. mu held.
func (c *Client) stopMonSnapshotsLocked(err error) []monSnapshotLifecycle {
	var stopped []monSnapshotLifecycle
	for _, watch := range c.monSnapshotWatchesLocked() {
		if watch.stopLocked(err) {
			stopped = append(stopped, watch)
		}
	}
	return stopped
}

// resetMonSnapshotSourcesLocked requests a fresh full-snapshot registration
// from every active watch, including when the worker observes only the
// restoration of the same MON session after a failed candidate. mu held.
func (c *Client) resetMonSnapshotSourcesLocked() {
	for _, watch := range c.monSnapshotWatchesLocked() {
		watch.resetSourceLocked()
	}
}

// stopMonSnapshotsForFailedSession records a registered source's fatal cause
// before a replacement can make its delayed onClose callback stale.
func (c *Client) stopMonSnapshotsForFailedSession(source *messenger.Session, err error) {
	if !client.FatalSessionError(err) {
		return
	}
	var stopped []monSnapshotLifecycle
	c.core.Mu.Lock()
	for _, watch := range c.monSnapshotWatchesLocked() {
		if watch.failSourceLocked(source, err) {
			stopped = append(stopped, watch)
		}
	}
	c.core.Mu.Unlock()
	for _, watch := range stopped {
		watch.cancelWatch()
	}
}

func (w *monSnapshotWatch[S]) signalLocked() {
	close(w.changed)
	w.changed = make(chan struct{})
}

func (w *monSnapshotWatch[S]) ownsSlotLocked() bool { return *w.slot == w.self }

// stopLocked records the first terminal cause, clears both sessions, releases
// the slot only while it still names this watch and wakes every waiter.
// It reports whether this call recorded the cause. mu held.
func (w *monSnapshotWatch[S]) stopLocked(err error) bool {
	if w.terminal != nil {
		return false
	}
	w.terminal, w.source, w.observed = err, nil, nil
	if w.ownsSlotLocked() {
		*w.slot = nil
	}
	w.signalLocked()
	return true
}

func (w *monSnapshotWatch[S]) stop(err error) {
	w.client.core.Mu.Lock()
	w.stopLocked(err)
	w.client.core.Mu.Unlock()
	w.cancel()
}

func (w *monSnapshotWatch[S]) cancelWatch() { w.cancel() }

func (w *monSnapshotWatch[S]) resetSourceLocked() { w.source = nil }

// failSourceLocked stops the watch registered in the slot on the current MON
// source with that source's fatal cause. mu held.
func (w *monSnapshotWatch[S]) failSourceLocked(source *messenger.Session, err error) bool {
	return w.ownsSlotLocked() && w.client.core.Mon == source && w.observed == source && w.stopLocked(err)
}

// acceptsLocked reports whether a payload from source belongs to this watch's
// current registration on the admitted MON. mu held.
func (w *monSnapshotWatch[S]) acceptsLocked(source *messenger.Session) bool {
	c := w.client
	return w.ownsSlotLocked() && w.terminal == nil && w.source == source && c.core.Mon == source && c.core.MonReady && !c.core.Closed && c.core.AuthErr == nil
}

// closeWatch preserves an observed source's fatal cause, then records closed
// only when no earlier cause exists, and joins the registration worker.
func (w *monSnapshotWatch[S]) closeWatch(closed error) {
	w.client.core.Mu.Lock()
	source := w.observed
	w.client.core.Mu.Unlock()
	if source != nil {
		err := source.Err()
		if client.FatalSessionError(err) {
			w.registration().FailCurrent(source, err)
		}
	}
	w.stop(closed)
	<-w.done
}

// run registers on each admitted MON session until the watch is terminal.
func (w *monSnapshotWatch[S]) run() {
	defer w.client.core.WG.Done()
	defer close(w.done)
	w.registration().Run(w.ctx)
}
func (w *monSnapshotWatch[S]) registration() client.Registration[string] {
	return client.Registration[string]{Core: w.client.core,
		Terminal: &w.terminal,
		Source:   &w.source, Observed: &w.observed,
		ActiveLocked: w.ownsSlotLocked,
		StopLocked:   w.stopLocked, Stop: w.stop, Cancel: w.cancel,
		PrepareLocked: func(*messenger.Session) (string, error) { return w.client.core.Auth.Name, nil },
		Send:          w.register}
}

// startSnapshot installs a single watch and gives its worker a client lifetime slot.
func startSnapshot[S any](ctx context.Context, c *Client, limit uint32, makeStream func(*Client, context.Context, context.CancelFunc, uint64) *S, state func(*S) *monSnapshotWatch[S]) (*S, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.core.Ctx.Err() != nil {
		return nil, messenger.ErrClosed
	}
	if limit == 0 {
		limit = c.options.MaxFrameSize
	}
	if limit < 1<<10 || limit > 1<<30 {
		return nil, errors.New("ceph: invalid snapshot buffer limit")
	}
	lifetime, cancel := context.WithCancel(ctx)
	stream := makeStream(c, lifetime, cancel, uint64(limit))
	w := state(stream)
	c.core.Mu.Lock()
	if c.core.Closed || *w.slot != nil {
		err := ErrWatchActive
		if c.core.Closed {
			err = messenger.ErrClosed
		}
		c.core.Mu.Unlock()
		cancel()
		return nil, err
	}
	*w.slot = stream
	c.core.WG.Add(1)
	c.core.Mu.Unlock()
	go w.run()
	return stream, nil
}

// handleSnapshot rechecks ownership after decoding so a stale source can
// neither publish nor terminate the replacement watch.
func handleSnapshot[S, V any](c *Client, source *messenger.Session, slot **S, state func(*S) *monSnapshotWatch[S], decode func() (V, uint64, error), publish func(*S, V)) error {
	c.core.Mu.Lock()
	s := *slot
	if s == nil || !state(s).acceptsLocked(source) {
		c.core.Mu.Unlock()
		return nil
	}
	w := state(s)
	c.core.Mu.Unlock()
	value, size, err := decode()
	c.core.Mu.Lock()
	if !w.acceptsLocked(source) {
		c.core.Mu.Unlock()
		return nil
	}
	if err != nil || size > w.limit {
		cause := err
		if cause == nil {
			cause = ErrWatchOverflow
		}
		w.stopLocked(cause)
		c.core.Mu.Unlock()
		w.cancel()
		return err
	}
	publish(s, value)
	w.signalLocked()
	c.core.Mu.Unlock()
	return nil
}
