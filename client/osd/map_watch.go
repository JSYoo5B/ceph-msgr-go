package osd

import (
	"context"
	"errors"
	"fmt"

	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"

	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"

	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// ErrMapWatchActive means another watch owns the client's OSD map subscription.
var ErrMapWatchActive = errors.New("ceph: an OSD map watch is already active")

// ErrMapWatchOverflow ends only the watch, preserving queued batches and
// other operations on the shared MON connection.
var ErrMapWatchOverflow = errors.New("ceph: MON OSD map watch buffer exceeded")

// ErrMapStreamClosed is the terminal cause of an explicitly closed map watch.
var ErrMapStreamClosed = errors.New("ceph: OSD map stream closed")

// MapOptions sets the initial epoch and queue budget for WatchMaps.
type MapOptions struct {
	// StartEpoch is inclusive. Zero requests a latest full baseline. A positive
	// epoch requests available history, with a full fallback when it was trimmed.
	StartEpoch uint32
	// MaxBufferedBytes defaults to MaxFrameSize; valid values are 1 KiB to 1 GiB.
	// Conservative envelope/slice accounting and a 64-batch cap bound the FIFO.
	MaxBufferedBytes uint32
}

// MapStream delivers raw MON maps without applying them. Next calls can run
// concurrently; each batch is delivered once. Accepted batches drain before the
// stable terminal cause. Ordinary MON disconnection triggers resubscription.
// History can be trimmed and batches duplicated; no complete-chain guarantee
// is implied. Overflow ends this watch instead of dropping incremental data.
type MapStream struct {
	client     *clientRef
	ctx        context.Context
	cancel     context.CancelFunc
	done       chan struct{}
	startEpoch uint64
	limit      uint64

	// Protected by client.mu.
	source, observed *messenger.Session
	queue            []queuedOSDMap
	bufferedBytes    uint64
	lastEpoch        uint64
	hasEpoch         bool
	terminal         error
	changed          chan struct{}
}

// WatchMaps creates the client's single explicitly requested MON OSDMap
// subscription. It requires no OSD connection or EnableOSD ticket opt-in.
// ctx owns the watch lifetime and recovery; Next's context owns only that wait.
// Success means local registration, not server permission or map delivery.
// Tentacle silently declines subscriptions without MON osd read capability.
// Reconnection requests the greatest accepted blob epoch + 1, not NewestMap or
// the epoch last consumed by Next. This is a delivery cursor, not an applied map.
// Closing is local: no remote unsubscribe is implied. MOSDMap has no generation
// identifier, so late batches from a prior watch on the same MON may arrive.
func WatchMaps(ctx context.Context, owner *control.Client, options MapOptions) (*MapStream, error) {
	c := refOf(owner)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.core.Ctx.Err() != nil {
		return nil, messenger.ErrClosed
	}
	limit := options.MaxBufferedBytes
	if limit == 0 {
		limit = c.options.MaxFrameSize
	}
	if limit < 1<<10 || limit > 1<<30 {
		return nil, errors.New("ceph: invalid OSD map watch buffer limit")
	}
	watchCtx, cancel := context.WithCancel(ctx)
	s := &MapStream{client: c, ctx: watchCtx, cancel: cancel, done: make(chan struct{}), startEpoch: uint64(options.StartEpoch), limit: uint64(limit), changed: make(chan struct{})}
	c.core.Mu.Lock()
	if c.core.Closed {
		c.core.Mu.Unlock()
		cancel()
		return nil, messenger.ErrClosed
	}
	if c.osdMaps().watch != nil {
		c.core.Mu.Unlock()
		cancel()
		return nil, ErrMapWatchActive
	}
	c.osdMaps().watch = s
	c.core.WG.Add(1)
	c.core.Mu.Unlock()
	go s.run()
	return s, nil
}

func (s *MapStream) signalLocked() {
	close(s.changed)
	s.changed = make(chan struct{})
}

func (s *MapStream) stopLocked(err error) bool {
	if s.terminal != nil {
		return false
	}
	s.terminal, s.source, s.observed = err, nil, nil
	if s.client.osdMaps().watch == s {
		s.client.osdMaps().watch = nil
	}
	s.signalLocked()
	return true
}

func (s *MapStream) stop(err error) {
	// Lifetime cancellation can run before a failed source finishes custom
	// connection cleanup/onClose. Preserve its already published fatal cause,
	// as Close does, before releasing the watch slot. Inspect errors outside mu.
	s.client.core.Mu.Lock()
	source := s.observed
	s.client.core.Mu.Unlock()
	if source != nil {
		if previous := source.Err(); client.FatalSessionError(previous) {
			s.failCurrent(source, previous)
		}
	}
	s.client.core.Mu.Lock()
	s.stopLocked(err)
	s.client.core.Mu.Unlock()
	s.cancel()
}

// Close releases the watch slot and waits for its registration worker to exit.
// Accepted batches remain readable. Closing an active watch sets its terminal
// cause to ErrMapStreamClosed; an existing terminal cause remains unchanged.
func (s *MapStream) Close() error {
	s.client.core.Mu.Lock()
	source := s.observed
	s.client.core.Mu.Unlock()
	if source != nil {
		err := source.Err()
		if client.FatalSessionError(err) {
			s.failCurrent(source, err)
		}
	}
	s.stop(ErrMapStreamClosed)
	<-s.done
	return nil
}

// Next waits for one accepted batch. Canceling ctx ends only this call and
// leaves the watch active. An already canceled ctx consumes no queued batch.
// With a live ctx, accepted batches drain before the stable terminal error.
func (s *MapStream) Next(ctx context.Context) (MapBatch, error) {
	return client.NextStreamItem(ctx, s.client.core, s.ctx, func() (MapBatch, bool, <-chan struct{}, error) {
		if len(s.queue) != 0 {
			next := s.queue[0]
			s.queue[0] = queuedOSDMap{}
			s.queue = s.queue[1:]
			s.bufferedBytes -= next.bytes
			return next.batch, true, nil, nil
		}
		return MapBatch{}, false, s.changed, s.terminal
	}, s.stop)
}

// Preserve a registered source's terminal protocol error before a replacement
// can make it stale. Custom error inspection and cancellation run outside mu.
func (c *clientRef) stopOSDMapForFailedSession(source *messenger.Session, err error) {
	if !client.FatalSessionError(err) {
		return
	}
	c.core.Mu.Lock()
	watch := c.osdMaps().watch
	if c.core.Mon == source && watch != nil && watch.observed == source {
		if !watch.stopLocked(err) {
			watch = nil
		}
	} else {
		watch = nil
	}
	c.core.Mu.Unlock()
	if watch != nil {
		watch.cancel()
	}
}

func (s *MapStream) failCurrent(source *messenger.Session, err error) bool {
	c := s.client
	c.core.Mu.Lock()
	current := s.terminal == nil && c.osdMaps().watch == s && c.core.Mon == source && s.observed == source && !c.core.Closed && c.core.AuthErr == nil
	if current {
		s.stopLocked(err)
	}
	c.core.Mu.Unlock()
	if current {
		s.cancel()
	}
	return current
}

func (s *MapStream) run() {
	defer s.client.core.WG.Done()
	defer close(s.done)
	for {
		if err := s.ctx.Err(); err != nil {
			s.stop(err)
			return
		}
		c := s.client
		c.core.Mu.Lock()
		terminal, closed, authErr := s.terminal, c.core.Closed, c.core.AuthErr
		monSession, ready, changed := c.core.Mon, c.core.MonReady, c.core.Changed
		previous := s.observed
		if monSession != previous || !ready {
			s.source = nil
		}
		c.core.Mu.Unlock()
		if terminal != nil {
			return
		}
		if closed {
			s.stop(messenger.ErrClosed)
			return
		}
		if authErr != nil {
			s.stop(authErr)
			return
		}
		if previous != nil && previous == monSession && client.FatalSessionError(previous.Err()) {
			if s.failCurrent(previous, previous.Err()) {
				return
			}
			continue
		}
		if monSession != nil && ready && monSession.Err() == nil {
			c.core.Mu.Lock()
			register := s.terminal == nil && c.core.Mon == monSession && c.core.MonReady && !c.core.Closed && c.core.AuthErr == nil && s.source != monSession
			next := s.startEpoch
			if register {
				if s.hasEpoch {
					next = max(s.startEpoch, s.lastEpoch+1) // uint64 also represents MaxUint32 + 1.
				}
				s.source, s.observed = monSession, monSession
			}
			c.core.Mu.Unlock()
			if register {
				if err := c.core.Subscribe(s.ctx, monSession, []cephmon.SubscribeItem{{What: "osdmap", Start: next}}); err != nil {
					if watchErr := s.ctx.Err(); watchErr != nil {
						s.stop(watchErr)
						return
					}
					if client.FatalSessionError(err) {
						if s.failCurrent(monSession, err) {
							return
						}
						continue
					}
					c.core.WakeMonitor()
				}
			}
		}
		var monDone <-chan struct{}
		if monSession != nil {
			monDone = monSession.Done()
		}
		select {
		case <-changed:
		case <-monDone:
			// onClose publishes changed after the session becomes terminal.
			// Wait on changed below rather than spinning on a closed Done.
			if (ready || previous == monSession) && client.FatalSessionError(monSession.Err()) {
				if s.failCurrent(monSession, monSession.Err()) {
					return
				}
			}
			select {
			case <-changed:
			case <-s.ctx.Done():
			case <-c.core.Ctx.Done():
			}
		case <-s.ctx.Done():
		case <-c.core.Ctx.Done():
		}
	}
}

func (c *clientRef) handleMonOSDMap(source *messenger.Session, m message.Message) error {
	c.core.Mu.Lock()
	s := c.osdMaps().watch
	accept := s != nil && s.acceptsLocked(source)
	fsid := c.core.FSID
	c.core.Mu.Unlock()
	if !accept {
		return nil
	}
	decoded, err := maps.DecodeOSDMessage(m, c.options.MaxFrameSize)
	if err == nil && decoded.FSID != fsid {
		err = errors.New("MON OSD map belongs to a different cluster")
	}
	if err != nil {
		err = fmt.Errorf("%w: invalid MON OSD map: %w", message.ErrFrame, err)
	}
	batch := publicOSDMapBatch(m, decoded)
	size := osdMapBatchBytes(batch)
	// A terminal source may still be inside delayed connection cleanup while
	// a previously entered callback finishes. Do not accept its late data or
	// let local overflow replace an already published fatal session cause.
	// Error inspection can invoke caller code and stays outside client.mu.
	if previous := source.Err(); previous != nil {
		c.stopOSDMapForFailedSession(source, previous)
		return err // A late decode error cannot replace Session.Fail's winner.
	}
	c.core.Mu.Lock()
	if !s.acceptsLocked(source) {
		c.core.Mu.Unlock()
		return nil
	}
	if err != nil {
		// Session.Fail arbitrates the first cause, including a writer failure
		// published while decoding. The worker and onClose observe its winner.
		c.core.Mu.Unlock()
		return err
	}
	if len(s.queue) >= 64 || size > s.limit-s.bufferedBytes {
		s.stopLocked(ErrMapWatchOverflow)
		c.core.Mu.Unlock()
		s.cancel()
		return nil
	}
	s.queue = append(s.queue, queuedOSDMap{batch: batch, bytes: size})
	s.bufferedBytes += size
	for _, blobs := range [][]cephmaps.OSDBlob{batch.FullMaps, batch.IncrementalMaps} {
		for _, blob := range blobs {
			if !s.hasEpoch || uint64(blob.Epoch) > s.lastEpoch {
				s.lastEpoch, s.hasEpoch = uint64(blob.Epoch), true
			}
		}
	}
	s.signalLocked()
	c.core.Mu.Unlock()
	return nil
}

func (s *MapStream) acceptsLocked(source *messenger.Session) bool {
	c := s.client
	return c.osdMaps().watch == s && s.terminal == nil && s.source == source && c.core.Mon == source && c.core.MonReady && !c.core.Closed && c.core.AuthErr == nil
}
