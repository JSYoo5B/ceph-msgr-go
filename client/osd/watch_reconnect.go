package osd

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
)

var (
	// ErrWatchReconnect means there is no confirmed registration usable for reconnect.
	ErrWatchReconnect = errors.New("ceph: watch has no usable confirmed registration for reconnect")
	// ErrWatchSuperseded means a newer connection took over delivery.
	ErrWatchSuperseded = errors.New("ceph: watch delivery moved to a newer connection")
)

// A private receipt proves an initial successful WATCH, not current liveness.
// Pinned Ceph 20.2.4 7f793731f1b39eb4f465e960113d2363c311b964:
// Objecter.cc:_send_linger increments register_gen for RECONNECT; PrimaryLogPG
// looks up (cookie, authenticated entity), returning ENOTCONN without WATCH
// fallback. Watch.cc:connect may redeliver in-progress notifications. No native
// implementation is copied (LGPL-2.1 source).
type osdWatchRegistration struct {
	client                  *clientRef
	globalID                uint64
	owner                   *WatchStream // guarded by client.mu, as are the following fields
	lastSessionGeneration   uint64
	generation              uint32
	removed, removalUnknown bool
	gate                    chan struct{} // serializes explicit controls and ownership transfer
}

func (w *WatchStream) confirmWatchRegistration() {
	c := w.connection.client
	r := &osdWatchRegistration{client: c, globalID: w.connection.globalID, owner: w, lastSessionGeneration: w.connection.generation, generation: w.options.RegistrationGeneration, gate: make(chan struct{}, 1)}
	r.gate <- struct{}{}
	// The initial public handle is not exposed before this successful receipt
	// is installed. The pointer is immutable thereafter.
	w.registration = r
}

func (r *osdWatchRegistration) acquire(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-r.client.core.Ctx.Done():
		return messenger.ErrClosed
	case <-r.gate:
	}
	if err := ctx.Err(); err != nil {
		r.release()
		return err
	}
	return nil
}
func (r *osdWatchRegistration) release() { r.gate <- struct{}{} }

func (w *WatchStream) performWatchOperation(ctx context.Context, epoch uint32, op Operation) (Reply, error) {
	r := w.registration
	if r == nil {
		return w.performRequest(ctx, epoch, op)
	}
	// A handoff may be waiting for its ordinary server reply while holding the
	// control gate. Superseded handles must fail locally without waiting for
	// that unrelated outcome. Check again after acquisition to fence a handoff
	// that races this first check.
	r.client.core.Mu.Lock()
	current := r.owner == w
	r.client.core.Mu.Unlock()
	if !current {
		return Reply{}, ErrWatchSuperseded
	}
	if err := r.acquire(ctx); err != nil {
		return Reply{}, err
	}
	defer r.release()
	r.client.core.Mu.Lock()
	current = r.owner == w
	removed := r.removed
	r.client.core.Mu.Unlock()
	if !current {
		return Reply{}, ErrWatchSuperseded
	}
	if removed {
		return Reply{}, ErrWatchReconnect
	}
	reply, err := w.performRequest(ctx, epoch, op)
	if op.Code == WatchOperation && op.Watch.Action == cephosd.WatchUnwatch {
		r.client.core.Mu.Lock()
		if err == nil {
			r.removed = true
		} else {
			var unknown *messenger.OutcomeUnknownError
			if errors.As(err, &unknown) {
				r.removalUnknown = true
			}
		}
		r.client.core.Mu.Unlock()
	}
	return reply, err
}

// Validate the entire caller-owned wire input before transferring authority.
// This is a single fixed operation, so use the real negotiated encoder rather
// than duplicating its epoch, time, snapshot, feature and size constraints.
// Generation is fixed-width and accepts every uint32; its checked increment is
// assigned only after acquiring the registration gate.
func (o *Connection) preflightWatchReconnect(request Request, cookie uint64) error {
	input := osdproto.Request{
		ClientInc: request.ClientIncarnation, MTimeSeconds: request.ModificationTime.Seconds, MTimeNanoseconds: request.ModificationTime.Nanoseconds,
		MapEpoch: request.MapEpoch, Object: request.Object.Name, Hash: request.Object.Hash,
		Locator:    cephosd.Locator{Pool: request.Object.Pool, Key: request.Object.Key, Namespace: request.Object.Namespace, Hash: -1},
		Operations: []osdproto.Operation{{Code: ceph.OSDOpWatch, Watch: cephosd.WatchInput{Cookie: cookie, Action: cephosd.WatchReconnect}}},
		ReadSnap:   request.ReadSnapshot, SnapSeq: request.SnapContext.Sequence, Snaps: request.SnapContext.Snapshots, OrderSnap: request.OrderSnapshots,
	}
	var err error
	if p := request.Placement; p != nil {
		pg := osdproto.PG{Pool: p.PG.Pool, Seed: p.PG.Seed}
		if o.client.options.OSDProfile.RequestV9() {
			_, err = osdproto.EncodeRequestV9(osdproto.RoutedRequest{Request: input, PG: pg, Shard: p.wireShard()}, o.features, o.client.options.MaxFrameSize)
		} else {
			_, err = osdproto.EncodeRequestV8(osdproto.RoutedRequest{Request: input, PG: pg, Shard: p.wireShard()}, o.features, o.client.options.MaxFrameSize)
		}
	} else {
		_, err = osdproto.EncodeRequest(input, o.features, o.client.options.MaxFrameSize)
	}
	if errors.Is(err, osdproto.ErrFeatures) {
		return fmt.Errorf("%w: %w", ceph.ErrFeatures, err)
	}
	return err
}

// ReconnectWatch explicitly attaches a confirmed registration to a newer OSD
// connection of the same control.Client and authenticated GlobalID. request supplies
// updated caller-owned routing/placement and no Operations; its object and
// client incarnation must match the original watch. The cookie is preserved,
// while registration generation increments. Nothing discovers or retries a
// target, registers a missing watch or replays a notify.
//
// Ownership transfers locally before one RECONNECT submission. The old stream
// retains its accepted events and first terminal cause, but cannot send Ping,
// Unwatch or ACK afterward. A handle returned together with an operation error
// owns the receipt, including when the remote outcome is unknown. There is no
// rollback; another attempt requires that handle and a newer connection.
//
// Only a handle whose initial WATCH succeeded can reconnect; an unknown
// initial outcome or an uncertain Unwatch gives no such proof. The OSD looks
// the registration up by cookie and authenticated entity and answers a
// missing one with -ENOTCONN, and a missing object with -ENOENT; neither falls
// back to a fresh WATCH (Objecter.cc _send_linger, PrimaryLogPG.cc). Watch.cc
// connect can redeliver pending notifications, so deduplication across
// generations is the caller's; an old-generation event cannot be acknowledged
// through the new handle. The OSD's original watch timeout stays in force.
func (o *Connection) ReconnectWatch(ctx context.Context, previous *Watch, request Request) (*Watch, Reply, error) {
	if err := ctx.Err(); err != nil {
		return nil, Reply{}, err
	}
	if previous == nil || previous.WatchStream == nil || previous.notifier || previous.registration == nil {
		return nil, Reply{}, ErrWatchReconnect
	}
	old := previous.WatchStream
	r := old.registration
	if r.client != o.client || request.Object != old.request.Object || request.ClientIncarnation != old.request.ClientIncarnation {
		return nil, Reply{}, ErrWatchReconnect
	}
	request, options, err := o.prepareWatchStream(request, old.options)
	if err != nil {
		return nil, Reply{}, err
	}
	if err := o.preflightWatchReconnect(request, old.cookie); err != nil {
		return nil, Reply{}, err
	}
	if err := r.acquire(ctx); err != nil {
		return nil, Reply{}, err
	}
	defer r.release()
	c := o.client
	c.core.Mu.Lock()
	if r.owner != old {
		c.core.Mu.Unlock()
		return nil, Reply{}, ErrWatchSuperseded
	}
	if r.removed || r.removalUnknown || r.generation == math.MaxUint32 || o.generation <= r.lastSessionGeneration || o == old.connection {
		c.core.Mu.Unlock()
		return nil, Reply{}, ErrWatchReconnect
	}
	if c.core.Closed || o.closed || o.session == nil || c.osdConns().conns.Get(o.target.ID) != o {
		c.core.Mu.Unlock()
		return nil, Reply{}, messenger.ErrClosed
	}
	if c.core.Auth.GlobalID != r.globalID || o.globalID != r.globalID {
		c.core.Mu.Unlock()
		return nil, Reply{}, ErrWatchReconnect
	}
	if err := o.session.Err(); err != nil {
		c.core.Mu.Unlock()
		return nil, Reply{}, err
	}
	if o.watchState == nil {
		o.watchState = &osdWatchState{streams: make(map[uint64]*WatchStream)}
	}
	if len(o.watchState.streams) >= 64 {
		c.core.Mu.Unlock()
		return nil, Reply{}, ErrWatchLimit
	}
	if o.watchState.streams[old.cookie] != nil {
		c.core.Mu.Unlock()
		return nil, Reply{}, ErrWatchReconnect
	}
	r.generation++
	options.RegistrationGeneration = r.generation
	next := &WatchStream{connection: o, cookie: old.cookie, request: request, options: options, changed: make(chan struct{}), registration: r}
	// Each cookie/session pair is used once. Merely incrementing the WATCH
	// generation cannot fence late events: MWatchNotify carries no such field.
	old.finishLocked(ErrWatchSuperseded)
	r.owner, r.lastSessionGeneration = next, o.generation
	o.watchState.streams[next.cookie] = next
	c.core.Mu.Unlock()
	op := Operation{Code: WatchOperation, Watch: cephosd.WatchInput{Cookie: next.cookie, Action: cephosd.WatchReconnect, Generation: r.generation}}
	reply, err := next.performRequest(ctx, request.MapEpoch, op)
	if err != nil {
		next.finish(err)
	}
	return &Watch{next}, reply, err
}
