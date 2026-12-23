package mds

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

var (
	// ErrMapCounterExhausted means a watch ID or source generation cannot advance.
	ErrMapCounterExhausted = errors.New("ceph: map watch counter exhausted")
	// ErrFSMapUserWatchActive rejects a second directory watch.
	ErrFSMapUserWatchActive = errors.New("ceph: a filesystem directory watch is already active")
	// ErrMapWatchActive rejects a second MDS map watch.
	ErrMapWatchActive = errors.New("ceph: an MDS map watch is already active")
	// ErrFSMapUserStreamClosed marks local directory stream closure.
	ErrFSMapUserStreamClosed = errors.New("ceph: filesystem directory stream closed")
	// ErrMapStreamClosed marks local map stream closure.
	ErrMapStreamClosed = errors.New("ceph: MDS map stream closed")
	// ErrMapSourceBound prevents associating untagged MMDSMap replies with a
	// second watch on the same MON session, even after the first watch closes.
	ErrMapSourceBound = errors.New("ceph: MON session already bound to another MDS map watch")
	// ErrMapWatchOverflow reports exhaustion of the FIFO or byte budget.
	ErrMapWatchOverflow = errors.New("ceph: MON map watch buffer exceeded")
	// ErrMapEpochExhausted marks delivery of the last representable epoch.
	ErrMapEpochExhausted = errors.New("ceph: MON map epoch exhausted")
)

// FSMapUserOptions controls the raw filesystem directory stream.
type FSMapUserOptions struct {
	// StartEpoch is inclusive; zero asks for the latest observation.
	StartEpoch uint32
	// MaxBufferedBytes defaults to MaxFrameSize; valid values are 1 KiB to 1 GiB.
	// Accounting includes decoded metadata; the FIFO also permits at most 64 maps.
	MaxBufferedBytes uint32
}

// MapOptions controls an explicitly identified filesystem's raw map stream.
type MapOptions struct {
	// StartEpoch is inclusive; zero asks for the latest observation.
	StartEpoch uint32
	// MaxBufferedBytes defaults to MaxFrameSize; valid values are 1 KiB to 1 GiB.
	// The FIFO also permits at most 64 maps.
	MaxBufferedBytes uint32
}

// FSMapUserStream delivers raw filesystem directory observations. Duplicate
// and decreasing epochs are ignored. Recovery requests the greatest accepted
// epoch + 1; retained history and delivery of every epoch are not guaranteed.
// Close and lifetime cancellation are local and preserve accepted queued maps.
// A new watch may observe late same-topic frames from an earlier watch if they
// satisfy StartEpoch. SourceGeneration is local delivery context, not proof a
// map was generated or sent after registration.
type FSMapUserStream struct{ watch *monMDSMapWatch }

// MapStream delivers raw metadata for a caller-supplied filesystem ID.
// MMDSMap does not carry that ID. One watch owns each MON source permanently
// until the source closes; closing this stream does not permit a second MDS
// map watch on that same MON session. Use a fresh control.Client for another watch.
// Recovery on a fresh MON retains the explicit ID and highest accepted epoch.
// Duplicate/decreasing epochs are ignored; no complete history is promised.
// A map is accepted only when its cluster UUID equals the authenticated
// cluster's and its outer epoch equals the inner map epoch. Queue overflow
// ends the stream with ErrMapWatchOverflow instead of dropping maps, and
// accepting epoch MaxUint32 ends it with ErrMapEpochExhausted.
// This API establishes no MDS daemon session or CephFS operation support.
type MapStream struct{ watch *monMDSMapWatch }

type mapTopic uint8

const (
	directoryMap mapTopic = iota
	fullMap
	rankMap
)

type mdsMapBinding struct {
	watchID      uint64
	filesystemID int32
}
type queuedMONMDSMap struct {
	next  *queuedMONMDSMap
	full  *FSMapUpdate
	fs    FSMapUserUpdate
	mds   MapUpdate
	bytes uint64
}
type monMDSMapWatch struct {
	client       *clientRef
	ctx          context.Context
	cancel       context.CancelFunc
	done         chan struct{}
	topic        mapTopic
	once         bool
	filesystemID int32
	id           uint64
	startEpoch   uint64
	limit        uint64
	// All remaining fields are protected by client.mu.
	source, observed     *messenger.Session
	generation           uint64
	requested            uint64
	queueHead, queueTail *queuedMONMDSMap
	queueCount           int
	bufferedBytes        uint64
	lastEpoch            uint32
	hasEpoch             bool
	terminal             error
	changed              chan struct{}
}

// WatchFSMapUser requires EnableMDSMaps set before control.Dial. Success means local
// registration, not MON permission or map delivery. ctx owns the stream's
// lifetime; a Next context controls only that wait. No filesystem is selected.
// Without EnableMDSMaps the error matches both ErrDisabled and ceph.ErrFeatures.
func WatchFSMapUser(ctx context.Context, owner *control.Client, options FSMapUserOptions) (*FSMapUserStream, error) {
	c := refOf(owner)
	s, err := c.watchMONMDSMap(ctx, directoryMap, 0, options.StartEpoch, options.MaxBufferedBytes, false)
	if err != nil {
		return nil, err
	}
	return &FSMapUserStream{watch: s}, nil
}

// WatchMaps requires EnableMDSMaps and an explicit nonnegative filesystem
// ID. Unlike OSD maps, this requires a routing key separate from optional
// buffer settings because zero is itself a valid filesystem ID. It never resolves a name or chooses a default filesystem. Closing is a
// local action, without a wire unsubscribe or remote cancellation guarantee.
// Without EnableMDSMaps the error matches both ErrDisabled and ceph.ErrFeatures.
func WatchMaps(ctx context.Context, owner *control.Client, filesystemID int32, options MapOptions) (*MapStream, error) {
	c := refOf(owner)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.core.Ctx.Err() != nil {
		return nil, messenger.ErrClosed
	}
	if filesystemID < 0 {
		return nil, errors.New("ceph: invalid filesystem ID")
	}
	s, err := c.watchMONMDSMap(ctx, rankMap, filesystemID, options.StartEpoch, options.MaxBufferedBytes, false)
	if err != nil {
		return nil, err
	}
	return &MapStream{watch: s}, nil
}

func (c *clientRef) watchMONMDSMap(ctx context.Context, topic mapTopic, id int32, epoch, limit uint32, once bool) (*monMDSMapWatch, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.core.Ctx.Err() != nil {
		return nil, messenger.ErrClosed
	}
	if !c.options.EnableMDSMaps {
		return nil, fmt.Errorf("%w: EnableMDSMaps was not selected before Dial", errors.Join(ErrDisabled, ceph.ErrFeatures))
	}
	if limit == 0 {
		limit = c.options.MaxFrameSize
	}
	if limit < 1<<10 || limit > 1<<30 {
		return nil, errors.New("ceph: invalid MON map watch buffer limit")
	}
	watchCtx, cancel := context.WithCancel(ctx)
	s := &monMDSMapWatch{client: c, ctx: watchCtx, cancel: cancel, done: make(chan struct{}), topic: topic, once: once, filesystemID: id, startEpoch: uint64(epoch), limit: uint64(limit), changed: make(chan struct{})}
	c.core.Mu.Lock()
	var err error
	switch {
	case c.core.Closed || c.core.Ctx.Err() != nil:
		err = messenger.ErrClosed
	case c.core.AuthErr != nil:
		err = c.core.AuthErr
	case topic == rankMap && c.mdsMaps().mdsMap != nil:
		err = ErrMapWatchActive
	case topic == fullMap && c.mdsMaps().fullMap != nil:
		err = ErrFSMapWatchActive
	case topic == directoryMap && c.mdsMaps().fsMap != nil:
		err = ErrFSMapUserWatchActive
	case topic == rankMap && c.mdsMaps().bindings[c.core.Mon].watchID != 0:
		err = ErrMapSourceBound
	case c.mdsMaps().nextWatchID == math.MaxUint64:
		err = ErrMapCounterExhausted
	}
	if err != nil {
		c.core.Mu.Unlock()
		cancel()
		return nil, err
	}
	c.mdsMaps().nextWatchID++
	s.id = c.mdsMaps().nextWatchID
	*s.slotLocked() = s
	c.core.WG.Add(1)
	c.core.Mu.Unlock()
	go s.run()
	return s, nil
}

// Next consumes one observation. An already canceled context consumes nothing.
// Queued observations drain before the stable terminal cause.
func (s *FSMapUserStream) Next(ctx context.Context) (FSMapUserUpdate, error) {
	q, e := s.watch.next(ctx)
	return q.fs, e
}

// Next consumes one MDSMap observation. ctx bounds only this wait; an already
// canceled context consumes nothing. Queued observations drain before the
// stable terminal cause.
func (s *MapStream) Next(ctx context.Context) (MapUpdate, error) {
	q, e := s.watch.next(ctx)
	return q.mds, e
}

// Close ends the watch and waits for its registration worker. Accepted
// observations remain readable. ErrFSMapUserStreamClosed then becomes the
// terminal cause only when no earlier cause, such as ErrMapWatchOverflow
// or a source failure, was recorded. It always returns nil.
func (s *FSMapUserStream) Close() error { return s.watch.close(ErrFSMapUserStreamClosed) }

// Close ends the watch and waits for its registration worker. Accepted
// observations remain readable. ErrMapStreamClosed then becomes the
// terminal cause only when no earlier cause, such as ErrMapWatchOverflow
// or a source failure, was recorded. It always returns nil.
func (s *MapStream) Close() error { return s.watch.close(ErrMapStreamClosed) }

func (s *monMDSMapWatch) signalLocked() { close(s.changed); s.changed = make(chan struct{}) }
func (s *monMDSMapWatch) slotLocked() **monMDSMapWatch {
	w := s.client.mdsMaps()
	switch s.topic {
	case rankMap:
		return &w.mdsMap
	case fullMap:
		return &w.fullMap
	default:
		return &w.fsMap
	}
}
func (s *monMDSMapWatch) activeLocked() bool { return *s.slotLocked() == s }
func (s *monMDSMapWatch) stopLocked(err error) bool {
	if s.terminal != nil {
		return false
	}
	s.terminal = err
	s.source = nil
	s.observed = nil
	if s.activeLocked() {
		*s.slotLocked() = nil
	}
	s.signalLocked()
	return true
}
func (s *monMDSMapWatch) stop(err error) {
	c := s.client
	s.registration().PreserveFailure()
	c.core.Mu.Lock()
	s.stopLocked(err)
	c.core.Mu.Unlock()
	s.cancel()
}
func (s *monMDSMapWatch) close(err error) error { s.stop(err); <-s.done; return nil }
func (s *monMDSMapWatch) next(ctx context.Context) (queuedMONMDSMap, error) {
	return client.NextStreamItem(ctx, s.client.core, s.ctx, func() (queuedMONMDSMap, bool, <-chan struct{}, error) {
		if s.queueHead != nil {
			q := *s.queueHead
			s.queueHead = q.next
			q.next = nil
			s.queueCount--
			if s.queueHead == nil {
				s.queueTail = nil
			}
			s.bufferedBytes -= q.bytes
			return q, true, nil, nil
		}
		return queuedMONMDSMap{}, false, s.changed, s.terminal
	}, s.stop)
}
func (c *clientRef) stopMDSMapsForFailedSession(source *messenger.Session, err error) {
	if !client.FatalSessionError(err) {
		return
	}
	c.core.Mu.Lock()
	watches := []*monMDSMapWatch{c.mdsMaps().fsMap, c.mdsMaps().fullMap, c.mdsMaps().mdsMap}
	var stopped []*monMDSMapWatch
	for _, s := range watches {
		if s != nil && s.registration().FailSourceLocked(source, err) {
			stopped = append(stopped, s)
		}
	}
	c.core.Mu.Unlock()
	for _, s := range stopped {
		s.cancel()
	}
}
func (c *clientRef) resetMDSMapSourcesLocked() {
	for _, s := range []*monMDSMapWatch{c.mdsMaps().fsMap, c.mdsMaps().fullMap, c.mdsMaps().mdsMap} {
		if s != nil {
			s.source = nil
		}
	}
}
func (c *clientRef) stopMDSMapWatchesLocked(err error) []*monMDSMapWatch {
	var stopped []*monMDSMapWatch
	for _, s := range []*monMDSMapWatch{c.mdsMaps().fsMap, c.mdsMaps().fullMap, c.mdsMaps().mdsMap} {
		if s != nil && s.stopLocked(err) {
			stopped = append(stopped, s)
		}
	}
	return stopped
}
func (s *monMDSMapWatch) run() {
	defer s.client.core.WG.Done()
	defer close(s.done)
	s.registration().Run(s.ctx)
}
func (s *monMDSMapWatch) registration() client.Registration[uint64] {
	c := s.client
	return client.Registration[uint64]{Core: c.core,
		Terminal: &s.terminal,
		Source:   &s.source, Observed: &s.observed,
		ActiveLocked: s.activeLocked,
		StopLocked:   s.stopLocked, Stop: s.stop, Cancel: s.cancel,
		PrepareLocked: func(monSession *messenger.Session) (uint64, error) {
			next := s.startEpoch
			var localErr error
			if s.hasEpoch {
				next = max(s.startEpoch, uint64(s.lastEpoch)+1)
			}
			if s.topic == rankMap {
				binding := c.mdsMaps().bindings[monSession]
				if binding.watchID != 0 && (binding.watchID != s.id || binding.filesystemID != s.filesystemID) {
					localErr = ErrMapSourceBound
				} else {
					if c.mdsMaps().bindings == nil {
						c.mdsMaps().bindings = make(map[*messenger.Session]mdsMapBinding)
					}
					c.mdsMaps().bindings[monSession] = mdsMapBinding{s.id, s.filesystemID}
				}
			}
			generation := c.mdsMaps().sourceGenerations[monSession]
			if generation == 0 && c.mdsMaps().generation == math.MaxUint64 {
				localErr = ErrMapCounterExhausted
			}
			if localErr == nil {
				if generation == 0 {
					c.mdsMaps().generation++
					generation = c.mdsMaps().generation
					if c.mdsMaps().sourceGenerations == nil {
						c.mdsMaps().sourceGenerations = make(map[*messenger.Session]uint64)
					}
					c.mdsMaps().sourceGenerations[monSession] = generation
				}
				s.generation = generation
				s.requested = next
			}
			return next, localErr
		},
		Send: func(ctx context.Context, monSession *messenger.Session, next uint64) error {
			item := cephmon.SubscribeItem{What: "fsmap.user", Start: next}
			if s.topic == rankMap {
				item = mon.MDSMapItem(s.filesystemID, next)
			}
			if s.topic == fullMap {
				item.What = "fsmap"
				if s.once {
					item.Flags = 1 // CEPH_SUBSCRIBE_ONETIME, Ceph v20.2.4 src/include/ceph_fs.h
				}
			}
			return c.core.Subscribe(ctx, monSession, []cephmon.SubscribeItem{item})
		}}
}
func (s *monMDSMapWatch) acceptsLocked(source *messenger.Session) bool {
	c := s.client
	return s.activeLocked() && s.terminal == nil && s.source == source && c.core.Mon == source && c.core.MonReady && !c.core.Closed && c.core.AuthErr == nil
}
func (c *clientRef) handleMonMDSMap(source *messenger.Session, m message.Message) error {
	c.core.Mu.Lock()
	s := c.mdsMaps().fsMap
	switch m.Type {
	case ceph.FSMapMessage:
		s = c.mdsMaps().fullMap
	case ceph.MDSMapMessage:
		s = c.mdsMaps().mdsMap
	}
	accept := s != nil && s.acceptsLocked(source)
	fsid := c.core.FSID
	c.core.Mu.Unlock()
	if !accept {
		return nil
	}
	var q queuedMONMDSMap
	var epoch uint32
	var err error
	switch s.topic {
	case rankMap:
		var decoded mdsproto.MDSMapMessage
		decoded, err = mdsproto.DecodeMDSMapMessage(m, c.options.MaxFrameSize)
		if err == nil && decoded.FSID != fsid {
			err = errors.New("MDS map belongs to a different cluster")
		}
		if err == nil {
			q.mds = publicMDSMap(decoded, s.filesystemID, 0)
			epoch = decoded.Epoch
		}
	case fullMap:
		var decoded mdsproto.FSMap
		decoded, err = mdsproto.DecodeFSMap(m, c.options.MaxFrameSize)
		if err == nil {
			epoch = decoded.Epoch
			q.full = &FSMapUpdate{Epoch: epoch, Filesystems: decoded.Filesystems, Standbys: decoded.Standbys, RawFront: decoded.RawFront, RawMap: decoded.RawMap}
		}
	default:
		var decoded mdsproto.FSMapUser
		decoded, err = mdsproto.DecodeFSMapUser(m, c.options.MaxFrameSize)
		if err == nil {
			q.fs = publicFSMapUser(decoded, 0)
			epoch = decoded.Epoch
		}
	}
	if err != nil {
		err = fmt.Errorf("%w: invalid MON filesystem map: %w", message.ErrFrame, err)
	}
	if previous := source.Err(); previous != nil {
		c.stopMDSMapsForFailedSession(source, previous)
		return err
	}
	c.core.Mu.Lock()
	if !s.acceptsLocked(source) {
		c.core.Mu.Unlock()
		return nil
	}
	if err != nil {
		c.core.Mu.Unlock()
		return err
	}
	if uint64(epoch) < s.requested || (s.hasEpoch && epoch <= s.lastEpoch) {
		c.core.Mu.Unlock()
		return nil
	}
	// Reserve the fixed linked FIFO node (including the large public map
	// value) plus conservative owned-front/decoded collection storage. One
	// node per queued map avoids unused backing-array capacity retaining
	// uncharged nodes after FIFO consumption.
	q.bytes = 768 + 8*uint64(len(m.Front))
	if q.full != nil {
		q.full.SourceGeneration = s.generation
		q.bytes += 128
	}
	if s.queueCount >= 64 || q.bytes > s.limit-s.bufferedBytes {
		s.stopLocked(ErrMapWatchOverflow)
		c.core.Mu.Unlock()
		s.cancel()
		return nil
	}
	q.fs.SourceGeneration = s.generation
	q.mds.SourceGeneration = s.generation
	if s.queueTail == nil {
		s.queueHead = &q
	} else {
		s.queueTail.next = &q
	}
	s.queueTail = &q
	s.queueCount++
	s.bufferedBytes += q.bytes
	s.lastEpoch, s.hasEpoch = epoch, true
	s.signalLocked()
	exhausted := epoch == math.MaxUint32
	if exhausted {
		s.stopLocked(ErrMapEpochExhausted)
	} else if s.once {
		s.stopLocked(io.EOF)
	}
	c.core.Mu.Unlock()
	if exhausted || s.once {
		s.cancel()
	}
	return nil
}
