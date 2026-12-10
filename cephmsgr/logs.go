package cephmsgr

import (
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"math"
	"net/netip"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/session"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// ErrLogWatchActive means another watch still owns this client's log stream.
var ErrLogWatchActive = errors.New("ceph: a log watch is already active")

// ErrLogOverflow terminates a watch whose bounded queue cannot accept a batch.
// It does not terminate the shared MON connection or discard accepted batches.
var ErrLogOverflow = errors.New("ceph: log watch buffer exceeded")

// ErrLogStreamClosed is the terminal cause of an explicitly closed watch.
var ErrLogStreamClosed = errors.New("ceph: log stream closed")

// ErrLogCursorOverflow rejects a service version that cannot be incremented.
var ErrLogCursorOverflow = errors.New("ceph: log service version cannot be resumed")

// LogLevel requests a minimum cluster-log priority from the server. Its zero
// value is info. Delivered entries retain their raw Priority; Ceph can send a
// lower-priority warning when history was skipped.
type LogLevel uint8

const (
	LogInfo LogLevel = iota
	LogDebug
	LogSec
	LogWarn
	LogError
)

type LogOptions struct {
	Level LogLevel
	// StartVersion is an inclusive log-service cursor. Zero requests Ceph's
	// current last committed batch. A caller can resume across clients using
	// the previous batch's Version + 1; MaxUint64 cannot be resumed.
	StartVersion uint64
	// MaxBufferedBytes limits a conservative estimate of owned queued data,
	// including text, addresses and entry metadata. It defaults to the client's
	// MaxFrameSize, with accepted values from 1 KiB to 1 GiB. The estimate is
	// not an exact Go heap measurement. At most 64 batches are buffered.
	MaxBufferedBytes uint32
}

// LogBatch preserves one MON log-service update. Version is the service cursor,
// distinct from Messenger message versions and individual entry sequences.
// Ceph can trim history; a server entry reporting skipped logs is preserved.
type LogBatch struct {
	FSID    string
	Version uint64
	Entries []LogEntry
}

// LogEntry preserves the server's entity, timestamp and text without formatting
// or normalizing them. Nanoseconds is the raw utime_t fractional field.
type LogEntry struct {
	NameType             uint32
	NameID               string
	RankType             uint8
	RankNumber           int64
	Addresses            []LogAddress
	Seconds, Nanoseconds uint32
	Sequence             uint64
	Priority             uint16
	Message, Channel     string
}

// LogAddress retains the wire address family and its nonce, flow and scope.
type LogAddress struct {
	Type, Nonce       uint32
	Endpoint          netip.AddrPort
	FlowInfo, ScopeID uint32
}

type queuedLogBatch struct {
	batch LogBatch
	bytes uint64
}

// LogStream is a bounded MON log subscription. Next calls can run concurrently;
// each accepted batch is returned once to one caller. A subscription acknowledgement
// does not establish read permission: Ceph may silently decline a log subscription.
// After termination, Next drains already accepted batches before returning the
// same terminal error. The client owns the connection; Close ends only this watch.
type LogStream struct {
	client       *Client
	ctx          context.Context
	cancel       context.CancelFunc
	done         chan struct{}
	level        string
	startVersion uint64
	limit        uint64

	// All fields below are protected by client.mu.
	source        *session.Session
	observed      *session.Session // Last session admitted to this watch.
	queue         []queuedLogBatch
	bufferedBytes uint64
	lastVersion   uint64
	hasVersion    bool
	terminal      error
	changed       chan struct{}
}

// WatchLogs creates the client's single active cluster-log watch. ctx governs
// the whole watch, including recovery; a Next context only governs that wait.
// Registration and recovery submit no command and use no MaxInFlight slot.
// Success registers a local worker; it does not confirm server registration or
// read permission. A zero StartVersion requests Ceph's last committed batch;
// other values request that inclusive cursor. Reconnection resumes after the
// last accepted service version. Cancellation is local; no remote unsubscribe or
// lossless-delivery guarantee is implied. MLog has no subscription-generation
// identifier; a late batch from a prior watch on the same session can arrive.
func (c *Client) WatchLogs(ctx context.Context, options LogOptions) (*LogStream, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.core.Ctx.Err() != nil {
		return nil, ErrClosed
	}
	if options.StartVersion == math.MaxUint64 {
		return nil, ErrLogCursorOverflow
	}
	var level string
	switch options.Level {
	case LogDebug:
		level = "debug"
	case LogInfo:
		level = "info"
	case LogSec:
		level = "sec"
	case LogWarn:
		level = "warn"
	case LogError:
		level = "error"
	default:
		return nil, errors.New("ceph: invalid log level")
	}
	limit := options.MaxBufferedBytes
	if limit == 0 {
		limit = c.options.MaxFrameSize
	}
	if limit < 1<<10 || limit > 1<<30 {
		return nil, errors.New("ceph: invalid log buffer limit")
	}
	watchCtx, cancel := context.WithCancel(ctx)
	s := &LogStream{client: c, ctx: watchCtx, cancel: cancel, done: make(chan struct{}), level: level, startVersion: options.StartVersion, limit: uint64(limit), changed: make(chan struct{})}
	c.core.Mu.Lock()
	if c.core.Closed {
		c.core.Mu.Unlock()
		cancel()
		return nil, ErrClosed
	}
	if c.monWatches().log != nil {
		c.core.Mu.Unlock()
		cancel()
		return nil, ErrLogWatchActive
	}
	c.monWatches().log = s
	c.core.WG.Add(1) // Close cannot begin waiting before this worker is owned.
	c.core.Mu.Unlock()
	go s.run()
	return s, nil
}

func (s *LogStream) signalLocked() {
	close(s.changed)
	s.changed = make(chan struct{})
}

func (s *LogStream) stopLocked(err error) bool {
	if s.terminal != nil {
		return false
	}
	s.terminal, s.source, s.observed = err, nil, nil
	if s.client.monWatches().log == s {
		s.client.monWatches().log = nil
	}
	s.signalLocked()
	return true
}

func (s *LogStream) stop(err error) {
	s.client.core.Mu.Lock()
	s.stopLocked(err)
	s.client.core.Mu.Unlock()
	s.cancel()
}

// Close releases the watch slot and waits for its registration worker to exit.
// Accepted batches remain readable. Closing an active watch sets its terminal
// cause to ErrLogStreamClosed; an existing terminal cause remains unchanged.
func (s *LogStream) Close() error {
	s.client.core.Mu.Lock()
	source := s.observed
	s.client.core.Mu.Unlock()
	if source != nil {
		err := source.Err()
		if fatalLogSessionError(err) {
			s.failCurrent(source, err)
		}
	}
	s.stop(ErrLogStreamClosed)
	<-s.done
	return nil
}

// Next waits for one accepted batch. Canceling ctx ends only this call and
// leaves the watch active. An already canceled ctx consumes no queued batch.
// With a live ctx, accepted batches drain before the stable terminal error.
func (s *LogStream) Next(ctx context.Context) (LogBatch, error) {
	return nextStreamItem(ctx, s.client, s.ctx, func() (LogBatch, bool, error, <-chan struct{}) {
		if len(s.queue) != 0 {
			next := s.queue[0]
			s.queue[0] = queuedLogBatch{}
			s.queue = s.queue[1:]
			s.bufferedBytes -= next.bytes
			return next.batch, true, nil, nil
		}
		return LogBatch{}, false, s.terminal, s.changed
	}, s.stop)
}

func fatalLogSessionError(err error) bool {
	var rejection *AuthenticationError
	return errors.As(err, &rejection) || errors.Is(err, message.ErrFrame) || errors.Is(err, transport.ErrCRC) || errors.Is(err, transport.ErrAuthentication) || errors.Is(err, transport.ErrNonce) || errors.Is(err, wire.ErrVersion) || errors.Is(err, wire.ErrLimit) || errors.Is(err, cephx.ErrIntegrity)
}

// Preserve a registered source's terminal protocol error before a replacement
// can make it stale. Custom error inspection and cancellation run outside mu.
func (c *Client) stopLogForFailedSession(source *session.Session, err error) {
	if !fatalLogSessionError(err) {
		return
	}
	c.core.Mu.Lock()
	watch := c.monWatches().log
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

func (s *LogStream) failCurrent(source *session.Session, err error) bool {
	c := s.client
	c.core.Mu.Lock()
	current := s.terminal == nil && c.monWatches().log == s && c.core.Mon == source && s.observed == source && !c.core.Closed && c.core.AuthErr == nil
	if current {
		s.stopLocked(err)
	}
	c.core.Mu.Unlock()
	if current {
		s.cancel()
	}
	return current
}

func (s *LogStream) run() {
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
			s.stop(ErrClosed)
			return
		}
		if authErr != nil {
			s.stop(authErr)
			return
		}
		if previous != nil && previous == monSession && fatalLogSessionError(previous.Err()) {
			if s.failCurrent(previous, previous.Err()) {
				return
			}
			continue
		}
		if monSession != nil && ready && monSession.Err() == nil {
			c.core.Mu.Lock()
			register := s.terminal == nil && c.core.Mon == monSession && c.core.MonReady && !c.core.Closed && c.core.AuthErr == nil && s.source != monSession
			next := s.startVersion
			if register {
				if s.hasVersion {
					next = s.lastVersion + 1 // MaxUint64 is rejected before acceptance.
				}
				s.source, s.observed = monSession, monSession
			}
			c.core.Mu.Unlock()
			if register {
				if err := monSession.Send(s.ctx, mon.LogSubscribe(s.level, next, c.options.Hostname)); err != nil {
					if watchErr := s.ctx.Err(); watchErr != nil {
						s.stop(watchErr)
						return
					}
					if fatalLogSessionError(err) {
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
			if (ready || previous == monSession) && fatalLogSessionError(monSession.Err()) {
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

func (c *Client) handleLog(source *session.Session, m message.Message) error {
	c.core.Mu.Lock()
	s := c.monWatches().log
	accept := s != nil && s.terminal == nil && s.source == source && c.core.Mon == source && c.core.MonReady && !c.core.Closed && c.core.AuthErr == nil
	c.core.Mu.Unlock()
	if !accept {
		return nil
	}
	decoded, err := mon.DecodeLog(m, c.options.MaxFrameSize)
	if err != nil {
		c.core.Mu.Lock()
		current := c.monWatches().log == s && s.terminal == nil && s.source == source && c.core.Mon == source && c.core.MonReady && !c.core.Closed && c.core.AuthErr == nil
		if current {
			s.stopLocked(err)
		}
		c.core.Mu.Unlock()
		if !current {
			return nil
		}
		s.cancel()
		return err
	}
	batch := LogBatch{FSID: fmt.Sprintf("%x-%x-%x-%x-%x", decoded.FSID[:4], decoded.FSID[4:6], decoded.FSID[6:8], decoded.FSID[8:10], decoded.FSID[10:]), Version: decoded.Version}
	bytes := uint64(512)
	for _, entry := range decoded.Entries {
		item := LogEntry{NameType: entry.NameType, NameID: entry.NameID, RankType: entry.RankType, RankNumber: entry.RankNumber, Seconds: entry.Seconds, Nanoseconds: entry.Nanoseconds, Sequence: entry.Sequence, Priority: entry.Priority, Message: entry.Message, Channel: entry.Channel}
		bytes += 512 + uint64(len(entry.NameID)) + uint64(len(entry.Message)) + uint64(len(entry.Channel)) + uint64(len(entry.Addresses))*128
		for _, address := range entry.Addresses {
			item.Addresses = append(item.Addresses, LogAddress{Type: address.Type, Nonce: address.Nonce, Endpoint: address.Endpoint, FlowInfo: address.FlowInfo, ScopeID: address.ScopeID})
		}
		batch.Entries = append(batch.Entries, item)
	}
	c.core.Mu.Lock()
	if c.monWatches().log != s || s.terminal != nil || s.source != source || c.core.Mon != source || !c.core.MonReady || c.core.Closed || c.core.AuthErr != nil {
		c.core.Mu.Unlock()
		return nil
	}
	if decoded.FSID != c.core.FSID {
		err = fmt.Errorf("%w: log FSID mismatch", message.ErrFrame)
	} else if decoded.Version == math.MaxUint64 {
		err = ErrLogCursorOverflow
	} else if decoded.Version < s.startVersion {
		c.core.Mu.Unlock()
		return nil
	} else if s.hasVersion && decoded.Version <= s.lastVersion {
		c.core.Mu.Unlock()
		return nil
	} else if len(s.queue) == 64 || bytes > s.limit-s.bufferedBytes {
		err = ErrLogOverflow
	}
	if err != nil {
		s.stopLocked(err)
		c.core.Mu.Unlock()
		s.cancel()
		if errors.Is(err, message.ErrFrame) {
			return err
		}
		return nil
	}
	s.queue = append(s.queue, queuedLogBatch{batch: batch, bytes: bytes})
	s.bufferedBytes += bytes
	s.lastVersion, s.hasVersion = decoded.Version, true
	s.signalLocked()
	c.core.Mu.Unlock()
	return nil
}
