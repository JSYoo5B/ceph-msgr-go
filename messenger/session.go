package messenger

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/payload"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// ErrClosed reports that the owner closed the session, or the client or
// connection that holds it, and so ended the operation. A command or request
// whose transmission had already started reports it as the Cause of an
// OutcomeUnknownError instead.
var ErrClosed = errors.New("ceph: client closed")

// ErrRetired rejects a new Call or CallAt after Session.Retire.
var ErrRetired = errors.New("ceph: session retired")

// ErrKeepaliveTimeout means an established connection received no complete
// Messenger frame within its keepalive timeout. Started commands remain
// uncertain.
var ErrKeepaliveTimeout = errors.New("ceph messenger: keepalive timeout")

// ErrLimitExceeded identifies a command or control message rejected by its
// size preflight, or wire data rejected by a frame, byte-length,
// collection-count or authentication transcript bound; it is wire.ErrLimit.
// Some bounds are fixed rather than configurable through a frame size limit.
// Check message.ErrFrame independently: a valid frame can exceed a local
// limit, while an invalid encoded length or count can identify both errors.
// Started commands still have an OutcomeUnknownError and are never replayed.
// Watch buffer overflow, waiting for an in-flight slot and invalid option
// values have separate errors.
var ErrLimitExceeded = wire.ErrLimit

// OutcomeUnknownError reports that a command or request was being written to
// the daemon, or had been written, when its call failed. The daemon may have
// received and executed it, may still execute it, or may never see it; the
// client cannot tell which. Cause holds the local failure, for example
// context.Canceled or context.DeadlineExceeded from the call's context,
// ErrClosed, ErrKeepaliveTimeout, a connection error, or a message.ErrFrame
// reply that arrived but could not be decoded. errors.Is sees through it to
// that cause, so check for it with errors.As first:
//
//	var unknown *messenger.OutcomeUnknownError
//	if errors.As(err, &unknown) {
//		// The mutation may have been applied. Do not resend it blindly.
//	}
//
// A local timeout or cancellation after transmission ends only the local
// wait; it neither cancels nor rolls back remote execution, so it is no
// evidence that a mutation failed and no justification for sending it again.
// The session does not issue a fresh request for an uncertain operation, even
// after MON or MGR failover, ticket renewal or reconnection. Before acting
// again, read the resulting cluster state independently, or rely on an
// operation whose repetition is harmless by its own definition. Failures that
// occur before transmission starts return their cause without this wrapper.
//
// Transmission starts when the writer commits to a frame after checking
// admission, frame size and the unacknowledged message bound. Even a write
// deadline failure after this point is uncertain. A stateful session may
// retransmit an unacknowledged frame under its original sequence.
type OutcomeUnknownError struct{ Cause error }

func (e *OutcomeUnknownError) Error() string {
	return fmt.Sprintf("ceph: request outcome unknown: %v", e.Cause)
}
func (e *OutcomeUnknownError) Unwrap() error { return e.Cause }

type response struct {
	message message.Message
	err     error
}

// activityClock publishes a time without allocating per frame. Offsets from
// base keep Go's monotonic clock component.
type activityClock struct {
	base   time.Time
	offset atomic.Int64
}

func (c *activityClock) Store(t time.Time) { c.offset.Store(int64(t.Sub(c.base))) }
func (c *activityClock) Load() time.Time   { return c.base.Add(time.Duration(c.offset.Load())) }

type request struct {
	lease   *payload.Lease
	ctx     context.Context
	message message.Message
	started bool
	result  chan response
	// delivered receives the outcome of a Deliver request exactly once,
	// from the writer; abandoned (under Session.mu) withdraws an unstarted
	// one whose caller stopped waiting.
	delivered chan error
	abandoned bool
	// completedErr preserves the first completed local/session failure when
	// cancellation races with a writer admission rejection or Fail.
	completedErr error // guarded by Session.mu
}

// unsent reports a Deliver request that was not started; cause is the
// session's failure or, without one, ctx's end or an admission refusal.
func (r *request) unsent(cause error, ctx context.Context) {
	if r.delivered == nil {
		return
	}
	if cause == nil && ctx != nil {
		cause = ctx.Err()
	}
	if cause == nil {
		cause = context.Canceled // withdrawn by its caller
	}
	r.delivered <- notSent(cause)
}

// written reports a started Deliver request's write outcome.
func (r *request) written(err error) {
	if r.delivered == nil {
		return
	}
	if err != nil {
		err = &OutcomeUnknownError{Cause: err}
	}
	r.delivered <- err
}

// Called with the session lock held. Completed calls can remain in the
// writer's queue; release their input and context without affecting a frame
// whose write has already started.
func (r *request) releaseUnstarted() {
	if !r.started {
		r.ctx = nil
		r.lease = nil
		r.message = message.Message{}
	}
}

// Config controls one session's writes, keepalives, reply matching and recovery.
// WriteTimeout defaults to ten seconds per write, which carries one frame or
// several small frames that were already queued. Zero keepalive interval
// and timeout select 15 and 45 seconds respectively.
type Config struct {
	// OnMessage runs serially on the reader for messages outside Replies.
	// It owns all message segments and may retain them. Return promptly:
	// blocking stalls replies, ACKs, keepalives and receive timestamps,
	// so a healthy peer can hit ErrKeepaliveTimeout. An error ends the
	// session. A nil callback discards these messages.
	OnMessage func(message.Message) error
	// OnClose, if set, runs synchronously in the first Fail after the
	// connection closes and the session lock is released. It can run in
	// New. Return promptly and never wait for the session to exit.
	OnClose                                           func(error)
	WriteTimeout, KeepaliveInterval, KeepaliveTimeout time.Duration
	// NextTransaction supplies a unique nonzero ID for each Call, for
	// example from a client-wide OSD counter spanning connections. It
	// runs under the session lock and must return promptly without calling
	// session methods. An error or a pending ID rejects the call. A nil
	// callback selects the session counter. CallAt bypasses both sources.
	NextTransaction func() (uint64, error)
	// BeforeWrite runs on the single writer immediately before a queued
	// message starts transmission, outside the session lock. The message is
	// a read-only snapshot: the callback must not mutate or retain its bytes.
	// An error completes an unstarted Call locally, without failing the
	// transport or consuming a sequence number. A queued Send is discarded.
	// The callback must return promptly and must not wait for this writer.
	BeforeWrite func(message.Message) error
	// Resume, when set, makes the session stateful (lossless): a transport
	// fault resumes the Messenger session on a new transport (pinned
	// ProtocolV2 SESSION_RECONNECT) instead of failing. It receives the
	// current ResumeState with InSeq filled and returns a resumed transport
	// whose PeerSequence acknowledges retained messages. Protocol, CRC and
	// authentication errors still fail the session.
	Resume func(context.Context, ResumeState) (*Transport, error)
	// ResumeTimeout bounds one resume episode (default 30s). MaxUnacked
	// bounds retained unacknowledged messages (default 1024).
	ResumeTimeout time.Duration
	MaxUnacked    int
	// OnResume runs after each successful resume, under the session lock and
	// before retained frames are resent; it must not block or call into the
	// session.
	OnResume func()
	// Replies maps each request message type the session's Calls send to
	// the reply message type that completes them. A received message whose
	// type is a reply type in the table is matched by transaction ID to the
	// pending Call; a reply whose type is not the one the pending request's
	// type maps to fails the session with message.ErrFrame, and a reply with
	// no pending Call is dropped. Every other message goes to OnMessage. A
	// session without a table (an accepted one, or a daemon role's session
	// whose consumer correlates replies itself) delivers every received
	// message to OnMessage and matches none to a pending request. New copies
	// the table; the session never changes the caller's map.
	Replies map[uint16]uint16
}

// Session runs the reader, ordered writer and keepalive workers over a
// negotiated transport. Call Start to begin processing and Fail to shut down.
type Session struct {
	transport      *Transport
	peerSupported  uint64
	config         Config
	mu             sync.Mutex
	pending        map[uint64]*request
	nextID         uint64
	err            error
	retiring       bool
	idle           chan struct{} // set only while WaitIdle waits
	queue          chan *request
	controls       chan transport.Frame
	ack            chan struct{}
	done           chan struct{}
	cleanupDone    chan struct{}
	wg             sync.WaitGroup
	startOnce      sync.Once
	received, sent atomic.Uint64
	lastReceive    activityClock
	// replies is the session's copy of Config.Replies; replyTypes holds its
	// reply message types.
	replies    map[uint16]uint16
	replyTypes map[uint16]struct{}
	// Stateful resume (Config.Resume); guarded by mu.
	epoch    uint64
	stop     chan struct{}
	loops    *sync.WaitGroup
	resuming bool
	unacked  []message.Message
	// Charged controls can remain in the queue across a transport fault.
	// Both maps are protected by mu and drained on terminal failure.
	charged     map[*request]struct{}
	retained    map[uint64]*payload.Lease
	resumeState ResumeState
	resumes     atomic.Uint64
	// deferred is a request a write loop took from the queue but did not start
	// because its transport failed. The next generation's loop takes it first.
	deferred *request
	// beforeStartLock, when set (tests only), runs on the writer after it
	// has taken a queued request's Done channel and before it takes mu for
	// the start decision.
	beforeStartLock func()
}

// New takes ownership of t and returns a session ready for Start. The reader
// passes messages outside Config.Replies to OnMessage if set. Returning an
// error ends the session. The first Fail calls OnClose, if set, after closing
// the connection. Neither callback may wait for the session to exit.
// Negative durations or bounds and a keepalive timeout no longer than its
// interval return an already failed session. OnClose then runs before New returns.
func New(t *Transport, config Config) *Session {
	if config.WriteTimeout == 0 {
		config.WriteTimeout = 10 * time.Second
	}
	if config.KeepaliveInterval == 0 {
		config.KeepaliveInterval = 15 * time.Second
	}
	if config.KeepaliveTimeout == 0 {
		config.KeepaliveTimeout = 45 * time.Second
	}
	if config.ResumeTimeout == 0 {
		config.ResumeTimeout = 30 * time.Second
	}
	if config.MaxUnacked == 0 {
		config.MaxUnacked = 1024
	}
	var replies map[uint16]uint16
	var replyTypes map[uint16]struct{}
	if len(config.Replies) != 0 {
		replies = make(map[uint16]uint16, len(config.Replies))
		replyTypes = make(map[uint16]struct{}, len(config.Replies))
		for request, reply := range config.Replies {
			replies[request] = reply
			replyTypes[reply] = struct{}{}
		}
	}
	config.Replies = nil
	s := &Session{
		transport: t, peerSupported: t.PeerSupported(), config: config, replies: replies, replyTypes: replyTypes,
		pending: make(map[uint64]*request), lastReceive: activityClock{base: time.Now()},
		queue: make(chan *request, 64), controls: make(chan transport.Frame, 16), ack: make(chan struct{}, 1),
		done: make(chan struct{}), cleanupDone: make(chan struct{}), resumeState: t.Resume,
	}
	if config.WriteTimeout < 0 || config.KeepaliveInterval < 0 || config.KeepaliveTimeout <= config.KeepaliveInterval || config.ResumeTimeout < 0 || config.MaxUnacked < 0 {
		s.Fail(errors.New("ceph messenger: invalid session bounds"))
	}
	return s
}

// PeerSupported returns the full Messenger mask advertised at identification.
// It stays fixed across transport resumes and after shutdown.
func (s *Session) PeerSupported() uint64 { return s.peerSupported }

// Resumes counts successful stateful transport resumes.
func (s *Session) Resumes() uint64 { return s.resumes.Load() }

// startLoopsLocked starts one transport generation's workers; s.mu is held.
func (s *Session) startLoopsLocked(t *Transport, resend []retransmission) {
	loops := &sync.WaitGroup{}
	stop := make(chan struct{})
	s.loops, s.stop = loops, stop
	epoch := s.epoch
	s.wg.Add(3)
	loops.Add(3)
	t.reader.Buffer()
	go s.readLoop(t, epoch, stop, loops)
	go s.writeLoop(t, epoch, stop, loops, resend)
	go s.keepaliveLoop(epoch, stop, loops)
}

// Start launches the session workers once. Calling it again or after Fail
// has no effect.
func (s *Session) Start() {
	s.startOnce.Do(func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.err != nil {
			return
		}
		s.lastReceive.Store(time.Now())
		s.startLoopsLocked(s.transport, nil)
	})
}

// Done closes when the session records its terminal cause. Wait also waits
// for worker and callback cleanup.
func (s *Session) Done() <-chan struct{} { return s.done }

// RemoteAddr returns the peer address of the current transport.
func (s *Session) RemoteAddr() net.Addr {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.transport.Conn.RemoteAddr()
}

// LocalAddr returns the local address of the current transport.
func (s *Session) LocalAddr() net.Addr {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.transport.Conn.LocalAddr()
}

// Err returns the first terminal cause, or nil while the session is live.
func (s *Session) Err() error { s.mu.Lock(); defer s.mu.Unlock(); return s.err }

// Wait blocks until the session ends and all its workers and OnClose return.
func (s *Session) Wait() {
	// Fail closes admission under mu before done, so Start cannot add workers
	// after this barrier. The failure owner can also be an application caller;
	// its connection and callback cleanup must finish before the session exits.
	<-s.done
	s.wg.Wait()
	<-s.cleanupDone
}

// Retire stops admission without interrupting requests already registered.
func (s *Session) Retire() {
	s.mu.Lock()
	s.retiring = true
	s.mu.Unlock()
}

// Fail ends the session with err (ErrClosed for nil). Only the first cause
// is recorded. Pending calls that started transmission receive an
// OutcomeUnknownError. Use Wait to join the workers.
func (s *Session) Fail(err error) {
	if err == nil {
		err = ErrClosed
	}
	s.mu.Lock()
	if s.err != nil {
		s.mu.Unlock()
		return
	}
	s.failLocked(err, nil)
}

// failLocked ends the session and releases mu. Only the request refused
// by the writer gets the explicit local limit rejection.
func (s *Session) failLocked(err error, refused *request) {
	s.err = err
	close(s.done)
	for _, r := range s.pending {
		cause := err
		if r == refused {
			cause = notSent(err)
		} else if r.started {
			cause = &OutcomeUnknownError{Cause: err}
		}
		r.completedErr = cause
		r.releaseUnstarted()
		r.result <- response{err: cause}
	}
	s.pending = make(map[uint64]*request)
	s.wakeIdleLocked()
	s.unacked = nil
	for _, l := range s.retained {
		l.Release()
	}
	s.retained = nil
	for r := range s.charged {
		r.lease.Release()
		r.releaseUnstarted()
	}
	s.charged = nil
	conn := s.transport.Conn
	s.mu.Unlock()
	defer close(s.cleanupDone)
	_ = conn.Close()
	if s.config.OnClose != nil {
		s.config.OnClose(err)
	}
}

// WaitIdle waits until it observes no pending calls. A session failure or
// ctx cancellation can interrupt the wait. Retire first to prevent new calls.
func (s *Session) WaitIdle(ctx context.Context) error {
	for {
		s.mu.Lock()
		n := len(s.pending)
		if n > 0 && s.idle == nil {
			s.idle = make(chan struct{})
		}
		changed := s.idle
		s.mu.Unlock()
		if n == 0 {
			return nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		case <-s.done:
			return s.Err()
		}
	}
}
func (s *Session) remove(id uint64) *request {
	r := s.pending[id]
	delete(s.pending, id)
	if r != nil && len(s.pending) == 0 {
		s.wakeIdleLocked()
	}
	return r
}

func (s *Session) wakeIdleLocked() {
	if s.idle != nil {
		close(s.idle)
		s.idle = nil
	}
}
func (s *Session) abandon(id uint64, r *request, err error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	// Dispatch or writer rejection may have removed r before this
	// cancellation acquired mu. CallAt can already have reused the TID.
	if s.pending[id] == r {
		s.remove(id)
	}
	if r.completedErr != nil {
		return r.completedErr
	}
	if r.started {
		return &OutcomeUnknownError{Cause: err}
	}
	r.releaseUnstarted()
	return err
}

// Call assigns a transaction ID and waits for the reply specified by
// Config.Replies. An unmapped type fails before ID allocation. A pending
// ID returns ErrTransactionInUse. A writer frame or retention limit returns
// ErrNotSent wrapping ErrLimitExceeded. If ctx ends or the session fails
// after transmission starts and before a reply is known, an
// OutcomeUnknownError leaves remote execution uncertain.
//
// Keep Front, Middle and Data immutable from entry until Session.Wait
// returns. Cancellation can leave a write or BeforeWrite in progress.
// With Config.Resume, even a reply need not acknowledge the request frame.
// The session can retransmit it until acknowledged and exposes no ACK wait.
func (s *Session) Call(ctx context.Context, m message.Message) (message.Message, error) {
	return s.call(ctx, m, 0)
}

// ErrTransactionInUse reports a pending ID collision in Call or CallAt.
var ErrTransactionInUse = errors.New("ceph: transaction ID is still pending")

// CallAt waits for the configured reply using a nonzero ID the caller
// knows was already issued. It advances neither ID source. A type absent
// from Config.Replies or an ID still pending (ErrTransactionInUse) fails
// before queuing. Writer frame and retention limits return ErrNotSent
// wrapping ErrLimitExceeded. Failure or cancellation after start can leave
// an OutcomeUnknownError and does not undo remote execution.
//
// Keep Front, Middle and Data immutable from entry until Session.Wait
// returns. A write or BeforeWrite can outlast cancellation. Config.Resume
// allows retransmission until ACK, which a reply need not carry. There is
// no public per-frame ACK signal.
func (s *Session) CallAt(ctx context.Context, m message.Message, id uint64) (message.Message, error) {
	if id == 0 {
		return message.Message{}, errors.New("ceph: invalid transaction ID")
	}
	return s.call(ctx, m, id)
}

func (s *Session) reserve(ctx context.Context, m *message.Message, fixed uint64) (*request, error) {
	lease := payload.From(ctx)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		err := s.err
		return nil, err
	}
	if s.retiring {
		return nil, ErrRetired
	}
	if _, ok := s.replies[m.Type]; !ok {
		return nil, fmt.Errorf("ceph messenger: no reply configured for request type %#x", m.Type)
	}
	if fixed == 0 && s.config.NextTransaction == nil && s.nextID == ^uint64(0) {
		return nil, errors.New("ceph: transaction IDs exhausted")
	}
	if fixed != 0 {
		m.Transaction = fixed
	} else if s.config.NextTransaction != nil {
		id, err := s.config.NextTransaction()
		if err != nil || id == 0 {
			if err == nil {
				err = errors.New("ceph: invalid transaction ID")
			}
			return nil, err
		}
		m.Transaction = id
	} else {
		s.nextID++
		m.Transaction = s.nextID
	}
	if _, busy := s.pending[m.Transaction]; busy {
		return nil, ErrTransactionInUse
	}
	r := &request{ctx: ctx, message: *m, lease: lease, result: make(chan response, 1)}
	s.pending[m.Transaction] = r
	return r, nil
}

func (s *Session) call(ctx context.Context, m message.Message, fixed uint64) (message.Message, error) {
	if err := ctx.Err(); err != nil {
		return message.Message{}, err
	}
	r, err := s.reserve(ctx, &m, fixed)
	if err != nil {
		return message.Message{}, err
	}
	id := m.Transaction
	finish := func(result response) (message.Message, error) {
		if result.err != nil && result.message.Transaction == 0 {
			result.message.Transaction = id
		}
		return result.message, result.err
	}
	select {
	case s.queue <- r:
	case <-ctx.Done():
		return message.Message{Transaction: id}, s.abandon(id, r, ctx.Err())
	case <-s.done:
		result := <-r.result
		return finish(result)
	}
	select {
	case result := <-r.result:
		return finish(result)
	case <-ctx.Done():
		// Prefer a completed result if dispatch won the race with cancellation.
		select {
		case result := <-r.result:
			return finish(result)
		default:
		}
		return message.Message{Transaction: id}, s.abandon(id, r, ctx.Err())
	}
}

// Send queues m without waiting for a write, ACK or reply. An already
// ended ctx or session prevents admission. Concurrent shutdown can race
// with successful admission. The writer can discard a queued message if
// ctx ends before transmission starts.
//
// Keep Front, Middle and Data immutable from entry. On admission error
// they may be reused immediately. After success wait for Session.Wait,
// even after cancellation. Config.Resume can retransmit the bytes until
// ACK and the session exposes no per-frame ACK signal.
func (s *Session) Send(ctx context.Context, m message.Message) error {
	return s.enqueue(ctx, &request{ctx: ctx, message: m})
}

// SendControl queues m on the ordered writer. An already ended ctx or
// session prevents admission. Concurrent shutdown can race with success.
// ctx governs admission only. Later cancellation cannot discard this
// message ahead of a later application message. Session failure still
// stops transmission. Success establishes neither a full write nor an ACK.
//
// Keep Front, Middle and Data immutable from entry. On admission error
// they may be reused immediately. After success wait for Session.Wait.
// Config.Resume can retransmit the bytes until ACK and the session exposes
// no per-frame ACK signal.
func (s *Session) SendControl(ctx context.Context, m message.Message) error {
	r := &request{ctx: context.Background(), message: m, lease: payload.From(ctx)}
	if r.lease == nil {
		return s.enqueue(ctx, r)
	}
	s.mu.Lock()
	if s.err != nil {
		err := s.err
		s.mu.Unlock()
		return err
	}
	if s.charged == nil {
		s.charged = make(map[*request]struct{})
	}
	r.lease.Hold()
	s.charged[r] = struct{}{}
	s.mu.Unlock()
	if err := s.enqueue(ctx, r); err != nil {
		s.mu.Lock()
		if _, ok := s.charged[r]; ok {
			delete(s.charged, r)
			r.lease.Release()
		}
		s.mu.Unlock()
		return err
	}
	return nil
}

func (s *Session) enqueue(ctx context.Context, r *request) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// A buffered send can win a select even after done has closed.
	select {
	case <-s.done:
		return s.Err()
	default:
	}
	select {
	case <-s.done:
		return s.Err()
	case <-ctx.Done():
		return ctx.Err()
	case s.queue <- r:
		return nil
	}
}

// ErrNotSent identifies a message known not to have started transmission.
// The returned error also wraps the local cause.
var ErrNotSent = errors.New("ceph messenger: message not sent")

func notSent(cause error) error { return fmt.Errorf("%w: %w", ErrNotSent, cause) }

// Deliver queues m on the ordered writer and waits for a local write.
// A nil result means the complete frame was written to the socket. It
// does not establish peer receipt, processing or acknowledgement. An error
// wrapping ErrNotSent means the frame never started, including cancellation
// before the writer commits, admission refusal and frame or retention
// limits. An OutcomeUnknownError means the transport failed or ctx ended
// after that commitment. Cancellation ends the wait and cannot undo a write.
//
// Keep Front, Middle and Data immutable from entry. Without Config.Resume,
// a nil return permits immediate reuse. With Config.Resume the session
// may retransmit the same bytes until ACK and exposes no per-frame ACK
// signal. Wait for Session.Wait to return before reuse in that case or
// after an error. Cancellation may return while a write or BeforeWrite
// is still reading the bytes.
func (s *Session) Deliver(ctx context.Context, m message.Message) error {
	r, err := s.queueDelivery(ctx, m)
	if err != nil {
		return err
	}
	withdraw := func(cause error) (error, bool) {
		s.mu.Lock()
		defer s.mu.Unlock()
		if r.started {
			return nil, false
		}
		r.abandoned = true
		r.releaseUnstarted()
		return notSent(cause), true
	}
	select {
	case err := <-r.delivered:
		return err
	case <-ctx.Done():
		select {
		case err := <-r.delivered:
			return err
		default:
		}
		if err, withdrawn := withdraw(ctx.Err()); withdrawn {
			return err
		}
		return &OutcomeUnknownError{Cause: ctx.Err()}
	case <-s.done:
		if err, withdrawn := withdraw(s.Err()); withdrawn {
			return err
		}
		// A started write always reports its outcome.
		return <-r.delivered
	}
}

// queueDelivery admits one Deliver request, carrying ctx, to the writer's
// queue; the request's delivered channel then receives its outcome once.
func (s *Session) queueDelivery(ctx context.Context, m message.Message) (*request, error) {
	r := &request{ctx: ctx, message: m, delivered: make(chan error, 1)}
	if err := s.enqueue(ctx, r); err != nil {
		return nil, notSent(err)
	}
	return r, nil
}

func (s *Session) control(f transport.Frame) error {
	select {
	case s.controls <- f:
		return nil
	case <-s.done:
		return s.Err()
	default:
		return errors.New("ceph messenger: control queue overflow")
	}
}
func (s *Session) writeFrame(t *Transport, f transport.Frame) error {
	if err := t.Conn.SetWriteDeadline(time.Now().Add(s.config.WriteTimeout)); err != nil {
		return err
	}
	return t.writer.Write(f)
}

// startLocked checks both bounds before publishing the sequence or
// committing to a write. ACK processing and Fail take the same lock.
func (s *Session) startLocked(t *Transport, r *request, m *message.Message) error {
	if err := t.writer.CheckSize(m.FrameSize()); err != nil {
		return err
	}
	if s.config.Resume != nil && len(s.unacked) >= s.config.MaxUnacked {
		return fmt.Errorf("%w: unacknowledged message bound exceeded", wire.ErrLimit)
	}
	r.started = true
	m.Sequence = s.sent.Add(1)
	m.AckSequence = s.received.Load()
	if s.config.Resume != nil {
		s.unacked = append(s.unacked, *m)
		if r.lease != nil {
			if s.retained == nil {
				s.retained = make(map[uint64]*payload.Lease)
			}
			s.retained[m.Sequence] = r.lease.Hold()
		}
	}
	return nil
}

// acknowledged drops retained messages the peer has received.
func (s *Session) acknowledged(seq uint64) {
	if s.config.Resume == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.acknowledgedLocked(seq)
}

func (s *Session) acknowledgedLocked(seq uint64) {
	n := 0
	for n < len(s.unacked) && s.unacked[n].Sequence <= seq {
		seq := s.unacked[n].Sequence
		s.unacked[n] = message.Message{}
		s.retained[seq].Release()
		delete(s.retained, seq)
		n++
	}
	s.unacked = s.unacked[n:]
}

// A concurrent ACK may drop the retained copy during a retransmit.
type retransmission struct {
	message.Message
	lease *payload.Lease
}

func (s *Session) writeLoop(t *Transport, epoch uint64, stop <-chan struct{}, loops *sync.WaitGroup, resend []retransmission) {
	defer s.wg.Done()
	defer loops.Done()
	// Retained messages of the previous transport go first, with their
	// original sequences, so the peer sees one ordered stream.
	out := &outbound{session: s, transport: t}
	for i, m := range resend {
		resend[i] = retransmission{}
		m.AckSequence = s.received.Load()
		out.acknowledged = m.AckSequence
		err := s.writeFrame(t, transport.MessageFrame(m.Message))
		m.lease.Release()
		if err != nil {
			for _, remaining := range resend[i+1:] {
				remaining.lease.Release()
			}
			s.fault(epoch, err)
			return
		}
	}
	// Write is synchronous, so one acknowledgement buffer serves the loop.
	var ack [8]byte
	ackFrame := transport.Frame{Tag: transport.Ack, Segments: [][]byte{ack[:]}}
	if r := s.deferred; r != nil {
		s.deferred = nil
		if err := s.writeRequest(out, r); err != nil {
			s.fault(epoch, err)
			return
		}
	}
	for {
		var err error
		if out.taken >= maxTaken || !s.more() {
			err = out.flush()
		}
		if err == nil {
			select {
			case <-s.done:
				_ = out.flush() // Every started write reports its outcome.
				return
			case <-stop:
				_ = out.flush()
				return
			case f := <-s.controls:
				err = out.control(f)
			case <-s.ack:
				// Prefer a ready message. If it was withdrawn or refused, the
				// acknowledgement still has to leave before we wait again.
				if len(s.queue) > 0 {
					err = out.request(<-s.queue)
				}
				if seq := s.received.Load(); err == nil && seq > out.acknowledged {
					binary.LittleEndian.PutUint64(ack[:], seq)
					err = out.control(ackFrame)
					out.acknowledged = seq
				}
			case r := <-s.queue:
				err = out.request(r)
			}
			out.taken++
		}
		if err != nil {
			s.fault(epoch, err)
			return
		}
	}
}

func (s *Session) canStartLocked(r *request, id uint64) bool {
	return s.err == nil && (r.result == nil || s.pending[id] == r) && !r.abandoned
}

func (s *Session) writeRequest(out *outbound, r *request) error {
	s.mu.Lock()
	// A Call borrows its caller's reference under mu until abandonment.
	// A control transfers the queue's reference directly to this writer.
	lease := r.lease
	if _, ok := s.charged[r]; ok {
		delete(s.charged, r)
	} else {
		lease.Hold()
	}
	// Once the write starts, out returns the reference with its outcome.
	defer func() { lease.Release() }()
	id, ctx, m := r.message.Transaction, r.ctx, r.message
	valid := s.canStartLocked(r, id)
	cause := s.err
	s.mu.Unlock()
	// Both context and admission callbacks run outside mu. Snapshot
	// the message under mu because cancellation/Fail may clear the
	// queued request while either callback is inspecting its bytes.
	if !valid || ctx.Err() != nil {
		r.unsent(cause, ctx)
		return nil
	}
	var admissionErr error
	if s.config.BeforeWrite != nil {
		admissionErr = s.config.BeforeWrite(m)
	}
	// Cancellation is decided in the same critical section that
	// marks the start: the Done channel is taken outside mu (a
	// context method may inspect the session) and received from,
	// without blocking, under mu; the cause is read after unlock.
	// A ctx that ended before this section, even while the writer
	// waited for mu, is never started; one that ends after it
	// finds the request started, or withdrawn by its waiting
	// caller under mu first.
	done := ctx.Done()
	if s.beforeStartLock != nil {
		s.beforeStartLock()
	}
	s.mu.Lock()
	valid = s.canStartLocked(r, id)
	cause = s.err
	ended := false
	select {
	case <-done:
		ended = true
	default:
	}
	if valid && ended {
		s.mu.Unlock()
		r.unsent(nil, ctx)
		return nil
	}
	if valid && admissionErr != nil {
		if r.result != nil {
			s.remove(id)
			r.completedErr = admissionErr
			r.releaseUnstarted()
			r.result <- response{message: message.Message{Transaction: id}, err: admissionErr}
		} else {
			r.releaseUnstarted()
			r.unsent(admissionErr, ctx)
		}
		s.mu.Unlock()
		return nil
	}
	if !valid {
		s.mu.Unlock()
		r.unsent(cause, ctx)
		return nil
	}
	if err := s.startLocked(out.transport, r, &m); err != nil {
		s.failLocked(err, r)
		r.unsent(err, ctx)
		return nil
	}
	s.mu.Unlock()
	owed := owedWrite{request: r, lease: lease}
	lease = nil
	out.acknowledged = m.AckSequence
	return out.write(transport.MessageFrame(m), m.FrameSize(), owed)
}

func (s *Session) receiveMessage(f transport.Frame) error {
	m, err := transport.DecodeMessage(f)
	if err != nil {
		return err
	}
	if m.Sequence == 0 || m.AckSequence > s.sent.Load() {
		return message.ErrFrame
	}
	s.acknowledged(m.AckSequence)
	if m.Sequence <= s.received.Load() {
		select {
		case s.ack <- struct{}{}:
		default:
		}
		return nil
	}
	if s.config.Resume != nil && sequenceGap(s.received.Load(), m.Sequence) {
		// A stateful stream is gapless; a gap means lost messages.
		return fmt.Errorf("%w: stateful message sequence gap", message.ErrFrame)
	}
	s.received.Store(m.Sequence)
	select {
	case s.ack <- struct{}{}:
	default:
	}
	if _, reply := s.replyTypes[m.Type]; reply {
		s.mu.Lock()
		r := s.pending[m.Transaction]
		if r != nil {
			expected, known := s.replies[r.message.Type]
			if !r.started || !known || m.Type != expected {
				// Leave it pending so Fail preserves whether transmission
				// started, for this request and every other affected call.
				s.mu.Unlock()
				return message.ErrFrame
			}
			s.remove(m.Transaction)
		}
		s.mu.Unlock()
		if r != nil {
			r.result <- response{message: m}
		}
	} else if s.config.OnMessage != nil {
		if err := s.config.OnMessage(m); err != nil {
			return err
		}
	}
	return nil
}

func (s *Session) readLoop(t *Transport, epoch uint64, stop <-chan struct{}, loops *sync.WaitGroup) {
	defer s.wg.Done()
	defer loops.Done()
	for {
		f, err := t.reader.Read()
		aborted := errors.Is(err, transport.ErrAborted)
		if err != nil && !aborted {
			select {
			case <-stop:
				return // this transport generation was retired by a fault
			default:
			}
			s.fault(epoch, err)
			return
		}
		s.lastReceive.Store(time.Now())
		if aborted {
			// A complete late-aborted frame proves receive activity, but
			// must not dispatch a message or advance its sequence/ACK.
			continue
		}
		switch f.Tag {
		case transport.Message:
			if err := s.receiveMessage(f); err != nil {
				s.Fail(err)
				return
			}
		case transport.Keepalive:
			if len(f.Segments) != 1 || len(f.Segments[0]) != 8 {
				s.Fail(message.ErrFrame)
				return
			}
			if err := s.control(transport.Frame{Tag: transport.KeepaliveAck, Segments: f.Segments}); err != nil {
				s.Fail(err)
				return
			}
		case transport.KeepaliveAck, transport.Ack:
			if len(f.Segments) != 1 || len(f.Segments[0]) != 8 {
				s.Fail(message.ErrFrame)
				return
			}
			if f.Tag == transport.Ack {
				seq := wire.NewDecoder(f.Segments[0]).U64()
				if seq > s.sent.Load() {
					s.Fail(message.ErrFrame)
					return
				}
				s.acknowledged(seq)
			}
		default:
			s.Fail(fmt.Errorf("%w: unexpected established tag %d", message.ErrFrame, f.Tag))
			return
		}
	}
}

func (s *Session) keepaliveLoop(epoch uint64, stop <-chan struct{}, loops *sync.WaitGroup) {
	defer s.wg.Done()
	defer loops.Done()
	timer := time.NewTicker(s.config.KeepaliveInterval)
	defer timer.Stop()
	for {
		select {
		case <-s.done:
			return
		case <-stop:
			return
		case now := <-timer.C:
			if now.Sub(s.lastReceive.Load()) >= s.config.KeepaliveTimeout {
				s.fault(epoch, ErrKeepaliveTimeout)
				return
			}
			e := wire.Encoder{}
			e.U32(uint32(now.Unix()))
			e.U32(uint32(now.Nanosecond()))
			if err := s.control(transport.Frame{Tag: transport.Keepalive, Segments: [][]byte{e.Data}}); err != nil {
				s.Fail(err)
				return
			}
		}
	}
}

// resumableFault reports transport-level failures a stateful session may
// survive. Malformed or unauthenticated frames and protocol refusals are
// terminal; so is a peer RESET of the stateful session.
func resumableFault(err error) bool {
	switch {
	case err == nil, errors.Is(err, message.ErrFrame), errors.Is(err, transport.ErrCRC), errors.Is(err, transport.ErrAuthentication),
		errors.Is(err, ceph.ErrFeatures), errors.Is(err, ErrSessionPolicy), errors.Is(err, wire.ErrLimit), errors.Is(err, wire.ErrVersion),
		errors.Is(err, ErrSessionReset), errors.Is(err, ErrClosed), errors.Is(err, context.Canceled):
		return false
	}
	return true
}

// fault ends one transport generation. Lossy sessions fail; stateful
// sessions retire the transport and resume in the background.
func (s *Session) fault(epoch uint64, err error) {
	if s.config.Resume == nil || !resumableFault(err) {
		s.Fail(err)
		return
	}
	s.mu.Lock()
	if s.err != nil || s.epoch != epoch || s.resuming {
		s.mu.Unlock()
		return
	}
	s.resuming = true
	t, loops, stop := s.transport, s.loops, s.stop
	s.wg.Add(1)
	s.mu.Unlock()
	close(stop)
	_ = t.Conn.Close()
	go s.resume(err, loops)
}

func (s *Session) resume(cause error, loops *sync.WaitGroup) {
	defer s.wg.Done()
	// Every worker of the old generation must stop before a new writer may
	// retransmit, so the retained list is final.
	loops.Wait()
	ctx, cancel := context.WithTimeout(context.Background(), s.config.ResumeTimeout)
	defer cancel()
	stopWatch := make(chan struct{})
	defer close(stopWatch)
	go func() {
		select {
		case <-s.done:
			cancel()
		case <-stopWatch:
		}
	}()
	backoff := 50 * time.Millisecond
	for {
		s.mu.Lock()
		state := s.resumeState
		s.mu.Unlock()
		state.InSeq = s.received.Load()
		t, err := s.config.Resume(ctx, state)
		if err == nil {
			s.install(t, cause)
			return
		}
		if !resumableFault(err) || ctx.Err() != nil {
			s.Fail(fmt.Errorf("%w; stateful resume failed: %w", cause, err))
			return
		}
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			s.Fail(fmt.Errorf("%w; stateful resume failed: %w", cause, ctx.Err()))
			return
		}
		backoff = min(2*backoff, 2*time.Second)
	}
}

// install publishes a resumed transport: retained messages the peer already
// received are dropped and the rest are retransmitted first.
func (s *Session) install(t *Transport, cause error) {
	s.mu.Lock()
	if s.err != nil {
		s.mu.Unlock()
		_ = t.Conn.Close()
		return
	}
	if t.PeerSequence > s.sent.Load() {
		s.mu.Unlock()
		_ = t.Conn.Close()
		s.Fail(fmt.Errorf("%w: peer acknowledged unsent messages on resume", message.ErrFrame))
		return
	}
	s.acknowledgedLocked(t.PeerSequence)
	resend := make([]retransmission, len(s.unacked))
	for i, m := range s.unacked {
		resend[i] = retransmission{m, s.retained[m.Sequence].Hold()}
	}
	s.transport, s.resumeState = t, t.Resume
	s.epoch++
	s.resuming = false
	s.lastReceive.Store(time.Now())
	// Count the resume (and run OnResume) before retransmitting, so a peer
	// that sees the resent frames never observes a stale count.
	s.resumes.Add(1)
	if s.config.OnResume != nil {
		s.config.OnResume()
	}
	s.startLoopsLocked(t, resend)
	s.mu.Unlock()
}
