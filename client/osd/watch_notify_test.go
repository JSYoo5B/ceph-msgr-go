package osd

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func watchSyntheticEvent(opcode uint8, cookie, id uint64, payload, data []byte) message.Message {
	e := wire.Encoder{}
	e.U8(1)
	e.U8(opcode)
	e.U64(cookie)
	e.U64(0)
	e.U64(id)
	e.Bytes(payload)
	e.U32(0)
	e.U64(42)
	return message.Message{Type: ceph.WatchNotifyMessage, Version: 3, CompatVersion: 1, Front: e.Data, Data: data}
}

// Build the reply independently of the request encoder. Unused union bytes stay zero.
func syntheticWatchUnion(op Operation) []byte {
	var b [28]byte
	w := op.Watch
	if op.Code == WatchOperation || op.Code == NotifyOperation {
		binary.LittleEndian.PutUint64(b[:8], w.Cookie)
	}
	if op.Code == WatchOperation {
		binary.LittleEndian.PutUint64(b[8:16], w.Version)
		b[16] = w.Action
		binary.LittleEndian.PutUint32(b[17:21], w.Generation)
		binary.LittleEndian.PutUint32(b[21:25], w.TimeoutSeconds)
	}
	return b[:]
}

func watchSyntheticReply(t *testing.T, request message.Message, op Operation, data []byte) message.Message {
	m := syntheticOSDReply(t, []Operation{op}, [][]byte{data}, []int32{0}, 0, cephosd.FlagOnDisk|cephosd.FlagAck)
	copy(m.Front[replyFirstUnion:replyFirstPayloadLen], syntheticWatchUnion(op))
	m.Transaction = request.Transaction
	return m
}

func watchTestRoute() Request { r := osdValidationRequest(); r.Operations = nil; return r }

func TestOSDWatchDispatchExplicitAckAndLifecycle(t *testing.T) {
	synctest.Test(t, testWatchDispatchExplicitAckAndLifecycle)
}
func testWatchDispatchExplicitAckAndLifecycle(t *testing.T) {
	c, peers, dials := osdTestClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer := nextOSDPeer(t, peers)
	type opened struct {
		w *Watch
		r Reply
		e error
	}
	done := make(chan opened, 1)
	go func() {
		w, r, e := o.WatchObject(ctx, watchTestRoute(), WatchOptions{TimeoutSeconds: 37, RegistrationGeneration: 7})
		done <- opened{w, r, e}
	}()
	req := peer.next(t)
	client.Of(c).Mu.Lock()
	var stream *WatchStream
	for _, s := range o.watchState.streams {
		stream = s
	}
	client.Of(c).Mu.Unlock()
	op := Operation{Code: WatchOperation, Watch: cephosd.WatchInput{Cookie: stream.cookie, Action: cephosd.WatchRegister, Generation: 7, TimeoutSeconds: 37}}
	// An event carrying the outstanding request TID cannot complete WATCH.
	event := watchSyntheticEvent(cephosd.WatchEventNotify, stream.cookie, 99, []byte{0, 255, 1}, nil)
	event.Transaction = req.Transaction
	if err := peer.writeMessage(event); err != nil {
		t.Fatal(err)
	}
	synctest.Wait()
	select {
	case <-done:
		t.Fatal("event completed registration call")
	default:
	}
	if err := peer.writeMessage(watchSyntheticReply(t, req, op, nil)); err != nil {
		t.Fatal(err)
	}
	registered := clienttest.Receive(t, done)
	if registered.e != nil {
		t.Fatal(registered.e)
	}
	preCanceled, stop := context.WithCancel(ctx)
	stop()
	if _, err := registered.w.Next(preCanceled); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	next, err := registered.w.Next(ctx)
	if err != nil || next.Cookie != stream.cookie || next.NotifyID != 99 || !bytes.Equal(next.Payload, []byte{0, 255, 1}) || next.Source != o.target || next.GlobalID != o.globalID || next.SessionGeneration != o.generation {
		t.Fatal(next, err)
	}
	peer.requireNoRequest(t, o)
	ack := make(chan error, 1)
	go func() { _, e := registered.w.Acknowledge(ctx, 11, next, []byte{0, 255}); ack <- e }()
	req = peer.next(t)
	if !bytes.Equal(req.Data, []byte{99, 0, 0, 0, 0, 0, 0, 0, byte(stream.cookie), 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 255}) {
		t.Fatal("explicit ACK bytes differ", req.Data)
	}
	if err := peer.writeMessage(watchSyntheticReply(t, req, Operation{Code: NotifyAckOperation}, nil)); err != nil {
		t.Fatal(err)
	}
	if err := clienttest.Receive(t, ack); err != nil {
		t.Fatal(err)
	}
	bad := next
	bad.SessionGeneration++
	if _, err := registered.w.Acknowledge(ctx, 11, bad, nil); !errors.Is(err, cephosd.ErrRequest) {
		t.Fatal("foreign session generation ACK", err)
	}
	peer.requireNoRequest(t, o)
	closed := make(chan error, 1)
	go func() { _, e := registered.w.Unwatch(ctx, 11); closed <- e }()
	req = peer.next(t)
	if err := peer.writeMessage(watchSyntheticReply(t, req, Operation{Code: WatchOperation, Watch: cephosd.WatchInput{Cookie: stream.cookie, Action: cephosd.WatchUnwatch}}, nil)); err != nil {
		t.Fatal(err)
	}
	if err := clienttest.Receive(t, closed); err != nil {
		t.Fatal(err)
	}
	if _, err := registered.w.Next(ctx); !errors.Is(err, messenger.ErrClosed) {
		t.Fatal(err)
	}
	// Late events for a retired, never-reused cookie are discarded.
	if err := peer.writeMessage(event); err != nil {
		t.Fatal(err)
	}
	if err := o.session.Err(); err != nil {
		t.Fatal(err)
	}
	if dials.Load() != 1 {
		t.Fatal("watch reconnected")
	}
}

func TestOSDNotifyCompletionBeforeReplyPreservesPartialData(t *testing.T) {
	synctest.Test(t, testNotifyCompletionBeforeReplyPreservesPartialData)
}
func testNotifyCompletionBeforeReplyPreservesPartialData(t *testing.T) {
	c, peers, _ := osdTestClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer := nextOSDPeer(t, peers)
	type opened struct {
		n *Notify
		e error
	}
	done := make(chan opened, 1)
	go func() {
		n, _, e := o.NotifyObject(ctx, watchTestRoute(), []byte{0, 255}, WatchOptions{TimeoutSeconds: 1})
		done <- opened{n, e}
	}()
	req := peer.next(t)
	client.Of(c).Mu.Lock()
	var cookie uint64
	for k := range o.watchState.streams {
		cookie = k
	}
	client.Of(c).Mu.Unlock()
	d := wire.Encoder{}
	d.U32(1)
	d.U64(51)
	d.U64(81)
	d.Bytes([]byte{0, 255})
	d.U32(1)
	d.U64(52)
	d.U64(82)
	event := watchSyntheticEvent(cephosd.WatchEventComplete, cookie, 99, nil, d.Data)
	const returnAndNotifier = 4 + 8
	binary.LittleEndian.PutUint32(event.Front[len(event.Front)-returnAndNotifier:], 0xffffff92)
	event.Transaction = req.Transaction
	if err := peer.writeMessage(event); err != nil {
		t.Fatal(err)
	}
	synctest.Wait()
	select {
	case <-done:
		t.Fatal("completion event replaced MOSDOpReply")
	default:
	}
	output := make([]byte, 8)
	binary.LittleEndian.PutUint64(output, 99)
	if err := peer.writeMessage(watchSyntheticReply(t, req, Operation{Code: NotifyOperation, Watch: cephosd.WatchInput{Cookie: cookie}}, output)); err != nil {
		t.Fatal(err)
	}
	got := clienttest.Receive(t, done)
	if got.e != nil {
		t.Fatal(got.e)
	}
	next, err := got.n.Next(ctx)
	if err != nil || next.ReturnCode != -110 || next.NotifyID != 99 || len(next.Replies) != 1 || !bytes.Equal(next.Replies[0].Data, []byte{0, 255}) || len(next.Missed) != 1 {
		t.Fatal(next, err)
	}
	if _, err := got.n.Next(ctx); !errors.Is(err, ErrNotifyComplete) {
		t.Fatal(err)
	}
}

func TestOSDWatchQueuesOverflowAndCloseKeepFirstCause(t *testing.T) {
	c, peers, _ := osdTestClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	nextOSDPeer(t, peers)
	w, err := o.newWatchStream(watchTestRoute(), WatchOptions{MaxBufferedBytes: 640}, false)
	if err != nil {
		t.Fatal(err)
	}
	for i := uint64(1); i <= 3; i++ {
		if err := o.handleWatch(o.session, watchSyntheticEvent(cephosd.WatchEventNotify, w.cookie, i, nil, nil)); err != nil {
			t.Fatal(err)
		}
	}
	_ = w.Close()
	for i := uint64(1); i <= 2; i++ {
		event, err := w.Next(ctx)
		if err != nil || event.NotifyID != i {
			t.Fatal(event, err)
		}
	}
	for i := 0; i < 2; i++ {
		if _, err := w.Next(ctx); !errors.Is(err, ErrWatchOverflow) {
			t.Fatal("stable overflow cause lost", err)
		}
	}
	if err := o.session.Err(); err != nil {
		t.Fatal("stream overflow damaged shared session", err)
	}
	w2, err := o.newWatchStream(watchTestRoute(), WatchOptions{}, false)
	if err != nil {
		t.Fatal(err)
	}
	wait := make(chan error, 1)
	go func() { _, e := w2.Next(ctx); wait <- e }()
	if err := o.Close(); err != nil {
		t.Fatal(err)
	}
	if err := clienttest.Receive(t, wait); !errors.Is(err, messenger.ErrClosed) {
		t.Fatal(err)
	}
	if w2.cookie == w.cookie {
		t.Fatal("watch cookie reused")
	}
}

func TestOSDWatchRechecksIdentityBeforePublication(t *testing.T) {
	c, peers, _ := osdTestClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	nextOSDPeer(t, peers)
	w, err := o.newWatchStream(watchTestRoute(), WatchOptions{}, false)
	if err != nil {
		t.Fatal(err)
	}
	client.Of(c).Mu.Lock()
	if !o.acceptsWatchLocked(o.session) {
		t.Fatal("authenticated event was ineligible")
	}
	client.Of(c).Mu.Unlock()
	decoded, err := osdproto.DecodeWatchEvent(watchSyntheticEvent(cephosd.WatchEventNotify, w.cookie, 99, []byte{0, 255}, nil), refOf(c).options.MaxFrameSize)
	if err != nil {
		t.Fatal(err)
	}
	// Admission can change while bounded decoding/copying occurs without the
	// client lock. Publication must repeat the authenticated-source check.
	client.Of(c).Mu.Lock()
	client.Of(c).Auth.GlobalID++
	client.Of(c).Mu.Unlock()
	if err := o.publishWatchEvent(o.session, decoded); err != nil {
		t.Fatal(err)
	}
	client.Of(c).Mu.Lock()
	queued := w.queue.Len()
	client.Of(c).Mu.Unlock()
	if queued != 0 {
		t.Fatal("old authenticated identity published an event")
	}
}

func TestOSDWatchRawRequestCannotBypassCookieReservation(t *testing.T) {
	c, peers, _ := osdTestClient(t)
	o, err := Open(osdTestContext(t), c, Target{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer := nextOSDPeer(t, peers)
	for _, code := range []Opcode{WatchOperation, NotifyOperation, NotifyAckOperation} {
		request := watchTestRoute()
		request.Operations = []Operation{{Code: code, Watch: cephosd.WatchInput{Cookie: 71}}}
		before := refOf(c).osdConns().next.Load()
		reply, err := o.Request(osdTestContext(t), request)
		if !errors.Is(err, cephosd.ErrOperation) || reply.Submission != (Submission{}) || refOf(c).osdConns().next.Load() != before {
			t.Fatal("raw watch operation reached submission", code, reply, err)
		}
		peer.requireNoRequest(t, o)
	}
}

func TestOSDWatchConcurrentNextAndDisconnect(t *testing.T) {
	c, peers, _ := osdTestClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	nextOSDPeer(t, peers)
	w, err := o.newWatchStream(watchTestRoute(), WatchOptions{}, false)
	if err != nil {
		t.Fatal(err)
	}
	type result struct {
		event WatchEvent
		err   error
	}
	results := make(chan result, 8)
	for i := 0; i < 8; i++ {
		go func() { event, err := w.Next(ctx); results <- result{event, err} }()
	}
	for id := uint64(1); id <= 8; id++ {
		if err := o.handleWatch(o.session, watchSyntheticEvent(cephosd.WatchEventNotify, w.cookie, id, []byte{byte(id)}, nil)); err != nil {
			t.Fatal(err)
		}
	}
	seen := map[uint64]bool{}
	for i := 0; i < 8; i++ {
		got := clienttest.Receive(t, results)
		if got.err != nil || seen[got.event.NotifyID] {
			t.Fatal("concurrent waiter lost/duplicated event", got)
		}
		seen[got.event.NotifyID] = true
	}
	if err := o.handleWatch(o.session, watchSyntheticEvent(cephosd.WatchEventDisconnect, w.cookie, 0, nil, nil)); err != nil {
		t.Fatal(err)
	}
	event, err := w.Next(ctx)
	if err != nil || event.Opcode != cephosd.WatchEventDisconnect || event.Cookie != w.cookie {
		t.Fatal(event, err)
	}
	for i := 0; i < 2; i++ {
		if _, err := w.Next(ctx); !errors.Is(err, ErrWatchDisconnected) {
			t.Fatal("disconnect cause lost", err)
		}
	}
	if err := o.session.Err(); err != nil {
		t.Fatal("registration disconnect failed shared session", err)
	}
}

func TestOSDNotifyCompletionIDMismatchFailsWithoutReplay(t *testing.T) {
	c, peers, dials := osdTestClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer := nextOSDPeer(t, peers)
	w, err := o.newWatchStream(watchTestRoute(), WatchOptions{}, true)
	if err != nil {
		t.Fatal(err)
	}
	client.Of(c).Mu.Lock()
	w.notifyID = 99
	w.notifyIDKnown = true
	client.Of(c).Mu.Unlock()
	done := make(chan error, 1)
	go func() {
		r := watchTestRoute()
		r.Operations = []Operation{{Code: WriteFull, Length: 1, Data: []byte{1}}}
		_, e := o.Request(ctx, r)
		done <- e
	}()
	request := peer.next(t)
	d := wire.Encoder{}
	d.U32(0)
	d.U32(0)
	event := watchSyntheticEvent(cephosd.WatchEventComplete, w.cookie, 100, nil, d.Data)
	event.Transaction = request.Transaction
	if err := peer.writeMessage(event); err != nil {
		t.Fatal(err)
	}
	err = clienttest.Receive(t, done)
	var unknown *messenger.OutcomeUnknownError
	if !errors.As(err, &unknown) || !errors.Is(err, message.ErrFrame) {
		t.Fatal("mismatched completion ended sent mutation incorrectly", err)
	}
	if _, err := w.Next(ctx); !errors.Is(err, message.ErrFrame) {
		t.Fatal("watch terminal cause lost", err)
	}
	if dials.Load() != 1 {
		t.Fatal("event failure reconnected")
	}
	peer.requireNoRequest(t, o)
}

func TestOSDNotifyEarlyCompletionMismatchedReplyIsNeverDelivered(t *testing.T) {
	c, peers, _ := osdTestClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer := nextOSDPeer(t, peers)
	type response struct {
		n   *Notify
		err error
	}
	done := make(chan response, 1)
	go func() {
		n, _, err := o.NotifyObject(ctx, watchTestRoute(), nil, WatchOptions{})
		done <- response{n, err}
	}()
	req := peer.next(t)
	client.Of(c).Mu.Lock()
	var cookie uint64
	for cookie = range o.watchState.streams {
	}
	client.Of(c).Mu.Unlock()
	data := wire.Encoder{}
	data.U32(0)
	data.U32(0)
	event := watchSyntheticEvent(cephosd.WatchEventComplete, cookie, 100, nil, data.Data)
	if err := peer.writeMessage(event); err != nil {
		t.Fatal(err)
	}
	output := make([]byte, 8)
	binary.LittleEndian.PutUint64(output, 99)
	if err := peer.writeMessage(watchSyntheticReply(t, req, Operation{Code: NotifyOperation, Watch: cephosd.WatchInput{Cookie: cookie}}, output)); err != nil {
		t.Fatal(err)
	}
	got := clienttest.Receive(t, done)
	var unknown *messenger.OutcomeUnknownError
	if !errors.As(got.err, &unknown) || !errors.Is(unknown, message.ErrFrame) {
		t.Fatal("mismatched early completion accepted", got.err)
	}
	if _, err := got.n.Next(ctx); !errors.Is(err, message.ErrFrame) {
		t.Fatal("unverified completion survived normal reply mismatch", err)
	}
}

func TestOSDWatchCanceledRegistrationRetainsCookieForExplicitCleanup(t *testing.T) {
	c, peers, dials := osdTestClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	peer := nextOSDPeer(t, peers)
	registration, stop := context.WithCancel(ctx)
	type result struct {
		watch *Watch
		reply Reply
		err   error
	}
	done := make(chan result, 1)
	go func() {
		w, r, e := o.WatchObject(registration, watchTestRoute(), WatchOptions{})
		done <- result{w, r, e}
	}()
	sent := peer.next(t)
	stop()
	got := clienttest.Receive(t, done)
	var unknown *messenger.OutcomeUnknownError
	if !errors.As(got.err, &unknown) || !errors.Is(got.err, context.Canceled) || got.watch == nil || got.watch.Cookie() == 0 || got.reply.Submission.Transaction != sent.Transaction {
		t.Fatal("canceled registration lost uncertain identity", got)
	}
	if _, err := got.watch.Next(ctx); !errors.As(err, &unknown) {
		t.Fatal("canceled registration implied remote unwatch", err)
	}
	peer.requireNoRequest(t, o)
	cleaned := make(chan error, 1)
	go func() { _, err := got.watch.Unwatch(ctx, 11); cleaned <- err }()
	cleanup := peer.next(t)
	op := Operation{Code: WatchOperation, Watch: cephosd.WatchInput{Cookie: got.watch.Cookie(), Action: cephosd.WatchUnwatch}}
	if err := peer.writeMessage(watchSyntheticReply(t, cleanup, op, nil)); err != nil {
		t.Fatal(err)
	}
	if err := clienttest.Receive(t, cleaned); err != nil {
		t.Fatal(err)
	}
	if dials.Load() != 1 {
		t.Fatal("canceled registration reconnected")
	}
}

// A notify whose frame is exactly MaxFrameSize is queued under the default
// MaxBufferedBytes (MaxFrameSize) when nothing is queued, although its
// estimated cost exceeds the budget; a second one still overflows.
func TestOSDWatchQueuesAMaximumFrameIntoAnEmptyQueue(t *testing.T) {
	c, peers, _ := osdTestClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	o, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
	if err != nil {
		t.Fatal(err)
	}
	nextOSDPeer(t, peers)
	w, err := o.newWatchStream(watchTestRoute(), WatchOptions{}, false)
	if err != nil {
		t.Fatal(err)
	}
	limit := uint64(refOf(c).options.MaxFrameSize)
	event := func(id uint64) message.Message {
		base := watchSyntheticEvent(cephosd.WatchEventNotify, w.cookie, id, nil, nil).FrameSize()
		m := watchSyntheticEvent(cephosd.WatchEventNotify, w.cookie, id, make([]byte, limit-base), nil)
		if m.FrameSize() != limit {
			t.Fatal("frame size", m.FrameSize(), limit)
		}
		return m
	}
	if err := o.handleWatch(o.session, event(1)); err != nil {
		t.Fatal(err)
	}
	if err := o.handleWatch(o.session, event(2)); err != nil {
		t.Fatal(err)
	}
	if got, err := w.Next(ctx); err != nil || got.NotifyID != 1 || uint64(len(got.RawFront)) != limit-41 {
		t.Fatal("maximum frame not delivered", got.NotifyID, err)
	}
	if _, err := w.Next(ctx); !errors.Is(err, ErrWatchOverflow) {
		t.Fatal("second maximum frame admitted", err)
	}
	if err := o.session.Err(); err != nil {
		t.Fatal("stream overflow damaged shared session", err)
	}
}

func TestOSDWatchCountLimits(t *testing.T) {
	c, peers, _ := reconnectTestClient(t)
	old, p := reconnectOpen(t, c, peers, 0)
	o, peer := reconnectOpen(t, c, peers, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	watch := confirmedTestWatch(t, ctx, old, p, 0)
	var w *WatchStream
	for i := 0; i < 64; i++ {
		stream, err := o.newWatchStream(watchTestRoute(), WatchOptions{}, false)
		if err != nil {
			t.Fatal(i, err)
		}
		w = stream
	}
	if extra, err := o.newWatchStream(watchTestRoute(), WatchOptions{}, false); extra != nil || !errors.Is(err, ErrWatchLimit) {
		t.Fatal("stream 65", err)
	}
	if extra, _, err := o.ReconnectWatch(ctx, watch, watchTestRoute()); extra != nil || !errors.Is(err, ErrWatchLimit) {
		t.Fatal("reconnect at capacity", err)
	}
	peer.requireNoRequest(t, o)
	if w.options.MaxBufferedBytes < 1<<16 {
		t.Fatal("byte limit could mask event count")
	}
	for i := uint64(1); i <= 65; i++ {
		if err := o.handleWatch(o.session, watchSyntheticEvent(cephosd.WatchEventNotify, w.cookie, i, nil, nil)); err != nil {
			t.Fatal(i, err)
		}
	}
	for i := uint64(1); i <= 64; i++ {
		if got, err := w.Next(ctx); err != nil || got.NotifyID != i {
			t.Fatal(i, got, err)
		}
	}
	if _, err := w.Next(ctx); !errors.Is(err, ErrWatchOverflow) {
		t.Fatal("event 65", err)
	}
}
