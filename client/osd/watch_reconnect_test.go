package osd

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func reconnectTestClient(t *testing.T) (*control.Client, <-chan *osdTestPeer, *atomic.Uint32) {
	return reconnectProfileTestClient(t, control.OSDProfileObjectHash)
}

func reconnectProfileTestClient(t *testing.T, profile control.OSDProfile) (*control.Client, <-chan *osdTestPeer, *atomic.Uint32) {
	t.Helper()
	return reconnectBudgetClient(t, profile, 0)
}

func reconnectBudgetClient(t *testing.T, profile control.OSDProfile, budget uint64) (*control.Client, <-chan *osdTestPeer, *atomic.Uint32) {
	t.Helper()
	options := controltest.Options(t, 20, [16]byte{1})
	options.MaxInFlightBytes = budget
	options.EnableOSD = true
	options.OSDProfile = profile
	options.MaxOSDConnections = 2
	peers := make(chan *osdTestPeer, 8)
	dials := &atomic.Uint32{}
	options.DialContext = func(ctx context.Context, _, endpoint string) (net.Conn, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		client, server := net.Pipe()
		if endpoint == "192.0.2.1:6804" || endpoint == "192.0.2.1:6805" {
			id := uint64(0)
			if endpoint == "192.0.2.1:6805" {
				id = 1
			}
			dials.Add(1)
			p := &osdTestPeer{conn: server, requests: make(chan message.Message, 8), done: make(chan struct{})}
			peers <- p
			peertest.Run(t, server, func() error {
				defer close(p.done)
				defer cleanuptest.Close(p.conn)
				reader, writer, err := clienttest.Authenticate(server, clienttest.Peer{Role: 4, ID: id, Payload: func(tag transport.Tag, p []byte) []byte {
					if profile.RequestV9() {
						return clienttest.TransportFeatures(tag, p, 1<<8|1<<9|1<<21|1<<30|1<<49|1<<56|1<<57|1<<58)
					}
					return p
				}})
				if err != nil {
					return err
				}
				p.writer = writer
				for {
					f, err := reader.Read()
					if err != nil {
						return err
					}
					if f.Tag != transport.Message {
						continue
					}
					m, err := transport.DecodeMessage(f)
					if err != nil {
						return err
					}
					p.requests <- m
				}
			})
		} else {
			clienttest.DaemonUntilDisconnect(t, server, clienttest.Peer{Role: 1, Release: 20, FSID: [16]byte{1}, Services: ceph.EntityTypeAuth | ceph.EntityTypeOSD | ceph.EntityTypeMgr, Payload: func(tag transport.Tag, p []byte) []byte {
				if profile.ReplicatedPG() {
					return clienttest.TransportFeatures(tag, p, 1<<30)
				}
				return p
			}})
		}
		return client, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c, peers, dials
}

func reconnectOpen(t *testing.T, c *control.Client, peers <-chan *osdTestPeer, id int32) (*Connection, *osdTestPeer) {
	t.Helper()
	address := "192.0.2.1:6804"
	if id == 1 {
		address = "192.0.2.1:6805"
	}
	o, err := Open(osdTestContext(t), c, Target{ID: id, Address: address})
	if err != nil {
		t.Fatal(err)
	}
	return o, nextOSDPeer(t, peers)
}

func confirmedTestWatch(t *testing.T, ctx context.Context, o *Connection, p *osdTestPeer, generation uint32) *Watch {
	t.Helper()
	type result struct {
		w   *Watch
		err error
	}
	done := make(chan result, 1)
	go func() {
		w, _, err := o.WatchObject(ctx, watchTestRoute(), WatchOptions{RegistrationGeneration: generation, TimeoutSeconds: 37})
		done <- result{w, err}
	}()
	req := p.next(t)
	o.client.core.Mu.Lock()
	var cookie uint64
	for cookie = range o.watchState.streams {
	}
	o.client.core.Mu.Unlock()
	op := Operation{Code: WatchOperation, Watch: cephosd.WatchInput{Cookie: cookie, Action: cephosd.WatchRegister, Generation: generation, TimeoutSeconds: 37}}
	if err := p.writeMessage(watchSyntheticReply(t, req, op, nil)); err != nil {
		t.Fatal(err)
	}
	got := <-done
	if got.err != nil {
		t.Fatal(got.err)
	}
	return got.w
}

func reconnectReply(t *testing.T, p *osdTestPeer, req message.Message, w *WatchStream, code int32) {
	t.Helper()
	op := Operation{Code: WatchOperation, Watch: cephosd.WatchInput{Cookie: w.cookie, Action: cephosd.WatchReconnect, Generation: w.options.RegistrationGeneration}}
	e := wire.Encoder{}
	e.U16(uint16(WatchOperation))
	e.U32(0)
	e.U64(w.cookie)
	e.U64(0)
	e.U8(cephosd.WatchReconnect)
	e.U32(w.options.RegistrationGeneration)
	e.U32(0)
	e.Raw(make([]byte, 3))
	e.U32(0)
	if !bytes.Contains(req.Front, e.Data) || len(req.Data) != 0 {
		t.Fatal("reconnect changed cookie/action/generation or carried data")
	}
	reply := watchSyntheticReply(t, req, op, nil)
	if code < 0 {
		binary.LittleEndian.PutUint32(reply.Front[replyCode:], uint32(code))
		binary.LittleEndian.PutUint32(reply.Front[singleOpResult:], uint32(code))
	}
	if err := p.writeMessage(reply); err != nil {
		t.Fatal(err)
	}
}

type reconnectResult struct {
	watch *Watch
	reply Reply
	err   error
}

func startReconnect(ctx context.Context, o *Connection, previous *Watch, request Request) <-chan reconnectResult {
	done := make(chan reconnectResult, 1)
	go func() { w, r, e := o.ReconnectWatch(ctx, previous, request); done <- reconnectResult{w, r, e} }()
	return done
}
func pendingReconnect(t *testing.T, o *Connection, cookie uint64) *WatchStream {
	t.Helper()
	o.client.core.Mu.Lock()
	defer o.client.core.Mu.Unlock()
	w := o.watchState.streams[cookie]
	if w == nil {
		t.Fatal("reconnect did not preinstall consumer")
	}
	return w
}

func TestOSDWatchReconnectFencesOldSessionAndPreservesAcceptedEvents(t *testing.T) {
	c, peers, dials := reconnectTestClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	old, oldPeer := reconnectOpen(t, c, peers, 0)
	next, nextPeer := reconnectOpen(t, c, peers, 1)
	watch := confirmedTestWatch(t, ctx, old, oldPeer, 7)
	if err := old.handleWatch(old.session, watchSyntheticEvent(cephosd.WatchEventNotify, watch.Cookie(), 90, []byte("old"), nil)); err != nil {
		t.Fatal(err)
	}
	done := startReconnect(ctx, next, watch, watchTestRoute())
	req := nextPeer.next(t)
	pending := pendingReconnect(t, next, watch.Cookie())
	if pending.options.RegistrationGeneration != 8 || pending.options.MaxBufferedBytes != watch.options.MaxBufferedBytes {
		t.Fatal("registration generation or queue budget changed")
	}
	oldEvent, err := watch.Next(ctx)
	if err != nil || oldEvent.NotifyID != 90 || oldEvent.SessionGeneration != old.generation {
		t.Fatal("handoff discarded accepted old event", oldEvent, err)
	}
	if _, err := watch.Next(ctx); !errors.Is(err, ErrWatchSuperseded) {
		t.Fatal("old stream did not end with handoff cause", err)
	}
	for _, send := range []func() error{
		func() error { _, e := watch.Ping(ctx, 11); return e }, func() error { _, e := watch.Unwatch(ctx, 11); return e }, func() error { _, e := watch.Acknowledge(ctx, 11, oldEvent, nil); return e },
	} {
		if err := send(); !errors.Is(err, ErrWatchSuperseded) {
			t.Fatal("old control escaped ownership fence", err)
		}
	}
	if err := old.handleWatch(old.session, watchSyntheticEvent(cephosd.WatchEventNotify, watch.Cookie(), 91, nil, nil)); err != nil {
		t.Fatal(err)
	}
	// Notifications may arrive on the new connection before RECONNECT's reply.
	event := watchSyntheticEvent(cephosd.WatchEventNotify, watch.Cookie(), 92, []byte{0, 255}, nil)
	event.Transaction = req.Transaction
	if err := nextPeer.writeMessage(event); err != nil {
		t.Fatal(err)
	}
	reconnectReply(t, nextPeer, req, pending, 0)
	got := <-done
	if got.err != nil || got.watch.Cookie() != watch.Cookie() {
		t.Fatal(got.err)
	}
	newEvent, err := got.watch.Next(ctx)
	if err != nil || newEvent.NotifyID != 92 || newEvent.SessionGeneration != next.generation || newEvent.Source.ID != 1 || !bytes.Equal(newEvent.Payload, []byte{0, 255}) {
		t.Fatal("new-source event identity lost", newEvent, err)
	}
	for name, event := range map[string]WatchEvent{
		"old owner": oldEvent, "wrong source": newEvent, "wrong generation": newEvent, "wrong identity": newEvent,
	} {
		switch name {
		case "wrong source":
			event.Source = oldEvent.Source
		case "wrong generation":
			event.SessionGeneration = oldEvent.SessionGeneration
		case "wrong identity":
			event.GlobalID++
		}
		if reply, err := got.watch.Acknowledge(ctx, 11, event, nil); !errors.Is(err, cephosd.ErrRequest) || reply.Submission != (Submission{}) {
			t.Fatal(name, "acknowledgement", reply.Submission, err)
		}
	}
	nextPeer.requireNoRequest(t, next)
	if w, r, e := old.ReconnectWatch(ctx, got.watch, watchTestRoute()); w != nil || r.Submission != (Submission{}) || !errors.Is(e, ErrWatchReconnect) {
		t.Fatal("cookie returned to an already-used physical session", e)
	}
	if w, _, e := next.ReconnectWatch(ctx, watch, watchTestRoute()); w != nil || !errors.Is(e, ErrWatchSuperseded) {
		t.Fatal("superseded receipt forked", e)
	}
	oldPeer.requireNoRequest(t, old)
	if dials.Load() != 2 {
		t.Fatal("handoff opened or retried connections")
	}
}

func TestOSDWatchReconnectAdmissionRetainsOldOwner(t *testing.T) {
	c, peers, _ := reconnectTestClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	old, p := reconnectOpen(t, c, peers, 0)
	next, np := reconnectOpen(t, c, peers, 1)
	watch := confirmedTestWatch(t, ctx, old, p, 0)
	for _, tc := range []struct {
		name string
		edit func(*Request)
	}{
		{"different object", func(r *Request) { r.Object.Name = "other" }},
		{"empty object", func(r *Request) { r.Object.Name = "" }},
		{"negative pool", func(r *Request) { r.Object.Pool = -1 }},
		{"different incarnation", func(r *Request) { r.ClientIncarnation++ }},
		{"zero epoch", func(r *Request) { r.MapEpoch = 0 }},
		{"invalid time", func(r *Request) { r.ModificationTime.Nanoseconds = 1_000_000_000 }},
		{"snapshot read", func(r *Request) { r.ReadSnapshot = 1 }},
		{"snapshot sequence", func(r *Request) { r.SnapContext.Sequence = 1 }},
		{"snapshot vector", func(r *Request) { r.SnapContext.Snapshots = []uint64{1} }},
		{"ordered snapshots", func(r *Request) { r.OrderSnapshots = true }},
		{"operations", func(r *Request) { r.Operations = []Operation{{Code: Stat}} }},
		{"full try", func(r *Request) { r.FullTry = true }},
		{"full force", func(r *Request) { r.FullForce = true }},
		{"balanced read", func(r *Request) { r.BalanceReads = true }},
		{"localized read", func(r *Request) { r.LocalizeReads = true }},
		{"skipped locks", func(r *Request) { r.SkipRWLocks = true }},
		{"ignored overlay", func(r *Request) { r.IgnoreOverlay = true }},
		{"cache without opt-in", func(r *Request) { r.IgnoreCache = true }},
		{"retry attempt", func(r *Request) { r.RetryAttempt = 1 }},
		{"resubmission", func(r *Request) { r.Resubmit = &Submission{Transaction: 1} }},
		{"actual PG on object-hash profile", func(r *Request) { r.Placement = &Placement{} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			route := watchTestRoute()
			tc.edit(&route)
			before, cookie := refOf(c).osdConns().next.Load(), watch.Cookie()
			w, r, e := next.ReconnectWatch(ctx, watch, route)
			want := error(cephosd.ErrRequest)
			switch tc.name {
			case "different object", "empty object", "negative pool", "different incarnation":
				want = ErrWatchReconnect
			case "cache without opt-in":
				want = ceph.ErrFeatures
			}
			if w != nil || !errors.Is(e, want) || r.Submission != (Submission{}) || refOf(c).osdConns().next.Load() != before || watch.Cookie() != cookie {
				t.Fatal("invalid handoff reached submission or changed identity", e)
			}
			client.Of(c).Mu.Lock()
			unchanged := watch.registration.owner == watch.WatchStream && watch.registration.generation == 0 && watch.registration.lastSessionGeneration == old.generation && watch.terminal == nil && old.watchState.streams[cookie] == watch.WatchStream && (next.watchState == nil || len(next.watchState.streams) == 0)
			client.Of(c).Mu.Unlock()
			if !unchanged {
				t.Fatal("invalid input consumed registration authority or a stream slot")
			}
			np.requireNoRequest(t, next)
		})
	}
	// The previous receipt still authorizes actual remote controls after every
	// rejected route, rather than merely retaining the same pointer locally.
	pinged := make(chan error, 1)
	go func() { _, e := watch.Ping(ctx, 11); pinged <- e }()
	ping := p.next(t)
	op := Operation{Code: WatchOperation, Watch: cephosd.WatchInput{Cookie: watch.Cookie(), Action: cephosd.WatchPing}}
	if err := p.writeMessage(watchSyntheticReply(t, ping, op, nil)); err != nil {
		t.Fatal(err)
	}
	if err := <-pinged; err != nil {
		t.Fatal("rejected route revoked old Ping authority", err)
	}
	canceled, stop := context.WithCancel(ctx)
	stop()
	if w, _, e := next.ReconnectWatch(canceled, watch, watchTestRoute()); w != nil || !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	if w, _, e := next.ReconnectWatch(ctx, &Watch{WatchStream: &WatchStream{}}, watchTestRoute()); w != nil || !errors.Is(e, ErrWatchReconnect) {
		t.Fatal("unconfirmed cookie received reconnect authority", e)
	}
	client.Of(c).Mu.Lock()
	client.Of(c).Auth.GlobalID++
	client.Of(c).Mu.Unlock()
	if w, _, e := next.ReconnectWatch(ctx, watch, watchTestRoute()); w != nil || !errors.Is(e, ErrWatchReconnect) {
		t.Fatal("foreign identity accepted", e)
	}
	client.Of(c).Mu.Lock()
	client.Of(c).Auth.GlobalID--
	watch.registration.generation = math.MaxUint32
	client.Of(c).Mu.Unlock()
	if w, _, e := next.ReconnectWatch(ctx, watch, watchTestRoute()); w != nil || !errors.Is(e, ErrWatchReconnect) {
		t.Fatal("generation wrapped", e)
	}
	client.Of(c).Mu.Lock()
	if watch.registration.owner != watch.WatchStream || watch.terminal != nil {
		t.Fatal("admission failure changed old owner")
	}
	client.Of(c).Mu.Unlock()
	np.requireNoRequest(t, next)
}

func TestOSDWatchReconnectUnknownOutcomeRetainsNewOwnerWithoutRetry(t *testing.T) {
	c, peers, _ := reconnectTestClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	old, p := reconnectOpen(t, c, peers, 0)
	watch := confirmedTestWatch(t, ctx, old, p, 0)
	if err := old.handleWatch(old.session, watchSyntheticEvent(cephosd.WatchEventNotify, watch.Cookie(), 90, nil, nil)); err != nil {
		t.Fatal(err)
	}
	_ = old.Close()
	next, np := reconnectOpen(t, c, peers, 0)
	operation, stop := context.WithCancel(ctx)
	done := startReconnect(operation, next, watch, watchTestRoute())
	sent := np.next(t)
	if err := next.handleWatch(next.session, watchSyntheticEvent(cephosd.WatchEventNotify, watch.Cookie(), 91, []byte{0, 255, 1}, nil)); err != nil {
		t.Fatal(err)
	}
	stop()
	got := <-done
	var unknown *messenger.OutcomeUnknownError
	if got.watch == nil || !errors.As(got.err, &unknown) || !errors.Is(got.err, context.Canceled) || got.reply.Submission.Transaction != sent.Transaction {
		t.Fatal("unknown reconnect lost identity/owner", got.err)
	}
	newEvent, err := got.watch.Next(ctx)
	if err != nil || newEvent.NotifyID != 91 || newEvent.SessionGeneration != next.generation || !bytes.Equal(newEvent.Payload, []byte{0, 255, 1}) {
		t.Fatal("reply loss discarded already accepted new-generation event", newEvent, err)
	}
	if _, err := got.watch.Next(ctx); !errors.As(err, &unknown) {
		t.Fatal("reply loss did not retain new stream terminal cause", err)
	}
	if _, err := watch.Next(ctx); err != nil {
		t.Fatal("old accepted event lost", err)
	}
	if _, err := watch.Next(ctx); !errors.Is(err, messenger.ErrClosed) {
		t.Fatal("handoff overwrote old first cause", err)
	}
	if _, err := watch.Unwatch(ctx, 11); !errors.Is(err, ErrWatchSuperseded) {
		t.Fatal("old cleanup could delete unknown new registration", err)
	}
	np.requireNoRequest(t, next)
	_ = next.Close()
	third, tp := reconnectOpen(t, c, peers, 0)
	retry := startReconnect(ctx, third, got.watch, watchTestRoute())
	req := tp.next(t)
	pending := pendingReconnect(t, third, watch.Cookie())
	if pending.options.RegistrationGeneration != 2 {
		t.Fatal("explicit retry did not advance registration generation")
	}
	reconnectReply(t, tp, req, pending, -107)
	refused := <-retry
	var server *Error
	if refused.watch == nil || !errors.As(refused.err, &server) || server.Code != -107 || refused.reply.Code != -107 {
		t.Fatal("signed ENOTCONN was normalized or replaced", refused.err)
	}
	tp.requireNoRequest(t, third)
}

func TestOSDWatchReconnectCanceledGateAndUncertainUnwatch(t *testing.T) {
	synctest.Test(t, testOSDWatchReconnectCanceledGateAndUncertainUnwatch)
}

func testOSDWatchReconnectCanceledGateAndUncertainUnwatch(t *testing.T) {
	c, peers, _ := reconnectTestClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	old, p := reconnectOpen(t, c, peers, 0)
	next, np := reconnectOpen(t, c, peers, 1)
	watch := confirmedTestWatch(t, ctx, old, p, 0)
	unwatchCtx, stopUnwatch := context.WithCancel(ctx)
	unwatched := make(chan error, 1)
	go func() { _, e := watch.Unwatch(unwatchCtx, 11); unwatched <- e }()
	p.next(t)
	waitCtx, stopWait := context.WithTimeout(ctx, 10*time.Millisecond)
	defer stopWait()
	waited, _, waitErr := next.ReconnectWatch(waitCtx, watch, watchTestRoute())
	if waited != nil || !errors.Is(waitErr, context.DeadlineExceeded) {
		t.Fatal("canceled local gate wait changed ownership", waitErr)
	}
	client.Of(c).Mu.Lock()
	owner := watch.registration.owner
	client.Of(c).Mu.Unlock()
	if owner != watch.WatchStream {
		t.Fatal("canceled gate fenced old watch")
	}
	stopUnwatch()
	var unknown *messenger.OutcomeUnknownError
	if err := <-unwatched; !errors.As(err, &unknown) {
		t.Fatal("unwatch did not preserve uncertainty", err)
	}
	if w, _, err := next.ReconnectWatch(ctx, watch, watchTestRoute()); w != nil || !errors.Is(err, ErrWatchReconnect) {
		t.Fatal("unknown unwatch permitted ambiguous registration reuse", err)
	}
	np.requireNoRequest(t, next)
}

func TestOSDWatchReconnectRequiresConfirmedUnremovedReceipt(t *testing.T) {
	for _, confirmed := range []bool{false, true} {
		name := "initial-unknown"
		if confirmed {
			name = "successful-unwatch"
		}
		t.Run(name, func(t *testing.T) {
			c, peers, _ := reconnectTestClient(t)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			old, p := reconnectOpen(t, c, peers, 0)
			next, np := reconnectOpen(t, c, peers, 1)
			var watch *Watch
			if confirmed {
				watch = confirmedTestWatch(t, ctx, old, p, 0)
				finished := make(chan error, 1)
				go func() { _, e := watch.Unwatch(ctx, 11); finished <- e }()
				req := p.next(t)
				op := Operation{Code: WatchOperation, Watch: cephosd.WatchInput{Cookie: watch.Cookie(), Action: cephosd.WatchUnwatch}}
				if err := p.writeMessage(watchSyntheticReply(t, req, op, nil)); err != nil {
					t.Fatal(err)
				}
				if err := <-finished; err != nil {
					t.Fatal(err)
				}
			} else {
				initialCtx, stop := context.WithCancel(ctx)
				done := make(chan reconnectResult, 1)
				go func() {
					w, r, e := old.WatchObject(initialCtx, watchTestRoute(), WatchOptions{})
					done <- reconnectResult{w, r, e}
				}()
				p.next(t)
				stop()
				got := <-done
				var unknown *messenger.OutcomeUnknownError
				if got.watch == nil || !errors.As(got.err, &unknown) {
					t.Fatal("initial WATCH did not retain its uncertain handle", got.err)
				}
				watch = got.watch
			}
			before := refOf(c).osdConns().next.Load()
			if w, r, e := next.ReconnectWatch(ctx, watch, watchTestRoute()); w != nil || !errors.Is(e, ErrWatchReconnect) || r.Submission != (Submission{}) || refOf(c).osdConns().next.Load() != before {
				t.Fatal("unconfirmed or removed watch acquired reconnect authority", e)
			}
			np.requireNoRequest(t, next)
		})
	}
}
