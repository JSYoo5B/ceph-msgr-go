package control

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"testing/synctest"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

type streamCloseCause struct {
	client    *Client
	cause     error
	inspected atomic.Uint32
}

func (e *streamCloseCause) Error() string { return "registered source failed before shutdown" }
func (e *streamCloseCause) Unwrap() error {
	e.inspected.Add(1)
	e.client.Snapshot()
	return e.cause
}

type streamCloseFixture struct {
	client              *Client
	ctx                 context.Context
	source              *messenger.Session
	held                *clienttest.CleanupConn
	config              *ConfigStream
	logs                *LogStream
	configGate, logGate *clienttest.LoopGate
	finish              func()
}

func newStreamCloseFixture(t *testing.T) *streamCloseFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	base, clientCancel := context.WithCancel(context.Background())
	clientConn, peer := net.Pipe()
	release := make(chan struct{})
	held := &clienttest.CleanupConn{Conn: clientConn, Closing: make(chan struct{}), Cleaned: make(chan struct{}), Release: release}
	c := &Client{core: &client.Core{Ctx: base, Cancel: clientCancel, Changed: make(chan struct{}), Auth: &cephx.Client{Name: "client.unit", Tickets: make(map[uint32]cephx.Ticket)}, MonReady: true, Sessions: make(map[*messenger.Session]struct{})}}
	var source *messenger.Session
	source = messenger.New(&messenger.Transport{Conn: held}, messenger.Config{OnClose: func(err error) {
		c.stopLogForFailedSession(source, err)
		c.stopMonSnapshotsForFailedSession(source, err)
	}})
	c.core.Mon = source
	// Reproduce attach's cleanup ownership without a reader/writer: any
	// protocol worker may Fail a source before custom Conn.Close finishes.
	c.core.Sessions[source] = struct{}{}
	c.core.WG.Add(1)
	go func() {
		<-source.Done()
		source.Wait()
		c.core.Mu.Lock()
		delete(c.core.Sessions, source)
		c.core.Mu.Unlock()
		c.core.WG.Done()
	}()
	configBase, configCancel := context.WithCancel(context.Background())
	logBase, logCancel := context.WithCancel(context.Background())
	configGate := &clienttest.LoopGate{Context: configBase, Entered: make(chan struct{}), Release: make(chan struct{})}
	logGate := &clienttest.LoopGate{Context: logBase, Entered: make(chan struct{}), Release: make(chan struct{})}
	configGate.Armed.Store(true)
	logGate.Armed.Store(true)
	config := newConfigStream(c, configGate, func() { c.Snapshot(); configCancel() }, 1024)
	config.watch.source, config.watch.observed, config.pending = source, source, map[string]string{"accepted": "before source failure"}
	logs := &LogStream{client: c, ctx: logGate, cancel: func() { c.Snapshot(); logCancel() }, done: make(chan struct{}), source: source, observed: source, queue: []queuedLogBatch{{batch: cephmon.LogBatch{Version: 7}, bytes: 512}}, bufferedBytes: 512, changed: make(chan struct{}), limit: 1024}
	c.monWatches().config, c.monWatches().log = config, logs
	c.core.WG.Add(2)
	go config.watch.run()
	go logs.run()
	clienttest.AwaitCleanup(t, ctx, configGate.Entered)
	clienttest.AwaitCleanup(t, ctx, logGate.Entered)
	var once sync.Once
	finish := func() { once.Do(func() { configGate.Unblock(); logGate.Unblock(); close(release) }) }
	t.Cleanup(func() { finish(); _ = c.Close(); _ = peer.Close(); cancel() })
	return &streamCloseFixture{client: c, ctx: ctx, source: source, held: held, config: config, logs: logs, configGate: configGate, logGate: logGate, finish: finish}
}

func (f *streamCloseFixture) drain(t *testing.T, cause error) {
	f.drainCauses(t, cause, cause)
}

func (f *streamCloseFixture) drainCauses(t *testing.T, configCause, logCause error) {
	t.Helper()
	if config, err := f.config.Next(f.ctx); err != nil || config["accepted"] != "before source failure" {
		t.Error("shutdown discarded accepted config", config, err)
	}
	if batch, err := f.logs.Next(f.ctx); err != nil || batch.Version != 7 {
		t.Error("shutdown discarded accepted log batch", batch, err)
	}
	for range 2 {
		if config, err := f.config.Next(f.ctx); config != nil || err != configCause {
			t.Error("config lost stable first source cause", config, err, configCause)
		}
		if batch, err := f.logs.Next(f.ctx); batch.Version != 0 || err != logCause {
			t.Error("logs lost stable first source cause", batch, err, logCause)
		}
	}
	select {
	case <-f.config.watch.done:
	default:
		t.Error("config worker was not joined")
	}
	select {
	case <-f.logs.done:
	default:
		t.Error("log worker was not joined")
	}
}

func (f *streamCloseFixture) replaceSource(t *testing.T, updateObserved bool) {
	t.Helper()
	conn, peer := net.Pipe()
	t.Cleanup(func() { _ = peer.Close() })
	replacement := messenger.New(&messenger.Transport{Conn: conn}, messenger.Config{})
	f.client.core.Mu.Lock()
	f.client.core.Mon = replacement
	if updateObserved {
		f.config.watch.source, f.config.watch.observed = replacement, replacement
		f.logs.source, f.logs.observed = replacement, replacement
	}
	f.client.core.Sessions[replacement] = struct{}{}
	f.client.core.WG.Add(1)
	f.client.core.Mu.Unlock()
	go func() {
		<-replacement.Done()
		replacement.Wait()
		f.client.core.Mu.Lock()
		delete(f.client.core.Sessions, replacement)
		f.client.core.Mu.Unlock()
		f.client.core.WG.Done()
	}()
}

func TestClientClosePreservesRegisteredStreamSourceCause(t *testing.T) {
	for _, test := range []struct {
		name  string
		cause error
	}{
		{"malformed frame", message.ErrFrame},
		{"logical frame limit", wire.ErrLimit},
		{"authentication", &ceph.AuthenticationError{Method: 2, Code: -cephEACCES}},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newStreamCloseFixture(t)
				cause := &streamCloseCause{client: f.client, cause: test.cause}
				go f.source.Fail(cause)
				clienttest.AwaitCleanup(t, f.ctx, f.held.Closing)
				if f.source.Err() != cause {
					t.Fatal("source failure was not recorded before shutdown")
				}
				first, second := make(chan error, 1), make(chan error, 1)
				go func() { first <- f.client.Close() }()
				clienttest.AwaitCleanup(t, f.ctx, f.client.core.Ctx.Done())
				go func() { second <- f.client.Close() }()
				for _, result := range []<-chan error{first, second} {
					synctest.Wait()
					select {
					case err := <-result:
						t.Fatal("Close returned before connection and stream cleanup", err)
					default:
					}
				}
				// Let both workers observe shutdown before releasing onClose;
				// otherwise its fatal-source guard can hide the Close race.
				f.configGate.Unblock()
				f.logGate.Unblock()
				clienttest.AwaitCleanup(t, f.ctx, f.config.watch.done)
				clienttest.AwaitCleanup(t, f.ctx, f.logs.done)
				f.finish()
				for _, result := range []<-chan error{first, second} {
					select {
					case err := <-result:
						if err != nil {
							t.Fatal(err)
						}
					case <-f.ctx.Done():
						t.Fatal("Close failed to join cleanup", f.ctx.Err())
					}
				}
				if cause.inspected.Load() == 0 {
					t.Error("fatal custom error inspection was not exercised")
				}
				f.drain(t, cause)
			})
		})
	}
}

func TestClientCloseIgnoresAlreadyReplacedStreamSourceCause(t *testing.T) {
	f := newStreamCloseFixture(t)
	cause := &streamCloseCause{client: f.client, cause: message.ErrFrame}
	f.replaceSource(t, true)
	go f.source.Fail(cause)
	clienttest.AwaitCleanup(t, f.ctx, f.held.Closing)
	closed := make(chan error, 1)
	go func() { closed <- f.client.Close() }()
	clienttest.AwaitCleanup(t, f.ctx, f.client.core.Ctx.Done())
	f.configGate.Unblock()
	f.logGate.Unblock()
	clienttest.AwaitCleanup(t, f.ctx, f.config.watch.done)
	clienttest.AwaitCleanup(t, f.ctx, f.logs.done)
	f.finish()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-f.ctx.Done():
		t.Fatal("Close failed to join replaced source", f.ctx.Err())
	}
	f.drain(t, messenger.ErrClosed)
	if !errors.Is(f.source.Err(), message.ErrFrame) {
		t.Fatal("stale source's own error was lost")
	}
}

func TestStreamClosePreservesRecordedSourceCauseAndJoinsWorker(t *testing.T) {
	for _, test := range []struct {
		name  string
		cause error
		fatal bool
	}{
		{"malformed frame", message.ErrFrame, true},
		{"logical frame limit", wire.ErrLimit, true},
		{"authentication", &ceph.AuthenticationError{Method: 2, Code: -cephEACCES}, true},
		{"ordinary transport", io.EOF, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newStreamCloseFixture(t)
				cause := &streamCloseCause{client: f.client, cause: test.cause}
				go f.source.Fail(cause)
				clienttest.AwaitCleanup(t, f.ctx, f.held.Closing)
				if f.source.Err() != cause {
					t.Fatal("source failure was not recorded before stream shutdown")
				}
				closed := make(chan error, 4)
				for range 2 {
					go func() { closed <- f.config.Close() }()
					go func() { closed <- f.logs.Close() }()
				}
				clienttest.AwaitCleanup(t, f.ctx, f.configGate.Done())
				clienttest.AwaitCleanup(t, f.ctx, f.logGate.Done())
				synctest.Wait()
				select {
				case err := <-closed:
					t.Fatal("Stream.Close returned before its worker joined", err)
				default:
				}
				clientClosed := make(chan error, 1)
				go func() { clientClosed <- f.client.Close() }()
				clienttest.AwaitCleanup(t, f.ctx, f.client.core.Ctx.Done())
				f.configGate.Unblock()
				f.logGate.Unblock()
				for range 4 {
					select {
					case err := <-closed:
						if err != nil {
							t.Fatal(err)
						}
					case <-f.ctx.Done():
						t.Fatal("Stream.Close failed to join worker", f.ctx.Err())
					}
				}
				// A stream owns its worker, while the client still owns shared
				// transport cleanup. Neither watch may join or release that socket.
				synctest.Wait()
				select {
				case err := <-clientClosed:
					t.Fatal("Client.Close returned before shared connection cleanup", err)
				default:
				}
				f.finish()
				select {
				case err := <-clientClosed:
					if err != nil {
						t.Fatal(err)
					}
				case <-f.ctx.Done():
					t.Fatal("Client.Close failed to join transport cleanup", f.ctx.Err())
				}
				if cause.inspected.Load() == 0 {
					t.Error("reentrant fatal-error inspection was not exercised")
				}
				if test.fatal {
					f.drain(t, cause)
				} else {
					f.drainCauses(t, ErrStreamClosed, ErrStreamClosed)
				}
			})
		})
	}
}

func TestStreamCloseIgnoresAlreadyReplacedSource(t *testing.T) {
	f := newStreamCloseFixture(t)
	cause := &streamCloseCause{client: f.client, cause: message.ErrFrame}
	f.replaceSource(t, false) // The worker has not observed this new current MON.
	go f.source.Fail(cause)
	clienttest.AwaitCleanup(t, f.ctx, f.held.Closing)
	closed := make(chan error, 2)
	go func() { closed <- f.config.Close() }()
	go func() { closed <- f.logs.Close() }()
	clienttest.AwaitCleanup(t, f.ctx, f.configGate.Done())
	clienttest.AwaitCleanup(t, f.ctx, f.logGate.Done())
	f.configGate.Unblock()
	f.logGate.Unblock()
	for range 2 {
		select {
		case err := <-closed:
			if err != nil {
				t.Fatal(err)
			}
		case <-f.ctx.Done():
			t.Fatal("Stream.Close failed to join stale-source worker", f.ctx.Err())
		}
	}
	f.finish()
	if err := f.client.Close(); err != nil {
		t.Fatal(err)
	}
	f.drainCauses(t, ErrStreamClosed, ErrStreamClosed)
}

func TestWatchesSettleFailedSourceBeforeAuthenticationRejection(t *testing.T) {
	f := newStreamCloseFixture(t)
	c := f.client
	digest := newDigestStream(c, f.ctx, func() {}, 1024)
	service := newServiceMapStream(c, f.ctx, func() {}, 1024)
	digest.watch.observed, service.watch.observed = f.source, f.source
	c.core.Mu.Lock()
	c.monWatches().digest, c.monWatches().serviceMap = digest, service
	c.core.Mu.Unlock()
	go f.source.Fail(transport.ErrCRC)
	clienttest.AwaitCleanup(t, f.ctx, f.held.Closing)
	c.core.RejectAuthentication(&ceph.AuthenticationError{Method: 2, Code: -cephEACCES})
	c.core.Mu.Lock()
	defer c.core.Mu.Unlock()
	for name, cause := range map[string]error{"log": f.logs.terminal, "config": f.config.watch.terminal, "digest": digest.watch.terminal, "service": service.watch.terminal} {
		if !errors.Is(cause, transport.ErrCRC) {
			t.Errorf("%s lost first cause: %v", name, cause)
		}
	}
}
