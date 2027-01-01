package control

import (
	"context"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestPublishedAuthenticationRejectionPreservesRegisteredStreams(t *testing.T) {
	f := newStreamCloseFixture(t)
	cause := &ceph.AuthenticationError{Method: 2, Code: -cephEACCES}
	rejected := make(chan struct{})
	go func() { f.client.core.RejectAuthentication(cause); close(rejected) }()
	clienttest.AwaitCleanup(t, f.ctx, f.held.Closing)
	// Source cleanup and both workers are still held. The same publication
	// boundary must expose the rejection and terminate both registered watches.
	f.client.core.Mu.Lock()
	published := f.client.core.AuthErr == cause
	configCause, logCause := f.config.watch.terminal, f.logs.terminal
	configActive, logActive := f.client.monWatches().config != nil, f.client.monWatches().log != nil
	f.client.core.Mu.Unlock()
	if !published || configCause != cause || logCause != cause || configActive || logActive {
		t.Error("auth rejection was published without its registered stream causes", published, configCause, logCause, configActive, logActive)
	}
	state := f.client.Snapshot()
	if state.AuthRejection == nil || state.AuthRejection.Method != 2 || state.AuthRejection.Code != -cephEACCES || state.Monitor.Ready || state.Manager.Ready {
		t.Fatal("published auth rejection lost server code or readiness", state)
	}
	closed := make(chan error, 2)
	go func() { closed <- f.config.Close() }()
	go func() { closed <- f.logs.Close() }()
	clienttest.AwaitCleanup(t, f.ctx, f.configGate.Done())
	clienttest.AwaitCleanup(t, f.ctx, f.logGate.Done())
	clientClosed := make(chan error, 1)
	go func() { clientClosed <- f.client.Close() }()
	clienttest.AwaitCleanup(t, f.ctx, f.client.core.Ctx.Done())
	f.configGate.Unblock()
	f.logGate.Unblock()
	for range 2 {
		select {
		case err := <-closed:
			if err != nil {
				t.Fatal(err)
			}
		case <-f.ctx.Done():
			t.Fatal("Stream.Close did not join after auth rejection", f.ctx.Err())
		}
	}
	f.finish()
	clienttest.AwaitCleanup(t, f.ctx, rejected)
	select {
	case err := <-clientClosed:
		if err != nil {
			t.Fatal(err)
		}
	case <-f.ctx.Done():
		t.Fatal("Client.Close did not join rejected source cleanup", f.ctx.Err())
	}
	f.drain(t, cause)
}

func TestPublishedAuthenticationRejectionPreservesEarlierStreamTerminals(t *testing.T) {
	for _, mode := range []string{"overflow", "lifetime cancellation", "stream close", "client close"} {
		t.Run(mode, func(t *testing.T) {
			f := newStreamCloseFixture(t)
			configCause, logCause := error(ErrStreamClosed), error(ErrStreamClosed)
			var clientClosed chan error
			switch mode {
			case "overflow":
				configCause, logCause = ErrWatchOverflow, ErrWatchOverflow
				f.config.watch.stop(configCause)
				f.logs.stop(logCause)
			case "lifetime cancellation":
				configCause, logCause = context.Canceled, context.Canceled
				f.config.watch.cancel()
				f.logs.cancel()
			case "stream close":
				go cleanuptest.Close(f.config)
				go cleanuptest.Close(f.logs)
			case "client close":
				configCause, logCause = messenger.ErrClosed, messenger.ErrClosed
				clientClosed = make(chan error, 1)
				go func() { clientClosed <- f.client.Close() }()
				clienttest.AwaitCleanup(t, f.ctx, f.held.Closing)
			}
			clienttest.AwaitCleanup(t, f.ctx, f.configGate.Done())
			clienttest.AwaitCleanup(t, f.ctx, f.logGate.Done())
			f.configGate.Unblock()
			f.logGate.Unblock()
			clienttest.AwaitCleanup(t, f.ctx, f.config.watch.done)
			clienttest.AwaitCleanup(t, f.ctx, f.logs.done)
			// The terminal watch slots have already been released. A later
			// auth rejection must not replace either watch's earlier cause.
			cause := &ceph.AuthenticationError{Method: 2, Code: -cephEACCES}
			rejected := make(chan struct{})
			go func() { f.client.core.RejectAuthentication(cause); close(rejected) }()
			if mode != "client close" {
				clienttest.AwaitCleanup(t, f.ctx, f.held.Closing)
			}
			f.finish()
			clienttest.AwaitCleanup(t, f.ctx, rejected)
			if clientClosed != nil {
				select {
				case err := <-clientClosed:
					if err != nil {
						t.Fatal(err)
					}
				case <-f.ctx.Done():
					t.Fatal("Client.Close did not join earlier shutdown", f.ctx.Err())
				}
			}
			if err := f.client.Close(); err != nil {
				t.Fatal(err)
			}
			f.drainCauses(t, configCause, logCause)
		})
	}
}
