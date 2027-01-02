package control

import (
	"context"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestDigestWatchClosePreservesSourceAndAuthenticationCauses(t *testing.T) {
	for _, mode := range []string{"stream", "client", "auth rejection"} {
		t.Run(mode, func(t *testing.T) {
			f := newStreamCloseFixture(t)
			base, cancel := context.WithCancel(context.Background())
			gate := &clienttest.LoopGate{Context: base, Entered: make(chan struct{}), Release: make(chan struct{})}
			gate.Armed.Store(true)
			stream := newDigestStream(f.client, gate, func() { f.client.Snapshot(); cancel() }, 1024)
			stream.watch.source, stream.watch.observed, stream.pending = f.source, f.source, &ClusterDigest{MonStatus: []byte("accepted"), Health: []byte("before failure")}
			f.client.core.Mu.Lock()
			f.client.monWatches().digest = stream
			f.client.core.WG.Add(1)
			f.client.core.Mu.Unlock()
			go stream.watch.run()
			t.Cleanup(func() { gate.Unblock(); _ = stream.Close() })
			clienttest.AwaitCleanup(t, f.ctx, gate.Entered)
			var cause error = &streamCloseCause{client: f.client, cause: message.ErrFrame}
			failed := make(chan struct{})
			if mode == "auth rejection" {
				cause = &ceph.AuthenticationError{Method: 2, Code: -cephEACCES}
				go func() { f.client.core.RejectAuthentication(cause); close(failed) }()
			} else {
				go func() { f.source.Fail(cause); close(failed) }()
			}
			clienttest.AwaitCleanup(t, f.ctx, f.held.Closing)
			// Session.Err is terminal but its Conn.Close/onClose and this watch
			// worker are held. Public Close must preserve the registered cause.
			closed := make(chan error, 1)
			if mode == "client" {
				go func() { closed <- f.client.Close() }()
			} else {
				go func() { closed <- stream.Close() }()
			}
			clienttest.AwaitCleanup(t, f.ctx, base.Done())
			f.client.core.Mu.Lock()
			terminal, active := stream.watch.terminal, f.client.monWatches().digest != nil
			f.client.core.Mu.Unlock()
			if terminal != cause || active {
				t.Fatal("Close replaced the source/auth cause or retained the watch slot", terminal, active)
			}
			select {
			case err := <-closed:
				if err != nil {
					t.Logf("Close returned %v", err)
				}
				t.Fatal("Close returned before the digest worker joined")
			default:
			}
			gate.Unblock()
			f.finish()
			clienttest.AwaitCleanup(t, f.ctx, failed)
			select {
			case err := <-closed:
				if err != nil {
					t.Fatal(err)
				}
			case <-f.ctx.Done():
				t.Fatal("Close did not join cleanup", f.ctx.Err())
			}
			clienttest.AwaitCleanup(t, f.ctx, stream.watch.done)
			digestTestNext(t, f.ctx, stream, "accepted", "before failure")
			digestTestTerminal(t, f.ctx, stream, cause)
			if wrapped, ok := cause.(*streamCloseCause); ok && wrapped.inspected.Load() == 0 {
				t.Fatal("source cause was not inspected outside the client lock")
			}
		})
	}
}

func TestDigestWatchConcurrentNextTransfersPairOnceAndCloseReleasesWaiters(t *testing.T) {
	c, ctx, peers := subscriptionFixture(t)
	p := nextSubscriptionPeer(t, ctx, peers)
	stream, err := c.WatchDigest(context.Background(), DigestOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(stream)
	digestTestRegistration(t, ctx, p)
	p.send(t, ctx, digestTestMessage("single", "ownership"))
	logTestBarrier(t, ctx, c)
	type result struct {
		digest ClusterDigest
		err    error
	}
	results := make(chan result, 4)
	for range 4 {
		go func() { got, err := stream.Next(context.Background()); results <- result{got, err} }()
	}
	select {
	case got := <-results:
		if got.err != nil || string(got.digest.MonStatus) != "single" || string(got.digest.Health) != "ownership" {
			t.Fatal("first waiter did not get the accepted pair", got)
		}
	case <-ctx.Done():
		t.Fatal("concurrent Next did not get the accepted pair", ctx.Err())
	}
	_ = c.Close()
	clienttest.AwaitCleanup(t, ctx, stream.watch.done)
	for range 3 {
		select {
		case got := <-results:
			if len(got.digest.MonStatus) != 0 || len(got.digest.Health) != 0 || got.err != messenger.ErrClosed {
				t.Fatal("pair was delivered twice or Close did not release a waiter", got)
			}
		case <-ctx.Done():
			t.Fatal("Client.Close left a Next waiting", ctx.Err())
		}
	}
}
