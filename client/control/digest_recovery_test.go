package control

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestDigestWatchRecoversAndReregistersOnRenewal(t *testing.T) {
	for _, mode := range []string{"transport", "renewal"} {
		t.Run(mode, func(t *testing.T) {
			c, ctx, peers := subscriptionFixture(t)
			first := nextSubscriptionPeer(t, ctx, peers)
			stream, err := c.WatchDigest(ctx, DigestOptions{})
			if err != nil {
				t.Fatal(err)
			}
			defer cleanuptest.Close(stream)
			digestTestRegistration(t, ctx, first)
			first.send(t, ctx, digestTestMessage("before", "old health"))
			logTestBarrier(t, ctx, c)
			c.core.Mu.Lock()
			previous := c.core.Mon
			c.core.Mu.Unlock()
			if mode == "transport" {
				_ = first.conn.Close()
			} else {
				// Only the supervisor reconnects after bootstrap:
				// make every ticket due and wake it, instead of racing it with a
				// direct connectMonitor call that it can retire.
				c.core.Mu.Lock()
				due := connect.CopyAuth(c.core.Auth)
				for service, ticket := range due.Tickets {
					ticket.RenewAfter = time.Now().Add(-time.Second)
					due.Tickets[service] = ticket
				}
				c.core.Auth = due
				c.core.Mu.Unlock()
				c.core.WakeMonitor()
			}
			second := nextSubscriptionPeer(t, ctx, peers)
			digestTestRegistration(t, ctx, second)
			if err := c.handleDigest(previous, message.Message{Type: ceph.MgrDigestMessage, Version: 1, CompatVersion: 1, Front: []byte{0}}); err != nil {
				t.Fatal("previous source was decoded after recovery", err)
			}
			second.send(t, ctx, digestTestMessage("after", "fresh health"))
			logTestBarrier(t, ctx, c)
			digestTestNext(t, ctx, stream, "after", "fresh health")
			if state := c.Snapshot(); !state.Monitor.Ready || state.Manager.Ready || state.Manager.Endpoint != "" {
				t.Fatal("digest recovery opened MGR or lost admission", state)
			}
		})
	}
}

// pauseWatchWorker holds a running watch worker at its next cancellation
// check, before it reads the client's MON state.
func pauseWatchWorker(t *testing.T, ctx context.Context, c *Client, gate *clienttest.LoopGate) {
	t.Helper()
	gate.Pause(t, ctx, func() {
		c.core.Mu.Lock()
		c.core.Signal()
		c.core.Mu.Unlock()
	})
}

func TestDigestWatchRestoredMONReregistersAfterMissedCandidate(t *testing.T) {
	owner := make(chan struct{})
	c, ctx, peers := subscriptionFixture(t, func(index int, p *subscriptionPeer) {
		if index == 1 {
			p.release = 16
		}
		if index != 0 {
			p.owner = owner
		}
	})
	p := nextSubscriptionPeer(t, ctx, peers)
	base, cancel := context.WithCancel(ctx)
	gate := &clienttest.LoopGate{Context: base, Entered: make(chan struct{}), Release: make(chan struct{})}
	stream := newDigestStream(c, gate, cancel, uint64(c.options.MaxFrameSize))
	c.core.Mu.Lock()
	c.monWatches().digest = stream
	c.core.WG.Add(1)
	old := c.core.Mon
	c.core.Mu.Unlock()
	go stream.watch.run()
	t.Cleanup(func() { gate.Unblock(); _ = stream.Close() })
	digestTestRegistration(t, ctx, p)
	pauseWatchWorker(t, ctx, c, gate)
	if err := c.core.ConnectMonitor(context.WithValue(ctx, logTestOwnerKey{}, owner)); !errors.Is(err, ceph.ErrRelease) {
		t.Fatal("candidate did not fail release admission", err)
	}
	c.core.Mu.Lock()
	restored := c.core.Mon == old && c.core.MonReady
	c.core.Mu.Unlock()
	if !restored || old.Err() != nil {
		t.Fatal("old admitted MON was not restored", restored, old.Err())
	}
	gate.Unblock()
	digestTestRegistration(t, ctx, p)
	p.send(t, ctx, digestTestMessage("restored", "fresh"))
	digestTestNext(t, ctx, stream, "restored", "fresh")
}

func TestDigestWatchMalformedPairPreservesAcceptedDataAndCommandOutcome(t *testing.T) {
	c, ctx, peers := subscriptionFixture(t)
	p := nextSubscriptionPeer(t, ctx, peers)
	stream, err := c.WatchDigest(ctx, DigestOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(stream)
	digestTestRegistration(t, ctx, p)
	p.send(t, ctx, digestTestMessage("accepted", "before malformed"))
	logTestBarrier(t, ctx, c)
	finished := make(chan error, 1)
	go func() {
		_, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"hold mutation"}`)})
		finished <- err
	}()
	for {
		select {
		case command := <-p.commands:
			if strings.Contains(string(command.Front), "hold mutation") {
				goto received
			}
		case <-ctx.Done():
			t.Fatal("command did not reach the peer", ctx.Err())
		}
	}
received:
	payload := digestTestMessage("truncated", "pair")
	payload.Front = payload.Front[:len(payload.Front)-1]
	p.send(t, ctx, payload)
	select {
	case err := <-finished:
		var unknown *messenger.OutcomeUnknownError
		if !errors.As(err, &unknown) || !errors.Is(err, message.ErrFrame) {
			t.Fatal("malformed digest lost an already started command's cause", err)
		}
	case <-ctx.Done():
		t.Fatal("malformed digest left a started command pending", ctx.Err())
	}
	digestTestNext(t, ctx, stream, "accepted", "before malformed")
	digestTestTerminal(t, ctx, stream, message.ErrFrame)
	if err := c.WaitMonReady(ctx); err != nil {
		t.Fatal("ordinary MON recovery failed", err)
	}
	second := nextSubscriptionPeer(t, ctx, peers)
	logTestBarrier(t, ctx, c)
	for len(second.commands) != 0 {
		if command := <-second.commands; strings.Contains(string(command.Front), "hold mutation") {
			t.Fatal("uncertain command was replayed during digest failure recovery")
		}
	}
}
