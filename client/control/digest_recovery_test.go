package control

import (
	"context"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
)

func TestDigestWatchRecoversAndReregistersOnRenewal(t *testing.T) {
	for _, mode := range []string{"transport", "renewal"} {
		t.Run(mode, func(t *testing.T) {
			c, ctx, peers := configTestFixture(t)
			first := configTestNextPeer(t, ctx, peers)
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
				// Only the supervisor reconnects after bootstrap (see be968a3):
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
			second := configTestNextPeer(t, ctx, peers)
			digestTestRegistration(t, ctx, second)
			if err := c.handleDigest(previous, message.Message{Type: 0x705, Version: 1, CompatVersion: 1, Front: []byte{0}}); err != nil {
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

func TestDigestWatchRestoredMONReregistersAfterMissedCandidate(t *testing.T) {
	owner := make(chan struct{})
	c, ctx, peers := configTestFixture(t, func(index int, p *configTestPeer) {
		if index == 1 {
			p.release = 19
		}
		if index != 0 {
			p.owner = owner
		}
	})
	p := configTestNextPeer(t, ctx, peers)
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
	gate.Armed.Store(true)
	c.core.Mu.Lock()
	c.core.Signal()
	c.core.Mu.Unlock()
	clienttest.AwaitCleanup(t, ctx, gate.Entered)
	if err := c.core.ConnectMonitor(context.WithValue(ctx, logTestOwnerKey{}, owner)); !errors.Is(err, maps.ErrRelease) {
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
	c, ctx, peers := configTestFixture(t)
	p := configTestNextPeer(t, ctx, peers)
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
	message := digestTestMessage("truncated", "pair")
	message.Front = message.Front[:len(message.Front)-1]
	p.send(t, ctx, message)
	select {
	case err := <-finished:
		var unknown *messenger.OutcomeUnknownError
		if !errors.As(err, &unknown) || !errors.Is(err, ErrMalformedMessage) {
			t.Fatal("malformed digest lost an already started command's cause", err)
		}
	case <-ctx.Done():
		t.Fatal("malformed digest left a started command pending", ctx.Err())
	}
	digestTestNext(t, ctx, stream, "accepted", "before malformed")
	digestTestTerminal(t, ctx, stream, ErrMalformedMessage)
	if err := c.WaitMonReady(ctx); err != nil {
		t.Fatal("ordinary MON recovery failed", err)
	}
	second := configTestNextPeer(t, ctx, peers)
	logTestBarrier(t, ctx, c)
	for len(second.commands) != 0 {
		if command := <-second.commands; strings.Contains(string(command.Front), "hold mutation") {
			t.Fatal("uncertain command was replayed during digest failure recovery")
		}
	}
}
