package control

import (
	"context"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"reflect"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestConfigWatchRecoveryRequestsFullMapAndIgnoresUnadmittedSources(t *testing.T) {
	c, ctx, peers := configTestFixture(t)
	first := configTestNextPeer(t, ctx, peers)
	stream, err := c.WatchConfig(ctx, ConfigOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(stream)
	first.registration(t, ctx, c.options.Identity)
	first.send(t, ctx, configTestMessage("removed in recovery", "old", "retained", "old value"))
	logTestBarrier(t, ctx, c)
	c.core.Mu.Lock()
	previous := c.core.Mon
	c.core.Mu.Unlock()
	_ = first.conn.Close()
	second := configTestNextPeer(t, ctx, peers)
	second.registration(t, ctx, c.options.Identity) // Fresh Subscribe + GetConfig, no cursor.
	bad := message.Message{Type: 62, Version: 2, CompatVersion: 2, Front: []byte{0}}
	if err := c.handleConfig(previous, bad); err != nil {
		t.Fatal("stale source was decoded", err)
	}
	c.core.Mu.Lock()
	current := c.core.Mon
	c.core.Mu.Unlock()
	unadmitted := &Client{options: c.options, core: &client.Core{Mon: current}}
	unadmitted.monWatches().config = newConfigStream(unadmitted, ctx, func() {}, uint64(c.options.MaxFrameSize))
	unadmitted.monWatches().config.watch.source = current
	if err := unadmitted.handleConfig(current, bad); err != nil {
		t.Fatal("unadmitted candidate was decoded", err)
	}
	unadmitted.core.MonReady = true
	unadmitted.monWatches().config.watch.source = new(messenger.Session)
	if err := unadmitted.handleConfig(current, bad); err != nil {
		t.Fatal("watch belonging to another source decoded this message", err)
	}
	second.send(t, ctx, configTestMessage("retained", "new full value"))
	logTestBarrier(t, ctx, c)
	if config, err := stream.Next(ctx); err != nil || !reflect.DeepEqual(config, map[string]string{"retained": "new full value"}) {
		t.Fatal("recovery queued stale map or merged removed keys", config, err)
	}
	if c.Snapshot().Manager.Ready {
		t.Fatal("config recovery opened a MGR connection")
	}
}

func TestConfigWatchMalformedCurrentMapFailsUncertainCallWithoutReplay(t *testing.T) {
	for _, mode := range []string{"truncated", "unsupported compatibility", "duplicate key", "unexpected data"} {
		t.Run(mode, func(t *testing.T) {
			c, ctx, peers := configTestFixture(t)
			p := configTestNextPeer(t, ctx, peers)
			stream, err := c.WatchConfig(ctx, ConfigOptions{})
			if err != nil {
				t.Fatal(err)
			}
			defer cleanuptest.Close(stream)
			p.registration(t, ctx, c.options.Identity)
			p.send(t, ctx, configTestMessage("accepted", "before malformed"))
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
					t.Fatal("mutation did not reach peer", ctx.Err())
				}
			}
		received:
			message := configTestMessage("malformed", "map")
			switch mode {
			case "truncated":
				message.Front = message.Front[:len(message.Front)-1]
			case "unsupported compatibility":
				message.Version, message.CompatVersion = 2, 2
			case "duplicate key":
				message = configTestMessage("a", "one", "a", "two")
			case "unexpected data":
				message.Data = []byte{0}
			}
			p.send(t, ctx, message)
			select {
			case err := <-finished:
				var unknown *messenger.OutcomeUnknownError
				if !errors.As(err, &unknown) || !errors.Is(err, ErrMalformedMessage) {
					t.Fatal("malformed config hid started call uncertainty/provenance", err)
				}
			case <-ctx.Done():
				t.Fatal("malformed config left started call pending", ctx.Err())
			}
			if config, err := stream.Next(ctx); err != nil || config["accepted"] != "before malformed" {
				t.Fatal("malformed current map discarded accepted data", config, err)
			}
			configTestTerminal(t, ctx, stream, ErrMalformedMessage)
			if err := c.WaitMonReady(ctx); err != nil {
				t.Fatal("ordinary MON recovery after malformed config", err)
			}
			replacement := configTestNextPeer(t, ctx, peers)
			logTestBarrier(t, ctx, c)
			for {
				select {
				case command := <-replacement.commands:
					if strings.Contains(string(command.Front), "hold mutation") {
						t.Fatal("malformed config replayed uncertain mutation")
					}
				default:
					return
				}
			}
		})
	}
}

func TestConfigWatchRestoredMonitorRequestsFullMapWhenWorkerMissedCandidate(t *testing.T) {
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
	stream := newConfigStream(c, gate, cancel, uint64(c.options.MaxFrameSize))
	c.core.Mu.Lock()
	c.monWatches().config = stream
	c.core.WG.Add(1)
	old := c.core.Mon
	c.core.Mu.Unlock()
	go stream.watch.run()
	t.Cleanup(func() { gate.Unblock(); _ = stream.Close() })
	p.registration(t, ctx, c.options.Identity)
	p.send(t, ctx, configTestMessage("before rejected candidate", "old full value"))
	logTestBarrier(t, ctx, c)
	gate.Armed.Store(true)
	c.core.Mu.Lock()
	c.core.Signal()
	c.core.Mu.Unlock()
	select {
	case <-gate.Entered:
	case <-ctx.Done():
		t.Fatal("worker did not reach controlled boundary", ctx.Err())
	}
	if err := c.core.ConnectMonitor(context.WithValue(ctx, logTestOwnerKey{}, owner)); !errors.Is(err, maps.ErrRelease) {
		t.Fatal("candidate did not fail release admission", err)
	}
	c.core.Mu.Lock()
	restored := c.core.Mon == old && c.core.MonReady
	c.core.Mu.Unlock()
	if !restored || old.Err() != nil {
		t.Fatal("candidate did not restore old authenticated MON", restored, old.Err())
	}
	gate.Unblock()
	p.registration(t, ctx, c.options.Identity) // Includes a new GetConfig on this same session.
	p.send(t, ctx, configTestMessage("after restored source", "fresh full map"))
	logTestBarrier(t, ctx, c)
	if config, err := stream.Next(ctx); err != nil || !reflect.DeepEqual(config, map[string]string{"after restored source": "fresh full map"}) {
		t.Fatal("restored session did not request/accept fresh full map", config, err)
	}
}

func TestConfigWatchConcurrentNextTransfersMapOnceAndCloseReleasesWaiters(t *testing.T) {
	c, ctx, peers := configTestFixture(t)
	p := configTestNextPeer(t, ctx, peers)
	stream, err := c.WatchConfig(context.Background(), ConfigOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(stream)
	p.registration(t, ctx, c.options.Identity)
	p.send(t, ctx, configTestMessage("single", "ownership"))
	logTestBarrier(t, ctx, c)
	type result struct {
		config map[string]string
		err    error
	}
	results := make(chan result, 8)
	for range 8 {
		go func() { config, err := stream.Next(context.Background()); results <- result{config, err} }()
	}
	select {
	case got := <-results:
		if got.err != nil || !reflect.DeepEqual(got.config, map[string]string{"single": "ownership"}) {
			t.Fatal("first wait did not get accepted map", got)
		}
	case <-ctx.Done():
		t.Fatal("concurrent Next did not consume accepted map", ctx.Err())
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-stream.watch.done:
	default:
		t.Fatal("Client.Close returned before worker joined")
	}
	for range 7 {
		select {
		case got := <-results:
			if got.config != nil || !errors.Is(got.err, messenger.ErrClosed) {
				t.Fatal("map returned more than once or close failed to release waiter", got)
			}
		case <-ctx.Done():
			t.Fatal("Client.Close left concurrent Next waiting", ctx.Err())
		}
	}
	configTestTerminal(t, ctx, stream, messenger.ErrClosed)
}
