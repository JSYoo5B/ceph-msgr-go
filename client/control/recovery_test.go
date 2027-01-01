package control

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestMonitorFailoverDoesNotReplayUncertainCommand(t *testing.T) {
	options := mockOptions(t, 20, [16]byte{1})
	options.Monitors = append(options.Monitors, "192.0.2.3:3300")
	var primary, secondary, mutations atomic.Int32
	options.DialContext = func(ctx context.Context, _, endpoint string) (net.Conn, error) {
		if endpoint == "192.0.2.1:3300" && primary.Add(1) > 1 {
			return nil, errors.New("primary unavailable")
		}
		if endpoint == "192.0.2.3:3300" {
			secondary.Add(1)
		}
		client, peer := net.Pipe()
		clienttest.DaemonUntilDisconnect(t, peer, clienttest.Peer{Action: clienttest.ControlScript, FSID: [16]byte{1}, Release: 20, Role: 1, Command: func(m message.Message) {
			if strings.Contains(string(m.Front), "drop") {
				mutations.Add(1)
			}
		}})
		return client, ctx.Err()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, err := Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	_, err = c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"drop"}`)})
	var unknown *messenger.OutcomeUnknownError
	if !errors.As(err, &unknown) {
		t.Fatal("lost command outcome should be unknown", err)
	}
	if _, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status"}`)}); err != nil {
		t.Fatal("new request did not use recovered monitor", err)
	}
	if mutations.Load() != 1 || secondary.Load() != 1 {
		t.Fatal("mutation replayed or secondary unused", mutations.Load(), secondary.Load())
	}
}

func TestRetirementTimeoutDoesNotReplayTransmittedMutation(t *testing.T) {
	synctest.Test(t, testRetirementTimeoutDoesNotReplayTransmittedMutation)
}

func testRetirementTimeoutDoesNotReplayTransmittedMutation(t *testing.T) {
	options := mockOptions(t, 20, [16]byte{1})
	options.ConnectTimeout = 100 * time.Millisecond
	started := make(chan struct{})
	var mutations atomic.Int32
	options.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
		client, peer := net.Pipe()
		// The peer withholds the reply but keeps reading. If it stopped, an
		// ACK write could reach its deadline together with the retirement.
		clienttest.DaemonUntilDisconnect(t, peer, clienttest.Peer{Action: func(m message.Message) clienttest.Action {
			if strings.Contains(string(m.Front), "mutation") {
				return clienttest.Ignore
			}
			return clienttest.ControlScript(m)
		}, FSID: [16]byte{1}, Release: 20, Role: 1, Command: func(m message.Message) {
			if strings.Contains(string(m.Front), "mutation") && mutations.Add(1) == 1 {
				close(started)
			}
		}})
		return client, ctx.Err()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, err := Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	done := make(chan error, 1)
	go func() {
		_, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"mutation"}`)})
		done <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	c.core.Mu.Lock()
	old := c.core.Mon
	c.core.Mu.Unlock()
	c.core.RetireMonitor(old)
	select {
	case err := <-done:
		var unknown *messenger.OutcomeUnknownError
		if !errors.As(err, &unknown) || !errors.Is(err, messenger.ErrRetired) {
			t.Fatal("transmitted retirement was treated as safe admission rejection", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if mutations.Load() != 1 {
		t.Fatal("mutation replayed after retirement", mutations.Load())
	}
}

func TestContextCancellationWhileWaitingForMonitorRecovery(t *testing.T) {
	options := mockOptions(t, 20, [16]byte{1})
	dial := options.DialContext
	var attempts atomic.Int32
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		if attempts.Add(1) == 1 {
			return dial(ctx, network, endpoint)
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	setup, stopSetup := context.WithTimeout(t.Context(), 5*time.Second)
	defer stopSetup()
	c, err := Dial(setup, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	_, _ = c.MonCommand(setup, ceph.Command{JSON: []byte(`{"prefix":"drop"}`)})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if _, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status"}`)}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("request did not stop waiting for recovery", err)
	}
}

func TestTicketRenewalDrainsPreviousMonitorRequests(t *testing.T) {
	options := mockOptions(t, 20, [16]byte{1})
	started, release := make(chan struct{}), make(chan struct{})
	releasePeer := sync.OnceFunc(func() { close(release) })
	var attempts atomic.Int32
	options.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
		client, peer := net.Pipe()
		first := attempts.Add(1) == 1
		clienttest.DaemonUntilDisconnect(t, peer, clienttest.Peer{Action: clienttest.ControlScript, FSID: [16]byte{1}, Release: 20, Role: 1, Command: func(m message.Message) {
			if first && strings.Contains(string(m.Front), "delay") {
				close(started)
				<-release
			}
		}})
		return client, ctx.Err()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, err := Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	defer releasePeer()
	result := make(chan error, 1)
	go func() {
		_, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"delay"}`)})
		result <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	snapshot := c.core.SnapshotAuth()
	for id, ticket := range snapshot.Tickets {
		ticket.RenewAfter = time.Now().Add(-time.Second)
		snapshot.Tickets[id] = ticket
	}
	c.core.Mu.Lock()
	old := c.core.Mon
	c.core.Auth = snapshot
	c.core.Mu.Unlock()
	c.core.WakeMonitor()
	for {
		c.core.Mu.Lock()
		ready := c.core.Mon != old && c.core.MonReady
		changed := c.core.Changed
		c.core.Mu.Unlock()
		if ready {
			break
		}
		select {
		case <-changed:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if old.Err() != nil {
		t.Fatal("renewal closed a monitor with an outstanding command", old.Err())
	}
	// Unblock before Close so the test peer can respond and shut down.
	releasePeer()
	select {
	case err := <-result:
		if err != nil {
			t.Fatal("renewal interrupted command", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status"}`)}); err != nil {
		t.Fatal("renewed connection unusable", err)
	}
}
