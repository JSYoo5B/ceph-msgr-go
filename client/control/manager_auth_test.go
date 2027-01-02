package control

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestManagerHandshakeCannotPublishAfterAuthenticationRejection(t *testing.T) {
	options := mockOptions(t, 20, [16]byte{1})
	options.ConnectTimeout = 10 * time.Second
	dial := options.DialContext
	started, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	var rejecting atomic.Bool
	rejection := &ceph.AuthenticationError{Method: ceph.AuthMethodCephX, Code: -cephEACCES}
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		if strings.HasSuffix(endpoint, ":6800") {
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		} else if rejecting.Load() {
			return nil, rejection
		}
		return dial(ctx, network, endpoint)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, err := Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	finished := make(chan error, 1)
	go func() {
		_, err := c.MgrCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"pg stat"}`)})
		finished <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	rejecting.Store(true)
	snapshot := c.core.SnapshotAuth()
	delete(snapshot.Tickets, ceph.EntityTypeMgr)
	c.core.Mu.Lock()
	c.core.Auth = snapshot
	c.core.Mu.Unlock()
	c.core.WakeMonitor()
	for {
		c.core.Mu.Lock()
		rejected, changed := c.core.AuthErr != nil, c.core.Changed
		c.core.Mu.Unlock()
		if rejected {
			break
		}
		select {
		case <-changed:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	select {
	case release <- struct{}{}:
	case <-ctx.Done():
		t.Fatal("held dial ended before release", ctx.Err())
	}
	select {
	case err := <-finished:
		var unknown *messenger.OutcomeUnknownError
		if !errors.Is(err, rejection) || errors.As(err, &unknown) {
			t.Fatal("late MGR handshake admitted a command after rejection", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestManagerHandshakeCannotPublishAfterGlobalIDChange(t *testing.T) {
	options := mockOptions(t, 20, [16]byte{1})
	options.ConnectTimeout = 10 * time.Second
	started, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	var monitors, managers, oldCommands, newCommands atomic.Int32
	options.DialContext = func(ctx context.Context, _, endpoint string) (net.Conn, error) {
		cfg := clienttest.Peer{Action: clienttest.ControlScript, FSID: [16]byte{1}, Release: 20, Role: uint8(ceph.EntityTypeMon), ClientID: 42}
		if strings.HasSuffix(endpoint, ":6800") {
			cfg = clienttest.Peer{Role: uint8(ceph.EntityTypeMgr), ID: 99, Action: clienttest.ControlScript}
			if managers.Add(1) == 1 {
				close(started)
				select {
				case <-release:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				cfg.Command = func(message.Message) { oldCommands.Add(1) }
			} else {
				cfg.ClientID = 43
				cfg.Command = func(message.Message) { newCommands.Add(1) }
			}
		} else if monitors.Add(1) > 1 {
			cfg.ClientID = 43
		}
		client, peer := net.Pipe()
		clienttest.DaemonUntilDisconnect(t, peer, cfg)
		return client, ctx.Err()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, err := Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	finished := make(chan error, 1)
	go func() {
		_, err := c.MgrCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"pg stat"}`)})
		finished <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// A real reauthentication handshake assigns a new client identity while
	// the MGR handshake retains its earlier immutable authorizer snapshot.
	snapshot := c.core.SnapshotAuth()
	for id, ticket := range snapshot.Tickets {
		ticket.RenewAfter = time.Now().Add(-time.Second)
		snapshot.Tickets[id] = ticket
	}
	c.core.Mu.Lock()
	c.core.Auth = snapshot
	c.core.Mu.Unlock()
	c.core.WakeMonitor()
	for {
		c.core.Mu.Lock()
		changedIdentity, changed := c.core.MonReady && c.core.Auth.GlobalID == 43, c.core.Changed
		c.core.Mu.Unlock()
		if changedIdentity {
			break
		}
		select {
		case <-changed:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	select {
	case release <- struct{}{}:
	case <-ctx.Done():
		t.Fatal("held dial ended before release", ctx.Err())
	}
	select {
	case err := <-finished:
		if err != nil {
			t.Fatal("new identity did not handle the unsubmitted command", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if oldCommands.Load() != 0 || newCommands.Load() != 1 || managers.Load() != 2 {
		t.Fatal("late handshake admitted a command with the previous identity", oldCommands.Load(), newCommands.Load(), managers.Load())
	}
}
