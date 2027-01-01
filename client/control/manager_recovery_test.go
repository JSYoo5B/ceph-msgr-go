package control

import (
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
)

func TestManagerSetupFailureUsesRenewedTicketWithoutChangingManager(t *testing.T) {
	options := mockOptions(t, 20, [16]byte{1})
	dial := options.DialContext
	started, release := make(chan struct{}), make(chan struct{}, 1)
	defer close(release)
	var attempts, commands atomic.Int32
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		if !strings.HasSuffix(endpoint, ":6800") {
			return dial(ctx, network, endpoint)
		}
		if attempts.Add(1) == 1 {
			close(started)
			select {
			case <-release:
				return nil, &ceph.AuthenticationError{Method: 2, Code: -cephEACCES}
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		client, peer := net.Pipe()
		clienttest.DaemonUntilDisconnect(t, peer, clienttest.Peer{Action: clienttest.ControlScript, Role: 16, ID: 99, Command: func(message.Message) { commands.Add(1) }})
		return client, nil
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
		_, err := c.MgrCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"test mutation"}`)})
		finished <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	c.core.Mu.Lock()
	oldAuth, mon, managerID := c.core.Auth, c.core.Mon, c.core.MgrMap.GlobalID
	c.core.Mu.Unlock()
	// Reauthentication publishes new tickets while the old authorizer's
	// connection attempt remains pending. The active MGR identity is unchanged.
	mon.Fail(io.EOF)
	c.core.WakeMonitor()
	for {
		c.core.Mu.Lock()
		renewed, changed := c.core.MonReady && c.core.Auth != oldAuth, c.core.Changed
		unchanged := c.core.MgrMap.GlobalID == managerID && c.core.Auth.GlobalID == oldAuth.GlobalID
		c.core.Mu.Unlock()
		if !unchanged {
			t.Fatal("renewal changed the client or MGR identity")
		}
		if renewed {
			break
		}
		select {
		case <-changed:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	release <- struct{}{}
	select {
	case err := <-finished:
		if err != nil || attempts.Load() != 2 || commands.Load() != 1 {
			t.Fatal("renewed authorizer did not admit exactly one mutation", err, attempts.Load(), commands.Load())
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestManagerSuccessfulObsoleteSetupDiscardsEarlierEndpointFailures(t *testing.T) {
	options := mockOptions(t, 20, [16]byte{1})
	dial := options.DialContext
	started, release := make(chan struct{}), make(chan struct{}, 1)
	defer close(release)
	var commands, oldCommands, failedEndpoints atomic.Int32
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		switch {
		case strings.HasSuffix(endpoint, ":6799"):
			failedEndpoints.Add(1)
			return nil, io.EOF
		case strings.HasSuffix(endpoint, ":6800"):
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			client, peer := net.Pipe()
			clienttest.DaemonUntilDisconnect(t, peer, clienttest.Peer{Action: clienttest.ControlScript, Role: 16, ID: 99, Command: func(message.Message) { oldCommands.Add(1) }})
			return client, nil
		case strings.HasSuffix(endpoint, ":6801"):
			client, peer := net.Pipe()
			clienttest.DaemonUntilDisconnect(t, peer, clienttest.Peer{Action: clienttest.ControlScript, Role: 16, ID: 100, Command: func(message.Message) { commands.Add(1) }})
			return client, nil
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
	for {
		c.core.Mu.Lock()
		if c.core.MgrMap.Available {
			c.core.MgrMap.Addresses = append([]ceph.Address{{Type: 2, Endpoint: netip.MustParseAddrPort("127.0.0.1:6799")}}, c.core.MgrMap.Addresses...)
			c.core.Mu.Unlock()
			break
		}
		changed := c.core.Changed
		c.core.Mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	finished := make(chan error, 1)
	go func() {
		_, err := c.MgrCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"test mutation"}`)})
		finished <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"switch"}`)}); err != nil {
		t.Fatal(err)
	}
	release <- struct{}{}
	select {
	case err := <-finished:
		if err != nil || commands.Load() != 1 || oldCommands.Load() != 0 || failedEndpoints.Load() != 1 {
			t.Fatal("obsolete successful setup returned earlier failure or submitted to the old MGR", err, commands.Load(), oldCommands.Load(), failedEndpoints.Load())
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestManagerSetupFailureUsesTheCurrentMapBeforeSubmittingMutation(t *testing.T) {
	for _, failure := range []string{"dial", "handshake", "old authorizer"} {
		t.Run(failure, func(t *testing.T) {
			options := mockOptions(t, 20, [16]byte{1})
			dial := options.DialContext
			started, release := make(chan struct{}), make(chan struct{}, 1)
			defer close(release)
			var oldAttempts, newAttempts, commands atomic.Int32
			options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
				if strings.HasSuffix(endpoint, ":6800") {
					if oldAttempts.Add(1) == 1 {
						close(started)
					}
					select {
					case <-release:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
					switch failure {
					case "handshake":
						client, peer := net.Pipe()
						_ = peer.Close()
						return client, nil
					case "old authorizer":
						return nil, &ceph.AuthenticationError{Method: 2, Code: -cephEACCES}
					default:
						return nil, io.EOF
					}
				}
				if strings.HasSuffix(endpoint, ":6801") {
					newAttempts.Add(1)
					client, peer := net.Pipe()
					clienttest.DaemonUntilDisconnect(t, peer, clienttest.Peer{Action: clienttest.ControlScript, Role: 16, ID: 100, Command: func(message.Message) { commands.Add(1) }})
					return client, nil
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
				_, err := c.MgrCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"test mutation"}`)})
				finished <- err
			}()
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			// The synthetic MON sends a MgrMap message before its
			// command reply, while the earlier MGR setup remains blocked.
			if _, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"switch"}`)}); err != nil {
				t.Fatal(err)
			}
			release <- struct{}{}
			select {
			case err := <-finished:
				if err != nil {
					t.Fatal("obsolete MGR setup failure defeated the current map", err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if oldAttempts.Load() != 1 || newAttempts.Load() != 1 || commands.Load() != 1 {
				t.Fatal("mutation was not submitted exactly once to the current MGR", oldAttempts.Load(), newAttempts.Load(), commands.Load())
			}
		})
	}
}

func TestManagerCurrentSetupFailureIsRetriedWithinContext(t *testing.T) {
	options := mockOptions(t, 20, [16]byte{1})
	dial := options.DialContext
	rejection := &ceph.AuthenticationError{Method: 2, Code: -cephEACCES}
	var attempts atomic.Int32
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		if strings.HasSuffix(endpoint, ":6800") {
			attempts.Add(1)
			return nil, rejection
		}
		return dial(ctx, network, endpoint)
	}
	setup, stopSetup := context.WithTimeout(t.Context(), 5*time.Second)
	defer stopSetup()
	c, err := Dial(setup, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	// A stock client's messenger presents a refused MGR authorizer again
	// while the MON admits the identity; the caller's context bounds the
	// wait, and nothing is written to the MGR in between.
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	_, err = c.MgrCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"test mutation"}`)})
	var unknown *messenger.OutcomeUnknownError
	if !errors.Is(err, rejection) || !errors.Is(err, context.DeadlineExceeded) || errors.As(err, &unknown) || attempts.Load() < 2 {
		t.Fatal("current MGR refusal was not retried within the context or lost its known outcome", err, attempts.Load())
	}
}

func TestManagerSetupCancellationAndCloseRemainKnown(t *testing.T) {
	for _, closing := range []bool{false, true} {
		options := mockOptions(t, 20, [16]byte{1})
		dial := options.DialContext
		started := make(chan struct{})
		var attempts atomic.Int32
		options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
			if strings.HasSuffix(endpoint, ":6800") {
				if attempts.Add(1) == 1 {
					close(started)
				}
				<-ctx.Done()
				return nil, ctx.Err()
			}
			if strings.HasSuffix(endpoint, ":6801") {
				attempts.Add(1)
			}
			return dial(ctx, network, endpoint)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		t.Cleanup(cancel)
		c, err := Dial(ctx, options)
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		call, stop := context.WithCancel(ctx)
		t.Cleanup(stop)
		finished := make(chan error, 1)
		go func() {
			_, err := c.MgrCommand(call, ceph.Command{JSON: []byte(`{"prefix":"test mutation"}`)})
			finished <- err
		}()
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		if _, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"switch"}`)}); err != nil {
			t.Fatal(err)
		}
		want := error(context.Canceled)
		if closing {
			want = messenger.ErrClosed
			_ = c.Close()
		} else {
			stop()
		}
		select {
		case err := <-finished:
			var unknown *messenger.OutcomeUnknownError
			if !errors.Is(err, want) || errors.As(err, &unknown) || attempts.Load() != 1 {
				t.Errorf("canceled setup started another attempt or lost its known outcome: closing=%v attempts=%d err=%v", closing, attempts.Load(), err)
			}
		case <-ctx.Done():
			t.Error(ctx.Err())
		}
		stop()
		_ = c.Close()
		cancel()
	}
}
