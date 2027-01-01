package control

import (
	"context"
	"errors"
	"net"
	"reflect"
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

func TestRejectedRenewalPreservesServerErrorAndRecovers(t *testing.T) {
	options := mockOptions(t, 20, [16]byte{1})
	options.ConnectTimeout = 10 * time.Second
	dial := options.DialContext
	options.Monitors = []string{renewalSeedMON, renewalOtherMON}
	var rejecting atomic.Bool
	rejection := &ceph.AuthenticationError{Method: ceph.AuthMethodCephX, Code: -cephEACCES}
	other := &ceph.AuthenticationError{Method: ceph.AuthMethodCephX, Code: -cephEACCES}
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		if rejecting.Load() {
			switch endpoint {
			case renewalSeedMON:
				return nil, rejection
			case renewalOtherMON:
				return nil, other
			}
		}
		return dial(ctx, network, endpoint)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	monWait := startMapWait(t, c, ctx, false, ^uint32(0))
	mgrWait := startMapWait(t, c, ctx, true, ^uint32(0))
	// Force a missing MGR ticket, then let the actual coordinator attempt
	// renewal. The waiting call has not submitted a command to any daemon.
	snapshot := c.core.SnapshotAuth()
	delete(snapshot.Tickets, ceph.EntityTypeMgr)
	c.core.Mu.Lock()
	c.core.Auth = snapshot
	c.core.Mu.Unlock()
	rejecting.Store(true)
	_, err = c.MgrCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"pg stat"}`)})
	var unknown *messenger.OutcomeUnknownError
	if !errors.Is(err, rejection) || !errors.Is(err, other) || errors.As(err, &unknown) {
		t.Fatal("waiting call lost explicit renewal rejection", err)
	}
	if _, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status"}`)}); !errors.Is(err, rejection) {
		t.Fatal("new MON call used a rejected authentication state", err)
	}
	if state := c.Snapshot(); state.Monitor.Ready || state.AuthRejection == nil || state.AuthRejection.Code != rejection.Code {
		t.Fatal("unanimous MON refusal did not revoke readiness", state)
	}
	for _, wait := range []<-chan mapWaitTestResult{monWait, mgrWait} {
		select {
		case got := <-wait:
			if !errors.Is(got.err, rejection) || !errors.Is(got.err, other) || !reflect.DeepEqual(got.mon, MonitorState{}) || !reflect.DeepEqual(got.mgr, ManagerState{}) {
				t.Fatal("rejected wait returned a map or lost a MON cause", got)
			}
		case <-ctx.Done():
			t.Fatal("authentication rejection did not wake map waits", ctx.Err())
		}
	}
	rejecting.Store(false)
	c.core.WakeMonitor()
	for {
		_, err = c.MgrCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"pg stat"}`)})
		if err == nil {
			break
		}
		if !errors.Is(err, rejection) {
			t.Fatal("restored authentication did not recover", err)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	if state := c.Snapshot(); !state.Monitor.Ready || !state.Manager.Ready || state.AuthRejection != nil {
		t.Fatal("recovery did not clear the rejection", state)
	}
}

func TestRejectedRenewalDoesNotReplayStartedMutation(t *testing.T) {
	options := mockOptions(t, 20, [16]byte{1})
	options.ConnectTimeout = 10 * time.Second
	var attempts, mutations atomic.Int32
	started := make(chan struct{})
	rejection := &ceph.AuthenticationError{Method: 2, Code: -cephEACCES}
	options.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
		if attempts.Add(1) > 1 {
			return nil, rejection
		}
		client, peer := net.Pipe()
		clienttest.DaemonUntilDisconnect(t, peer, clienttest.Peer{Action: clienttest.ControlScript, FSID: [16]byte{1}, Release: 20, Role: 1, Command: func(m message.Message) {
			if strings.Contains(string(m.Front), "block mutation") {
				mutations.Add(1)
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
	finished := make(chan error, 1)
	go func() {
		_, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"block mutation"}`)})
		finished <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	snapshot := c.core.SnapshotAuth()
	delete(snapshot.Tickets, ceph.EntityTypeMgr)
	c.core.Mu.Lock()
	c.core.Auth = snapshot
	c.core.Mu.Unlock()
	c.core.WakeMonitor()
	select {
	case err := <-finished:
		var unknown *messenger.OutcomeUnknownError
		if !errors.As(err, &unknown) || !errors.Is(err, rejection) {
			t.Fatal("started mutation lost uncertainty or authentication cause", err)
		}
	case <-ctx.Done():
		t.Fatal("renewal rejection did not release the outstanding call", ctx.Err())
	}
	if mutations.Load() != 1 {
		t.Fatal("mutation replayed after authentication rejection", mutations.Load())
	}
}

func TestManagerHandshakeCannotPublishAfterAuthenticationRejection(t *testing.T) {
	options := mockOptions(t, 20, [16]byte{1})
	options.ConnectTimeout = 10 * time.Second
	dial := options.DialContext
	started, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	var rejecting atomic.Bool
	rejection := &ceph.AuthenticationError{Method: 2, Code: -cephEACCES}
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
		cfg := clienttest.Peer{Action: clienttest.ControlScript, FSID: [16]byte{1}, Release: 20, Role: 1, ClientID: 42}
		if strings.HasSuffix(endpoint, ":6800") {
			cfg = clienttest.Peer{Role: 16, ID: 99, Action: clienttest.ControlScript}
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

func TestRenewalMixedRefusalKeepsSessionsUntilAnotherMonitorAdmits(t *testing.T) {
	opts := mockOptions(t, 20, [16]byte{1})
	opts.Monitors = []string{renewalSeedMON, renewalOtherMON}
	dial := opts.DialContext
	refused := &ceph.AuthenticationError{Method: ceph.AuthMethodCephX, Code: -cephEACCES}
	var attempts atomic.Int32
	nextRound, release := make(chan struct{}), make(chan struct{})
	opts.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		if endpoint == renewalSeedMON {
			switch attempts.Add(1) {
			case 1:
				return dial(ctx, network, endpoint)
			case 3:
				close(nextRound)
				select {
				case <-release:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return nil, refused
		}
		if endpoint == renewalOtherMON && attempts.Load() == 2 {
			return nil, context.DeadlineExceeded
		}
		return dial(ctx, network, endpoint)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	c, err := Dial(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	if err := c.WaitMgrReady(ctx); err != nil {
		t.Fatal(err)
	}
	auth := c.core.SnapshotAuth()
	ticket := auth.Tickets[ceph.EntityTypeMgr]
	ticket.RenewAfter = time.Time{}
	auth.Tickets[ceph.EntityTypeMgr] = ticket
	c.core.Mu.Lock()
	old, manager := c.core.Mon, c.core.Mgr
	c.core.Auth = auth
	c.core.Mu.Unlock()
	c.core.WakeMonitor()
	// The next hunt starts only after the supervisor classified the first.
	select {
	case <-nextRound:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if s := c.Snapshot(); s.AuthRejection != nil || !s.Monitor.Ready || !s.Manager.Ready || old.Err() != nil || manager.Err() != nil {
		t.Fatal("partial refusal ended healthy sessions", s)
	}
	if _, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status"}`)}); err != nil {
		t.Fatal(err)
	}
	close(release)
	select {
	case <-old.Done():
	case <-ctx.Done():
		t.Fatal("missing replacement", ctx.Err())
	}
	if s := c.Snapshot(); s.AuthRejection != nil || !s.Monitor.Ready || !s.Manager.Ready || s.GlobalID != auth.GlobalID || manager.Err() != nil {
		t.Fatal("fallback did not preserve manager and identity", s)
	}
}
