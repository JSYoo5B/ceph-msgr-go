package control_test

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// TestCephCloseDuringManagerHandshakeIntegration closes during MGR setup and
// compares progress with a separate observer for that handshake window.
//
//scenario:covers Messenger/CephX
//fixture:shareable sends pg stat reads and closes its own client during the MGR handshake; changes nothing in the cluster
func TestCephCloseDuringManagerHandshakeIntegration(t *testing.T) {
	observer, ctx := fixtureClient(t, 30*time.Second)
	query := ceph.Command{JSON: []byte(`{"prefix":"pg stat","format":"json"}`)}
	if _, err := observer.MgrCommand(ctx, query); err != nil {
		t.Fatal("establish independent MON/MGR observer", err)
	}
	baseline := fixtureFDCount()
	options := controltest.NativeOptions(t)
	dial := options.DialContext
	var armed atomic.Bool
	armed.Store(true)
	blocked, release := make(chan struct{}), make(chan struct{})
	var blockOnce, releaseOnce sync.Once
	finishCleanup := func() { releaseOnce.Do(func() { close(release) }) }
	connections := make(chan *clienttest.CleanupConn, 1)
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		conn, err := dial(ctx, network, endpoint)
		if err != nil {
			return nil, err
		}
		_, role, _ := testcluster.SplitPeer(endpoint)
		if role == "mgr.a" || role == "mgr.b" {
			stalled := &testcluster.LostReplyConn{Conn: conn, Armed: &armed, Closed: make(chan struct{}), SignalBlocked: func() { blockOnce.Do(func() { close(blocked) }) }}
			held := &clienttest.CleanupConn{Conn: stalled, Closing: make(chan struct{}), Cleaned: make(chan struct{}), Release: release}
			connections <- held
			return held, nil
		}
		return conn, nil
	}
	c, err := control.Dial(ctx, options)
	t.Cleanup(func() {
		finishCleanup()
		if c != nil {
			_ = c.Close()
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	called := make(chan error, 1)
	go func() { _, err := c.MgrCommand(ctx, query); called <- err }()
	var held *clienttest.CleanupConn
	select {
	case held = <-connections:
	case err := <-called:
		t.Fatal("MGR command ended before opening its handshake connection", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case <-blocked:
	case err := <-called:
		t.Fatal("MGR handshake ended before actual server receive bytes were withheld", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	closed := make(chan error, 1)
	go func() { closed <- c.Close() }()
	select {
	case <-held.Closing:
	case <-ctx.Done():
		t.Fatal("Close did not cancel the actual MGR handshake socket", ctx.Err())
	}
	select {
	case err := <-closed:
		t.Fatal("Close returned before the actual handshake's connection cleanup", err)
	case <-time.After(20 * time.Millisecond):
	}
	finishCleanup()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("Close did not finish after releasing connection cleanup", ctx.Err())
	}
	select {
	case <-held.Cleaned:
	default:
		t.Fatal("actual handshake connection cleanup outlived Close")
	}
	select {
	case err := <-called:
		var unknown *messenger.OutcomeUnknownError
		if !errors.Is(err, messenger.ErrClosed) || errors.As(err, &unknown) {
			t.Fatal("unsubmitted MGR command lost its known closed outcome", err)
		}
	case <-ctx.Done():
		t.Fatal("Close left the handshake caller waiting", ctx.Err())
	}
	result, err := observer.MgrCommand(ctx, query)
	if err != nil || !json.Valid(result.Data) {
		t.Fatal("closing the partial handshake affected the independent client", err)
	}
	final := fixtureFDCount()
	if baseline >= 0 && final > baseline+2 {
		t.Fatal("file descriptors remained after handshake Close", baseline, final)
	}
	t.Logf("actual MGR handshake canceled before command submission; connection cleanup completed before Close, fd-before=%d fd-after=%d", baseline, final)
}
