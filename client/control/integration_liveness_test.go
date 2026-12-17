package control_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"io"
	"net"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// TestCephManagerReceiveStallIntegration stalls reads after a command is sent
// and checks liveness and uncertain completion for that connection.
//
//scenario:covers Messenger/CephX
//fixture:shareable sends only pg stat and status reads; the stall is in a client-side connection wrapper
func TestCephManagerReceiveStallIntegration(t *testing.T) {
	if os.Getenv("CEPH_MSGR_CONTROL_DIR") == "" {
		t.Skip("requires a disposable fixture")
	}
	baseline := runtime.NumGoroutine()
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	options := controltest.NativeOptions(t)
	options.KeepaliveInterval = time.Second
	options.KeepaliveTimeout = 3 * time.Second
	var armed, wrapped atomic.Bool
	blocked := make(chan struct{})
	submitted := make(chan struct{})
	var submittedOnce sync.Once
	dial := options.DialContext
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		conn, err := dial(ctx, network, endpoint)
		if err != nil {
			return nil, err
		}
		_, role, err := testcluster.SplitPeer(endpoint)
		if err == nil && (role == "mgr.a" || role == "mgr.b") && wrapped.CompareAndSwap(false, true) {
			return &receiveStallConn{
				LostReplyConn: &testcluster.LostReplyConn{Conn: conn, Armed: &armed, Closed: make(chan struct{}), SignalBlocked: func() { close(blocked) }},
				onWrite: func(n int) {
					if armed.Load() && n >= 4096 {
						submittedOnce.Do(func() { close(submitted) })
					}
				},
			}, nil
		}
		return conn, nil
	}
	c, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	command := ceph.Command{JSON: []byte(`{"prefix":"pg stat","format":"json"}`)}
	if _, err := c.MgrCommand(ctx, command); err != nil {
		t.Fatal("establish MGR", err)
	}
	client.Of(c).Mu.Lock()
	old := client.Of(c).Mgr
	client.Of(c).Mu.Unlock()
	// No application command is needed to keep the idle MGR alive. Actual
	// Ceph keepalive acknowledgments must sustain it beyond the timeout.
	select {
	case <-time.After(4 * time.Second):
	case <-old.Done():
		t.Fatal("healthy idle MGR timed out", old.Err())
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	armed.Store(true)
	short, stop := context.WithCancel(ctx)
	defer stop()
	finished := make(chan error, 1)
	bulk := command
	bulk.Input = bytes.Repeat([]byte{0x71}, 40<<10)
	go func() { _, err := c.MgrCommand(short, bulk); finished <- err }()
	// Blocked bytes can be a keepalive acknowledgment from the idle phase.
	// Observe a bulk command write before canceling: probes are much smaller
	// than 4 KiB and cannot establish command transmission on their own.
	select {
	case <-submitted:
	case err := <-finished:
		t.Fatal("call ended before command bytes were written", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case <-blocked:
	case err := <-finished:
		t.Fatal("call ended before receiving blocked server bytes", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	stop()
	select {
	case err = <-finished:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var unknown *messenger.OutcomeUnknownError
	if !errors.As(err, &unknown) || !errors.Is(err, context.Canceled) {
		t.Fatal("receive stall lost the canceled command's uncertain outcome", err)
	}
	// An operation's deadline must not terminate an otherwise shared MON.
	result, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status","format":"json"}`)})
	if err != nil || !json.Valid(result.Data) {
		t.Fatal("MGR receive stall affected MON command", err)
	}
	_, err = c.MgrCommand(ctx, command)
	if !errors.Is(err, messenger.ErrKeepaliveTimeout) || !errors.As(err, &unknown) {
		t.Fatal("silent established session did not preserve its liveness cause", err)
	}
	result, err = c.MgrCommand(ctx, command)
	if err != nil || !json.Valid(result.Data) {
		t.Fatal("fresh MGR session did not recover", err)
	}
	client.Of(c).Mu.Lock()
	fresh := client.Of(c).Mgr
	client.Of(c).Mu.Unlock()
	if fresh == old || !errors.Is(old.Err(), messenger.ErrKeepaliveTimeout) {
		t.Fatal("stalled MGR was reused", old.Err())
	}
	_ = c.Close()
	if after := runtime.NumGoroutine(); after > baseline+4 {
		t.Errorf("workers remain after receive stall: before=%d after=%d", baseline, after)
	}
	t.Log("idle keepalive, local cancellation, silence detection and fresh MGR recovery passed")
}

type receiveStallConn struct {
	*testcluster.LostReplyConn
	onWrite func(int)
}

func (c *receiveStallConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	c.onWrite(n)
	return n, err
}

// A standard net.Pipe supplies real write deadlines while a Go relay speaks
// to the actual Ceph daemon. Pausing the relay mid-frame blocks subsequent
// client writes without needing privileged host networking or native tools.
type writeStallRelay struct {
	net.Conn
	peer, remote    net.Conn
	armed           atomic.Bool
	blocked, closed chan struct{}
	once            sync.Once
	wg              sync.WaitGroup
}

func newWriteStallRelay(remote net.Conn) *writeStallRelay {
	client, peer := net.Pipe()
	p := &writeStallRelay{Conn: client, peer: peer, remote: remote, blocked: make(chan struct{}), closed: make(chan struct{})}
	p.wg.Add(2)
	go func() {
		defer p.wg.Done()
		defer cleanuptest.Close(p)
		buffer := make([]byte, 4096)
		for {
			n, err := peer.Read(buffer)
			if n > 0 {
				// Let small ACK/probe writes pass so the fault specifically
				// pauses the large command's frame, not an earlier control.
				if p.armed.Load() && n == len(buffer) {
					close(p.blocked)
					<-p.closed
					return
				}
				if _, err := io.CopyN(remote, bytes.NewReader(buffer[:n]), int64(n)); err != nil {
					return
				}
			}
			if err != nil {
				return
			}
		}
	}()
	go func() { defer p.wg.Done(); defer cleanuptest.Close(p); _, _ = io.Copy(peer, remote) }()
	return p
}

func (p *writeStallRelay) Close() error {
	p.once.Do(func() {
		close(p.closed)
		_ = p.Conn.Close()
		_ = p.peer.Close()
		_ = p.remote.Close()
	})
	return nil
}

// TestCephMonitorWriteStallIntegration blocks a write and distinguishes the
// stalled mutation from unsent queued work on the relay.
//
//scenario:covers Messenger/CephX
//fixture:isolated an applied config-key set is left behind when the test fails; config-key is not in the start-state check
func TestCephMonitorWriteStallIntegration(t *testing.T) {
	if os.Getenv("CEPH_MSGR_CONTROL_DIR") == "" {
		t.Skip("requires a disposable fixture")
	}
	baseline := runtime.NumGoroutine()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	options := controltest.NativeOptions(t)
	options.ConnectTimeout = 2 * time.Second
	dial := options.DialContext
	var wrapped atomic.Bool
	var relay *writeStallRelay
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		conn, err := dial(ctx, network, endpoint)
		if err != nil {
			return nil, err
		}
		if wrapped.CompareAndSwap(false, true) {
			relay = newWriteStallRelay(conn)
			return relay, nil
		}
		return conn, nil
	}
	c, err := control.Dial(ctx, options)
	if relay != nil {
		defer func() { _ = relay.Close(); relay.wg.Wait() }()
	}
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	if _, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status"}`)}); err != nil {
		t.Fatal("establish MON through relay", err)
	}
	relay.armed.Store(true)
	key := fmt.Sprintf("native-write-stall-%d", time.Now().UnixNano())
	encoded, _ := json.Marshal(map[string]string{"prefix": "config-key set", "key": key})
	finished := make(chan error, 1)
	go func() {
		_, err := c.MonCommand(ctx, ceph.Command{JSON: encoded, Input: make([]byte, 40<<10)})
		finished <- err
	}()
	select {
	case <-relay.blocked:
	case err := <-finished:
		t.Fatal("mutation ended before the write fault", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	short, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	_, err = c.MonCommand(short, ceph.Command{JSON: []byte(`{"prefix":"status"}`)})
	stop()
	var unknown *messenger.OutcomeUnknownError
	if !errors.Is(err, context.DeadlineExceeded) || errors.As(err, &unknown) {
		t.Fatal("untransmitted queued request was marked uncertain", err)
	}
	select {
	case err := <-finished:
		var timeout net.Error
		if !errors.As(err, &unknown) || !errors.As(err, &timeout) || !timeout.Timeout() {
			t.Fatal("partial write lost its uncertain timeout", err)
		}
	case <-ctx.Done():
		t.Fatal("write deadline did not release the mutation", ctx.Err())
	}
	read, _ := json.Marshal(map[string]string{"prefix": "config-key get", "key": key})
	result, err := c.MonCommand(ctx, ceph.Command{JSON: read})
	var server *ceph.CommandError
	if !errors.As(err, &server) || server.Code != -2 || result.Code != -2 {
		t.Fatal("recovery replayed the stalled mutation or failed to reconnect", err)
	}
	_ = c.Close()
	relay.wg.Wait()
	if after := runtime.NumGoroutine(); after > baseline+4 {
		t.Errorf("workers remain after write stall: before=%d after=%d", baseline, after)
	}
	t.Log("partial write timeout, known queued cancellation and fresh MON recovery passed")
}
