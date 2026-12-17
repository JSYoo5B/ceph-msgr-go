package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// TestCephLostMutationReplyIntegration blocks the mutation reply and checks
// independent server state without inferring rollback from a local timeout.
//
//scenario:covers Messenger/CephX
//fixture:isolated leaves a native-lost-reply config-key that is never removed
func TestCephLostMutationReplyIntegration(t *testing.T) {
	// fixtureClient checks the control directory before any mutation.
	observer, ctx := fixtureClient(t, 45*time.Second)
	options := integrationOptions(t)
	var armed atomic.Bool
	blocked := make(chan struct{})
	var blockOnce sync.Once
	dial := options.DialContext
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		conn, err := dial(ctx, network, endpoint)
		if err != nil {
			return nil, err
		}
		wrapped := &testcluster.LostReplyConn{Conn: conn, Armed: &armed, Closed: make(chan struct{})}
		// A short initial ticket may renew between bootstrap and the
		// command. Observe receive loss across this client's connections.
		wrapped.SignalBlocked = func() { blockOnce.Do(func() { close(blocked) }) }
		return wrapped, nil
	}
	c, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	armed.Store(true)
	key := fmt.Sprintf("native-lost-reply-%d", time.Now().UnixNano())
	input := []byte("server execution survives a canceled local wait")
	encoded, _ := json.Marshal(map[string]string{"prefix": "config-key set", "key": key})
	callCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	finished := make(chan error, 1)
	go func() {
		_, err := c.MonCommand(callCtx, ceph.Command{JSON: encoded, Input: input})
		finished <- err
	}()
	select {
	case <-blocked:
	case err := <-finished:
		t.Fatal("mutation finished before receive fault", err)
	case <-ctx.Done():
		t.Fatal("receive fault did not activate")
	}
	read, _ := json.Marshal(map[string]string{"prefix": "config-key get", "key": key})
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		result, err := observer.MonCommand(ctx, ceph.Command{JSON: read})
		if err == nil {
			if !bytes.Equal(result.Data, input) {
				t.Fatal("server mutation has incorrect data", string(result.Data))
			}
			break
		}
		var server *ceph.CommandError
		var uncertain *messenger.OutcomeUnknownError
		var connection *net.OpError
		missing := errors.As(err, &server) && server.Code == -2
		transient := errors.As(err, &uncertain) || errors.As(err, &connection) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed)
		if !missing && !transient {
			t.Fatal("independent client could not observe the server mutation", err, string(result.Data))
		}
		select {
		case err := <-finished:
			t.Fatal("mutation finished while receive bytes were blocked", err)
		case <-ctx.Done():
			t.Fatal("server mutation did not become visible", ctx.Err())
		case <-ticker.C:
		}
	}
	// Observe server execution before canceling the local wait. Only the read
	// probe is repeated; the mutation is submitted exactly once.
	cancel()
	select {
	case err := <-finished:
		var unknown *messenger.OutcomeUnknownError
		if !errors.As(err, &unknown) || !errors.Is(err, context.Canceled) {
			t.Fatal("lost response did not preserve uncertain mutation", err)
		}
	case <-ctx.Done():
		t.Fatal("canceling the local wait did not release the caller", ctx.Err())
	}
	if err := c.Close(); err != nil {
		t.Fatal("shutdown with blocked receive", err)
	}
	t.Log("server applied mutation while the caller received OutcomeUnknownError")
}
