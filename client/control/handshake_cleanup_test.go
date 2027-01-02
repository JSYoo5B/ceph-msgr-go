package control

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestConcurrentCloseWaitsForHandshakeCancellationCleanup(t *testing.T) {
	synctest.Test(t, testConcurrentCloseWaitsForHandshakeCancellationCleanup)
}

func testConcurrentCloseWaitsForHandshakeCancellationCleanup(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	options := mockOptions(t, 20, [16]byte{1})
	dial := options.DialContext
	conn, peer := net.Pipe()
	release := make(chan struct{})
	var releaseOnce sync.Once
	finish := func() { releaseOnce.Do(func() { close(release) }) }
	held := &clienttest.CleanupConn{Detached: true, Conn: conn, Closing: make(chan struct{}), Cleaned: make(chan struct{}), Release: release}
	started := make(chan struct{})
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		if strings.HasSuffix(endpoint, ":6800") {
			close(started)
			return held, nil
		}
		return dial(ctx, network, endpoint)
	}
	c, err := Dial(ctx, options)
	t.Cleanup(func() {
		finish()
		_ = peer.Close()
		_ = held.Close()
		if c != nil {
			_ = c.Close()
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	called := make(chan error, 1)
	go func() {
		_, err := c.MgrCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"mutation"}`)})
		called <- err
	}()
	clienttest.AwaitCleanup(t, ctx, started)
	first, second := make(chan error, 1), make(chan error, 1)
	go func() { first <- c.Close() }()
	clienttest.AwaitCleanup(t, ctx, held.Closing)
	go func() { second <- c.Close() }()
	returned := make(map[<-chan error]bool)
	for _, done := range []<-chan error{first, second} {
		synctest.Wait()
		select {
		case err := <-done:
			returned[done] = true
			t.Error("Close returned before handshake cancellation callback cleanup", err)
		default:
		}
	}
	finish()
	for _, done := range []<-chan error{first, second} {
		if returned[done] {
			continue
		}
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal("Close did not finish after handshake cleanup", ctx.Err())
		}
	}
	clienttest.AwaitCleanup(t, ctx, held.Cleaned)
	select {
	case err := <-called:
		var unknown *messenger.OutcomeUnknownError
		if !errors.Is(err, messenger.ErrClosed) || errors.As(err, &unknown) {
			t.Fatal("unsubmitted mutation lost its known closed outcome", err)
		}
	case <-ctx.Done():
		t.Fatal("Close did not release MGR handshake caller", ctx.Err())
	}
}
