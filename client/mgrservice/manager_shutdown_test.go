package mgrservice

import (
	"context"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
)

func TestCloseWaitsForManagerHandshakeConnectionCleanup(t *testing.T) {
	for _, kind := range []string{"command", "service"} {
		t.Run(kind, func(t *testing.T) {
			options := mockOptions(t, 20, [16]byte{1})
			options.EnableMgrService = true
			dial := options.DialContext
			conn, peer := net.Pipe()
			release := make(chan struct{})
			var releaseOnce sync.Once
			finishCleanup := func() { releaseOnce.Do(func() { close(release) }) }
			held := &clienttest.CleanupConn{Conn: conn, Closing: make(chan struct{}), Cleaned: make(chan struct{}), Release: release}
			started := make(chan struct{})
			options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
				if strings.HasSuffix(endpoint, ":6800") {
					close(started)
					return held, nil
				}
				return dial(ctx, network, endpoint)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			c, err := control.Dial(ctx, options)
			t.Cleanup(func() {
				finishCleanup()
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
				called <- managerSetupCall(ctx, c, kind)
			}()
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			closed := make(chan error, 1)
			go func() { closed <- c.Close() }()
			select {
			case <-held.Closing:
			case <-ctx.Done():
				t.Fatal("Close did not cancel MGR handshake I/O", ctx.Err())
			}
			select {
			case err := <-closed:
				t.Fatal("Close returned before MGR handshake connection cleanup", err)
			case <-time.After(20 * time.Millisecond):
			}
			finishCleanup()
			select {
			case err := <-closed:
				if err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal("Close did not finish after handshake cleanup", ctx.Err())
			}
			select {
			case <-held.Cleaned:
			default:
				t.Fatal("connection cleanup outlived Close")
			}
			select {
			case err := <-called:
				want := messenger.ErrClosed
				if kind == "service" {
					// Service setup preserves the canceled handshake error;
					// command setup rechecks the closed client before returning.
					want = context.Canceled
				}
				var unknown *messenger.OutcomeUnknownError
				if !errors.Is(err, want) || errors.As(err, &unknown) || errors.Is(err, ErrOutcomeUnknown) {
					t.Fatal("unsubmitted MGR call lost its known closed outcome", err)
				}
			case <-ctx.Done():
				t.Fatal("Close did not release MGR setup caller", ctx.Err())
			}
		})
	}
}
