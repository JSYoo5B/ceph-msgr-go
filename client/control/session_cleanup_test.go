package control

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"testing/synctest"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
)

func cleanupClient(t *testing.T, mgr, malformed bool) (*Client, context.Context, *clienttest.CleanupConn, func(), *atomic.Uint32) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	t.Cleanup(cancel)
	options := mockOptions(t, 20, [16]byte{1})
	release := make(chan struct{})
	var releaseOnce sync.Once
	finish := func() { releaseOnce.Do(func() { close(release) }) }
	var wrapped atomic.Bool
	connections := make(chan *clienttest.CleanupConn, 1)
	commands := new(atomic.Uint32)
	options.DialContext = func(ctx context.Context, _, endpoint string) (net.Conn, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		conn, peer := net.Pipe()
		role, id := uint8(1), uint64(0)
		targetMgr := strings.HasSuffix(endpoint, ":6800")
		if targetMgr {
			role, id = 16, 99
		}
		cfg := clienttest.Peer{Role: role, ID: id,
			Command: func(message.Message) { commands.Add(1) },
			Reply: func(m *message.Message) {
				if malformed {
					m.Front = m.Front[:len(m.Front)-1]
				}
			},
		}
		if role == 1 {
			cfg.FSID, cfg.Release = [16]byte{1}, 20
		}
		clienttest.DaemonUntilDisconnect(t, peer, cfg)
		if targetMgr == mgr && wrapped.CompareAndSwap(false, true) {
			held := &clienttest.CleanupConn{Conn: conn, Closing: make(chan struct{}), Cleaned: make(chan struct{}), Release: release}
			connections <- held
			return held, nil
		}
		return conn, nil
	}
	c, err := Dial(ctx, options)
	t.Cleanup(func() {
		finish()
		if c != nil {
			_ = c.Close()
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if mgr {
		if err := c.WaitMgrReady(ctx); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case held := <-connections:
		return c, ctx, held, finish, commands
	case <-ctx.Done():
		t.Fatal("target connection was not established", ctx.Err())
		return nil, nil, nil, nil, nil
	}
}

func TestConcurrentCloseWaitsForEstablishedConnectionCleanup(t *testing.T) {
	for _, mgr := range []bool{false, true} {
		name := "MON"
		if mgr {
			name = "MGR"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, ctx, held, finish, _ := cleanupClient(t, mgr, false)
				first, second := make(chan error, 1), make(chan error, 1)
				go func() { first <- c.Close() }()
				clienttest.AwaitCleanup(t, ctx, held.Closing)
				go func() { second <- c.Close() }()
				secondReturned := false
				synctest.Wait()
				select {
				case err := <-second:
					secondReturned = true
					t.Error("concurrent Close returned before connection cleanup", err)
				default:
				}
				finish()
				for _, done := range []<-chan error{first, second} {
					if secondReturned && done == second {
						continue
					}
					select {
					case err := <-done:
						if err != nil {
							t.Fatal(err)
						}
					case <-ctx.Done():
						t.Fatal("Close did not finish after cleanup", ctx.Err())
					}
				}
				clienttest.AwaitCleanup(t, ctx, held.Cleaned)
			})
		})
	}
}

func TestCloseWaitsForMalformedReplyConnectionCleanup(t *testing.T) {
	for _, mgr := range []bool{false, true} {
		name := "MON"
		if mgr {
			name = "MGR"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, ctx, held, finish, commands := cleanupClient(t, mgr, true)
				call := c.MonCommand
				if mgr {
					call = c.MgrCommand
				}
				input := []byte{0, 255, 1, 0}
				type commandResult struct {
					result ceph.Result
					err    error
				}
				called := make(chan commandResult, 1)
				go func() {
					result, err := call(ctx, ceph.Command{JSON: []byte(`{"prefix":"mutation"}`), Input: input})
					called <- commandResult{result, err}
				}()
				// The application caller owns Fail here, after decoding a complete
				// malformed response. Workers can exit while its Close is blocked.
				clienttest.AwaitCleanup(t, ctx, held.Closing)
				closed := make(chan error, 1)
				go func() { closed <- c.Close() }()
				closeReturned := false
				synctest.Wait()
				select {
				case err := <-closed:
					closeReturned = true
					t.Error("Close returned before malformed response connection cleanup", err)
				default:
				}
				finish()
				if !closeReturned {
					select {
					case err := <-closed:
						if err != nil {
							t.Fatal(err)
						}
					case <-ctx.Done():
						t.Fatal("Close did not finish after response cleanup", ctx.Err())
					}
				}
				clienttest.AwaitCleanup(t, ctx, held.Cleaned)
				select {
				case result := <-called:
					var unknown *messenger.OutcomeUnknownError
					if !errors.As(result.err, &unknown) || !errors.Is(result.err, message.ErrFrame) || !errors.Is(result.err, io.ErrUnexpectedEOF) || !bytes.Equal(result.result.Data, input) || commands.Load() != 1 {
						t.Fatal("malformed mutation lost its output or uncertain outcome, or was replayed", result.result, result.err, commands.Load())
					}
				case <-ctx.Done():
					t.Fatal("mutation caller remained after cleanup", ctx.Err())
				}
			})
		})
	}
}
