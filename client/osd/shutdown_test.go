package osd

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
)

func TestOSDConcurrentClientCloseWaitsForHandshakeCleanup(t *testing.T) {
	synctest.Test(t, testOSDConcurrentClientCloseWaitsForHandshakeCleanup)
}

func testOSDConcurrentClientCloseWaitsForHandshakeCleanup(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	options := controltest.Options(t, 20, [16]byte{1})
	options.EnableOSD = true
	conn, peer := net.Pipe()
	release := make(chan struct{})
	var releaseOnce sync.Once
	finish := func() { releaseOnce.Do(func() { close(release) }) }
	held := &clienttest.CleanupConn{Detached: true, Conn: conn, Closing: make(chan struct{}), Cleaned: make(chan struct{}), Release: release}
	options.DialContext = func(ctx context.Context, _, endpoint string) (net.Conn, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if endpoint == "192.0.2.1:6804" {
			return held, nil
		}
		client, server := net.Pipe()
		clienttest.DaemonUntilDisconnect(t, server, clienttest.Peer{Role: 1, Release: 20, FSID: [16]byte{1}, Services: ceph.EntityTypeAuth | ceph.EntityTypeMgr | ceph.EntityTypeOSD})
		return client, nil
	}
	var c *control.Client
	t.Cleanup(func() {
		finish()
		_ = peer.Close()
		_ = held.Close()
		if c != nil {
			_ = c.Close()
		}
	})
	var err error
	c, err = control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	// Read the client's banner but never send the peer banner. This barrier
	// proves the OSD handshake reached transport I/O before shutdown starts.
	bannerRead := make(chan error, 1)
	go func() {
		_, err := transport.ReadBanner(peer, transport.Banner{Supported: transport.Revision1 | transport.Compression, Required: transport.Revision1})
		bannerRead <- err
	}()
	type openResult struct {
		handle *Connection
		err    error
	}
	opened := make(chan openResult, 1)
	go func() {
		handle, err := Open(ctx, c, Target{Address: "192.0.2.1:6804"})
		opened <- openResult{handle, err}
	}()
	select {
	case err := <-bannerRead:
		if err != nil {
			t.Fatal("OSD handshake did not reach the banner barrier", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	first, second := make(chan error, 1), make(chan error, 1)
	go func() { first <- c.Close() }()
	clienttest.AwaitCleanup(t, ctx, held.Closing)
	go func() { second <- c.Close() }()
	synctest.Wait()
	returned := make(map[<-chan error]bool)
	for _, done := range []<-chan error{first, second} {
		select {
		case err := <-done:
			returned[done] = true
			t.Error("Client.Close returned before OSD handshake cleanup", err)
		default:
		}
	}
	select {
	case result := <-opened:
		t.Error("osd.Open returned before cancellation cleanup", result.err)
		opened <- result
	default:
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
			t.Fatal("Client.Close did not finish after OSD cleanup", ctx.Err())
		}
	}
	clienttest.AwaitCleanup(t, ctx, held.Cleaned)
	select {
	case result := <-opened:
		var unknown *messenger.OutcomeUnknownError
		if result.handle != nil || !errors.Is(result.err, messenger.ErrClosed) || errors.As(result.err, &unknown) {
			t.Fatal("unsubmitted OSD setup lost its known closed outcome", result.err)
		}
	case <-ctx.Done():
		t.Fatal("Client.Close did not release OSD setup", ctx.Err())
	}
	client.Of(c).Mu.Lock()
	remaining := refOf(c).osdConns().conns.Len()
	client.Of(c).Mu.Unlock()
	if remaining != 0 {
		t.Fatal("failed OSD setup retained a connection slot", remaining)
	}
}
