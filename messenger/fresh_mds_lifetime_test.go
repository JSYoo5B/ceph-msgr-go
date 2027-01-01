package messenger

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/messengertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/peertest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
)

func TestFreshMDSHandshakeCancellationBeforeBanner(t *testing.T) {
	client, peer := net.Pipe()
	defer cleanuptest.Close(peer)
	if err := peer.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	tr, err := testFreshMDS(ctx, client, ceph.Address{Type: 2}, 0, nil, SecureMode, 4096, time.Second, nil)
	if tr != nil || !errors.Is(err, context.Canceled) {
		t.Fatal("canceled setup returned a transport or lost its cause", err)
	}
	var one [1]byte
	if _, err := peer.Read(one[:]); !errors.Is(err, io.EOF) {
		t.Fatal("canceled setup retained its connection", err)
	}
}

func TestFreshMDSHandshakeCancellationAndTimeoutBeforeIdentification(t *testing.T) {
	for _, mode := range []ConnectionMode{CRCMode, SecureMode} {
		for _, timeout := range []bool{false, true} {
			t.Run(fmt.Sprintf("mode%d/timeout%t", mode, timeout), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					auth, fixture, err := freshMDSAuthorizer(cephx.AES256K, mode)
					if err != nil {
						t.Fatal(err)
					}
					client, peer := net.Pipe()
					t.Cleanup(func() { _ = client.Close(); _ = peer.Close() })
					entered := make(chan struct{})
					cfg := freshMDSPeerDefaults()
					cfg.BeforeServerIdent = func(r *transport.Reader, _ *transport.Writer) error {
						close(entered)
						return messengertest.FreshMDSNoTraffic(r)
					}
					peerDone := make(chan error, 1)
					go func() { peerDone <- freshMDSPeer(peer, fixture, mode, cfg) }()
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					duration := time.Second
					finished := make(chan error, 1)
					go func() {
						tr, err := testFreshMDS(ctx, client, ceph.Address{Type: 2}, 0, auth, mode, 4096, duration, nil)
						if tr != nil {
							_ = tr.Conn.Close()
							err = errors.New("unfinished identification returned a transport")
						}
						finished <- err
					}()
					select {
					case <-entered:
					case <-time.After(5 * time.Second):
						t.Fatal("setup did not reach the deterministic identification barrier")
					}
					if !timeout {
						cancel()
					}
					select {
					case err := <-finished:
						if timeout {
							var network net.Error
							if !errors.As(err, &network) || !network.Timeout() {
								t.Fatal("setup deadline lost its transport timeout", err)
							}
						} else if !errors.Is(err, context.Canceled) {
							t.Fatal("setup cancellation lost its context cause", err)
						}
					case <-time.After(5 * time.Second):
						t.Fatal("fresh MDS setup did not stop")
					}
					select {
					case err := <-peerDone:
						if err != nil {
							t.Fatal("canceled setup retried or emitted application traffic", err)
						}
					case <-time.After(5 * time.Second):
						t.Fatal("peer did not observe setup termination")
					}
				})
			})
		}
	}
}

func TestFreshMDSHandshakeDoesNotReuseCookieAcrossAttempts(t *testing.T) {
	var previous uint64
	for range 2 {
		auth, fixture, err := freshMDSAuthorizer(cephx.AES256K, CRCMode)
		if err != nil {
			t.Fatal(err)
		}
		client, peer := net.Pipe()
		cfg := freshMDSPeerDefaults()
		seen := make(chan uint64, 1)
		cfg.ClientIdent = func(_ ceph.Address, _, _, _, cookie uint64) error { seen <- cookie; return nil }
		done := make(chan error, 1)
		go func() { done <- freshMDSPeer(peer, fixture, CRCMode, cfg) }()
		tr, err := testFreshMDS(context.Background(), client, ceph.Address{Type: 2}, 0, auth, CRCMode, 4096, time.Second, nil)
		if err != nil {
			t.Fatal(err)
		}
		_ = tr.Conn.Close()
		cookie := peertest.Receive(t, seen)
		if cookie == 0 || cookie == previous {
			t.Fatal("fresh attempt reused its previous cookie")
		}
		previous = cookie
		if err := peertest.Receive(t, done); err != nil {
			t.Fatal(err)
		}
	}
}
