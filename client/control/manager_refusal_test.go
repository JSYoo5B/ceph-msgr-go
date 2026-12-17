package control

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/messengertest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// refusingManagerDialer answers the first refusals MGR handshakes with a real
// AUTH_BAD_METHOD (-EACCES), as a stock MGR does for an authorizer sealed under
// a rotating secret it has not fetched yet, and serves later ones normally.
func refusingManagerDialer(t *testing.T, options Options, refusals int32, dials *atomic.Int32) func(context.Context, string, string) (net.Conn, error) {
	dial := options.DialContext
	return func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		if strings.HasSuffix(endpoint, ":3300") {
			return dial(ctx, network, endpoint)
		}
		if dials.Add(1) > refusals {
			return dial(ctx, network, endpoint)
		}
		client, peer := net.Pipe()
		messengertest.PeerUntilDisconnect(t, peer, messengertest.FixtureAuth{}, messengertest.PeerConfig{PeerRole: 16})
		return client, nil
	}
}

func TestManagerRetriesRefusedAuthorizer(t *testing.T) {
	options := mockOptions(t, 20, [16]byte{1})
	var dials atomic.Int32
	options.DialContext = refusingManagerDialer(t, options, 2, &dials)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	started := time.Now()
	result, err := c.MgrCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status"}`)})
	if err != nil || result.Message != "status text" {
		t.Fatal("refused MGR authorizer was not presented again", result, err)
	}
	// Two refusals wait 200 ms and then 400 ms before the third handshake.
	if got := dials.Load(); got != 3 {
		t.Fatal("MGR handshakes", got)
	}
	if elapsed := time.Since(started); elapsed < 600*time.Millisecond {
		t.Fatal("refused MGR handshakes were retried without backoff", elapsed)
	}
}

func TestManagerRefusalEndsWithContext(t *testing.T) {
	options := mockOptions(t, 20, [16]byte{1})
	var dials atomic.Int32
	options.DialContext = refusingManagerDialer(t, options, 1<<30, &dials)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	wait, stop := context.WithTimeout(ctx, 500*time.Millisecond)
	defer stop()
	_, err = c.MgrCommand(wait, ceph.Command{JSON: []byte(`{"prefix":"status"}`)})
	var refused *ceph.AuthenticationError
	var unknown *messenger.OutcomeUnknownError
	if !errors.Is(err, context.DeadlineExceeded) || !errors.As(err, &refused) || refused.Code != -13 || errors.As(err, &unknown) {
		t.Fatal("persistent MGR refusal lost the context end or the refusal", err)
	}
	if got := dials.Load(); got < 2 {
		t.Fatal("refused MGR authorizer was not presented again", got)
	}
	// The MON never rejected this identity, so a refusal by the MGR alone
	// must not become the client's authentication state.
	if state := c.Snapshot(); state.AuthRejection != nil || !state.Monitor.Ready {
		t.Fatal("MGR refusal changed MON admission state", state)
	}
}

// refuse answers one MGR handshake with a real AUTH_BAD_METHOD (-EACCES).
func refuse(t *testing.T) net.Conn {
	client, peer := net.Pipe()
	messengertest.PeerUntilDisconnect(t, peer, messengertest.FixtureAuth{}, messengertest.PeerConfig{PeerRole: 16})
	return client
}

// A snapshot is waited out only when the MGR refused the authorizer at every
// address; any other failure is returned with the refusal at once.
func TestManagerMixedSnapshotFailureIsNotRetried(t *testing.T) {
	options := mockOptions(t, 20, [16]byte{1})
	var refused, dropped atomic.Int32
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		switch {
		case strings.HasSuffix(endpoint, ":3300"):
			client, peer := net.Pipe()
			clienttest.DaemonUntilDisconnect(t, peer, clienttest.Peer{FSID: [16]byte{1}, Release: 20, Role: 1, InitialMaps: func(send func(message.Message) error) error {
				if err := send(message.Message{Type: ceph.MonMapMessage, Front: clienttest.MonMap(20, [16]byte{1})}); err != nil {
					return err
				}
				return send(message.Message{Type: ceph.MgrMapMessage, Front: clienttest.MgrMapAddresses(1, 99, []ceph.Address{
					{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.1:6800")},
					{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.1:6802")},
				})})
			}})
			return client, nil
		case strings.HasSuffix(endpoint, ":6800"):
			refused.Add(1)
			return refuse(t), nil
		default:
			dropped.Add(1)
			client, peer := net.Pipe()
			_ = peer.Close()
			return client, nil
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	started := time.Now()
	_, err = c.MgrCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status"}`)})
	var authErr *ceph.AuthenticationError
	if err == nil || !errors.As(err, &authErr) || errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("mixed MGR snapshot failure", err)
	}
	if refused.Load() != 1 || dropped.Load() != 1 {
		t.Fatal("mixed MGR snapshot was presented again", refused.Load(), dropped.Load())
	}
	if elapsed := time.Since(started); elapsed >= managerRefusalBackoffFloor {
		t.Fatal("mixed MGR snapshot failure was held for backoff", elapsed)
	}
}

// managerRefusalBackoffFloor is the first backoff after a refused snapshot.
const managerRefusalBackoffFloor = 200 * time.Millisecond

// The context can end in the attempt after a refusal, not only during its
// backoff; the setup still returns the refusal with the context's end.
func TestManagerRefusalSurvivesContextEndInNextAttempt(t *testing.T) {
	options := mockOptions(t, 20, [16]byte{1})
	dial := options.DialContext
	var dials atomic.Int32
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		if strings.HasSuffix(endpoint, ":3300") {
			return dial(ctx, network, endpoint)
		}
		if dials.Add(1) == 1 {
			return refuse(t), nil
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	call, stop := context.WithTimeout(ctx, 500*time.Millisecond)
	defer stop()
	_, err = c.MgrCommand(call, ceph.Command{JSON: []byte(`{"prefix":"status"}`)})
	var authErr *ceph.AuthenticationError
	if !errors.Is(err, context.DeadlineExceeded) || !errors.As(err, &authErr) || authErr.Code != -13 {
		t.Fatal("context end in the next MGR attempt lost the refusal", err)
	}
	if got := dials.Load(); got != 2 {
		t.Fatal("MGR handshakes", got)
	}
}
