package control

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/messengertest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// refusingManagerDialer answers the first refusals MGR handshakes with a real
// AUTH_BAD_METHOD (-EACCES), as a stock MGR does for an authorizer sealed under
// a rotating secret it has not fetched yet, and serves later ones normally.
func refusingManagerDialer(options Options, refusals int32, dials *atomic.Int32) func(context.Context, string, string) (net.Conn, error) {
	dial := options.DialContext
	return func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		if strings.HasSuffix(endpoint, ":3300") {
			return dial(ctx, network, endpoint)
		}
		if dials.Add(1) > refusals {
			return dial(ctx, network, endpoint)
		}
		client, peer := net.Pipe()
		go messengertest.Peer(peer, messengertest.FixtureAuth{}, messengertest.PeerConfig{PeerRole: 16})
		return client, nil
	}
}

func TestManagerRetriesRefusedAuthorizer(t *testing.T) {
	options := mockOptions(t, 20, [16]byte{1})
	var dials atomic.Int32
	options.DialContext = refusingManagerDialer(options, 2, &dials)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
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
	options.DialContext = refusingManagerDialer(options, 1<<30, &dials)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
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
