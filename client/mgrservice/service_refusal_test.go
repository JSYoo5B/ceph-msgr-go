package mgrservice

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/messengertest"
)

// A stock MGR refuses an authorizer sealed under a rotating secret it has not
// fetched yet; registration presents it again, as a stock MgrClient's
// messenger does, and the refused attempts send no MMgrOpen.
func TestMgrServiceOpenRetriesRefusedAuthorizer(t *testing.T) {
	peerMGR := &serviceMGR{ack: true}
	options := serviceOptions(t, peerMGR)
	serve := options.DialContext
	var refusals atomic.Int32
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		if strings.HasSuffix(endpoint, ":6800") && refusals.Add(1) <= 2 {
			client, peer := net.Pipe()
			messengertest.PeerUntilDisconnect(t, peer, messengertest.FixtureAuth{}, messengertest.PeerConfig{PeerRole: uint8(ceph.EntityTypeMgr)})
			return client, nil
		}
		return serve(ctx, network, endpoint)
	}
	c, ctx := dialWithOptions(t, options)
	svc, err := Open(ctx, c, Options{Service: "svc", Daemon: "refused", DisableBeacon: true})
	if err != nil {
		t.Fatal("refused MGR authorizer was not presented again", err)
	}
	defer func() { _ = svc.Close(ctx) }()
	if got := refusals.Load(); got != 3 {
		t.Fatal("MGR handshakes", got)
	}
	if opens := peerMGR.messages(ceph.MgrOpenMessage); len(opens) != 1 {
		t.Fatal("MMgrOpen was not sent exactly once", len(opens))
	}
}

// Registration that ends in the attempt after a refusal returns the refusal
// with the context's end and sends no MMgrOpen.
func TestMgrServiceOpenKeepsRefusalAtContextEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		peerMGR := &serviceMGR{ack: true}
		options := serviceOptions(t, peerMGR)
		serve := options.DialContext
		var dials atomic.Int32
		options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
			if !strings.HasSuffix(endpoint, ":6800") {
				return serve(ctx, network, endpoint)
			}
			if dials.Add(1) == 1 {
				client, peer := net.Pipe()
				messengertest.PeerUntilDisconnect(t, peer, messengertest.FixtureAuth{}, messengertest.PeerConfig{PeerRole: uint8(ceph.EntityTypeMgr)})
				return client, nil
			}
			<-ctx.Done()
			return nil, ctx.Err()
		}
		c, ctx := dialWithOptions(t, options)
		call, stop := context.WithTimeout(ctx, 500*time.Millisecond)
		defer stop()
		_, err := Open(call, c, Options{Service: "svc", Daemon: "refused", DisableBeacon: true})
		var refused *ceph.AuthenticationError
		if !errors.Is(err, context.DeadlineExceeded) || !errors.As(err, &refused) || refused.Code != -13 {
			t.Fatal("context end in the next registration attempt lost the refusal", err)
		}
		if got := dials.Load(); got != 2 {
			t.Fatal("MGR handshakes", got)
		}
		if opens := peerMGR.messages(ceph.MgrOpenMessage); len(opens) != 0 {
			t.Fatal("refused registration sent MMgrOpen", len(opens))
		}
	})
}
