package mgrservice

import (
	"context"
	"net"
	"strings"
	"sync/atomic"
	"testing"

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
			go messengertest.Peer(peer, messengertest.FixtureAuth{}, messengertest.PeerConfig{PeerRole: 16})
			return client, nil
		}
		return serve(ctx, network, endpoint)
	}
	c, ctx := dialWithOptions(t, options)
	svc, err := Open(ctx, c, Options{Service: "svc", Daemon: "refused", DisableBeacon: true})
	if err != nil {
		t.Fatal("refused MGR authorizer was not presented again", err)
	}
	defer svc.Close(ctx)
	if got := refusals.Load(); got != 3 {
		t.Fatal("MGR handshakes", got)
	}
	if opens := peerMGR.messages(ceph.MgrOpenMessage); len(opens) != 1 {
		t.Fatal("MMgrOpen was not sent exactly once", len(opens))
	}
}
