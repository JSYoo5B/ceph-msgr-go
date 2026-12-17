package control

import (
	"bytes"
	"context"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"net"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
)

func TestLearnedMonitorRecoveryPreservesWireAddress(t *testing.T) {
	for _, test := range []struct {
		name      string
		endpoint  string
		scope     uint32
		flow      uint32
		staleFlow bool
	}{
		{name: "scope", scope: 3},
		{name: "flow", flow: 0x12345678},
		{name: "scope_and_flow", scope: 3, flow: 0x12345678},
		{name: "same_endpoint_distinct_flow", flow: 0x12345678, staleFlow: true},
		{name: "mapped_ipv6_scope_and_flow", endpoint: "[::ffff:192.0.2.1]:3300", scope: 3, flow: 0x12345678},
	} {
		t.Run(test.name, func(t *testing.T) {
			// Transport routing and wire identity are separate: a custom dialer
			// avoids depending on the test host's interface names or scope IDs.
			endpoint := test.endpoint
			if endpoint == "" {
				endpoint = "[fe80::1]:3300"
			}
			address := ceph.Address{Type: 2, Nonce: 7, Endpoint: netip.MustParseAddrPort(endpoint), ScopeID: test.scope, FlowInfo: test.flow}
			learned := []ceph.Address{address}
			if test.staleFlow {
				stale := address
				stale.FlowInfo--
				learned = append([]ceph.Address{stale}, learned...)
			}
			fsid := [16]byte{1}
			options := mockOptions(t, 20, fsid)
			identified := make(chan ceph.Address, len(learned))
			var seedDials, learnedDials atomic.Int32
			options.DialContext = func(ctx context.Context, _, endpoint string) (net.Conn, error) {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				cfg := clienttest.Peer{FSID: fsid, Release: 20, Role: 1, MonMap: clienttest.MonMapAddresses(20, fsid, learned)}
				if endpoint == options.Monitors[0] {
					if seedDials.Add(1) > 1 {
						return nil, errors.New("bootstrap monitor unavailable")
					}
				} else if endpoint == connect.DialAddress(address) {
					learnedDials.Add(1)
					cfg.Addresses = []ceph.Address{address}
					cfg.Ident = func(target ceph.Address) {
						select {
						case identified <- target:
						default:
						}
					}
				} else {
					return nil, errors.New("unexpected monitor endpoint")
				}
				client, peer := net.Pipe()
				clienttest.DaemonUntilDisconnect(t, peer, cfg)
				return client, nil
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			c, err := Dial(ctx, options)
			if err != nil {
				t.Fatal(err)
			}
			defer cleanuptest.Close(c)
			c.core.Mu.Lock()
			old := c.core.Mon
			c.core.Mu.Unlock()
			old.Fail(errors.New("bootstrap monitor disconnected"))
			for _, expected := range learned {
				select {
				case target := <-identified:
					if target != expected {
						t.Fatalf("CLIENT_IDENT lost learned wire identity: got %+v, want %+v", target, expected)
					}
				case <-ctx.Done():
					t.Fatal("learned monitor identity was not attempted", ctx.Err())
				}
			}
			if err := c.WaitMonReady(ctx); err != nil {
				t.Fatal("learned monitor identification did not complete", err)
			}
			payload := []byte{0, 255, '\r', '\n'}
			result, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status"}`), Input: payload})
			if err != nil || !bytes.Equal(result.Data, payload) {
				t.Fatal("recovered monitor did not preserve command output", result, err)
			}
			if seedDials.Load() != 2 || learnedDials.Load() != int32(len(learned)) {
				t.Fatal("recovery did not retain distinct learned identities", seedDials.Load(), learnedDials.Load())
			}
		})
	}
}
