package mgr

import (
	"context"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
)

func TestDialManagerHandshakeEnd(t *testing.T) {
	for _, name := range []string{"single", "multiple"} {
		t.Run(name, func(t *testing.T) {
			o := mgrOptions(daemontest.NewFakeMon(t))
			o.DialContext = daemontest.WithTCPPeers(o.DialContext)
			d, err := Dial(daemontest.Bounded(t), o)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = d.Close() })
			daemontest.CheckHandshakeEnd(t, d.Close, func(ctx context.Context, a ceph.Address) error {
				addresses := []ceph.Address{a}
				if name == "multiple" {
					addresses = append(addresses, ceph.Address{Type: 2, Nonce: 1, Endpoint: a.Endpoint})
				}
				_, err := d.DialManager(ctx, presence.ManagerDial{GlobalID: 123, Addresses: addresses})
				return err
			})
		})
	}
}
