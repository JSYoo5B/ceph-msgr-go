package mds

import (
	"context"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
)

func TestDialManagerHandshakeEnd(t *testing.T) {
	for _, name := range []string{"single", "multiple"} {
		t.Run(name, func(t *testing.T) {
			d := dialTestMDS(t, newFakeMDSMon(t), func(o *Options) { o.DialContext = daemontest.WithTCPPeers(o.DialContext) })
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

func TestOpenOSDHandshakeEnd(t *testing.T) {
	d := dialTestMDS(t, newFakeMDSMon(t), func(o *Options) { o.DialContext = daemontest.WithTCPPeers(o.DialContext) })
	daemontest.CheckHandshakeEnd(t, d.Close, func(ctx context.Context, a ceph.Address) error {
		_, err := d.OpenOSD(ctx, osd.Target{ID: 3, Address: a.Endpoint.String()})
		return err
	})
}
