package osd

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
			d := dialTestOSDDaemon(t, newFakeOSDMon(t, "3", "3"), "3")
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

func TestDialHeartbeatHandshakeEnd(t *testing.T) {
	d := dialTestOSDDaemon(t, newFakeOSDMon(t, "3", "3"), "3")
	daemontest.CheckHandshakeEnd(t, d.Close, func(ctx context.Context, a ceph.Address) error {
		_, err := d.DialHeartbeat(ctx, HeartbeatBack, 7, a, testOSDPublic)
		return err
	})
}
