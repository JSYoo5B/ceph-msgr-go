package control_test

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
)

func commandSetup() controltest.ManagerSetup {
	return controltest.ManagerSetup{
		Options: func(t *testing.T) control.Options { return controltest.Options(t, 20, [16]byte{1}) },
		Call: func(ctx context.Context, c *control.Client) error {
			_, err := c.MgrCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"test mutation"}`)})
			return err
		},
		Occupied: func(c *control.Client) int { return len(client.Of(c).Calls) },
	}
}

func TestManagerCommandSetupGate(t *testing.T) { commandSetup().CheckGate(t) }

func TestCloseWaitsForManagerCommandHandshakeCleanup(t *testing.T) {
	synctest.Test(t, commandSetup().CheckShutdown)
}
