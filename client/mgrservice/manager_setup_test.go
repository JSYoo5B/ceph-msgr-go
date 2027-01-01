package mgrservice

import (
	"context"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
)

func serviceSetup() controltest.ManagerSetup {
	return controltest.ManagerSetup{
		Options: func(t *testing.T) control.Options { return serviceOptions(t, &serviceMGR{ack: true}) },
		Call: func(ctx context.Context, c *control.Client) error {
			svc, err := Open(ctx, c, Options{Service: "svc", Daemon: "waiting", DisableBeacon: true})
			if err != nil {
				return err
			}
			return svc.Close(ctx)
		},
		Occupied: func(c *control.Client) int {
			core := client.Of(c)
			core.Mu.Lock()
			defer core.Mu.Unlock()
			return registry(core).services.Len()
		},
	}
}

func TestServiceSetupGate(t *testing.T) { serviceSetup().CheckGate(t) }
