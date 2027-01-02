package mgrservice

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
)

// Publish both signals before entering the wait. No scheduling or transport
// timing is needed to reproduce the competing ready cases.
func TestMgrServiceConfirmationPrecedesTermination(t *testing.T) {
	for _, end := range []string{"cancel", "disconnect", "both"} {
		t.Run(end, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			svc := newService(&client.Core{}, Options{Service: "svc", Daemon: "d"})
			if err := svc.onMessage(serviceConfigure(0, 3)); err != nil {
				t.Fatal(err)
			}
			ack, err := mgr.MgrClose("svc", "d")
			if err != nil {
				t.Fatal(err)
			}
			if err := svc.onMessage(ack); err != nil {
				t.Fatal(err)
			}
			if end != "disconnect" {
				cancel()
			}
			if end != "cancel" {
				svc.fail(net.ErrClosed)
			}
			if got, err := svc.waitOpen(ctx); got != svc || err != nil {
				t.Fatal("lost Configure", err)
			}
			if end != "cancel" && !errors.Is(svc.Err(), net.ErrClosed) {
				t.Fatal("lost failure after Configure", svc.Err())
			}
			if err := svc.waitCloseAck(ctx); err != nil {
				t.Fatal("lost acknowledgement", err)
			}
		})
	}
}

func TestMgrServiceClosePreservesPublishedResult(t *testing.T) {
	for _, ack := range []bool{true, false} {
		peer := &serviceMGR{ack: ack}
		c, ctx := dialClient(t, peer)
		svc, err := Open(ctx, c, Options{Service: "svc", Daemon: "d", DisableBeacon: true})
		if err != nil {
			t.Fatal(err)
		}
		result := make(chan error, 1)
		go func() { result <- svc.Close(ctx) }()
		if !ack {
			clienttest.WaitFor(t, ctx, "close request", func() bool { return len(peer.messages(ceph.MgrCloseMessage)) == 1 })
			other, err := mgr.MgrClose("svc", "other")
			if err != nil {
				t.Fatal(err)
			}
			if err := svc.onMessage(other); err != nil {
				t.Fatal(err)
			}
			svc.fail(net.ErrClosed)
		}
		first := clienttest.Receive(t, result)
		if ack && first != nil {
			t.Fatal(first)
		}
		if !ack && (!errors.Is(first, ErrCloseUnconfirmed) || !errors.Is(first, net.ErrClosed)) {
			t.Fatal("lost unconfirmed close cause", first)
		}
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		if got := svc.Close(canceled); got != first {
			t.Fatalf("repeated Close: %v, want %v", got, first)
		}
	}
}
