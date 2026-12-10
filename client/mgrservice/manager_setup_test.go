package mgrservice

import (
	"context"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
)

func managerSetupCall(ctx context.Context, c *control.Client, kind string) error {
	if kind == "service" {
		svc, err := Open(ctx, c, Options{Service: "svc", Daemon: "waiting", DisableBeacon: true})
		if err != nil {
			return err
		}
		return svc.Close(ctx)
	}
	_, err := c.MgrCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"test mutation"}`)})
	return err
}

func TestManagerSetupGateWaitPreservesOwnershipAndKnownOutcome(t *testing.T) {
	for _, kind := range []string{"command", "service"} {
		for _, ending := range []string{"cancel", "client-close"} {
			t.Run(kind+"/"+ending, func(t *testing.T) {
				mgr := &serviceMGR{ack: true}
				c, ctx := dialClient(t, mgr)
				// Keep another setup's admission occupied without starting a
				// handshake. The waiting call must neither dial nor release it.
				client.Of(c).MgrGate <- struct{}{}
				held := true
				defer func() {
					if held {
						<-client.Of(c).MgrGate
					}
				}()
				call, cancel := context.WithCancel(ctx)
				defer cancel()
				result := make(chan error, 1)
				go func() { result <- managerSetupCall(call, c, kind) }()
				clienttest.WaitFor(t, ctx, "MGR call admission", func() bool {
					if kind == "command" {
						return len(client.Of(c).Calls) == 1
					}
					client.Of(c).Mu.Lock()
					defer client.Of(c).Mu.Unlock()
					return registry(client.Of(c)).services.Len() == 1
				})
				want := context.Canceled
				if ending == "client-close" {
					want = messenger.ErrClosed
					if err := c.Close(); err != nil {
						t.Fatal(err)
					}
				} else {
					cancel()
				}
				select {
				case err := <-result:
					var unknown *messenger.OutcomeUnknownError
					if !errors.Is(err, want) || errors.As(err, &unknown) || errors.Is(err, ErrOutcomeUnknown) {
						t.Fatal("gate wait lost known-unsent classification", err)
					}
				case <-ctx.Done():
					t.Fatal("gate wait did not finish", ctx.Err())
				}
				mgr.mu.Lock()
				dials := mgr.connects
				mgr.mu.Unlock()
				client.Of(c).Mu.Lock()
				reserved := registry(client.Of(c)).services.Len()
				client.Of(c).Mu.Unlock()
				if len(client.Of(c).MgrGate) != 1 || len(client.Of(c).Calls) != 0 || reserved != 0 || dials != 0 {
					t.Fatal("gate owner or call capacity changed", len(client.Of(c).MgrGate), len(client.Of(c).Calls), reserved, dials)
				}
				if ending == "cancel" {
					<-client.Of(c).MgrGate
					held = false
					if err := managerSetupCall(ctx, c, kind); err != nil {
						t.Fatal("explicit next call could not reuse setup capacity", err)
					}
					if len(client.Of(c).MgrGate) != 0 {
						t.Fatal("completed setup retained the gate")
					}
				}
			})
		}
	}
}

func TestManagerSetupAfterCloseIsKnownUnsent(t *testing.T) {
	for _, kind := range []string{"command", "service"} {
		t.Run(kind, func(t *testing.T) {
			mgr := &serviceMGR{ack: true}
			c, ctx := dialClient(t, mgr)
			if err := c.Close(); err != nil {
				t.Fatal(err)
			}
			call, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			err := managerSetupCall(call, c, kind)
			var unknown *messenger.OutcomeUnknownError
			if !errors.Is(err, messenger.ErrClosed) || errors.As(err, &unknown) || errors.Is(err, ErrOutcomeUnknown) {
				t.Fatal("closed client admitted MGR setup", err)
			}
			if len(client.Of(c).MgrGate) != 0 {
				t.Fatal("refused setup retained the gate")
			}
			mgr.mu.Lock()
			defer mgr.mu.Unlock()
			if mgr.connects != 0 {
				t.Fatal("closed client dialed the MGR", mgr.connects)
			}
		})
	}
}
