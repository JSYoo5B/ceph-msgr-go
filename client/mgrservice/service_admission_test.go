package mgrservice

import (
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
)

// The setup admission of dialService ends when the dial returns, and the
// handle's workers are admitted afterwards. These tests drive the two steps of
// Open separately, so Client.Close runs exactly between them without
// a sleep or a hook in the product.
func dialedMgrService(t *testing.T, mgr *serviceMGR, daemon string) (*control.Client, *Service) {
	t.Helper()
	c, ctx := dialClient(t, mgr)
	svc := newService(client.Of(c), Options{Service: "svc", Daemon: daemon, DisableBeacon: true})
	if err := reserveService(client.Of(c), svc); err != nil {
		t.Fatal(err)
	}
	if err := dialService(ctx, client.Of(c), svc); err != nil {
		t.Fatal(err)
	}
	if len(client.Of(c).MgrGate) != 0 {
		t.Fatal("a returned dial kept its setup admission")
	}
	return c, svc
}

func reservedMgrServices(c *control.Client) int {
	client.Of(c).Mu.Lock()
	defer client.Of(c).Mu.Unlock()
	return registry(client.Of(c)).services.Len()
}

//spec:unit MGR service registration
func TestMgrServiceWorkersAreNotAdmittedAfterClose(t *testing.T) {
	peerMGR := &serviceMGR{ack: true}
	c, svc := dialedMgrService(t, peerMGR, "shutdown-wins")
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	err := startServiceWorkers(client.Of(c), svc)
	if !errors.Is(err, messenger.ErrClosed) || errors.As(err, new(*messenger.OutcomeUnknownError)) {
		t.Fatal("workers were admitted after Close returned, or the refusal is not a known local close:", err)
	}
	select {
	case <-svc.Done():
	default:
		t.Fatal("the refused handle is not terminal")
	}
	if got := svc.Err(); !errors.Is(got, messenger.ErrClosed) {
		t.Fatal("terminal cause of the refused handle:", got)
	}
	if n := reservedMgrServices(c); n != 0 {
		t.Fatal("the refused open kept its reserved identity:", n)
	}
	if opens := peerMGR.messages(ceph.MgrOpenMessage); len(opens) != 0 {
		t.Fatal("a registration reached the MGR:", len(opens))
	}
}

//spec:unit MGR service registration
func TestMgrServiceWorkersAdmittedBeforeCloseEndWithIt(t *testing.T) {
	peerMGR := &serviceMGR{ack: true}
	c, svc := dialedMgrService(t, peerMGR, "admission-wins")
	if err := startServiceWorkers(client.Of(c), svc); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	// Close returned, so the client's worker group is empty: a second wait
	// must not block on a worker that was admitted above.
	client.Of(c).WG.Wait()
	select {
	case <-svc.Done():
	default:
		t.Fatal("Close returned before the admitted handle ended")
	}
	if got := svc.Err(); !errors.Is(got, messenger.ErrClosed) {
		t.Fatal("terminal cause of the handle:", got)
	}
	if n := reservedMgrServices(c); n != 0 {
		t.Fatal("the closed client kept a reserved identity:", n)
	}
	if opens := peerMGR.messages(ceph.MgrOpenMessage); len(opens) != 0 {
		t.Fatal("a registration reached the MGR:", len(opens))
	}
}
