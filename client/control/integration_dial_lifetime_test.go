package control_test

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"testing"
	"time"
)

// TestCephDialContextLifetimeIntegration checks against stock MON and MGR
// daemons that the context of Dial bounds setup only and a call's context only
// that call (SPEC "Go API requirements"). The Dial context is canceled as soon
// as Dial returns; the admitted MON session must stay the client's and answer.
// The MGR session a call opens must outlive that call's context and serve the
// next call without a new connection. A local loss of the MON session must
// then be recovered by the client's own worker and the recovered session must
// answer. The synthetic counterpart, which also checks that no context
// deadline reaches a socket, is TestDialAndCallContextsDoNotOwnSharedConnections.
//
// Not shown: a daemon-side fault (the loss is local), and any mutation.
//
//scenario:covers CLIENT to MON/MGR
//fixture:shareable reads MON status and MGR pg stat only and ends only its own client's MON session locally
func TestCephDialContextLifetimeIntegration(t *testing.T) {
	options := controltest.NativeOptions(t)
	setup, cancelSetup := context.WithTimeout(context.Background(), 30*time.Second)
	c, err := control.Dial(setup, options)
	cancelSetup()
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	status := ceph.Command{JSON: []byte(`{"prefix":"status","format":"json"}`)}
	stat := ceph.Command{JSON: []byte(`{"prefix":"pg stat","format":"json"}`)}
	client.Of(c).Mu.Lock()
	mon := client.Of(c).Mon
	client.Of(c).Mu.Unlock()
	if result, err := c.MonCommand(ctx, status); err != nil || !json.Valid(result.Data) {
		t.Fatal("MON status after the Dial context ended", err)
	}
	client.Of(c).Mu.Lock()
	current := client.Of(c).Mon
	client.Of(c).Mu.Unlock()
	if current != mon || mon.Err() != nil {
		t.Fatal("canceling the Dial context ended or replaced the admitted MON session", mon.Err())
	}

	opening, cancelOpening := context.WithTimeout(ctx, 30*time.Second)
	result, err := c.MgrCommand(opening, stat)
	cancelOpening()
	if err != nil || !json.Valid(result.Data) {
		t.Fatal("MGR pg stat", err)
	}
	client.Of(c).Mu.Lock()
	mgr := client.Of(c).Mgr
	client.Of(c).Mu.Unlock()
	if result, err := c.MgrCommand(ctx, stat); err != nil || !json.Valid(result.Data) {
		t.Fatal("MGR pg stat after the opening call's context ended", err)
	}
	client.Of(c).Mu.Lock()
	reused := client.Of(c).Mgr
	client.Of(c).Mu.Unlock()
	if mgr == nil || reused != mgr || mgr.Err() != nil {
		t.Fatal("canceling the opening call's context ended or replaced the shared MGR session")
	}

	mon.Fail(errors.New("test: injected local MON connection loss"))
	for {
		client.Of(c).Mu.Lock()
		recovered := client.Of(c).Mon != mon && client.Of(c).MonReady
		changed := client.Of(c).Changed
		client.Of(c).Mu.Unlock()
		if recovered {
			break
		}
		select {
		case <-changed:
		case <-ctx.Done():
			t.Fatal("MON recovery after the Dial context ended", ctx.Err())
		}
	}
	if result, err := c.MonCommand(ctx, status); err != nil || !json.Valid(result.Data) {
		t.Fatal("MON status on the recovered session", err)
	}
	t.Logf("dial-context-ended mon-session-kept=true mgr-session-reused=true mon-recovered=true")
}
