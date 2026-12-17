package control_test

import (
	"context"
	"encoding/json"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"os"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// TestCephNaturalManagerFailoverIntegration stops the active manager and
// checks client recovery through the standby on the two-manager fixture.
//
//scenario:covers CLIENT to MON/MGR
//scenario:covers Daemon-to-daemon
//fixture:isolated stops the active MGR so the standby takes over; cleanup proves only that it rejoins as standby
func TestCephNaturalManagerFailoverIntegration(t *testing.T) {
	c, ctx := fixtureClient(t, 90*time.Second)
	control := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	command := ceph.Command{JSON: []byte(`{"prefix":"pg stat","format":"json"}`)}
	if _, err := c.MgrCommand(ctx, command); err != nil {
		t.Fatal("establish MGR", err)
	}
	client.Of(c).Mu.Lock()
	old, name, id := client.Of(c).Mgr, client.Of(c).MgrMap.Name, client.Of(c).MgrMap.GlobalID
	client.Of(c).Mu.Unlock()
	ticket := client.Of(c).SnapshotAuth().Tickets[ceph.EntityTypeAuth]
	started := time.Now()
	if err := testcluster.ControlDaemon(ctx, control, "stop", "mgr", name); err != nil {
		t.Fatal("stop active MGR process", err)
	}
	defer func() {
		// A cold MGR loads its Python modules before it can send a standby
		// beacon. Allow setup and that load to finish independently of the
		// command's lifetime, while retaining a bounded new-ID readiness check.
		restart, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := testcluster.ControlDaemon(restart, control, "start", "mgr", name); err != nil {
			t.Error("restart stopped fixture MGR", err)
			return
		}
		// Confirm that the replacement process authenticates and rejoins as
		// standby before later fixture tests run. No mgr fail command is used.
		for {
			result, err := c.MonCommand(restart, ceph.Command{JSON: []byte(`{"prefix":"mgr dump","format":"json"}`)})
			if err != nil {
				t.Error("read MGR state after restart", err)
				return
			}
			var state struct {
				Standbys []struct {
					Name string `json:"name"`
					ID   uint64 `json:"gid"`
				} `json:"standbys"`
			}
			if err := json.Unmarshal(result.Data, &state); err != nil {
				t.Error("decode restarted MGR state", err)
				return
			}
			for _, standby := range state.Standbys {
				if standby.Name == name && standby.ID != 0 && standby.ID != id {
					return
				}
			}
			select {
			case <-restart.Done():
				t.Error("restarted MGR did not rejoin as a new standby", restart.Err())
				return
			case <-time.After(100 * time.Millisecond):
			}
		}
	}()
	select {
	case <-old.Done():
	case <-ctx.Done():
		t.Fatal("terminated MGR left the old session open", ctx.Err())
	}
	if _, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status","format":"json"}`)}); err != nil {
		t.Fatal("MON unavailable while waiting for automatic MGR takeover", err)
	}
	// Keep Ceph's default beacon grace. Promotion must be a daemon/monitor
	// decision, observed through the authenticated MgrMap subscription.
	for {
		client.Of(c).Mu.Lock()
		changed := client.Of(c).MgrMap.Available && client.Of(c).MgrMap.GlobalID != id && client.Of(c).MgrMap.Name != name
		signal := client.Of(c).Changed
		client.Of(c).Mu.Unlock()
		if changed {
			break
		}
		select {
		case <-signal:
		case <-ctx.Done():
			t.Fatal("Ceph did not automatically promote standby", ctx.Err())
		}
	}
	result, err := c.MgrCommand(ctx, command)
	if err != nil || !json.Valid(result.Data) {
		t.Fatal("command on automatically promoted MGR", err)
	}
	if !client.Of(c).SnapshotAuth().Tickets[ceph.EntityTypeAuth].Expires.After(ticket.Expires) {
		t.Fatal("client did not renew authentication while waiting for daemon takeover")
	}
	client.Of(c).Mu.Lock()
	fresh, active := client.Of(c).Mgr, client.Of(c).MgrMap.Name
	client.Of(c).Mu.Unlock()
	if fresh == old {
		t.Fatal("terminated MGR session was reused")
	}
	t.Logf("terminated MGR=%s automatically replaced by %s in %s; renewed authentication and MGR command passed", name, active, time.Since(started).Round(time.Millisecond))
}
