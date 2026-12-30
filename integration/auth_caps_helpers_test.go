package integration_test

import (
	"context"
	"encoding/json"
	"maps"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/client/control"
)

// changeCaps sets the capabilities of entity, alternating service and
// capability, and returns once every MON would grant them to a new session.
//
// The old key stays valid, so authentication cannot show the change. `auth get`
// can, if each MON is asked over a session of its own: a MON answers it from the
// key server that it also authenticates with, without asking the leader
// (AuthMonitor::preprocess_command in
// ceph/ceph/blob/v20.2.6/src/mon/AuthMonitor.cc).
func changeCaps(t *testing.T, ctx context.Context, admin *control.Client, entity string, caps ...string) {
	t.Helper()
	adminCommand(t, ctx, admin, map[string]any{"prefix": "auth caps", "entity": entity, "caps": caps})
	want := map[string]string{}
	for i := 0; i < len(caps); i += 2 {
		want[caps[i]] = caps[i+1]
	}
	endpoints := admin.Snapshot().Monitor.Endpoints
	if len(endpoints) == 0 {
		t.Fatal("no MON in the authenticated MonMap")
	}
	for _, endpoint := range endpoints {
		waitCapsAt(t, ctx, endpoint, entity, want)
	}
}

func waitCapsAt(t *testing.T, ctx context.Context, endpoint, entity string, want map[string]string) {
	t.Helper()
	options := integrationOptions(t)
	options.Monitors = []string{endpoint}
	client, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal("MON", endpoint, err)
	}
	defer func() { _ = client.Close() }()
	for deadline := time.Now().Add(10 * time.Second); ; {
		var entries []struct {
			Caps map[string]string `json:"caps"`
		}
		data := adminCommand(t, ctx, client, map[string]any{"prefix": "auth get", "entity": entity, "format": "json"})
		if err := json.Unmarshal(data, &entries); err != nil || len(entries) != 1 {
			t.Fatal("auth get output of MON", endpoint, err)
		}
		if held := client.Snapshot().Monitor.Endpoint; held != endpoint {
			t.Fatalf("the answer about %s came from MON %s, not %s", entity, held, endpoint)
		}
		if maps.Equal(entries[0].Caps, want) {
			return
		}
		if !pollAgain(deadline, 20*time.Millisecond) {
			t.Fatalf("MON %s still has the capabilities %v of %s, want %v", endpoint, entries[0].Caps, entity, want)
		}
	}
}
