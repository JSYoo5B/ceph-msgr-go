package integration_test

import (
	"context"
	"encoding/json"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"slices"
	"strings"
	"testing"
	"time"
)

type pinnedMonitorClient struct {
	*control.Client
	Seed   string
	Leader bool
}

// Leader-election cases deliberately allow a registered request to outlive
// the ordinary 10 s retired-MON drain window. This existing caller option also
// bounds endpoint setup; it changes no product default or ticket lifetime.
const leaderStopMONDrainBudget = 60 * time.Second

func leaderStopMonitorOptions(options *control.Options) {
	options.ConnectTimeout = leaderStopMONDrainBudget
}

func assertLeaderStopClientIdentity(t *testing.T, c *control.Client, before control.State, phase string) {
	t.Helper()
	after := c.Snapshot()
	t.Logf("%s: client GID %d -> %d, MON endpoint %s -> %s, ready=%t, AUTH expiry=%s, OSD expiry=%s, rejection=%v",
		phase, before.GlobalID, after.GlobalID, before.Monitor.Endpoint, after.Monitor.Endpoint, after.Monitor.Ready,
		after.AuthTicket.Expires.UTC().Format(time.RFC3339Nano), after.OSDTicket.Expires.UTC().Format(time.RFC3339Nano), after.AuthRejection)
	if before.GlobalID == 0 || after.GlobalID != before.GlobalID || after.FSID != before.FSID || after.AuthRejection != nil {
		t.Fatal("leader-election subject lost its original authenticated identity", phase)
	}
}

// pinnedMonitorClients dials one client per monitor seed, each seeded only
// with that monitor, and marks the quorum leader. It skips with fewer than
// two monitors. Clients close with the test.
func pinnedMonitorClients(t *testing.T, ctx context.Context, admin *control.Client, configure ...func(*control.Options)) []pinnedMonitorClient {
	t.Helper()
	status := fixtureQuorum(t, ctx, admin, true)
	var leaderAddr string
	for _, m := range status.Map.Mons {
		for _, a := range m.Addrs.Vec {
			if m.Name == status.Leader && a.Type == "v2" {
				leaderAddr = a.Addr
			}
		}
	}
	seeds := integrationOptions(t).Monitors
	if len(seeds) < 2 || leaderAddr == "" {
		t.Fatal("needs at least two monitors and a known leader address")
	}
	var clients []pinnedMonitorClient
	for _, seed := range seeds {
		options := integrationOptions(t)
		options.Monitors = []string{seed}
		options.EnableOSD = true
		if isReplicatedPGFixtureProfile() {
			options.OSDProfile = replicatedPGFixtureOSDProfile(t)
		}
		for _, apply := range configure {
			apply(&options)
		}
		c, err := control.Dial(ctx, options)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		clients = append(clients, pinnedMonitorClient{c, seed, strings.Contains(c.Snapshot().Monitor.Endpoint, leaderAddr)})
	}
	return clients
}

type quorumStatus struct {
	Leader string   `json:"quorum_leader_name"`
	Names  []string `json:"quorum_names"`
	Map    struct {
		Mons []struct {
			Name  string `json:"name"`
			Addrs struct {
				Vec []struct{ Type, Addr string } `json:"addrvec"`
			} `json:"public_addrs"`
		} `json:"mons"`
	} `json:"monmap"`
}

func decodeQuorum(t *testing.T, raw []byte) quorumStatus {
	t.Helper()
	var s quorumStatus
	if err := json.Unmarshal(raw, &s); err != nil {
		t.Fatal("decode quorum status", err)
	}
	return s
}

func fixtureQuorum(t *testing.T, ctx context.Context, client *control.Client, full bool) quorumStatus {
	t.Helper()
	result, err := client.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"quorum_status","format":"json"}`)})
	if err != nil {
		t.Fatal("quorum status", err)
	}
	s := decodeQuorum(t, result.Data)
	if s.Leader == "" || len(s.Map.Mons) != 3 || !slices.Contains(s.Names, s.Leader) {
		t.Fatal("invalid fixture quorum", s)
	}
	if full {
		for _, mon := range s.Map.Mons {
			if !slices.Contains(s.Names, mon.Name) {
				t.Fatal("incomplete fixture quorum", s.Names, mon.Name)
			}
		}
	}
	return s
}
