package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

func testMappedAddressLifecycle(t *testing.T) {
	if os.Getenv("CEPH_MSGR_CONTROL_DIR") == "" || os.Getenv("CEPH_MSGR_TEST_MAPPED_IPV6") != "1" || os.Getenv("CEPH_MSGR_TEST_PROXY") != "" {
		t.Skip("requires the container-local mapped Ceph fixture")
	}
	if os.Getenv("CEPH_MSGR_TEST_MGR_COUNT") != "2" {
		t.Fatal("mapped lifecycle requires the two-MGR fixture")
	}
	fsid := os.Getenv("CEPH_MSGR_FSID")
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	options := integrationOptions(t)
	options.Monitors = []string{"v2:" + testcluster.PeerEndpoint("mon.a") + "/0"}
	options.DialContext = nil
	if err := options.ExpectedFSID.UnmarshalText([]byte(fsid)); err != nil {
		t.Fatal(err)
	}
	options.ConnectTimeout = 5 * time.Second
	options.KeepaliveInterval, options.KeepaliveTimeout = 200*time.Millisecond, 2*time.Second
	seedFault := installSeedPathFault(&options)
	c, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal("mapped lifecycle authentication", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	for _, target := range []struct {
		call   func(context.Context, ceph.Command) (ceph.Result, error)
		prefix string
	}{{c.MonCommand, "status"}, {c.MgrCommand, "pg stat"}} {
		command, _ := json.Marshal(map[string]string{"prefix": target.prefix, "format": "json"})
		result, err := target.call(ctx, ceph.Command{JSON: command})
		if err != nil || result.Code != 0 || !json.Valid(result.Data) {
			t.Fatalf("initial mapped %s: code=%d dataBytes=%d err=%v", target.prefix, result.Code, len(result.Data), err)
		}
	}
	initial := c.Snapshot()
	if initial.GlobalID == 0 || !initial.Monitor.Ready || !initial.Manager.Ready || !initial.Manager.Available {
		t.Fatal("mapped lifecycle did not establish MON/MGR sessions", initial)
	}
	checkMapped := func(stage string, state control.State) {
		t.Helper()
		if state.Closed || state.FSID.String() != fsid || state.GlobalID != initial.GlobalID || state.AuthRejection != nil || state.Monitor.MapEpoch == 0 || state.Monitor.MinimumRelease < 20 || state.Manager.MapEpoch == 0 {
			t.Fatal(stage, "lost authenticated cluster/client identity", state)
		}
		mappedOracleEndpoints(t, stage+" MON", state.Monitor.Endpoints, "mon.a", "mon.b", "mon.c")
		if state.Manager.Available {
			if state.Manager.Name != "a" && state.Manager.Name != "b" || state.Manager.GlobalID == 0 {
				t.Fatal(stage, "unexpected active MGR identity", state)
			}
			mappedOracleEndpoints(t, stage+" MGR", state.Manager.Endpoints, "mgr."+state.Manager.Name)
		}
	}
	checkMapped("initial", initial)
	previous := initial
	for cycle := 1; cycle <= 2; cycle++ {
		deadline := previous.AuthTicket.Expires
		if previous.MgrTicket.Expires.Before(deadline) {
			deadline = previous.MgrTicket.Expires
		}
		renew, stop := context.WithDeadline(ctx, deadline)
		state := waitClientState(t, c, renew, func(s control.State) bool {
			checkMapped("renewal", s)
			return s.Monitor.Ready && s.Manager.Ready && s.Manager.Available && s.AuthTicket.Expires.After(previous.AuthTicket.Expires) && s.MgrTicket.Expires.After(previous.MgrTicket.Expires)
		})
		stop()
		if !time.Now().Before(deadline) {
			t.Fatal("mapped ticket renewal completed after prior expiry", state)
		}
		t.Logf("mapped renewal cycle=%d client-id=%d AUTH expiry=%s MGR expiry=%s", cycle, state.GlobalID, state.AuthTicket.Expires.Format(time.RFC3339Nano), state.MgrTicket.Expires.Format(time.RFC3339Nano))
		previous = state
	}
	// The only configured seed is MON a. Its local TCP path stays unavailable
	// through Close, so b/c must be an authenticated learned AF_INET6 target.
	_, role, err := testcluster.SplitPeer(previous.Monitor.Endpoint)
	if err != nil || role != "mon.a" {
		t.Fatal("mapped learned-path oracle did not begin on the sole seed", previous.Monitor.Endpoint, err)
	}
	// Keep Ceph daemons and quorum running: this isolates client learned-peer
	// recovery from native daemon proof/ticket expiry under the fixture's 12s TTL.
	seedFault.cleanupAfterClientClose(t, c)
	t.Logf("inject mapped client TCP path fault only; sole MON-a seed blocked until client Close; Ceph daemons/quorum remain running; client-id=%d", previous.GlobalID)
	if err := seedFault.interrupt(); err != nil {
		t.Fatal("inject mapped client MON TCP connection loss", err)
	}
	recovered := waitClientState(t, c, ctx, func(s control.State) bool {
		checkMapped("learned MON recovery", s)
		_, peerRole, err := testcluster.SplitPeer(s.Monitor.Endpoint)
		return s.Monitor.Ready && err == nil && (peerRole == "mon.b" || peerRole == "mon.c")
	})
	if err := fixtureRecoveryRead(ctx, c, false); err != nil {
		t.Fatal("status through learned mapped MON while sole seed path blocked", err)
	}
	t.Logf("mapped unavailable client seed path %q -> learned peer %q; client-id=%d", previous.Monitor.Endpoint, recovered.Monitor.Endpoint, recovered.GlobalID)
	if err := c.WaitMgrReady(ctx); err != nil {
		t.Fatal("prepare mapped MGR before takeover", err)
	}
	beforeTakeover := c.Snapshot()
	checkMapped("before MGR takeover", beforeTakeover)
	observerOptions := options
	observerOptions.Monitors = strings.Split(os.Getenv("CEPH_MSGR_MONITORS"), ",")
	observerOptions.DialContext = nil // Independent default dialer has no client fault.
	observer, err := control.Dial(ctx, observerOptions)
	if err != nil {
		t.Fatal("independent mapped observer authentication", err)
	}
	t.Cleanup(func() { _ = observer.Close() })
	if id := observer.Snapshot().GlobalID; id == 0 || id == initial.GlobalID {
		t.Fatal("mapped observer did not acquire an independent global ID", id)
	}
	encoded, _ := json.Marshal(map[string]string{"prefix": "mgr fail", "who": beforeTakeover.Manager.Name})
	// Submit this mutation exactly once; never retry an uncertain outcome.
	result, err := observer.MonCommand(ctx, ceph.Command{JSON: encoded})
	if err != nil || result.Code != 0 {
		t.Fatal("once-only mapped MGR fail", result.Code, err)
	}
	replacement := waitClientState(t, c, ctx, func(s control.State) bool {
		checkMapped("MGR takeover", s)
		return s.Monitor.Ready && s.Manager.Available && s.Manager.MapEpoch > beforeTakeover.Manager.MapEpoch && s.Manager.GlobalID != beforeTakeover.Manager.GlobalID && s.Manager.Name != beforeTakeover.Manager.Name
	})
	if replacement.Manager.Ready {
		t.Fatal("advertised mapped replacement MGR was connected before lazy setup", replacement)
	}
	result, err = observer.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"mgr dump","format":"json"}`)})
	var server struct {
		Epoch     uint32 `json:"epoch"`
		GlobalID  uint64 `json:"active_gid"`
		Name      string `json:"active_name"`
		Available bool   `json:"available"`
	}
	if err != nil || result.Code != 0 || json.Unmarshal(result.Data, &server) != nil || !server.Available || server.Epoch <= beforeTakeover.Manager.MapEpoch || server.GlobalID == 0 || server.GlobalID == beforeTakeover.Manager.GlobalID || server.Name == beforeTakeover.Manager.Name {
		t.Fatal("independent mapped MgrMap query did not confirm takeover", result.Code, err, server)
	}
	replacement = waitClientState(t, c, ctx, func(s control.State) bool {
		checkMapped("confirmed MGR takeover", s)
		return s.Monitor.Ready && s.Manager.Available && s.Manager.MapEpoch >= server.Epoch && s.Manager.GlobalID == server.GlobalID && s.Manager.Name == server.Name
	})
	if replacement.Manager.Ready {
		t.Fatal("local map observation opened the lazy mapped MGR session", replacement)
	}
	if err := c.WaitMgrReady(ctx); err != nil {
		t.Fatal("prepare replacement mapped MGR", err)
	}
	for _, mgr := range []bool{false, true} {
		if err := fixtureRecoveryRead(ctx, c, mgr); err != nil {
			t.Fatal("read-only mapped command after takeover", mgr, err)
		}
	}
	final := c.Snapshot()
	checkMapped("recovered MON/MGR", final)
	if !final.Monitor.Ready || !final.Manager.Ready || final.Manager.GlobalID != server.GlobalID || final.Manager.Name != server.Name {
		t.Fatal("mapped recovery did not retain prepared replacement", final)
	}
	if err := c.Close(); err != nil {
		t.Fatal("close mapped lifecycle client", err)
	}
	closed := c.Snapshot()
	if !closed.Closed || closed.Monitor.Ready || closed.Manager.Ready || closed.FSID.String() != fsid || closed.GlobalID != initial.GlobalID || closed.AuthRejection != nil || closed.Manager.GlobalID != final.Manager.GlobalID {
		t.Fatal("closed mapped lifecycle lost metadata or retained readiness", closed)
	}
	mappedOracleEndpoints(t, "closed MON", closed.Monitor.Endpoints, "mon.a", "mon.b", "mon.c")
	mappedOracleEndpoints(t, "closed MGR", closed.Manager.Endpoints, "mgr."+closed.Manager.Name)
	closedWait, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	for _, wait := range []func(context.Context) error{c.WaitMonReady, c.WaitMgrReady} {
		var unknown *messenger.OutcomeUnknownError
		if err := wait(closedWait); !errors.Is(err, messenger.ErrClosed) || errors.As(err, &unknown) {
			t.Fatal("closed mapped readiness lost known non-execution", err)
		}
	}
	stats := seedFault.assertHeld(t)
	t.Logf("client TCP fault only; healthy Ceph daemons/quorum; mapped two ticket renewals, learned MON admission and lazy MGR takeover passed; retained client-id=%d MGR %s/%d -> %s/%d; blocked seed dials=%d", final.GlobalID, beforeTakeover.Manager.Name, beforeTakeover.Manager.GlobalID, final.Manager.Name, final.Manager.GlobalID, stats.Rejected)
}
