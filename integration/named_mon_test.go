package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

type namedMonProbeKey struct{}

type namedMonStatus struct {
	Name string `json:"name"`
	Rank uint32 `json:"rank"`
	Map  struct {
		FSID  string `json:"fsid"`
		Epoch uint32 `json:"epoch"`
	} `json:"monmap"`
}

// MonTellTo against each exact MON name. A dial to the named MON that the
// test's dialer refuses returns that dial error as the cause, without an
// unknown outcome and without dialing another MON; the product has no
// sentinel of its own for a failed dial. ErrMonitorTargetChanged against a
// live MON is TestCephNamedMonitorTargetChangeIntegration's, on its own
// fixture.
//
//spec:live MON/MGR commands
//scenario:covers CLIENT to MON/MGR
//fixture:isolated appends a cluster log entry and reads log history from version 1; the start-state check omits the log
func TestCephNamedMonitorTellIntegration(t *testing.T) {
	controlDir := ordinaryLogFixture(t)
	data, err := os.ReadFile(filepath.Join(controlDir, "named-mon-b.json"))
	var oracle namedMonStatus
	if err != nil || len(data) > 64<<10 || json.Unmarshal(data, &oracle) != nil || oracle.Name != "b" || oracle.Rank != 1 || oracle.Map.FSID == "" || oracle.Map.Epoch == 0 {
		t.Fatal("independent native mon.b status oracle", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	options := integrationOptions(t)
	options.Monitors = options.Monitors[:1]
	dial := options.DialContext
	if dial == nil {
		dial = (&net.Dialer{}).DialContext
	}
	var mu sync.Mutex
	var namedPeers []string
	var blockB bool
	// The product has no sentinel of its own for a failed dial: the caller's
	// dialer error is the cause. This one stands for it.
	errDialRefused := errors.New("named MON dial refused by the test dialer")
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		_, role, err := testcluster.SplitPeer(endpoint)
		if err != nil {
			return nil, err
		}
		marked := ctx.Value(namedMonProbeKey{}) != nil
		mu.Lock()
		if marked {
			namedPeers = append(namedPeers, role)
		}
		blocked := marked && blockB && role == "mon.b"
		mu.Unlock()
		if blocked {
			return nil, &net.OpError{Op: "dial", Net: network, Err: errDialRefused}
		}
		return dial(ctx, network, endpoint)
	}
	c, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if err := fixtureRecoveryRead(ctx, c, true); err != nil {
		t.Fatal("prepare primary MGR", err)
	}
	initial := c.Snapshot()
	if !initial.Monitor.Ready || !initial.Manager.Ready || initial.FSID.String() != oracle.Map.FSID || initial.Monitor.Endpoint != testcluster.PeerEndpoint("mon.a") {
		t.Fatal("primary sessions did not begin at MON a", initial)
	}
	checkPrimary := func() {
		t.Helper()
		state := c.Snapshot()
		if state.FSID != initial.FSID || state.GlobalID != initial.GlobalID || state.AuthRejection != nil || state.Closed || !state.Monitor.Ready || !state.Manager.Ready || state.Monitor.Endpoint != initial.Monitor.Endpoint || state.Manager.Endpoint != initial.Manager.Endpoint || state.Manager.GlobalID != initial.Manager.GlobalID || state.Manager.Name != initial.Manager.Name {
			t.Fatal("named MON changed primary authentication, endpoints or MGR", state)
		}
	}
	stream, err := c.WatchLogs(ctx, control.LogOptions{StartVersion: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stream.Close() })
	probe := context.WithValue(ctx, namedMonProbeKey{}, true)
	command := ceph.Command{JSON: []byte(`{"prefix":"mon_status","format":"json"}`)}
	for _, target := range []struct {
		name string
		rank uint32
	}{{"b", 1}, {"c", 2}, {"a", 0}} {
		result, err := c.MonTellTo(probe, target.name, command)
		var status namedMonStatus
		if err != nil || result.Code != 0 || json.Unmarshal(result.Data, &status) != nil || status.Name != target.name || status.Rank != target.rank || status.Map.FSID != oracle.Map.FSID || status.Map.Epoch < oracle.Map.Epoch {
			t.Fatal("named MON status disagrees with native fixture identity", target.name, result.Code, err, status)
		}
		checkPrimary()
	}
	mu.Lock()
	roles := append([]string(nil), namedPeers...)
	mu.Unlock()
	if strings.Join(roles, ",") != "mon.b,mon.c,mon.a" {
		t.Fatal("named operations contacted the wrong MON", roles)
	}
	for _, name := range []string{"absent", "mon.b", "1", "*", "B"} {
		_, err := c.MonTellTo(probe, name, command)
		var unknown *messenger.OutcomeUnknownError
		if !errors.Is(err, control.ErrMonitorNotFound) || errors.As(err, &unknown) {
			t.Fatal("unknown name lost known non-execution", name, err)
		}
	}
	mu.Lock()
	if len(namedPeers) != len(roles) {
		mu.Unlock()
		t.Fatal("unknown name opened a target connection")
	}
	blockB = true
	mu.Unlock()
	refused, err := c.MonTellTo(probe, "b", command)
	var unknown *messenger.OutcomeUnknownError
	var dialFailure *net.OpError
	if !knownUnsent(refused, err) || !errors.Is(err, errDialRefused) || !errors.As(err, &dialFailure) || dialFailure.Op != "dial" ||
		errors.Is(err, control.ErrMonitorNotFound) || errors.Is(err, control.ErrMonitorTargetChanged) || errors.Is(err, messenger.ErrClosed) {
		t.Fatal("unavailable named TCP target lost known non-execution or the dialer's own cause", err)
	}
	mu.Lock()
	blockB = false
	blockedPeers := append([]string(nil), namedPeers[len(roles):]...)
	mu.Unlock()
	if strings.Join(blockedPeers, ",") != "mon.b" {
		t.Fatal("unavailable target fell back to another MON", blockedPeers)
	}
	checkPrimary()
	result, err := c.MonTellTo(probe, "b", ceph.Command{JSON: []byte(`{"prefix":"__ceph_msgr_missing_named_tell__","format":"json"}`)})
	var server *ceph.CommandError
	var authentication *ceph.AuthenticationError
	if !errors.As(err, &server) || errors.As(err, &unknown) || errors.As(err, &authentication) || result.Code != -22 || result.Message == "" || server.Code != result.Code || server.Message != result.Message {
		t.Fatal("named daemon rejection lost raw server result", result.Code, err)
	}
	type response struct {
		name   string
		result ceph.Result
		err    error
	}
	responses := make(chan response, 4)
	for _, name := range []string{"b", "c"} {
		go func() {
			result, err := c.MonTellTo(ctx, name, command)
			responses <- response{name, result, err}
		}()
	}
	go func() {
		result, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status","format":"json"}`)})
		responses <- response{"mon", result, err}
	}()
	go func() {
		result, err := c.MgrCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"pg stat","format":"json"}`)})
		responses <- response{"mgr", result, err}
	}()
	for range cap(responses) {
		select {
		case got := <-responses:
			if got.err != nil || got.result.Code != 0 || !json.Valid(got.result.Data) {
				t.Fatal("concurrent named and primary commands", got.name, got.result.Code, got.err)
			}
			if got.name == "b" || got.name == "c" {
				var status namedMonStatus
				if json.Unmarshal(got.result.Data, &status) != nil || status.Name != got.name || status.Map.FSID != initial.FSID.String() {
					t.Fatal("concurrent named command lost target identity", got.name, status)
				}
			}
		case <-ctx.Done():
			t.Fatal("concurrent named and primary commands did not finish", ctx.Err())
		}
	}
	checkPrimary()
	readonlyOptions := integrationOptions(t)
	key, err := os.ReadFile(filepath.Join(controlDir, "readonly.key"))
	if err != nil {
		t.Fatal(err)
	}
	readonlyOptions.Key, err = ceph.ParseKey(strings.TrimSpace(string(key)))
	if err != nil {
		t.Fatal(err)
	}
	readonlyOptions.Identity = "client.readonly"
	readonly, err := control.Dial(ctx, readonlyOptions)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = readonly.Close() })
	readonlyID := readonly.Snapshot().GlobalID
	result, err = readonly.MonTellTo(ctx, "b", command)
	if !errors.As(err, &server) || errors.As(err, &unknown) || errors.As(err, &authentication) || result.Code != -13 || result.Message == "" || server.Code != result.Code || server.Message != result.Message || readonly.Snapshot().GlobalID != readonlyID || readonly.Snapshot().AuthRejection != nil {
		t.Fatal("named Tell permission denial changed authentication or hid server result", result.Code, err)
	}
	if err := fixtureRecoveryRead(ctx, readonly, false); err != nil {
		t.Fatal("read-only primary MON after named denial", err)
	}
	text := fmt.Sprintf("ceph-msgr-named-mon-primary-log-%d", time.Now().UnixNano())
	publishLogOnce(t, ctx, c, text)
	batch, entry := waitLogEntry(t, ctx, stream, text)
	if batch.FSID != initial.FSID || entry.NameID != "test" {
		t.Fatal("named operations disrupted primary log delivery", batch, entry)
	}
	for _, mgr := range []bool{false, true} {
		if err := fixtureRecoveryRead(ctx, c, mgr); err != nil {
			t.Fatal("ordinary command after named Tell", mgr, err)
		}
	}
	checkPrimary()
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.MonTellTo(ctx, "b", command); !errors.Is(err, messenger.ErrClosed) || errors.As(err, &unknown) {
		t.Fatal("named Tell after Close lost known non-execution", err)
	}
	t.Log("native mon.b status oracle, exact named a/b/c targets, concurrent named/primary commands, local TCP target refusal without fallback, daemon errors, read-only permission denial, preserved primary MON/MGR/logs and Close passed")
}
