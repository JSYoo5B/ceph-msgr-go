package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

type nativeWatchers struct {
	Object   string   `json:"object"`
	GlobalID uint64   `json:"global_id"`
	Cookies  []uint64 `json:"cookies"`
	Timeouts []uint32 `json:"timeouts"`
	Stopped  bool     `json:"stopped"`
	Native   struct {
		Entries []struct {
			Address  string `json:"address"`
			GlobalID uint64 `json:"global_id"`
			Cookie   uint64 `json:"cookie"`
		} `json:"entries"`
	} `json:"native"`
}

func watcherOracle(t *testing.T, ctx context.Context, action string) nativeWatchers {
	t.Helper()
	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if err := testcluster.ControlDaemon(ctx, dir, "verify", "osd-watchers", action); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "osd-watchers-result.json"))
	if err != nil {
		t.Fatal(err)
	}
	var result nativeWatchers
	if err := json.Unmarshal(data, &result); err != nil {
		t.Fatal(err)
	}
	return result
}

// TestCephOSDListWatchersIntegration lists watchers registered by a native
// watch3 worker with distinct timeouts: the Go result matches their cookies,
// native global ID and timeout, and a separate rados listwatchers request
// matches cookie, global ID and address. The CLI does not expose the timeout,
// so it is checked against the native registration inputs. An over-budget
// listing on an independent client fails with an uncertain outcome and its raw
// reply, while the original client still lists both watchers (osd.Open returns
// the existing handle, so budget isolation needs a second client). A completed
// native watcher scope can be started again on the same fixture.
//
// Not verified: read-only credentials, removal or snapshot races, and EC
// pools.
//
//scenario:covers CLIENT to OSD
func TestCephOSDListWatchersIntegration(t *testing.T) {
	c, _, base, _ := profileFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 240*time.Second)
	defer cancel()
	prepared, watching := false, false
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 45*time.Second)
		defer stop()
		if prepared && !nativeOmapWrite(t, cleanup, base, "cleanup", omapWriteInput{}).Cleanup.Removed {
			t.Error("watcher object cleanup failed")
		}
	})
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 45*time.Second)
		defer stop()
		if watching {
			watcherOracle(t, cleanup, "stop")
		}
	})
	owned := nativeOmapWrite(t, ctx, base, "prepare", omapWriteInput{Seed: &omapWriteSeed{Baseline: []byte("watcher baseline")}, Reserve: 1})
	prepared = true
	if len(owned.Objects) != 2 {
		t.Fatal("owned watcher fixture missing")
	}
	main, absent := owned.Objects[0], owned.Objects[1]
	routes := map[string]osdFixtureOracle{}
	connections := map[string]*osd.Connection{}
	defer func() {
		for _, conn := range connections {
			_ = conn.Close()
		}
	}()
	for _, name := range []string{main, absent} {
		route := profilePlacement(t, ctx, name)
		routes[name] = route
		connections[name] = mutationConnection(t, c, ctx, route)
	}
	var evidence []osd.Reply
	list := func(name string, budget uint32) (osd.Reply, error) {
		reply, err := connections[name].Request(ctx, profileRequest(routes[name], osd.Operation{Code: osd.ListWatchers, ListWatchers: osd.ListWatchersInput{MaxOutputBytes: budget}}))
		evidence = append(evidence, reply)
		return reply, err
	}
	t.Run("empty committed head", func(t *testing.T) {
		reply, err := list(main, 4096)
		if err != nil || len(reply.Operations[0].Watchers) != 0 || len(reply.Operations[0].Data) != 10 {
			t.Fatal("empty watcher listing", reply, err)
		}
	})
	t.Run("absent object signed ENOENT", func(t *testing.T) {
		reply, err := list(absent, 4096)
		var server *osd.Error
		if !errors.As(err, &server) || server.Code != -2 || reply.Code != -2 || len(reply.RawData) != 0 {
			t.Fatal("absent watcher listing", reply, err)
		}
	})
	// Recorded first: a start whose wait failed may still run, and
	// the cleanup stops it after it.
	watching = true
	native := watcherOracle(t, ctx, "start")
	if native.GlobalID == 0 || len(native.Cookies) != 2 || len(native.Native.Entries) != 2 {
		t.Fatal("native watch registration receipt", native)
	}
	t.Run("two live native registrations match CLI", func(t *testing.T) {
		reply, err := list(main, 4096)
		if err != nil {
			t.Fatal(err)
		}
		entries := reply.Operations[0].Watchers
		if len(entries) != 2 {
			t.Fatal("lost watchers", entries)
		}
		sort.Slice(entries, func(i, j int) bool { return entries[i].Cookie < entries[j].Cookie })
		for _, got := range entries {
			idx := -1
			for i, cookie := range native.Cookies {
				if cookie == got.Cookie {
					idx = i
				}
			}
			if idx < 0 || got.NameType != 8 || uint64(got.NameNumber) != native.GlobalID || got.TimeoutSeconds != native.Timeouts[idx] || !got.Address.Endpoint.IsValid() {
				t.Fatal("native identity/timeout/address differs", got, native)
			}
			matched := false
			for _, cli := range native.Native.Entries {
				if cli.Cookie == got.Cookie && cli.GlobalID == uint64(got.NameNumber) {
					addr := fmt.Sprintf("%s/%d", got.Address.Endpoint, got.Address.Nonce)
					if !strings.HasSuffix(cli.Address, addr) {
						t.Fatal("native CLI address differs", cli.Address, addr)
					}
					matched = true
				}
			}
			if !matched {
				t.Fatal("watcher missing from CLI", got)
			}
		}
		if reply.GlobalID == native.GlobalID {
			t.Fatal("observer and watcher identities conflated")
		}
		t.Logf("two native watchers matched: observer=%d watcher=%d raw=%d bytes", reply.GlobalID, native.GlobalID, len(reply.RawData))
	})
	t.Run("populated output over local budget fails only its connection", func(t *testing.T) {
		options := integrationOptions(t)
		options.EnableOSD = true
		if isReplicatedPGFixtureProfile() {
			options.OSDProfile = replicatedPGFixtureOSDProfile(t)
		}
		independent, err := control.Dial(ctx, options)
		if err != nil {
			t.Fatal(err)
		}
		defer cleanuptest.Close(independent)
		limited := mutationConnection(t, independent, ctx, routes[main])
		defer cleanuptest.Close(limited)
		reply, err := limited.Request(ctx, profileRequest(routes[main], osd.Operation{Code: osd.ListWatchers, ListWatchers: osd.ListWatchersInput{MaxOutputBytes: 10}}))
		var unknown *messenger.OutcomeUnknownError
		if !errors.As(err, &unknown) || reply.Submission.Transaction == 0 || len(reply.RawData) <= 10 {
			t.Fatal("populated listing escaped local budget", err)
		}
		evidence = append(evidence, reply)
		// The original connection still observes the same registrations.
		if reply, err := list(main, 4096); err != nil || len(reply.Operations[0].Watchers) != 2 {
			t.Fatal("local budget failure damaged other connection", err)
		}
	})
	stopped := watcherOracle(t, ctx, "stop")
	watching = false
	if !stopped.Stopped {
		t.Fatal("native unwatch incomplete")
	}
	t.Run("native unwatch leaves empty listing", func(t *testing.T) {
		reply, err := list(main, 10)
		if err != nil || len(reply.Operations[0].Watchers) != 0 || len(reply.RawData) != 10 {
			t.Fatal("unwatch listing", reply, err)
		}
	})
	t.Run("completed native scope can start again", func(t *testing.T) {
		// Recorded first: a start whose wait failed may still run, and
		// the cleanup stops it after it.
		watching = true
		second := watcherOracle(t, ctx, "start")
		if second.GlobalID == 0 || len(second.Cookies) != 2 {
			t.Fatal("second scope lacks native registrations")
		}
		reply, err := list(main, 4096)
		if err != nil || len(reply.Operations[0].Watchers) != 2 {
			t.Fatal("second watcher scope listing", err)
		}
		for _, watcher := range reply.Operations[0].Watchers {
			if uint64(watcher.NameNumber) != second.GlobalID {
				t.Fatal("stale watcher identity in new scope")
			}
		}
		watcherOracle(t, ctx, "stop")
		watching = false
	})
	data, err := json.Marshal(evidence)
	if err != nil {
		t.Fatal(err)
	}
	if err = testcluster.WritePublicEvidence(filepath.Join(os.Getenv("CEPH_MSGR_CONTROL_DIR"), "osd-watchers-results.json"), data); err != nil {
		t.Fatal(err)
	}
}
