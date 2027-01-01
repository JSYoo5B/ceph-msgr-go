package mgr

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

type nativeManagerDump struct {
	Epoch       uint32 `json:"epoch"`
	ActiveGID   uint64 `json:"active_gid"`
	ActiveName  string `json:"active_name"`
	Available   bool   `json:"available"`
	ActiveAddrs struct {
		Addrvec []struct {
			Type  string `json:"type"`
			Addr  string `json:"addr"`
			Nonce uint32 `json:"nonce"`
		} `json:"addrvec"`
	} `json:"active_addrs"`
	Standbys []struct {
		GID  uint64 `json:"gid"`
		Name string `json:"name"`
	} `json:"standbys"`
}

func managerDump(t *testing.T, ctx context.Context, controlDir, label string) (nativeManagerDump, bool) {
	t.Helper()
	if err := testcluster.RequestControl(ctx, controlDir, "mgr-daemon-dump", "mgr-daemon-dump-completed", label); err != nil {
		t.Fatal("native mgr dump", label, err)
	}
	data, err := os.ReadFile(filepath.Join(controlDir, "mgr-daemon-dump.json"))
	var receipt struct {
		Label    string          `json:"label"`
		Admitted bool            `json:"admitted"`
		Dump     json.RawMessage `json:"dump"`
	}
	if err != nil || json.Unmarshal(data, &receipt) != nil || receipt.Label != label {
		t.Fatal("native mgr dump receipt", label, err)
	}
	var dump nativeManagerDump
	if receipt.Admitted && (json.Unmarshal(receipt.Dump, &dump) != nil || dump.Epoch == 0) {
		t.Fatal("native mgr dump content", label)
	}
	return dump, receipt.Admitted
}

func waitManagerDump(t *testing.T, ctx context.Context, controlDir, label string, ok func(nativeManagerDump) bool) nativeManagerDump {
	t.Helper()
	for attempt := 1; ; attempt++ {
		dump, _ := managerDump(t, ctx, controlDir, fmt.Sprintf("%s-%d", label, attempt))
		if ok(dump) {
			return dump
		}
		select {
		case <-ctx.Done():
			t.Fatalf("native MgrMap did not reach %s: %+v", label, dump)
		case <-time.After(time.Second):
		}
	}
}

func managerAdminCommand(t *testing.T, ctx context.Context, admin *control.Client, command map[string]any) []byte {
	t.Helper()
	encoded, err := json.Marshal(command)
	if err != nil {
		t.Fatal(err)
	}
	result, err := admin.MonCommand(ctx, ceph.Command{JSON: encoded})
	if err != nil || result.Code != 0 {
		t.Fatalf("native fixture command %v: code %d %q %v", command["prefix"], result.Code, result.Message, err)
	}
	return result.Data
}

// wipeFingerprints commits to each held rotating key without revealing it:
// HMAC-SHA256 keyed by the secret over a per-run random probe
// (cephx.Key.Signature). The values are compared in memory and never
// logged.
func rotatingKeyIDs(keys presence.RotatingKeys) []uint64 {
	var ids []uint64
	for _, key := range keys.Keys {
		ids = append(ids, key.ID)
	}
	return ids
}

func promoteManager(t *testing.T, ctx context.Context, controlDir string, admin *control.Client, daemon *Daemon, advertised []ceph.Address, label string) (nativeManagerDump, *testcluster.StockManagers, func() error) {
	t.Helper()
	gid := daemon.Identity().GlobalID
	var beaconMu sync.Mutex
	beacon := Beacon{Metadata: map[string]string{"gotest": "standby"}}
	stopBeacons, beaconsDone := make(chan struct{}), make(chan struct{})
	var beaconErr error
	go func() {
		defer close(beaconsDone)
		tick := time.NewTicker(2 * time.Second)
		defer tick.Stop()
		for {
			beaconMu.Lock()
			current := beacon
			beaconMu.Unlock()
			send, stop := context.WithTimeout(context.Background(), 20*time.Second)
			monitor, err := daemon.Monitor(send)
			if err == nil {
				err = monitor.SendBeacon(send, current)
			}
			stop()
			if err != nil {
				beaconMu.Lock()
				beaconErr = err
				beaconMu.Unlock()
				return
			}
			select {
			case <-stopBeacons:
				return
			case <-tick.C:
			}
		}
	}()
	beaconsStopped := false
	endBeacons := func() error {
		if !beaconsStopped {
			beaconsStopped = true
			close(stopBeacons)
		}
		<-beaconsDone
		beaconMu.Lock()
		defer beaconMu.Unlock()
		return beaconErr
	}
	ready := false
	defer func() {
		if !ready {
			_ = endBeacons()
		}
	}()
	stock := waitManagerDump(t, ctx, controlDir, label+"-standby", func(d nativeManagerDump) bool {
		return d.Available && len(d.Standbys) == 2 && slices.ContainsFunc(d.Standbys, func(s struct {
			GID  uint64 `json:"gid"`
			Name string `json:"name"`
		}) bool {
			return s.GID == gid
		})
	})
	stockNames := []string{stock.ActiveName}
	for _, s := range stock.Standbys {
		if s.GID != gid {
			stockNames = append(stockNames, s.Name)
		}
	}
	managers := testcluster.StockManagers{Names: stockNames}
	defer func() {
		if !ready {
			managers.Restart(t, controlDir)
		}
	}()
	managers.Stop(t, ctx, controlDir, admin)
	waitManagerDump(t, ctx, controlDir, label+"-selected", func(d nativeManagerDump) bool { return d.ActiveGID == gid })
	beaconMu.Lock()
	beacon = Beacon{Available: true, Addresses: advertised, Metadata: map[string]string{"gotest": label}}
	beaconMu.Unlock()
	active := waitManagerDump(t, ctx, controlDir, label+"-available", func(d nativeManagerDump) bool {
		return d.ActiveGID == gid && d.Available && len(d.ActiveAddrs.Addrvec) == 1 && d.ActiveAddrs.Addrvec[0].Nonce == advertised[0].Nonce
	})
	ready = true
	return active, &managers, endBeacons
}

// holdsRotatingKey reports whether the Go daemon's rotating MGR set holds id,
// with the held IDs for the log.
func holdsRotatingKey(d *Daemon, id uint64) (bool, []uint64) {
	ids := rotatingKeyIDs(d.State().RotatingKeys)
	return slices.Contains(ids, id), ids
}
