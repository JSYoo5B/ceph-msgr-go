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
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
)

// TestCephIntegration compares the negotiated service ticket cipher with the
// fixture keys and checks JSON replies under concurrent read-only commands.
// The two clusters that name a service_cipher start with Squid. Reef has no
// AES256K, and with AES alone the second one would repeat key_type=aes.
//
//ceph:cluster
//ceph:suite key_type=aes service_cipher=aes256k since=19
//ceph:suite key_type=aes
//ceph:suite key_type=aes connection_mode=crc runtime=host
//ceph:suite service_cipher=aes since=19
//ceph:suite stress_duration=3m
//ceph:suite connection_mode=crc runtime=host
//ceph:suite runtime=host
//ceph:suite runtime=host race=1
//ceph:suite ip_family=6
//ceph:suite connection_mode=crc ip_family=6
//scenario:covers Messenger/CephX
//scenario:covers CLIENT to MON/MGR
func TestCephIntegration(t *testing.T) {
	options := controltest.NativeOptions(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	if cipher := os.Getenv("CEPH_MSGR_TEST_SERVICE_CIPHER"); cipher != "" {
		want := uint16(cephx.AES256K)
		// Tentacle KeyServer uses the lower key type of the credential
		// and rotating service secret for the MGR session key.
		if cipher == "aes" || cephx.FromKey(options.Key).Type() == cephx.AES {
			want = cephx.AES
		}
		if got := client.Of(c).SnapshotAuth().Tickets[ceph.EntityTypeMgr].Key.Type(); got != want {
			t.Fatalf("MGR service ticket cipher: got %d want %d", got, want)
		}
		t.Logf("credential type=%d MGR service ticket type=%d", cephx.FromKey(options.Key).Type(), want)
	}
	result, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status","format":"json"}`)})
	if err != nil || !json.Valid(result.Data) {
		t.Fatal("MON status", err, string(result.Data))
	}
	result, err = c.MgrCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"pg stat","format":"json"}`)})
	if err != nil || !json.Valid(result.Data) {
		t.Fatal("MGR pg stat", err, string(result.Data))
	}
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			call, prefix := c.MonCommand, "status"
			if i%2 == 1 {
				call, prefix = c.MgrCommand, "pg stat"
			}
			cmd, _ := json.Marshal(map[string]string{"prefix": prefix, "format": "json"})
			if result, err := call(ctx, ceph.Command{JSON: cmd}); err != nil || !json.Valid(result.Data) {
				t.Errorf("concurrent %s: %v", prefix, err)
			}
		}(i)
	}
	wg.Wait()
}

// Faults require the disposable fixture's control directory. Ordinary external
// cluster credentials alone cannot trigger mutations or stop any daemon.
//
//scenario:covers CLIENT to MON/MGR
func TestCephRecoveryIntegration(t *testing.T) {
	controlDir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if controlDir == "" {
		t.Skip("requires the disposable integration/run.sh fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	c, err := control.Dial(ctx, controltest.NativeOptions(t))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	initial := client.Of(c).SnapshotAuth()
	// The fixture issues 12-second tickets. Observe genuine renewal with the
	// same global ID and newly issued future ticket lifetimes.
	for {
		client.Of(c).Mu.Lock()
		renewed := client.Of(c).Auth.GlobalID == initial.GlobalID
		for service, old := range initial.Tickets {
			renewed = renewed && client.Of(c).Auth.Tickets[service].Expires.After(old.Expires)
		}
		client.Of(c).Mu.Unlock()
		if renewed {
			break
		}
		select {
		case <-time.After(100 * time.Millisecond):
		case <-ctx.Done():
			t.Fatal("ticket renewal", ctx.Err())
		}
	}
	if _, err := c.MgrCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"pg stat","format":"json"}`)}); err != nil {
		t.Fatal("renewed MGR ticket", err)
	}
	client.Of(c).Mu.Lock()
	oldID, name := client.Of(c).MgrMap.GlobalID, client.Of(c).MgrMap.Name
	client.Of(c).Mu.Unlock()
	cmd, _ := json.Marshal(map[string]string{"prefix": "mgr fail", "who": name})
	if _, err := c.MonCommand(ctx, ceph.Command{JSON: cmd}); err != nil {
		t.Fatal("MGR fault injection", err)
	}
	for {
		client.Of(c).Mu.Lock()
		changed, signal := client.Of(c).MgrMap.Available && client.Of(c).MgrMap.GlobalID != oldID, client.Of(c).Changed
		client.Of(c).Mu.Unlock()
		if changed {
			break
		}
		select {
		case <-signal:
		case <-ctx.Done():
			t.Fatal("MGR takeover", ctx.Err())
		}
	}
	if _, err := c.MgrCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"pg stat","format":"json"}`)}); err != nil {
		t.Fatal("command after MGR takeover", err)
	}
	// Initial Dial and renewal choose MON a while it is available.
	client.Of(c).Mu.Lock()
	oldMonitor := client.Of(c).Mon
	client.Of(c).Mu.Unlock()
	if err := os.WriteFile(filepath.Join(controlDir, "stop-mon-a"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	select {
	case <-oldMonitor.Done():
	case <-ctx.Done():
		t.Fatal("MON fault injection", ctx.Err())
	}
	if _, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status","format":"json"}`)}); err != nil {
		t.Fatal("command after MON failover", err)
	}
	canceled, stop := context.WithCancel(ctx)
	stop()
	if _, err := c.MonCommand(canceled, ceph.Command{JSON: []byte(`{"prefix":"status"}`)}); !errors.Is(err, context.Canceled) {
		t.Fatal("cancellation", err)
	}
	if _, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"status","format":"json"}`)}); err != nil {
		t.Fatal("command after cancellation", err)
	}
}
