package cephmsgr

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// These read-only tests are opt-in and use actual daemon responses as the
// oracle. No Ceph executable is invoked by the client or by the Go test.
func integrationOptions(t *testing.T) control.Options {
	t.Helper()
	monitors := os.Getenv("CEPH_MSGR_MONITORS")
	if monitors == "" {
		t.Skip("set CEPH_MSGR_MONITORS, CEPH_MSGR_KEY_FILE and CEPH_MSGR_IDENTITY for a real cluster")
	}
	encoded, err := os.ReadFile(os.Getenv("CEPH_MSGR_KEY_FILE"))
	if err != nil {
		t.Fatal(err)
	}
	key, err := ceph.ParseKey(strings.TrimSpace(string(encoded)))
	if err != nil {
		t.Fatal(err)
	}
	mode := messenger.SecureMode
	switch os.Getenv("CEPH_MSGR_TEST_CONNECTION_MODE") {
	case "", "secure":
	case "crc":
		if os.Getenv("CEPH_MSGR_TEST_MODE_REJECTION") != "" {
			t.Fatal("CRC mode cannot use the secure-client mode-rejection fixture")
		}
		mode = messenger.CRCMode
	default:
		t.Fatal("CEPH_MSGR_TEST_CONNECTION_MODE must be secure or crc")
	}
	return control.Options{Monitors: strings.Split(monitors, ","), Identity: os.Getenv("CEPH_MSGR_IDENTITY"), Key: key, ExpectedFSID: os.Getenv("CEPH_MSGR_FSID"), DialContext: testcluster.Dialer(), ConnectionMode: mode}
}

//scenario:suite mon-mgr.aes-svc-aes256k.ip4 key=aes service=aes256k family=4 stress=
//scenario:suite mon-mgr.aes.ip4 key=aes service=aes family=4 stress=
//scenario:suite mon-mgr.aes.ip4.crc.host key=aes service=aes mode=crc family=4 stress= runtime=host
//scenario:suite mon-mgr.aes.ip4.release-20.2.3 release=20.2.3 key=aes service=aes family=4 stress=3m image=quay.io/ceph/ceph:v20.2.3@sha256:d195020de02512030118e772cef7859e92904e91eb4cb21acb503f8b94118137
//scenario:suite mon-mgr.aes256k-svc-aes.ip4 key=aes256k service=aes family=4 stress=
//scenario:suite mon-mgr.aes256k.ip4 key=aes256k service=aes256k family=4 stress=3m
//scenario:suite mon-mgr.aes256k.ip4.crc.host key=aes256k service=aes256k mode=crc family=4 stress= runtime=host
//scenario:suite mon-mgr.aes256k.ip4.host key=aes256k service=aes256k family=4 stress= runtime=host
//scenario:suite mon-mgr.aes256k.ip6 key=aes256k service=aes256k family=6 stress=
//scenario:suite mon-mgr.aes256k.ip6.crc key=aes256k service=aes256k mode=crc family=6 stress=
//fixture:shareable reads MON status and MGR pg stat only, including concurrent reads
func TestCephIntegration(t *testing.T) {
	options := integrationOptions(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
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
//fixture:isolated runs mgr fail and stops mon.a through stop-mon-a; mon.a is never restarted
func TestCephRecoveryIntegration(t *testing.T) {
	controlDir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if controlDir == "" {
		t.Skip("requires the disposable integration/run.sh fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	c, err := control.Dial(ctx, integrationOptions(t))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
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
