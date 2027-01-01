package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

type osdCrashReceipt struct {
	Daemon    string `json:"daemon"`
	ID        string `json:"id"`
	ExitCode  *int   `json:"exit_code"`
	OOMKilled *bool  `json:"oom_killed"`
}

func parseOSDKill(raw []byte, name string) (int, error) {
	var r osdCrashReceipt
	if err := json.Unmarshal(raw, &r); err != nil {
		return 0, err
	}
	if r.Daemon != "osd."+name || r.ID == "" || r.ExitCode == nil || *r.ExitCode != 137 || r.OOMKilled == nil || *r.OOMKilled {
		return 0, fmt.Errorf("expected SIGKILL of osd.%s with container identity and no OOM, got %s", name, raw)
	}
	return *r.ExitCode, nil
}

func killOwnedOSD(t *testing.T, ctx context.Context, dir, name string) int {
	t.Helper()
	return requireOSDKill(t, dir, name, func() error { return testcluster.ControlDaemon(ctx, dir, "kill", "osd", name) })
}

func requireOSDKill(t *testing.T, dir, name string, kill func() error) int {
	t.Helper()
	code, err := checkedOSDKill(dir, name, kill)
	if err != nil {
		t.Fatal("kill osd."+name, err)
	}
	return code
}

func checkedOSDKill(dir, name string, kill func() error) (int, error) {
	path := filepath.Join(dir, "osd-crash-state.json")
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return 0, err
	}
	if err := kill(); err != nil {
		return 0, err
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	return parseOSDKill(raw, name)
}

// A failed or missing receipt must not prevent the restart.
func restartThawedOSD(t *testing.T, ctx context.Context, dir, name string) {
	t.Helper()
	_, err := checkedOSDKill(dir, name, func() error { return testcluster.ControlDaemon(ctx, dir, "kill", "osd", name) })
	if err != nil {
		t.Error("kill thawed osd."+name, err)
	}
	if err := testcluster.ControlDaemon(ctx, dir, "start", "osd", name); err != nil {
		t.Error("restart osd."+name, err)
	}
}

func TestOSDKillReceipt(t *testing.T) {
	raw := `{"daemon":"osd.2","id":"owned","exit_code":137,"oom_killed":false}`
	if _, err := parseOSDKill([]byte(raw), "2"); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{strings.Replace(raw, "osd.2", "osd.1", 1), strings.Replace(raw, "owned", "", 1), strings.Replace(raw, "137", "0", 1), strings.Replace(raw, "false", "true", 1), strings.Replace(raw, "false", "null", 1)} {
		if _, err := parseOSDKill([]byte(bad), "2"); err == nil {
			t.Error("accepted", bad)
		}
	}
}

func TestKillDoesNotReuseReceipt(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "osd-crash-state.json")
	if err := testcluster.WritePublicEvidence(path, []byte(`{"daemon":"osd.2","id":"fixture","exit_code":137,"oom_killed":false}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := checkedOSDKill(dir, "2", func() error { return nil }); !os.IsNotExist(err) {
		t.Fatal("old crash receipt accepted", err)
	}
}
