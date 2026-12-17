package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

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
	var pin ceph.FSID
	if raw := os.Getenv("CEPH_MSGR_FSID"); raw != "" {
		var parseErr error
		pin, parseErr = ceph.ParseFSID(raw)
		if parseErr != nil {
			t.Fatal(parseErr)
		}
	}
	return control.Options{Monitors: strings.Split(monitors, ","), Identity: os.Getenv("CEPH_MSGR_IDENTITY"), Key: key, ExpectedFSID: pin, DialContext: testcluster.Dialer(), ConnectionMode: integrationConnectionMode(t)}
}

func integrationConnectionMode(t *testing.T) messenger.ConnectionMode {
	t.Helper()
	switch os.Getenv("CEPH_MSGR_TEST_CONNECTION_MODE") {
	case "", "secure":
		return messenger.SecureMode
	case "crc":
		if os.Getenv("CEPH_MSGR_TEST_MODE_REJECTION") != "" {
			t.Fatal("CRC mode cannot use the secure-client mode-rejection fixture")
		}
		return messenger.CRCMode
	default:
		t.Fatal("CEPH_MSGR_TEST_CONNECTION_MODE must be secure or crc")
		return messenger.SecureMode
	}
}

func fixtureClient(t *testing.T, timeout time.Duration) (*control.Client, context.Context) {
	t.Helper()
	if os.Getenv("CEPH_MSGR_CONTROL_DIR") == "" {
		t.Skip("configuration and module changes require the disposable fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	t.Cleanup(cancel)
	c, err := control.Dial(ctx, integrationOptions(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c, ctx
}

func waitClientState(t *testing.T, c *control.Client, ctx context.Context, matches func(control.State) bool) control.State {
	t.Helper()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		state := c.Snapshot()
		if matches(state) {
			return state
		}
		select {
		case <-ctx.Done():
			t.Fatal("client state did not settle", ctx.Err(), state)
		case <-ticker.C:
		}
	}
}

func fixtureRecoveryRead(ctx context.Context, c *control.Client, mgr bool) error {
	call, prefix := c.MonCommand, "status"
	if mgr {
		call, prefix = c.MgrCommand, "pg stat"
	}
	command, _ := json.Marshal(map[string]string{"prefix": prefix, "format": "json"})
	for {
		result, err := call(ctx, ceph.Command{JSON: command})
		if err == nil {
			if result.Code != 0 || !json.Valid(result.Data) {
				return fmt.Errorf("invalid %s output after quorum recovery", prefix)
			}
			return nil
		}
		if !testcluster.IsRecoveryError(err, control.ErrManagerChanged, messenger.ErrKeepaliveTimeout, messenger.ErrRetired) {
			return err
		}
		// This is a read-only oracle. Mutations are never retried by this
		// helper or by the product's session recovery.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}
