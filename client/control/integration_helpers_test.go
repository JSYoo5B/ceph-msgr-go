package control_test

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
)

func fixtureClient(t *testing.T, timeout time.Duration) (*control.Client, context.Context) {
	t.Helper()
	if os.Getenv("CEPH_MSGR_CONTROL_DIR") == "" {
		t.Skip("requires the disposable MON/MGR fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	t.Cleanup(cancel)
	c, err := control.Dial(ctx, controltest.NativeOptions(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c, ctx
}

func fixtureMonitorName(role string) string {
	switch role {
	case "mon.a", "mon.b", "mon.c":
		return strings.TrimPrefix(role, "mon.")
	}
	return ""
}
