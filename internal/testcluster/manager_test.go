package testcluster

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestUnacknowledgedManagerStopNeedsRestart(t *testing.T) {
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	managers := StockManagers{Names: []string{"a", "b"}, Stopped: make(map[string]bool)}
	stopCtx, abandon := context.WithCancel(ctx)
	defer abandon()
	stopped := make(chan error, 1)
	go func() { stopped <- StopManager(stopCtx, dir, "a", managers.Stopped) }()
	id, request := pendingEnvelope(t, ctx, dir, "stop-mgr")
	if request != id+" a\n" {
		t.Fatal("unexpected stop request", request)
	}
	abandon()
	select {
	case err := <-stopped:
		if !errors.Is(err, context.Canceled) {
			t.Fatal("unanswered stop", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if !managers.Stopped["a"] || len(managers.Stopped) != 1 {
		t.Fatal("outstanding restarts", managers.Stopped)
	}
	done := make(chan struct{})
	go func() { defer close(done); managers.Restart(t, dir) }()
	id, request = pendingEnvelope(t, ctx, dir, "start-mgr")
	if request != id+" a\n" {
		t.Fatal("unexpected restart request", request)
	}
	if err := os.WriteFile(filepath.Join(dir, "mgr-start."+id), nil, 0600); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
		if len(managers.Stopped) != 0 {
			t.Fatal("restart still outstanding", managers.Stopped)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
