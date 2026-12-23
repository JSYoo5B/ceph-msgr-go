package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

func TestServeRejectsRunOnlyInputsBeforeStaging(t *testing.T) {
	for key, p := range map[string]profile{"sequence": {runtime: "host", sequence: "x"}, "suite_part": {runtime: "host", inputs: suitePartInput.variable + "=1/2"}} {
		out := t.TempDir()
		err := serve(t.Context(), t.TempDir(), out, p)
		if err == nil || !strings.Contains(err.Error(), key) {
			t.Fatal(key, err)
		}
		entries, e := os.ReadDir(out)
		if e != nil || len(entries) != 2 || !fileExists(filepath.Join(out, "provider.unstarted")) || !fileExists(filepath.Join(out, "provider.error")) {
			t.Fatal(entries, e)
		}
	}
}

func TestLegacyMonitorStopBound(t *testing.T) {
	out := t.TempDir()
	d := &orderedDaemon{}
	c := fixtureCluster{cluster: &ceph.Container{Container: d}}
	if err := os.WriteFile(filepath.Join(out, "stop-mon-a"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := c.controlLegacyMonitorStopRequest(t.Context(), out); err != nil {
		t.Fatal(err)
	}
	if len(d.bounds) != 1 || d.bounds[0] <= 0 || d.bounds[0] > fixtureStartupTimeout || !fileExists(filepath.Join(out, "mon-a-stopped")) {
		t.Fatal(d.bounds)
	}
}

func TestBoundedControlTimeoutCancellationAndCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		err := boundedControl(t.Context(), func(call context.Context) error { <-call.Done(); return call.Err() })
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != fixtureStartupTimeout {
			t.Fatal(err, time.Since(start))
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := boundedControl(ctx, func(context.Context) error { t.Fatal("ran canceled action"); return nil }); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		d := &orderedDaemon{}
		if err := boundedControl(t.Context(), d.Start); err != nil || len(d.bounds) != 1 || d.bounds[0] != fixtureStartupTimeout {
			t.Fatal(err, d.bounds)
		}
	})
}
