package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
)

func TestFailedClientStartup(t *testing.T) {
	var c fixtureCluster
	var client *testcontainers.DockerContainer
	failure := errors.New("image missing")
	if err := c.adoptClient(client, failure); !errors.Is(err, failure) || c.Container != nil {
		t.Fatal("nil client became owned", err)
	}
	client = &testcontainers.DockerContainer{}
	if err := c.adoptClient(client, failure); !errors.Is(err, failure) || c.Container != client {
		t.Fatal("lost partial client", err)
	}
}

type removalProbe struct {
	testcontainers.Container
	called bool
}

func (p *removalProbe) Terminate(ctx context.Context, _ ...testcontainers.TerminateOption) error {
	p.called = true
	if _, ok := ctx.Deadline(); !ok {
		return errors.New("unbounded removal")
	}
	return ctx.Err()
}
func TestRemovalAfterRestoreDeadline(t *testing.T) {
	expired, cancel := context.WithTimeout(t.Context(), -time.Second)
	defer cancel()
	probe := new(removalProbe)
	c := fixtureCluster{Container: probe}
	if err := c.Terminate(expired); err != nil || !probe.called {
		t.Fatal("restore spent removal deadline", err)
	}
}

func TestMissingReportAndRemovalEvidence(t *testing.T) {
	dir := t.TempDir()
	if err := writeReport[struct{}](dir, "missing.json", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "missing.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if err := removalFailure("daemon", "owned", nil); !strings.Contains(err.Error(), "owned still exists") {
		t.Fatal(err)
	}
	var scope rbdMirrorScope
	if err := scope.teardown(t.Context(), nil, nil, nil); err != nil || !scope.finished || !scope.receipt.Cleanup.Confirmed {
		t.Fatal(scope.receipt.Cleanup, err)
	}
}
