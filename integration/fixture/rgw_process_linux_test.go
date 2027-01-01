package main

import (
	"bufio"
	"context"
	"os/exec"
	"testing"
	"time"
)

// The shell stands in for go test. Its foreground child must see SIGINT
// too, even if the shell itself exits as soon as it receives the signal.
func TestRGWProcessGroupInterruptsCheckpoint(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "sh", "-c", "sh -c 'trap \"echo cleanup; exit 0\" INT; echo ready; while :; do sleep 1; done'; exit 0")
	finish := rgwProcessGroup(cmd)
	defer finish()
	cmd.WaitDelay = 5 * time.Second
	output, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	lines := bufio.NewScanner(output)
	ready := lines.Scan() && lines.Text() == "ready"
	cancel()
	cleanup := lines.Scan() && lines.Text() == "cleanup"
	err = cmd.Wait()
	if !ready || !cleanup || err == nil || lines.Err() != nil {
		t.Fatal(ready, cleanup, err, lines.Err())
	}
}
