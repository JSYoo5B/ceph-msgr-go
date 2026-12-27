package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestMonPeerSetupDiagnostics(t *testing.T) {
	dir := t.TempDir()
	input, err := json.Marshal(map[string]string{
		"id": "first", "address": "v2:127.0.0.1:21100/0", "mode": "secure",
		"fsid": "fc17292f-49d2-47cc-abed-c318007c8014", "key": strings.Repeat("x", 40),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "mon-session-input.json"), input, 0600); err != nil {
		t.Fatal(err)
	}
	for name, script := range map[string]string{
		"monmaptool": "exit 0",
		"ceph-mon":   "echo private-diagnostic >&2; exit 1",
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("#!/bin/sh\n"+script+"\n"), 0700); err != nil {
			t.Fatal(err)
		}
	}
	worker := strings.ReplaceAll(monPeerSessionWorker, "/out/", "./")
	cmd := exec.Command("python3", "-c", worker)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "PATH="+dir)
	output, err := cmd.CombinedOutput()
	if err == nil || strings.TrimSpace(string(output)) != "ceph-mon setup exit=1" {
		t.Fatal("expected only the failing MON setup step and exit status")
	}
}
