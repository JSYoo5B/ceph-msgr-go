package main

import (
	"bytes"
	"encoding/json"
	"os/exec"
	"strings"
	"testing"
)

// Run the embedded decision code without loading native client bindings.
func TestNativeDriverContracts(t *testing.T) {
	token := strings.Repeat("a1", 16)
	ids := map[string][]string{}
	for _, who := range []string{"native", "go"} {
		object, id := rbdLockSetIDNames(token, who)
		ids[who] = []string{object, id}
	}
	data, err := json.Marshal(map[string]any{
		"token": token, "ids": ids, "cookie": rbdLockWrongCookie,
		"limits": []int{rbdCloneTraceLimit, rbdCloneTraceWidth, rbdCloneCopyupLimit}, "prefix": rbdCloneCopyupPrefix,
		"plans":   map[string]any{"journal": rbdJournalPlanFor(token, false), "write": rbdWritePlanFor(token), "lock": rbdLockPlanFor(token), "clone": rbdClonePlanFor(token)},
		"drivers": map[string]string{"migration": rbdMigrationNativePython, "journal": rbdJournalNativePython, "lock": rbdLockNativePython, "write": rbdWriteNativePython, "clone": rbdCloneNativePython, "cephfs": mdsCephFSNativePython, "completion": mdsCephFSCompletionNativePython, "ranks": mdsCephFSRanksNativePython},
	})
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), "python3", "-I", "testdata/driver_contract.py")
	cmd.Stdin = bytes.NewReader(data)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatal(err, string(out))
	}
}
