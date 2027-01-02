package main

import (
	"bytes"
	"encoding/json"
	"maps"
	"os/exec"
	"slices"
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
	driverActions := map[string][3]bool{}
	addJournal := func(actions []string) {
		for _, action := range actions {
			if !diagnosticFiles["rbd-journal-"+action+".json"] {
				t.Errorf("missing journal receipt for %s", action)
			}
			if rbdJournalHeldAdmin(action) || rbdJournalFencedAdmin(action) || action == "advance-map" {
				continue
			}
			driverActions[action] = [3]bool{rbdJournalInspected(action), rbdJournalBlocklisted(action), rbdJournalLockLogged(action)}
		}
	}
	addJournal(rbdJournalActions)
	for _, seq := range journalSequences {
		addJournal(seq.actions)
	}
	lockActions := slices.Concat(rbdLockActions, rbdLockOwnerLossActions, rbdLockOwnerLossPendingActions)
	lockActions = slices.DeleteFunc(lockActions, func(a string) bool { return a == "advance-map" })
	data, err := json.Marshal(map[string]any{
		"journal_flags": driverActions,
		"actions":       map[string][]string{"base": {rbdBaseSetup, rbdBaseWatch}, "journal": slices.Sorted(maps.Keys(driverActions)), "lock": lockActions, "write": rbdWriteActions, "clone": rbdCloneActions, "migration": rbdMigrationActions, "migration_sources": rbdMigrationSourcesActions, "group": rbdGroupActions},
		"token":         token, "ids": ids, "cookie": rbdLockWrongCookie,
		"limits": []int{rbdCloneTraceLimit, rbdCloneTraceWidth, rbdCloneCopyupLimit}, "prefix": rbdCloneCopyupPrefix,
		"plans":   map[string]any{"journal": rbdJournalPlanFor(token, false), "write": rbdWritePlanFor(token), "lock": rbdLockPlanFor(token), "clone": rbdClonePlanFor(token)},
		"drivers": map[string]string{"base": rbdBaseNativePython, "group": rbdGroupNativePython, "migration_sources": rbdMigrationSourcesNativePython, "migration": rbdMigrationNativePython, "journal": rbdJournalNativePython, "lock": rbdLockNativePython, "write": rbdWriteNativePython, "clone": rbdCloneNativePython, "cephfs": mdsCephFSNativePython, "completion": mdsCephFSCompletionNativePython, "ranks": mdsCephFSRanksNativePython},
	})
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), fixturePython(t), "-I", "testdata/driver_contract.py")
	cmd.Stdin = bytes.NewReader(data)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatal(err, string(out))
	}
}

// Python is required by the offline fixture suite, including driver checks.
func fixturePython(t *testing.T) string {
	t.Helper()
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Fatal(err)
	}
	return python
}
