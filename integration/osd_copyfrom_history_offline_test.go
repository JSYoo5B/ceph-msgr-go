package integration_test

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestCopyOverwriteOpFollowsTheRelease(t *testing.T) {
	t.Setenv("CEPH_MSGR_CONTROL_DIR", "")
	if op := copyOverwriteOp(); op != "modify" {
		t.Error("without a cluster an overwriting copy is", op)
	}
	for number, want := range map[int]string{20: "modify", 21: "replace"} {
		dir := t.TempDir()
		release := fmt.Sprintf(`{"family":"synthetic","number":%d,"version":"%d.2.0","commit":"%040d","image":"synthetic"}`, number, number, 0)
		if err := os.WriteFile(filepath.Join(dir, "ceph-release.json"), []byte(release), 0644); err != nil {
			t.Fatal(err)
		}
		t.Setenv("CEPH_MSGR_CONTROL_DIR", dir)
		if op := copyOverwriteOp(); op != want {
			t.Errorf("on Ceph %d an overwriting copy is %q, not %q", number, op, want)
		}
	}
}

func TestCopyFromDestinationHistoryBinding(t *testing.T) {
	zero, one, seven := 0, 1, uint64(7)
	want := copyFromHistoryWant{op: "modify", object: "3:0000002a:::dst:head", version: "20'1", sourceUserVersion: 7}
	entry := pgHistoryLocation{Tier: "log", Index: 0, Version: "20'1", Op: "modify", Object: want.object, ReturnCode: &zero}
	extra := pgHistoryLocation{Tier: "extra_reqids", Index: 0, ExtraIndex: &zero, Version: "20'1", Op: "modify", Object: want.object, UserVersion: &seven}
	if err := copyFromDestinationBinding([]pgHistoryLocation{entry}, []pgHistoryLocation{extra}, want); err != nil {
		t.Fatal("bound destination entry refused:", err)
	}
	change := func(l pgHistoryLocation, edit func(*pgHistoryLocation)) []pgHistoryLocation {
		edit(&l)
		return []pgHistoryLocation{l}
	}
	six, failed := uint64(6), -5
	for name, c := range map[string]struct {
		copyKey, sourceKey []pgHistoryLocation
	}{
		"copy missing":                {copyKey: nil, sourceKey: []pgHistoryLocation{extra}},
		"copy twice":                  {copyKey: []pgHistoryLocation{entry, entry}, sourceKey: []pgHistoryLocation{extra}},
		"copy only a duplicate":       {copyKey: change(entry, func(l *pgHistoryLocation) { l.Tier, l.Op, l.Object, l.ReturnCode = "dups", "", "", nil }), sourceKey: []pgHistoryLocation{extra}},
		"copy is an extra request ID": {copyKey: change(extra, func(*pgHistoryLocation) {}), sourceKey: []pgHistoryLocation{extra}},
		"copy entry failed":           {copyKey: change(entry, func(l *pgHistoryLocation) { l.ReturnCode = &failed }), sourceKey: []pgHistoryLocation{extra}},
		"copy entry is a delete":      {copyKey: change(entry, func(l *pgHistoryLocation) { l.Op = "delete" }), sourceKey: change(extra, func(l *pgHistoryLocation) { l.Op = "delete" })},
		"copy is a replace":           {copyKey: change(entry, func(l *pgHistoryLocation) { l.Op = "replace" }), sourceKey: change(extra, func(l *pgHistoryLocation) { l.Op = "replace" })},
		"copy on another object":      {copyKey: change(entry, func(l *pgHistoryLocation) { l.Object = "3:0000002a:::other:head" }), sourceKey: change(extra, func(l *pgHistoryLocation) { l.Object = "3:0000002a:::other:head" })},
		"copy at another version":     {copyKey: change(entry, func(l *pgHistoryLocation) { l.Version = "20'2" }), sourceKey: change(extra, func(l *pgHistoryLocation) { l.Version = "20'2" })},
		"source missing":              {copyKey: []pgHistoryLocation{entry}, sourceKey: nil},
		"source twice":                {copyKey: []pgHistoryLocation{entry}, sourceKey: []pgHistoryLocation{extra, extra}},
		"source as its own entry":     {copyKey: []pgHistoryLocation{entry}, sourceKey: change(entry, func(l *pgHistoryLocation) { l.Index, l.Version = 1, "20'2" })},
		"source only a duplicate":     {copyKey: []pgHistoryLocation{entry}, sourceKey: change(extra, func(l *pgHistoryLocation) { l.Tier, l.ExtraIndex, l.UserVersion = "dups", nil, nil })},
		"source on another entry":     {copyKey: []pgHistoryLocation{entry}, sourceKey: change(extra, func(l *pgHistoryLocation) { l.Index, l.Version = 1, "20'2" })},
		"source on another object":    {copyKey: []pgHistoryLocation{entry}, sourceKey: change(extra, func(l *pgHistoryLocation) { l.Object = "3:0000002a:::other:head" })},
		"source not the first extra":  {copyKey: []pgHistoryLocation{entry}, sourceKey: change(extra, func(l *pgHistoryLocation) { l.ExtraIndex = &one })},
		"other source user version":   {copyKey: []pgHistoryLocation{entry}, sourceKey: change(extra, func(l *pgHistoryLocation) { l.UserVersion = &six })},
		"source user version missing": {copyKey: []pgHistoryLocation{entry}, sourceKey: change(extra, func(l *pgHistoryLocation) { l.UserVersion = nil })},
	} {
		if err := copyFromDestinationBinding(c.copyKey, c.sourceKey, want); err == nil {
			t.Error("unbound destination history accepted:", name)
		}
	}
	// A copy that replaced its destination on Umbrella.
	want.op = "replace"
	if err := copyFromDestinationBinding([]pgHistoryLocation{entry}, []pgHistoryLocation{extra}, want); err == nil {
		t.Error("a modify accepted for a replaced destination")
	}
	entry.Op, extra.Op = "replace", "replace"
	if err := copyFromDestinationBinding([]pgHistoryLocation{entry}, []pgHistoryLocation{extra}, want); err != nil {
		t.Error("a replaced destination refused:", err)
	}
}
