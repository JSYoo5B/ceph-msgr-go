package integration_test

import (
	"testing"
)

func TestCopyLossShardObservation(t *testing.T) {
	zero, one, two := 0, 1, 2
	user := uint64(41)
	other := uint64(40)
	const object, version = "4:a1b2c3d4:::dst:head", "33'12"
	entry := pgHistoryLocation{Tier: "log", Index: 7, Version: version, Op: "modify", Object: object, ReturnCode: &zero}
	extra := pgHistoryLocation{Tier: "extra_reqids", Index: 7, ExtraIndex: &one, Version: version, Op: "modify", Object: object, UserVersion: &user}
	if index, err := copyLossShardObservation([]pgHistoryLocation{entry}, []pgHistoryLocation{extra}, [][]pgHistoryLocation{nil, nil}, "modify", object, version, user); err != nil || index != 1 {
		t.Fatalf("accepted shape refused: %d %v", index, err)
	}
	for _, logged := range []string{"modify", "replace"} {
		for _, want := range []string{"modify", "replace"} {
			e, x := entry, extra
			e.Op, x.Op = logged, logged
			if _, err := copyLossShardObservation([]pgHistoryLocation{e}, []pgHistoryLocation{x}, nil, want, object, version, user); (err == nil) != (logged == want) {
				t.Errorf("a logged %s where %s is wanted: %v", logged, want, err)
			}
		}
	}
	edit := func(f func(*pgHistoryLocation)) []pgHistoryLocation {
		l := extra
		f(&l)
		return []pgHistoryLocation{l}
	}
	for name, c := range map[string]struct {
		copyKey, write []pgHistoryLocation
		absent         [][]pgHistoryLocation
	}{
		"copy missing":                {copyKey: nil, write: []pgHistoryLocation{extra}, absent: nil},
		"copy twice":                  {copyKey: []pgHistoryLocation{entry, entry}, write: []pgHistoryLocation{extra}, absent: nil},
		"copy at another version":     {copyKey: []pgHistoryLocation{{Tier: "log", Index: 7, Version: "33'13", Op: "modify", Object: object, ReturnCode: &zero}}, write: []pgHistoryLocation{extra}, absent: nil},
		"write missing":               {copyKey: []pgHistoryLocation{entry}, write: nil, absent: nil},
		"write twice":                 {copyKey: []pgHistoryLocation{entry}, write: []pgHistoryLocation{extra, extra}, absent: nil},
		"write as an ordinary entry":  {copyKey: []pgHistoryLocation{entry}, write: edit(func(l *pgHistoryLocation) { l.Tier, l.ExtraIndex = "log", nil }), absent: nil},
		"write as the newest extra":   {copyKey: []pgHistoryLocation{entry}, write: edit(func(l *pgHistoryLocation) { l.ExtraIndex = &zero }), absent: nil},
		"write as the third extra":    {copyKey: []pgHistoryLocation{entry}, write: edit(func(l *pgHistoryLocation) { l.ExtraIndex = &two }), absent: nil},
		"write on another entry":      {copyKey: []pgHistoryLocation{entry}, write: edit(func(l *pgHistoryLocation) { l.Index = 6 }), absent: nil},
		"write with another version":  {copyKey: []pgHistoryLocation{entry}, write: edit(func(l *pgHistoryLocation) { l.UserVersion = &other }), absent: nil},
		"write without user version":  {copyKey: []pgHistoryLocation{entry}, write: edit(func(l *pgHistoryLocation) { l.UserVersion = nil }), absent: nil},
		"lost blocker on a shard":     {copyKey: []pgHistoryLocation{entry}, write: []pgHistoryLocation{extra}, absent: [][]pgHistoryLocation{nil, {entry}}},
		"near miss of the copy found": {copyKey: []pgHistoryLocation{entry}, write: []pgHistoryLocation{extra}, absent: [][]pgHistoryLocation{{entry}}},
	} {
		if _, err := copyLossShardObservation(c.copyKey, c.write, c.absent, "modify", object, version, user); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestCopyLossLostShardObservation(t *testing.T) {
	zero := 0
	entry := pgHistoryLocation{Tier: "log", Index: 7, Version: "33'12", Op: "modify", Object: "4:a1b2c3d4:::dst:head", ReturnCode: &zero}
	if err := copyLossLostShardObservation([][]pgHistoryLocation{nil, nil, nil, nil, nil}); err != nil {
		t.Fatal("an empty log refused:", err)
	}
	for i := range 5 {
		targets := make([][]pgHistoryLocation, 5)
		targets[i] = []pgHistoryLocation{entry}
		if err := copyLossLostShardObservation(targets); err == nil {
			t.Errorf("identity %d before any resubmission accepted", i)
		}
	}
}
