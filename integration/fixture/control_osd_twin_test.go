package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestTwinPhaseWithoutClient(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"osd-writesame", "osd-u64-xattr"} {
		if allowTwinPhase(dir, name, "") {
			t.Fatal("missing request", name)
		}
		for raw, want := range map[string]bool{`{"phase":"execute"}`: false, `{"phase":"seed"}`: true, `{"phase":"observe"}`: true, "{": false, "{}": false} {
			if err := os.WriteFile(filepath.Join(dir, name+"-input.json"), []byte(raw), 0600); err != nil {
				t.Fatal(err)
			}
			if allowTwinPhase(dir, name, "") != want {
				t.Fatal(name, raw)
			}
		}
	}
}
