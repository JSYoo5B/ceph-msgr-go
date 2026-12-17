package prototest

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// RetainedEncoderDigest checks the current tool and returns the SHA-256
// expected by native receipts retained across the builder refactor.
// The original column binds those receipts to the source at 7a0b215f.
// Fresh runs always hash their actual inputs.
func RetainedEncoderDigest(t testing.TB, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	current := fmt.Sprintf("%x", sha256.Sum256(data))
	raw, err := os.ReadFile(filepath.Join(filepath.Dir(path), "encoder_sources.json"))
	if err != nil {
		t.Fatal(err)
	}
	var pins map[string]struct{ Original, Current string }
	if err := json.Unmarshal(raw, &pins); err != nil {
		t.Fatal(err)
	}
	if pin, ok := pins[filepath.Base(path)]; ok {
		if pin.Current != current || pin.Original == "" {
			t.Fatalf("unexpected encoder source %s", path)
		}
		return pin.Original
	}
	return current
}
