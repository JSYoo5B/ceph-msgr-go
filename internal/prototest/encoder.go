package prototest

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// EncoderInputs lists the common build inputs recorded by every encoder.
var EncoderInputs = [...]string{"native_builder.py", "native_env.py", "native_features.h", "native_features.py"}

// EncoderDigest returns the digest expected in retained native receipts.
// For the SDK builder it verifies the current source before returning the
// producer digest of the builder at a6ffe1e8, before gitlinks were pinned locally.
// All other inputs must match the checkout directly.
func EncoderDigest(t testing.TB, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	current := fmt.Sprintf("%x", sha256.Sum256(data))
	if filepath.Base(path) != "native_builder.py" {
		return current
	}
	raw, err := os.ReadFile(filepath.Join(filepath.Dir(path), "native_builder_digests.json"))
	if err != nil {
		t.Fatal(err)
	}
	var pins struct{ Original, Current string }
	if err := json.Unmarshal(raw, &pins); err != nil {
		t.Fatal(err)
	}
	if pins.Current != current || pins.Original == "" || pins.Original == current {
		t.Fatal("unexpected native builder digests")
	}
	return pins.Original
}
