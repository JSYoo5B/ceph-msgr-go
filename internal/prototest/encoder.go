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

// CurrentEncoderDigest hashes a build input for receipts regenerated
// with the checked-out builder.
func CurrentEncoderDigest(t testing.TB, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("%x", sha256.Sum256(data))
}

// EncoderDigest returns the digest expected in retained native receipts.
// It checks the current source against its pin for tools changed since
// generation. Other inputs must match the checkout directly.
func EncoderDigest(t testing.TB, path string) string {
	t.Helper()
	current := CurrentEncoderDigest(t, path)
	raw, err := os.ReadFile(filepath.Join(filepath.Dir(path), "native_builder_digests.json"))
	if err != nil {
		t.Fatal(err)
	}
	var pins map[string]struct{ Original, Current string }
	if err := json.Unmarshal(raw, &pins); err != nil {
		t.Fatal(err)
	}
	pin, ok := pins[filepath.Base(path)]
	if !ok {
		return current
	}
	if pin.Current != current || pin.Original == "" || pin.Original == current {
		t.Fatalf("unexpected native encoder digests for %s", filepath.Base(path))
	}
	return pin.Original
}
