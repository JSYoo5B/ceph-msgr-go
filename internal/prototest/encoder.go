package prototest

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

// EncoderInputs lists the common build inputs recorded by every encoder.
var EncoderInputs = [...]string{"native_builder.py", "native_env.py", "native_features.h", "native_features.py"}

// TentacleEncoderDigest checks the last Tentacle producer before release selection.
func TentacleEncoderDigest(t testing.TB, path string) string {
	t.Helper()
	switch filepath.Base(path) {
	case "native_env.py", "osd_role_native_encoder.cc":
		return EncoderDigest(t, path)
	case "native_features.py":
		return retainedDigest(t, path, "retained")
	case "native_builder.py":
		return retainedDigest(t, path, "previous")
	}
	return EncoderDigest(t, path)
}

// EncoderDigest returns the digest expected in retained native receipts.
// Live builds are checked against the checkout independently.
func EncoderDigest(t testing.TB, path string) string {
	t.Helper()
	return retainedDigest(t, path, "original")
}

// MultiReleaseEncoderDigest checks receipts from the first multi-release builder.
func MultiReleaseEncoderDigest(t testing.TB, path string) string {
	t.Helper()
	switch filepath.Base(path) {
	case "native_features.py":
		return retainedDigest(t, path, "retained")
	case "native_builder.py", "native_env.py":
		return retainedDigest(t, path, "multirelease")
	}
	return EncoderDigest(t, path)
}

func retainedDigest(t testing.TB, path string, generation string) string {
	t.Helper()

	raw, err := os.ReadFile(filepath.Join(filepath.Dir(path), "retained_inputs.json"))
	if err != nil {
		t.Fatal(err)
	}
	var pins map[string]map[string]string
	if err := json.Unmarshal(raw, &pins); err != nil {
		t.Fatal(err)
	}
	pin, ok := pins[filepath.Base(path)]
	if !ok {
		t.Fatalf("missing retained input %s", path)
	}
	if pin[generation] == "" {
		t.Fatalf("unexpected %s encoder digest for %s", generation, filepath.Base(path))
	}
	return pin[generation]
}
