package prototest

import (
	"crypto/sha256"
	"fmt"
	"os"
	"testing"
)

// EncoderInputs lists the common build inputs recorded by every encoder.
var EncoderInputs = [...]string{"native_builder.py", "native_env.py", "native_features.h", "native_features.py"}

// EncoderDigest hashes the checked-out producer itself.
func EncoderDigest(t testing.TB, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("%x", sha256.Sum256(data))
}
