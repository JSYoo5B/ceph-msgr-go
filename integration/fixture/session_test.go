package main

import (
	"bytes"
	"regexp"
	"testing"

	"github.com/testcontainers/testcontainers-go"
)

// The line must match SESSION_MARKER of tools/native_inventory.py, which
// tools/test_native_inventory.py checks against sessionMarkerPrefix.
func TestAnnounceSessionNamesTheTestcontainersSession(t *testing.T) {
	var out bytes.Buffer
	announceSession(&out)
	want := sessionMarkerPrefix + testcontainers.SessionID() + "\n"
	if out.String() != want {
		t.Fatalf("announcement %q, want %q", out.String(), want)
	}
	if !regexp.MustCompile(`^Testcontainers session: ([0-9a-f]{64}|[0-9a-f-]{36})\n$`).MatchString(out.String()) {
		t.Fatalf("announcement %q does not match the inventory's marker", out.String())
	}
}
