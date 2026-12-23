package main

import (
	"strings"
	"testing"
)

// A transport failure must not stand in for a local refusal.
func wrongRefusal(t *testing.T, err error, reason string) bool {
	t.Helper()
	if err == nil || reason == "" || !strings.Contains(err.Error(), reason) {
		t.Logf("want refusal containing %q, got %v", reason, err)
		return true
	}
	return false
}
