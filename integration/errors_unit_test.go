package integration_test

import (
	"bytes"
	"testing"
)

func TestBinaryConfigRejectsStaleValue(t *testing.T) {
	if bytes.Equal(binaryConfigValue("previous"), binaryConfigValue("current")) {
		t.Fatal("stale config-key value would satisfy a new write")
	}
}
