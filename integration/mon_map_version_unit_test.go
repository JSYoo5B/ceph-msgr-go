package integration_test

import (
	"testing"
)

func TestPinnedOSDEpochRefresh(t *testing.T) {
	// First the Go monitor is behind, then it advances past the first
	// native observation before the next pair of reads.
	attempt := 0
	got, native := pinnedOSDEpochs(func() uint64 { return []uint64{7, 9}[attempt] },
		func() uint64 { return []uint64{8, 9}[attempt] },
		func() bool { attempt++; return attempt < 2 })
	if got != 9 || native != 9 {
		t.Fatal("failed to observe convergence", got, native)
	}
}
