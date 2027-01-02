package integration_test

import "testing"

// mdsPhase keeps steps that share a live daemon or a fault injection on the
// test goroutine. Their consumers and cleanup callbacks hold this same T.
func mdsPhase(t *testing.T, name string, run func()) {
	t.Helper()
	t.Log("MDS phase", name)
	run()
}
