package integration_test

import (
	"os"
	"testing"
)

// A broad native suite must skip this fault before reading any fixture input.
// The empty private directory deliberately cannot satisfy osdFixture.
func TestCopyFromMultiChunkLateErrorRequiresExclusiveMarker(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("CEPH_MSGR_NATIVE_COPYFROM_MULTICHUNK_ERROR", "")
	t.Setenv("CEPH_MSGR_NATIVE_COPYFROM_LATE_ERROR", "1")
	t.Setenv("CEPH_MSGR_TEST_OSD", "1")
	t.Setenv("CEPH_MSGR_TEST_OSD_STORE", "bluestore")
	t.Setenv("CEPH_MSGR_TEST_OSD_REPLICAS", "1")
	t.Setenv("CEPH_MSGR_CONTROL_DIR", dir)
	if !t.Run("unselected", TestCephOSDCopyFromMultiChunkLateErrorIntegration) {
		t.Fatal("unselected fault accessed the fixture")
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 0 {
		t.Fatal("unselected fault published a fixture control", err)
	}
}
