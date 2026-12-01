package integration_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// osdPathAdmitted asks the fixture whether this run admits capability
// (integration/fixture/osd_path_admission.go). A broad suite that also
// selects a test of these capabilities does not admit it.
func osdPathAdmitted(t *testing.T, ctx context.Context, capability string) bool {
	t.Helper()
	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if err := testcluster.RequestControl(ctx, dir, "osd-path-admission", "osd-path-admission-completed", capability); err != nil {
		t.Fatal("OSD path admission:", err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "osd-path-admission.json"))
	var answer struct {
		Capability string `json:"capability"`
		Admitted   bool   `json:"admitted"`
	}
	if err != nil || json.Unmarshal(data, &answer) != nil || answer.Capability != capability {
		t.Fatal("OSD path admission receipt:", err, string(data))
	}
	return answer.Admitted
}
