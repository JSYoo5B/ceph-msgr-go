package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
)

// capOSDRecoveryPaths admits the log-recovery and backfill attribution of
// one owned one-PG pool on the three BlueStore OSDs
// (integration/osd_recovery_backfill_test.go). The fixture itself changes
// nothing for it: the test stops and starts OSDs through the daemon control,
// holds norecover and nobackfill and bounds the PG log through the owned-pool
// oracle, and restores each. The capability keeps those steps out of the
// broad three-OSD suites, which run every test of the topology.
var capOSDRecoveryPaths = defineCapability("osd-recovery-paths",
	"let one test stop OSDs of an owned one-PG pool, hold norecover and nobackfill and bound the PG log to attribute log recovery and backfill",
	"OSD=1 OSD_STORE=bluestore OSD_REPLICAS=3", nil)

const osdPathAdmissionFile = "osd-path-admission.json"

// osdPathCapabilities are the capabilities osd-path-admission answers for.
var osdPathCapabilities = map[string]*fixtureCapability{
	"osd-heartbeat":      capOSDHeartbeat,
	"osd-recovery-paths": capOSDRecoveryPaths,
}

// osdPathAdmission answers "<id> <capability>": whether this run admits the
// capability, so a test that a broad suite also selects can skip without
// touching the cluster. It reads nothing from the cluster.
func (c *fixtureCluster) osdPathAdmission(_ context.Context, out string, fields []string) error {
	if len(fields) != 2 || osdPathCapabilities[fields[1]] == nil {
		return errors.New("invalid OSD path admission request")
	}
	data, err := json.Marshal(map[string]any{"capability": fields[1], "admitted": c.profile.admits(osdPathCapabilities[fields[1]])})
	if err != nil {
		return err
	}
	temporary := filepath.Join(out, "osd-path-admission.tmp")
	if err := os.WriteFile(temporary, data, 0o644); err != nil {
		return err
	}
	return os.Rename(temporary, filepath.Join(out, osdPathAdmissionFile))
}

var _ = defineRequestControl("osd-path-admission", controlAfterRanked, (*fixtureCluster).osdPathAdmission)

var _ = collectDiagnosticFiles(osdPathAdmissionFile)
