package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
)

// capOSDRoleControl admits the OSD daemon-role acceptance
// (integration/osd_role_control_test.go) on the ordinary one-OSD container
// fixture. Its test creates an extra OSD identity with `osd new` and its own
// osd.<id> key, boots it from a Go OSDDaemon whose endpoints are listeners
// on the test host, has the stock osd.0 heartbeat it, marks it down through
// MOSDMarkMeDown and purges it again. The fixture itself changes nothing
// for it; the capability keeps those cluster changes out of the broad
// one-OSD suites, which run every test of the topology.
var capOSDRoleControl = defineCapability("osd-role-control",
	"let one test create, boot, mark down and purge an extra OSD identity served by a Go OSD daemon on the test host",
	"OSD=1 OSD_REPLICAS=1 RUNTIME=container", nil)

const osdRoleAdmissionFile = "osd-role-admission.json"

// osdRoleAdmission answers "<id> <label>": whether this run admits
// capOSDRoleControl. It reads nothing from the cluster.
func (c *fixtureCluster) osdRoleAdmission(_ context.Context, out string, fields []string) error {
	if len(fields) != 2 {
		return errors.New("invalid OSD role admission request")
	}
	data, err := json.Marshal(map[string]any{"label": fields[1], "admitted": c.profile.admits(capOSDRoleControl)})
	if err != nil {
		return err
	}
	temporary := filepath.Join(out, "osd-role-admission.tmp")
	if err := os.WriteFile(temporary, data, 0o644); err != nil {
		return err
	}
	return os.Rename(temporary, filepath.Join(out, osdRoleAdmissionFile))
}

var _ = defineRequestControl("osd-role-admission", controlAfterRanked, (*fixtureCluster).osdRoleAdmission)

var _ = collectDiagnosticFiles(osdRoleAdmissionFile)
