package main

import "context"

// capOSDRolePeering admits the OSD role's peering and replication
// acceptance (integration/osd_role_peering_test.go) on the ordinary one-OSD
// container fixture. Its test boots an extra OSD identity served by a Go OSD
// daemon on the test host, adds it to the default CRUSH root with weight 0
// (CRUSH maps no PG to it), creates a size-2 pool whose one PG an explicit
// pg_upmap places on osd.0 (primary) and the Go OSD, so the stock primary
// peers with and replicates to the Go OSD, and removes the pool, rule,
// CRUSH item and identity again. The fixture itself changes nothing for it;
// the capability keeps those cluster changes out of the broad one-OSD
// suites.
var capOSDRolePeering = defineCapability("osd-role-peering",
	"let one test boot an extra OSD identity served by a Go OSD daemon as the replica of a stock primary, and remove it again",
	"OSD=1 OSD_REPLICAS=1 RUNTIME=container", nil)

const osdRolePeeringAdmissionFile = "osd-role-peering-admission.json"

// osdRolePeeringAdmission answers "<id> <label>": whether this run admits
// capOSDRolePeering. It reads nothing from the cluster.
func (c *fixtureCluster) osdRolePeeringAdmission(_ context.Context, out string, fields []string) error {
	return c.writeOSDRoleAdmission(out, fields, capOSDRolePeering, osdRolePeeringAdmissionFile)
}

var _ = defineRequestControl("osd-role-peering-admission", controlAfterRanked, (*fixtureCluster).osdRolePeeringAdmission)

var _ = collectDiagnosticFiles(osdRolePeeringAdmissionFile)
