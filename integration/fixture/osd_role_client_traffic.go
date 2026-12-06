package main

import "context"

// capOSDRoleClientTraffic admits the OSD role's client-traffic acceptance
// (integration/osd_role_client_traffic_test.go) on the ordinary one-OSD
// container fixture. Its test boots an extra OSD identity served by a Go
// OSD daemon on the test host, places it under a CRUSH root and rule of its
// own, creates a pool there and a second pool on the stock osd.0, sends
// stock librados and the stock osd.0's Objecter to the Go OSD, and removes
// the pools, rule, CRUSH root and identity again. The fixture itself changes
// nothing for it; the capability keeps those cluster changes out of the
// broad one-OSD suites.
var capOSDRoleClientTraffic = defineCapability("osd-role-client-traffic",
	"let one test boot an extra OSD identity served by a Go OSD daemon, place pools on it and on osd.0, and remove them again",
	"OSD=1 OSD_REPLICAS=1 RUNTIME=container", nil)

const osdRoleClientAdmissionFile = "osd-role-client-admission.json"

// osdRoleClientAdmission answers "<id> <label>": whether this run admits
// capOSDRoleClientTraffic. It reads nothing from the cluster.
func (c *fixtureCluster) osdRoleClientAdmission(_ context.Context, out string, fields []string) error {
	return c.writeOSDRoleAdmission(out, fields, capOSDRoleClientTraffic, osdRoleClientAdmissionFile)
}

var _ = defineRequestControl("osd-role-client-admission", controlAfterRanked, (*fixtureCluster).osdRoleClientAdmission)

var _ = collectDiagnosticFiles(osdRoleClientAdmissionFile)
