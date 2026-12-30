package main

import (
	"context"
	"errors"
)

// capOSDDefaultCrush admits one stock OSD on the three-MON fixture that
// otherwise has none. The OSD fixtures install a legacy CRUSH map, which a
// client without CRUSH features can use. Here the OSD joins the map that the
// MON created, so its tunables and bucket algorithm stay the defaults of the
// Ceph release.
var capOSDDefaultCrush = defineCapability("osd-default-crush",
	"let one test add a single stock OSD to the CRUSH map that the MON created, without installing the legacy map",
	"OSD=0 MGR_COUNT=2 RUNTIME=container MAPPED_IPV6=0", nil)

const osdDefaultCrushFile = "osd-default-crush.json"

// addDefaultCrushOSD answers "<id> <label>" with whether this run admits
// capOSDDefaultCrush. If it does, one OSD is up when the answer appears. The
// cluster owns the OSD, also after a failed start, and removes it on
// termination.
func (c *fixtureCluster) addDefaultCrushOSD(ctx context.Context, out string, fields []string) error {
	if !c.profile.admits(capOSDDefaultCrush) {
		return c.writeOSDRoleAdmission(out, fields, capOSDDefaultCrush, osdDefaultCrushFile)
	}
	osds, err := c.cluster.OSDs(ctx)
	if err != nil {
		return err
	}
	if len(osds) != 0 {
		return errors.New("default-CRUSH OSD was already added")
	}
	call, cancel := context.WithTimeout(ctx, fixtureStartupTimeout)
	defer cancel()
	if _, err = c.cluster.AddOSD(call); err != nil {
		return err
	}
	return c.writeOSDRoleAdmission(out, fields, capOSDDefaultCrush, osdDefaultCrushFile)
}

var _ = defineRequestControl("osd-default-crush", controlAfterRanked, (*fixtureCluster).addDefaultCrushOSD)

var _ = collectDiagnosticFiles(osdDefaultCrushFile)
