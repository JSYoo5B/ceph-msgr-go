package main

import "context"

// controlOSDOmapLimitRequest serves TestCephOSDOmapServerCapsIntegration's
// "limit-osd-omap" requests: apply sets omapLimitSettings on every owned OSD,
// restore returns the exact prior central entries, each behind an effective
// gate on every owned OSD (the OSD limits helpers). Teardown restores a scope the test
// left applied.
func (c *fixtureCluster) controlOSDOmapLimitRequest(ctx context.Context, out string) error {
	return c.controlOSDLimitRequest(ctx, out, "omap", &c.omapLimits, omapLimitSettings)
}

var _ = defineControl("osd-omap-limit", controlAfterRanked, (*fixtureCluster).controlOSDOmapLimitRequest)

var _ = collectDiagnosticFiles("osd-omap-limits.json", "osd-omap-caps-results.json")
