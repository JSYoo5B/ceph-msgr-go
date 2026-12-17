package main

import (
	"maps"
	"testing"
)

// legacySplitSelectors are the three selectors of two tests each that the
// capability rows split into one row per test; the legacy admission is
// evaluated with the selector the new single-test row was split from.
var legacySplitSelectors = map[string]string{
	"^TestCephMonMapVersionConnectedKillIntegration$":                      "^TestCephMonMapVersion(ConnectedKill|UnprocessedKill)Integration$",
	"^TestCephMonMapVersionUnprocessedKillIntegration$":                    "^TestCephMonMapVersion(ConnectedKill|UnprocessedKill)Integration$",
	"^TestCephOSDErasureOptimizedK2M2Integration$":                         "^TestCephOSDErasureOptimizedK2M2(Failover)?Integration$",
	"^TestCephOSDErasureOptimizedK2M2FailoverIntegration$":                 "^TestCephOSDErasureOptimizedK2M2(Failover)?Integration$",
	"^TestCephOSDErasureOptimizedK2M2InFlightMutationIntegration$":         "^TestCephOSDErasureOptimizedK2M2(InFlightMutation|SnapshotAndDegradedWrite)Integration$",
	"^TestCephOSDErasureOptimizedK2M2SnapshotAndDegradedWriteIntegration$": "^TestCephOSDErasureOptimizedK2M2(InFlightMutation|SnapshotAndDegradedWrite)Integration$",
}

// The three legacy selections of two tests each keep no mode of their own:
// with or without a declaration, MON SIGKILL and the four-OSD topology are
// refused to them, and their tests run from the split rows instead.
func TestJoinedLegacySelectionsNoLongerAdmitModes(t *testing.T) {
	for _, row := range ciRepositoryCatalog(t) {
		joined, ok := legacySplitSelectors[row.Params["test_run"]]
		if !ok {
			continue
		}
		for _, capabilities := range []string{"", row.Params["capabilities"]} {
			params := maps.Clone(row.Params)
			params["test_run"], params["capabilities"] = joined, capabilities
			env := ciRowEnvironment(t, params)
			p, err := loadProfile(func(name string) string { return env[name] })
			if err == nil && (p.forcedKillAdmitted("mon") || p.osdTopology().erasureCapacity != "") {
				t.Fatalf("%s: joined selection %s [%s] admitted a mode", row.ID, joined, capabilities)
			}
		}
	}
}
