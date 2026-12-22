package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
)

const scrubDecisionFile = "osd-scrub-decision.json"

var _ = defineRequestControl("osd-scrub", controlAfterRanked, (*fixtureCluster).scrubDecision)
var _ = collectDiagnosticFiles(scrubDecisionFile)

// scrubDecision implements the replica policy for the isolated empty PG.
// ScrubMap 3/2 has three empty collections followed by two zero eversion_t
// values (Ceph v20.2.4 src/osd/osd_types.cc). No writes enter this PG.
func (c *fixtureCluster) scrubDecision(_ context.Context, out string, fields []string) error {
	if !c.profile.admits(capOSDRolePeering) || len(fields) != 2 {
		return errors.New("invalid scrub decision request")
	}
	var result struct {
		Grant bool
		Map   []byte
	}
	switch fields[1] {
	case "reserve":
		result.Grant = true
	case "chunk":
		result.Map = make([]byte, 42)
		copy(result.Map, []byte{3, 2, 36})
	default:
		return errors.New("unknown scrub action")
	}
	b, err := json.Marshal(result)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(out, scrubDecisionFile), b, 0644)
}
