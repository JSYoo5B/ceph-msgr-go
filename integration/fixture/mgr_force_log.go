package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"time"
)

// At debug_osd 10 the stock primary logs do_peering_event after fast
// dispatch and dequeue. Ignore the earlier receive and queue messages.
// Ceph v20.2.4 src/osd/OSD.cc and src/osd/PeeringState.h.
var forcePGEvent = regexp.MustCompile(`(?m) osd\.0 pg_epoch: [0-9]+ pg\[([0-9]+)\.0\([^\n]*\] do_peering_event: epoch_sent: [0-9]+ epoch_requested: [0-9]+ (SetForceRecovery|UnsetForceRecovery)[ \t\r]*$`)

func forceEvents(log []byte, pool string) []string {
	var events []string
	for _, match := range forcePGEvent.FindAllSubmatch(log, -1) {
		if string(match[1]) == pool {
			events = append(events, string(match[2]))
		}
	}
	return events
}

// mgrForceLog returns only the ordered force events for the selected
// single-PG pool. No log lines or process addresses leave the fixture.
func (c *fixtureCluster) mgrForceLog(ctx context.Context, out string, fields []string) error {
	if len(fields) != 2 || !c.profile.admits(capMgrDaemonControl) {
		return errors.New("invalid MGR force log request")
	}
	pool, err := strconv.ParseUint(fields[1], 10, 63)
	if err != nil || pool == 0 {
		return errors.New("invalid force log pool")
	}
	d, err := c.daemon(ctx, "osd", "0")
	if err != nil {
		return err
	}
	call, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	log, err := readCompleteContainerLog(call, d.Logs, 32<<20)
	if err != nil {
		return err
	}
	data, err := json.Marshal(forceEvents(log, fields[1]))
	if err != nil {
		return err
	}
	tmp := filepath.Join(out, "mgr-force-log.tmp")
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(out, "mgr-force-log.json"))
}

var _ = defineRequestControl("mgr-force-log", controlAfterRanked, (*fixtureCluster).mgrForceLog)
var _ = collectDiagnosticFiles("mgr-force-log.json")
