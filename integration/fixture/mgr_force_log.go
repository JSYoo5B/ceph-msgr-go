package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"time"
)

// At debug_osd 10 the stock primary logs do_peering_event after fast
// dispatch and dequeue. Ignore the earlier receive and queue messages.
// Ceph v20.2.4 PG::do_peering_event in src/osd/PG.cc.
var forcePGEvent = regexp.MustCompile(`(?m) osd\.0 pg_epoch: [0-9]+ pg\[([0-9]+)\.0\([^\n]*\] do_peering_event: epoch_sent: [0-9]+ epoch_requested: [0-9]+ (SetForceRecovery|UnsetForceRecovery)[ \t\r]*$`)

// The control reads osd.0 for one replicated PG with seed zero.
// A malformed dispatch line for that PG cannot prove absence of a force.
func forceEvents(log []byte, pool, release string) ([]string, error) {
	var events []string
	target := []byte("pg[" + pool + ".0(")
	number := 0
	for line := range bytes.Lines(log) {
		number++
		if !bytes.Contains(line, target) || !bytes.Contains(line, []byte("do_peering_event")) || !bytes.Contains(line, []byte("ForceRecovery")) {
			continue
		}
		match := forcePGEvent.FindSubmatch(line)
		if match == nil || string(match[1]) != pool {
			return nil, fmt.Errorf("unrecognized force event on Ceph %s for PG %s.0 at line %d", release, pool, number)
		}
		events = append(events, string(match[2]))
	}
	return events, nil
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
	events, err := forceEvents(log, fields[1], c.profile.release().Version)
	if err != nil {
		return err
	}
	data, err := json.Marshal(events)
	if err != nil {
		return err
	}
	return publishAckData(out, "mgr-force-log.json", data)
}

var _ = defineRequestControl("mgr-force-log", controlAfterRanked, (*fixtureCluster).mgrForceLog)
var _ = collectDiagnosticFiles("mgr-force-log.json")
