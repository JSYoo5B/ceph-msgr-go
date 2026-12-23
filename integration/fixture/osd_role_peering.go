package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// capOSDRolePeering admits the OSD role's peering and replication
// acceptance on the ordinary one-OSD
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
	if c.profile.admits(capPeeringFaults) {
		return c.writeOSDRoleAdmission(out, fields, capPeeringFaults, osdRolePeeringAdmissionFile)
	}
	return c.writeOSDRoleAdmission(out, fields, capOSDRolePeering, osdRolePeeringAdmissionFile)
}

var _ = defineRequestControl("osd-role-peering-admission", controlAfterRanked, (*fixtureCluster).osdRolePeeringAdmission)

var _ = collectDiagnosticFiles(osdRolePeeringAdmissionFile)

var capPeeringFaults = defineCapability("osd-peering-faults",
	"use 120 s tickets, restart the stock primary of the isolated Go replica and inspect its discard log",
	"OSD=1 OSD_REPLICAS=3 OSD_STORE=bluestore OSD_PROFILE=legacy-v6 SHORT_TICKETS=0 RUNTIME=container", nil)

var _ = defineRequestControl("peering-primary", controlAfterRanked, (*fixtureCluster).peeringPrimary)

func (c *fixtureCluster) peeringPrimary(ctx context.Context, out string, fields []string) error {
	if !c.profile.admits(capPeeringFaults) || len(fields) != 4 {
		return errors.New("invalid peering primary control")
	}
	id, err := strconv.Atoi(fields[2])
	if err != nil || id != 3 {
		return errors.New("expected Go osd.3")
	}
	pool, err := strconv.ParseUint(fields[3], 10, 64)
	if err != nil || pool == 0 {
		return errors.New("expected the replicated pool ID")
	}
	osds, err := c.cluster.OSDs(ctx)
	if err != nil {
		return err
	}
	for _, d := range osds {
		if d.ID != 0 {
			continue
		}
		switch fields[1] {
		case "restart":
			timeout := 30 * time.Second
			if err := boundedControl(ctx, func(call context.Context) error { return d.Stop(call, &timeout) }); err != nil {
				return err
			}
			return boundedControl(ctx, d.Start)
		case "discard":
			count := 0
			err := withContainerLog(ctx, d.Logs, func(r io.Reader) error {
				var scanErr error
				count, scanErr = peeringDiscardCount(r, pool, id, osdRoleMONLogLimit)
				return scanErr
			})
			if err != nil {
				return err
			}
			return os.WriteFile(filepath.Join(out, "peering-discards"), []byte(strconv.Itoa(count)), 0600)
		}
	}
	return errors.New("missing primary or invalid action")
}

var _ = collectDiagnosticFiles("peering-discards")

func peeringDiscardCount(r io.Reader, pool uint64, id, limit int) (int, error) {
	pg := fmt.Sprintf(" pg[%d.0(", pool)
	discard := fmt.Sprintf("can_discard_replica_op dead for 'get_down_at' %d", id)
	count := 0
	reader := &countedReader{r: io.LimitReader(r, int64(limit)+1)}
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 64<<10), 1<<20)
	for scanner.Scan() {
		if strings.Contains(scanner.Text(), pg) && strings.HasSuffix(scanner.Text(), discard) {
			count++
		}
	}
	if reader.n > int64(limit) {
		return 0, errContainerLogExceedsBound
	}
	return count, scanner.Err()
}
