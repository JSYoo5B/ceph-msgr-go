package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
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
	return c.writeOSDRoleAdmission(out, fields, capOSDRoleControl, osdRoleAdmissionFile)
}

// writeOSDRoleAdmission answers "<id> <label>" with whether this run admits
// capability in file.
func (c *fixtureCluster) writeOSDRoleAdmission(out string, fields []string, capability *fixtureCapability, file string) error {
	if len(fields) != 2 {
		return errors.New("invalid OSD role admission request")
	}
	data, err := json.Marshal(map[string]any{"label": fields[1], "admitted": c.profile.admits(capability)})
	if err != nil {
		return err
	}
	temporary := filepath.Join(out, file+".tmp")
	if err := os.WriteFile(temporary, data, 0o644); err != nil {
		return err
	}
	return os.Rename(temporary, filepath.Join(out, file))
}

var _ = defineRequestControl("osd-role-admission", controlAfterRanked, (*fixtureCluster).osdRoleAdmission)

var _ = collectDiagnosticFiles(osdRoleAdmissionFile)

// osdRoleMONLogLimit bounds the complete log of one MON that one
// osd-role-mon-log request scans. The OSD role test raises debug_mon to 7
// only around its boot refusals.
const osdRoleMONLogLimit = 256 << 20

// osdRoleMONLogCounts counts, in the MON logs, the lines the pinned
// ceph/ceph/blob/v20.2.4/src/mon/OSDMonitor.cc writes for the OSD role test's
// subject osd.<osd> and the stock osd.<peer>. A MON writes every cluster log
// entry it emits, debug ones included, to its own log at level 0
// (ceph/ceph/blob/v20.2.4/src/common/LogClient.cc LogChannel::do_log), so the
// cluster log entries below are counted there too; a MON that also copies
// the cluster log to its output counts an entry twice, so counts only grow
// and are compared before and after a step.
//
// preprocess_boot ignores an MOSDBoot without a reply and logs, on the MON
// that received it:
//
//   - Caps: dout(0) "got preprocess_boot message from entity with
//     insufficient caps" (the line names no entity).
//   - FSID: dout(0) "preprocess_boot on fsid <sent> != <cluster>", counted
//     only for the sent FSID the request names.
//   - Reef: cluster log info "disallowing boot of OSD osd.<osd> <addrs>
//     because the osd lacks CEPH_FEATURE_SERVER_REEF".
//   - UUID: dout(7) "preprocess_boot from osd.<osd> <addrs> clashes with
//     existing osd: different fsid".
//
// prepare_failure, check_failure and prepare_mark_me_dead log to the
// cluster log:
//
//   - Reported and Canceled: debug "osd.<peer> reported failed by
//     osd.<osd>" and "osd.<peer> failure report canceled by osd.<osd>".
//   - ReportedByPeer: debug "osd.<osd> reported failed by osd.<peer>".
//   - Failed: info "osd.<osd> failed (<location>) (<n> reporters from
//     different <level> after <t> >= grace <g>)".
//   - MarkedDead: info "osd.<osd> marked itself dead as of e<epoch>".
//
// The receipt holds counts, no log text.
type osdRoleMONLogCounts struct {
	Label          string `json:"label"`
	Admitted       bool   `json:"admitted"`
	Caps           int    `json:"caps"`
	FSID           int    `json:"fsid"`
	Reef           int    `json:"reef"`
	UUID           int    `json:"uuid"`
	Reported       int    `json:"reported"`
	Canceled       int    `json:"canceled"`
	ReportedByPeer int    `json:"reported_by_peer"`
	Failed         int    `json:"failed"`
	MarkedDead     int    `json:"marked_dead"`
}

// scanOSDRoleMONLog adds one complete MON log's lines for osd, the stock
// peer and the sent fsid to counts, reading at most limit bytes.
func scanOSDRoleMONLog(r io.Reader, osd, peer int, fsid string, limit int, counts *osdRoleMONLogCounts) error {
	counted := &countedReader{r: io.LimitReader(r, int64(limit)+1)}
	scanner := bufio.NewScanner(counted)
	scanner.Buffer(make([]byte, 64<<10), 1<<20)
	subject, stock := fmt.Sprintf("osd.%d", osd), fmt.Sprintf("osd.%d", peer)
	from := "preprocess_boot from " + subject + " "
	sent := "preprocess_boot on fsid " + fsid + " != "
	reef := "disallowing boot of OSD " + subject + " "
	reported := stock + " reported failed by " + subject
	canceled := stock + " failure report canceled by " + subject
	reportedByPeer := subject + " reported failed by " + stock
	failed := subject + " failed ("
	dead := subject + " marked itself dead as of e"
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		switch {
		case strings.Contains(line, "got preprocess_boot message from entity with insufficient caps"):
			counts.Caps++
		case strings.Contains(line, sent):
			counts.FSID++
		case strings.Contains(line, reef) && strings.Contains(line, "lacks CEPH_FEATURE_SERVER_REEF"):
			counts.Reef++
		case strings.Contains(line, from) && strings.Contains(line, "clashes with existing osd: different fsid"):
			counts.UUID++
		case strings.HasSuffix(line, reported):
			counts.Reported++
		case strings.HasSuffix(line, canceled):
			counts.Canceled++
		case strings.HasSuffix(line, reportedByPeer):
			counts.ReportedByPeer++
		case strings.Contains(line, " "+failed) && strings.Contains(line, " reporters from different "):
			counts.Failed++
		case strings.Contains(line, " "+dead):
			counts.MarkedDead++
		}
	}
	if counted.n > int64(limit) {
		return errContainerLogExceedsBound
	}
	return scanner.Err()
}

// osdRoleMONLog answers "<id> <label> <osd> <fsid> <peer>": it scans every
// MON's complete container log for the lines of osd and the stock peer and
// replaces osd-role-mon-log.json atomically.
func (c *fixtureCluster) osdRoleMONLog(ctx context.Context, out string, fields []string) error {
	if len(fields) != 5 {
		return errors.New("invalid OSD role MON log request")
	}
	osd, err := strconv.Atoi(fields[2])
	if err != nil || osd < 0 {
		return fmt.Errorf("invalid OSD ID %q", fields[2])
	}
	peer, err := strconv.Atoi(fields[4])
	if err != nil || peer < 0 || peer == osd {
		return fmt.Errorf("invalid stock OSD ID %q", fields[4])
	}
	receipt := osdRoleMONLogCounts{Label: fields[1], Admitted: c.profile.admits(capOSDRoleControl)}
	if receipt.Admitted {
		monitors, err := c.cluster.Monitors(ctx)
		if err != nil {
			return err
		}
		for _, mon := range monitors {
			call, cancel := context.WithTimeout(ctx, time.Minute)
			err := withContainerLog(call, mon.Logs, func(r io.Reader) error {
				return scanOSDRoleMONLog(r, osd, peer, fields[3], osdRoleMONLogLimit, &receipt)
			})
			cancel()
			if err != nil {
				return fmt.Errorf("mon.%s log for %s: %w", mon.DaemonName, fields[1], err)
			}
		}
	}
	data, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	temporary := filepath.Join(out, "osd-role-mon-log.tmp")
	if err := os.WriteFile(temporary, data, 0o644); err != nil {
		return err
	}
	return os.Rename(temporary, filepath.Join(out, "osd-role-mon-log.json"))
}

var _ = defineRequestControl("osd-role-mon-log", controlAfterRanked, (*fixtureCluster).osdRoleMONLog)

var _ = collectDiagnosticFiles("osd-role-mon-log.json")

// osdRoleOSDLogCounts counts, in the stock OSD's log, the line the pinned
// ceph/ceph/blob/v20.2.4/src/osd/OSD.cc handle_osd_ping writes at
// debug_osd 20 when it drops an MOSDPing from osd.<osd> whose FSID is not
// the cluster's: "handle_osd_ping from osd.<osd> <addr> bad fsid <sent> !=
// <cluster>". It is counted only for the sent FSID the request names, and
// only grows, so it is compared before and after a step. The receipt holds
// counts, no log text.
type osdRoleOSDLogCounts struct {
	Label    string `json:"label"`
	Admitted bool   `json:"admitted"`
	BadFSID  int    `json:"bad_fsid"`
}

// scanOSDRoleOSDLog adds one complete OSD log's wrong-FSID drops of pings
// from osd carrying fsid to counts, reading at most limit bytes.
func scanOSDRoleOSDLog(r io.Reader, osd int, fsid string, limit int, counts *osdRoleOSDLogCounts) error {
	counted := &countedReader{r: io.LimitReader(r, int64(limit)+1)}
	scanner := bufio.NewScanner(counted)
	scanner.Buffer(make([]byte, 64<<10), 1<<20)
	from := fmt.Sprintf("handle_osd_ping from osd.%d ", osd)
	sent := " bad fsid " + fsid + " != "
	for scanner.Scan() {
		line := scanner.Text()
		if strings.Contains(line, from) && strings.Contains(line, sent) {
			counts.BadFSID++
		}
	}
	if counted.n > int64(limit) {
		return errContainerLogExceedsBound
	}
	return scanner.Err()
}

// osdRoleOSDLog answers "<id> <label> <peer> <osd> <fsid>": it scans the
// complete container log of the stock osd.<peer> for wrong-FSID pings from
// osd.<osd> and replaces osd-role-osd-log.json atomically. The OSD role test
// raises the stock OSD's debug_osd to 20 only around that ping.
func (c *fixtureCluster) osdRoleOSDLog(ctx context.Context, out string, fields []string) error {
	if len(fields) != 5 {
		return errors.New("invalid OSD role OSD log request")
	}
	peer, err := strconv.Atoi(fields[2])
	if err != nil || peer < 0 {
		return fmt.Errorf("invalid stock OSD ID %q", fields[2])
	}
	osd, err := strconv.Atoi(fields[3])
	if err != nil || osd < 0 || osd == peer {
		return fmt.Errorf("invalid OSD ID %q", fields[3])
	}
	receipt := osdRoleOSDLogCounts{Label: fields[1], Admitted: c.profile.admits(capOSDRoleControl)}
	if receipt.Admitted {
		osds, err := c.cluster.OSDs(ctx)
		if err != nil {
			return err
		}
		found := false
		for _, daemon := range osds {
			if daemon.ID != peer {
				continue
			}
			found = true
			call, cancel := context.WithTimeout(ctx, time.Minute)
			err := withContainerLog(call, daemon.Logs, func(r io.Reader) error {
				return scanOSDRoleOSDLog(r, osd, fields[4], osdRoleMONLogLimit, &receipt)
			})
			cancel()
			if err != nil {
				return fmt.Errorf("osd.%d log for %s: %w", peer, fields[1], err)
			}
		}
		if !found {
			return fmt.Errorf("osd.%d is not a fixture OSD", peer)
		}
	}
	data, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	temporary := filepath.Join(out, "osd-role-osd-log.tmp")
	if err := os.WriteFile(temporary, data, 0o644); err != nil {
		return err
	}
	return os.Rename(temporary, filepath.Join(out, "osd-role-osd-log.json"))
}

var _ = defineRequestControl("osd-role-osd-log", controlAfterRanked, (*fixtureCluster).osdRoleOSDLog)

var _ = collectDiagnosticFiles("osd-role-osd-log.json")
