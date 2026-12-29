package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// mapLogCounts says how a stock OSD handled the map range that another OSD sent.
type mapLogCounts struct {
	Label    string
	Admitted bool
	// Received counts deliveries. A delivery is Applied if the OSD was at the
	// epoch before the range, and Late if it already had a map of the range.
	Received, Applied, Late int
}

// logThread matches the thread of a daemon log line.
var logThread = regexp.MustCompile(`^(?:debug )?\S+ ([0-9a-f]+) `)

// scanMapLog adds the deliveries of maps first to last from osd to counts,
// reading at most limit bytes. The OSD handles a map in the thread that
// delivered it. Maps of the MON arrive in another thread, so their lines can
// come between the two lines of a delivery.
func scanMapLog(r io.Reader, osd int, first, last uint32, limit int, counts *mapLogCounts) error {
	counted := &countedReader{r: io.LimitReader(r, int64(limit)+1)}
	scanner := bufio.NewScanner(counted)
	scanner.Buffer(make([]byte, 64<<10), 1<<20)
	sender := fmt.Sprintf("<== osd.%d ", osd)
	batch := fmt.Sprintf("osd_map(%d..%d src has ", first, last)
	handled := fmt.Sprintf("handle_osd_map epochs [%d,%d], i have ", first, last)
	pending := ""
	for scanner.Scan() {
		line := scanner.Text()
		thread := logThread.FindStringSubmatch(line)
		if thread == nil {
			continue
		}
		if strings.Contains(line, sender) && strings.Contains(line, batch) {
			counts.Received++
			pending = thread[1]
			continue
		}
		_, rest, ok := strings.Cut(line, handled)
		if !ok || thread[1] != pending {
			continue
		}
		pending = ""
		digits, _, _ := strings.Cut(rest, ",")
		have, err := strconv.ParseUint(digits, 10, 32)
		switch {
		case err != nil:
			return fmt.Errorf("epoch of the stock OSD: %w", err)
		case uint32(have) == first-1:
			counts.Applied++
		case uint32(have) >= first:
			counts.Late++
		}
	}
	if counted.n > int64(limit) {
		return errContainerLogExceedsBound
	}
	return scanner.Err()
}

func (c *fixtureCluster) osdRoleMapLog(ctx context.Context, out string, fields []string) error {
	if len(fields) != 6 {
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
	first, e1 := strconv.ParseUint(fields[4], 10, 32)
	last, e2 := strconv.ParseUint(fields[5], 10, 32)
	if e1 != nil || e2 != nil || first == 0 || last < first {
		return errors.New("invalid map range")
	}
	receipt := mapLogCounts{Label: fields[1], Admitted: c.profile.admits(capOSDRolePeering)}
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
				return scanMapLog(r, osd, uint32(first), uint32(last), osdRoleMONLogLimit, &receipt)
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
	return publishAckData(out, "osd-role-map-log.json", data)
}

var _ = defineRequestControl("osd-role-map-log", controlAfterRanked, (*fixtureCluster).osdRoleMapLog)

var _ = collectDiagnosticFiles("osd-role-map-log.json")
