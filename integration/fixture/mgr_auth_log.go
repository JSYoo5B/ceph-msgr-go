package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
	"time"
)

// mgrAuthLogLimit bounds the complete container log one mgr-auth-log
// request scans, and mgrAuthEventLimit the refusals it retains.
const (
	mgrAuthLogLimit   = 256 << 20
	mgrAuthEventLimit = 1024
)

// errAuthEventsExceedBound reports more refusal lines than the receipt
// retains. A truncated list is never returned as complete.
var errAuthEventsExceedBound = errors.New("authorizer refusal log has more lines than its bound")

// Pinned ceph/ceph/blob/v20.2.4/src/auth/cephx/CephxProtocol.cc
// cephx_verify_authorizer logs why it refused a ticket at level 0, which a
// daemon writes with its default debug_auth: the general secret (secret ID
// all-ones) is looked up by the service's entity name with an empty ID and
// was not found, the rotating secret of the ticket's secret ID was not
// found, or the ticket info did not decrypt. Its dout_prefix is "cephx: ".
var (
	authGeneralMissing = regexp.MustCompile(`cephx: verify_authorizer could not get general service secret for service (\S+) secret_id=(\d+)\s*$`)
	authServiceMissing = regexp.MustCompile(`cephx: verify_authorizer could not get service secret for service (\S+) secret_id=(\d+)\s*$`)
	authUndecryptable  = regexp.MustCompile(`cephx: cephx_verify_authorizer: could not decrypt ticket info: `)
)

// mgrAuthEvent is one authorizer refusal a stock daemon logged. Kind is
// general_secret_missing, service_secret_missing or ticket_undecryptable;
// Service and SecretID are the decoded ticket's (empty for an undecryptable
// ticket, whose line names neither). Process counts the daemon start
// banners up to the line, as in mgr-handshake-log. No key, ticket or error
// text is kept.
type mgrAuthEvent struct {
	Line     int    `json:"line"`
	Time     string `json:"time"`
	Process  int    `json:"process"`
	Kind     string `json:"kind"`
	Service  string `json:"service,omitempty"`
	SecretID string `json:"secret_id,omitempty"`
}

// mgrAuthLogReceipt is the public receipt of one request. Admitted reports
// whether this run declared capMgrDaemonControl.
type mgrAuthLogReceipt struct {
	Label     string                `json:"label"`
	Admitted  bool                  `json:"admitted"`
	Daemon    string                `json:"daemon"`
	Processes []mgrHandshakeProcess `json:"processes"`
	Events    []mgrAuthEvent        `json:"events"`
}

// scanAuthRefusals reads one complete log within limit bytes and keeps its
// authorizer refusal lines in log order.
func scanAuthRefusals(r io.Reader, limit, maxEvents int) ([]mgrHandshakeProcess, []mgrAuthEvent, error) {
	scanner := newLogScanner(r, limit)
	processes := []mgrHandshakeProcess{}
	events := []mgrAuthEvent{}
	for number := 1; scanner.Scan(); number++ {
		line := scanner.Text()
		refusal := strings.Contains(line, "cephx: verify_authorizer could not get") || strings.Contains(line, "cephx: cephx_verify_authorizer: could not decrypt ticket info")
		stamp := handshakeStamp.FindStringSubmatch(line)
		if stamp == nil {
			if refusal {
				return nil, nil, fmt.Errorf("unrecognized MGR authorizer timestamp at line %d", number)
			}
			continue
		}
		if m := handshakeBanner.FindStringSubmatch(line); m != nil && strings.Contains(line, "ceph version ") {
			processes = append(processes, mgrHandshakeProcess{Process: len(processes) + 1, Time: stamp[1], Name: m[1], PID: m[2]})
			continue
		}
		e := mgrAuthEvent{Line: number, Time: stamp[1], Process: len(processes)}
		if m := authGeneralMissing.FindStringSubmatch(line); m != nil {
			e.Kind, e.Service, e.SecretID = "general_secret_missing", m[1], m[2]
		} else if m := authServiceMissing.FindStringSubmatch(line); m != nil {
			e.Kind, e.Service, e.SecretID = "service_secret_missing", m[1], m[2]
		} else if authUndecryptable.MatchString(line) {
			e.Kind = "ticket_undecryptable"
		} else if refusal {
			return nil, nil, fmt.Errorf("unrecognized MGR authorizer refusal at line %d", number)
		} else {
			continue
		}
		if len(events) >= maxEvents {
			return nil, nil, errAuthEventsExceedBound
		}
		events = append(events, e)
	}
	if err := scanner.Err(); err != nil {
		return nil, nil, err
	}
	return processes, events, nil
}

// mgrAuthLog answers "<id> <label> <mgr name>": it scans that stock MGR
// container's complete log for authorizer refusals and replaces
// mgr-auth-log.json atomically.
func (c *fixtureCluster) mgrAuthLog(ctx context.Context, out string, fields []string) error {
	if len(fields) != 3 {
		return errors.New("invalid MGR authorizer log request")
	}
	receipt := mgrAuthLogReceipt{Label: fields[1], Admitted: c.profile.admits(capMgrDaemonControl), Daemon: "mgr." + fields[2], Processes: []mgrHandshakeProcess{}, Events: []mgrAuthEvent{}}
	if receipt.Admitted {
		daemon, err := c.daemon(ctx, "mgr", fields[2])
		if err != nil {
			return err
		}
		call, cancel := context.WithTimeout(ctx, time.Minute)
		err = withContainerLog(call, daemon.Logs, func(r io.Reader) error {
			processes, events, scanErr := scanAuthRefusals(r, mgrAuthLogLimit, mgrAuthEventLimit)
			if scanErr == nil {
				receipt.Processes, receipt.Events = processes, events
			}
			return scanErr
		})
		cancel()
		if err != nil {
			return fmt.Errorf("%s log for %s on Ceph %s: %w", receipt.Daemon, fields[1], c.profile.release().Version, err)
		}
	}
	data, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	return publishAckData(out, "mgr-auth-log.json", data)
}

var _ = defineRequestControl("mgr-auth-log", controlAfterRanked, (*fixtureCluster).mgrAuthLog)

var _ = collectDiagnosticFiles("mgr-auth-log.json")
