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
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// service-map-lifecycle-state records, for the ServiceMap lifecycle cell
// (cephmsgr/integration_service_map_lifecycle_test.go), native observations
// that do not go through the Go client under test:
//
//   - the MgrMap and the quorum with its leader, read through any MON;
//   - the ServiceMap each MON holds, read from that MON alone (`status`
//     on a client whose only monitor address is that MON's; the pinned
//     ceph/ceph/blob/v20.2.4/src/mon/Monitor.cc handles `status` on a peon
//     without forwarding it and dumps MgrStatMonitor's map), reduced to its
//     epoch and the daemons of the ceph-msgr service;
//   - each running MON's state and the MGR sessions and the Go client's
//     session it holds (admin socket `mon_status` and `sessions`), by
//     entity name, global ID and authentication state only;
//   - the lines every MON and MGR container logged within the requested
//     window, at the fixture's ordinary debug levels.
//
// The fixture sets no debug level for this, and debug_auth stays at its
// default, which prints no key (auth_bundle.go). The window starts before
// the cell stops a MON, so elections, authentication refusals and the MGR's
// MON hunting around the stop are kept even when the daemon's later log is
// long. A native read that fails is recorded with its error; it never fails
// the fixture.

const (
	// serviceMapLifecycleLogLimit bounds the complete container log one
	// daemon's scan reads, serviceMapLifecycleWindowBytes the window lines
	// one daemon keeps. A window over its bound is kept up to it and marked
	// truncated, never presented as complete.
	serviceMapLifecycleLogLimit    = 256 << 20
	serviceMapLifecycleWindowBytes = 1 << 20
	serviceMapLifecycleSessions    = 256
)

type serviceMapLifecycleHolder struct {
	Daemon     string `json:"daemon"`
	GID        uint64 `json:"gid"`
	StartEpoch uint32 `json:"start_epoch"`
}

type serviceMapLifecycleSession struct {
	Name          string `json:"name"`
	GlobalID      uint64 `json:"global_id"`
	Open          bool   `json:"open"`
	Authenticated bool   `json:"authenticated"`
	GlobalIDState string `json:"global_id_status"`
}

type serviceMapLifecycleMonitor struct {
	Name string `json:"name"`
	// ServiceMapEpoch and Holders are this MON's own ServiceMap.
	ServiceMapEpoch uint32                      `json:"service_map_epoch"`
	Holders         []serviceMapLifecycleHolder `json:"holders"`
	StatusError     string                      `json:"status_error,omitempty"`
	// State and ElectionEpoch are the MON's admin socket mon_status.
	State         string `json:"state,omitempty"`
	ElectionEpoch uint64 `json:"election_epoch,omitempty"`
	StateError    string `json:"state_error,omitempty"`
	// Sessions are the MGR sessions and the requested client's.
	Sessions      []serviceMapLifecycleSession `json:"sessions"`
	SessionsError string                       `json:"sessions_error,omitempty"`
}

type serviceMapLifecycleStandby struct {
	Name string `json:"name"`
	GID  uint64 `json:"gid"`
}

type serviceMapLifecycleMgrMap struct {
	Epoch      uint32                       `json:"epoch"`
	ActiveName string                       `json:"active_name"`
	ActiveGID  uint64                       `json:"active_gid"`
	Available  bool                         `json:"available"`
	Standbys   []serviceMapLifecycleStandby `json:"standbys"`
	Error      string                       `json:"error,omitempty"`
}

type serviceMapLifecycleQuorum struct {
	Leader        string   `json:"leader"`
	Quorum        []string `json:"quorum"`
	ElectionEpoch uint64   `json:"election_epoch"`
	Error         string   `json:"error,omitempty"`
}

type serviceMapLifecycleLog struct {
	Daemon    string   `json:"daemon"`
	Lines     []string `json:"lines"`
	Truncated bool     `json:"truncated"`
	Error     string   `json:"error,omitempty"`
}

// serviceMapLifecycleStateReceipt is the public receipt of one request.
type serviceMapLifecycleStateReceipt struct {
	Label      string                       `json:"label"`
	Since      time.Time                    `json:"since"`
	Until      time.Time                    `json:"until"`
	ObservedAt time.Time                    `json:"observed_at"`
	Client     uint64                       `json:"client_global_id"`
	MgrMap     serviceMapLifecycleMgrMap    `json:"mgr_map"`
	Quorum     serviceMapLifecycleQuorum    `json:"quorum"`
	Monitors   []serviceMapLifecycleMonitor `json:"monitors"`
	Logs       []serviceMapLifecycleLog     `json:"logs"`
}

// serviceMapLifecycleState answers "<id> <label> <since> <until> <client
// global ID>", the window as Unix milliseconds, and replaces
// service-map-lifecycle-state.json atomically.
func (c *fixtureCluster) serviceMapLifecycleState(ctx context.Context, out string, fields []string) error {
	if len(fields) != 5 || !serviceLifecycleLabel(fields[1]) {
		return errors.New("invalid ServiceMap lifecycle state request")
	}
	since, errSince := strconv.ParseInt(fields[2], 10, 64)
	until, errUntil := strconv.ParseInt(fields[3], 10, 64)
	client, errClient := strconv.ParseUint(fields[4], 10, 64)
	if errSince != nil || errUntil != nil || errClient != nil || since <= 0 || until < since {
		return errors.New("invalid ServiceMap lifecycle state window")
	}
	r := serviceMapLifecycleStateReceipt{Label: fields[1], Since: time.UnixMilli(since).UTC(), Until: time.UnixMilli(until).UTC(), Client: client}
	r.MgrMap = c.serviceMapLifecycleMgrMap(ctx)
	var addresses map[string]string
	r.Quorum, addresses = c.serviceMapLifecycleQuorum(ctx)
	r.Monitors, r.Logs = c.serviceMapLifecycleMonitors(ctx, addresses, client, r.Since, r.Until)
	r.ObservedAt = time.Now().UTC()
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	temporary := filepath.Join(out, "service-map-lifecycle-state.tmp")
	if err := os.WriteFile(temporary, data, 0o644); err != nil {
		return err
	}
	return os.Rename(temporary, filepath.Join(out, "service-map-lifecycle-state.json"))
}

func serviceLifecycleLabel(label string) bool {
	return label != "" && len(label) <= 64 && strings.Trim(label, "abcdefghijklmnopqrstuvwxyz0123456789-") == ""
}

// serviceMapLifecycleCommand runs one native ceph CLI read in the control
// container and returns its standard output, or an error naming the exit
// and the first line of its standard error.
func (c *fixtureCluster) serviceMapLifecycleCommand(ctx context.Context, label string, args ...string) ([]byte, error) {
	control, err := c.cluster.ControlContainer(ctx)
	if err != nil {
		return nil, err
	}
	result, err := c.cluster.RunNativeCommand(ctx, control, ceph.NativeCommand{
		Argv:    append([]string{"ceph", "--connect-timeout", "5"}, args...),
		Timeout: 15 * time.Second, MaxStdout: 4 << 20, MaxStderr: 16 << 10, Label: label,
	})
	if err != nil {
		return nil, err
	}
	if !result.Complete() || result.ExitCode != 0 {
		first, _, _ := strings.Cut(strings.TrimSpace(string(result.Stderr)), "\n")
		return nil, fmt.Errorf("exit=%d complete=%t timed_out=%t: %.200s", result.ExitCode, result.Complete(), result.TimedOut, first)
	}
	return result.Stdout, nil
}

func (c *fixtureCluster) serviceMapLifecycleMgrMap(ctx context.Context) serviceMapLifecycleMgrMap {
	data, err := c.serviceMapLifecycleCommand(ctx, "lifecycle MgrMap read", "mgr", "dump", "--format", "json")
	m, err := decodeServiceMapLifecycleMgrMap(data, err)
	if err != nil {
		m.Error = err.Error()
	}
	return m
}

func decodeServiceMapLifecycleMgrMap(data []byte, err error) (serviceMapLifecycleMgrMap, error) {
	if err != nil {
		return serviceMapLifecycleMgrMap{Standbys: []serviceMapLifecycleStandby{}}, err
	}
	var native struct {
		Epoch      uint32                       `json:"epoch"`
		ActiveName string                       `json:"active_name"`
		ActiveGID  uint64                       `json:"active_gid"`
		Available  bool                         `json:"available"`
		Standbys   []serviceMapLifecycleStandby `json:"standbys"`
	}
	if err := json.Unmarshal(data, &native); err != nil {
		return serviceMapLifecycleMgrMap{Standbys: []serviceMapLifecycleStandby{}}, fmt.Errorf("decode mgr dump: %w", err)
	}
	m := serviceMapLifecycleMgrMap{Epoch: native.Epoch, ActiveName: native.ActiveName, ActiveGID: native.ActiveGID, Available: native.Available, Standbys: native.Standbys}
	if m.Standbys == nil {
		m.Standbys = []serviceMapLifecycleStandby{}
	}
	return m, nil
}

// serviceMapLifecycleQuorum reads quorum_status through any MON. addresses
// are the monmap's address vectors by MON name, for the per-MON reads.
func (c *fixtureCluster) serviceMapLifecycleQuorum(ctx context.Context) (serviceMapLifecycleQuorum, map[string]string) {
	data, err := c.serviceMapLifecycleCommand(ctx, "lifecycle quorum read", "quorum_status", "--format", "json")
	q, addresses, err := decodeServiceMapLifecycleQuorum(data, err)
	if err != nil {
		q.Error = err.Error()
	}
	return q, addresses
}

func decodeServiceMapLifecycleQuorum(data []byte, err error) (serviceMapLifecycleQuorum, map[string]string, error) {
	q := serviceMapLifecycleQuorum{Quorum: []string{}}
	if err != nil {
		return q, nil, err
	}
	var native struct {
		ElectionEpoch uint64   `json:"election_epoch"`
		QuorumNames   []string `json:"quorum_names"`
		Leader        string   `json:"quorum_leader_name"`
		MonMap        struct {
			Mons []struct {
				Name        string `json:"name"`
				PublicAddrs struct {
					AddrVec []struct {
						Type  string `json:"type"`
						Addr  string `json:"addr"`
						Nonce uint32 `json:"nonce"`
					} `json:"addrvec"`
				} `json:"public_addrs"`
			} `json:"mons"`
		} `json:"monmap"`
	}
	if err := json.Unmarshal(data, &native); err != nil {
		return q, nil, fmt.Errorf("decode quorum_status: %w", err)
	}
	q.Leader, q.ElectionEpoch = native.Leader, native.ElectionEpoch
	if native.QuorumNames != nil {
		q.Quorum = native.QuorumNames
	}
	addresses := map[string]string{}
	for _, mon := range native.MonMap.Mons {
		var vector []string
		for _, a := range mon.PublicAddrs.AddrVec {
			vector = append(vector, fmt.Sprintf("%s:%s/%d", a.Type, a.Addr, a.Nonce))
		}
		if mon.Name != "" && len(vector) != 0 {
			addresses[mon.Name] = "[" + strings.Join(vector, ",") + "]"
		}
	}
	return q, addresses, nil
}

// serviceMapLifecycleMonitors observes every owned MON and collects the
// window of every owned MON and MGR log.
func (c *fixtureCluster) serviceMapLifecycleMonitors(ctx context.Context, addresses map[string]string, client uint64, since, until time.Time) ([]serviceMapLifecycleMonitor, []serviceMapLifecycleLog) {
	monitors := []serviceMapLifecycleMonitor{}
	logs := []serviceMapLifecycleLog{}
	mons, err := c.cluster.Monitors(ctx)
	if err != nil {
		return monitors, append(logs, serviceMapLifecycleLog{Daemon: "mon", Lines: []string{}, Error: err.Error()})
	}
	for _, mon := range mons {
		m := serviceMapLifecycleMonitor{Name: mon.DaemonName, Holders: []serviceMapLifecycleHolder{}, Sessions: []serviceMapLifecycleSession{}}
		if address, ok := addresses[mon.DaemonName]; !ok {
			m.StatusError = "MON is not in the monmap read"
		} else {
			data, err := c.serviceMapLifecycleCommand(ctx, "lifecycle per-MON ServiceMap read", "-m", address, "status", "--format", "json")
			m.ServiceMapEpoch, m.Holders, err = decodeServiceMapLifecycleStatus(data, err)
			if err != nil {
				m.StatusError = err.Error()
			}
		}
		call, cancel := context.WithTimeout(ctx, 15*time.Second)
		data, err := mon.AdminSocket(call, "mon_status")
		m.State, m.ElectionEpoch, err = decodeServiceMapLifecycleMonStatus(data, err)
		if err != nil {
			m.StateError = err.Error()
		}
		data, err = mon.AdminSocket(call, "sessions")
		m.Sessions, err = decodeServiceMapLifecycleSessions(data, err, client)
		if err != nil {
			m.SessionsError = err.Error()
		}
		cancel()
		monitors = append(monitors, m)
		logs = append(logs, serviceMapLifecycleWindow(ctx, "mon."+mon.DaemonName, mon.Container.Logs, since, until))
	}
	managers, err := c.cluster.Managers(ctx)
	if err != nil {
		return monitors, append(logs, serviceMapLifecycleLog{Daemon: "mgr", Lines: []string{}, Error: err.Error()})
	}
	for _, mgr := range managers {
		logs = append(logs, serviceMapLifecycleWindow(ctx, "mgr."+mgr.DaemonName, mgr.Container.Logs, since, until))
	}
	return monitors, logs
}

// decodeServiceMapLifecycleStatus reduces one MON's status to its
// ServiceMap epoch and the ceph-msgr daemons, without their metadata.
func decodeServiceMapLifecycleStatus(data []byte, err error) (uint32, []serviceMapLifecycleHolder, error) {
	holders := []serviceMapLifecycleHolder{}
	if err != nil {
		return 0, holders, err
	}
	var native struct {
		ServiceMap *struct {
			Epoch    uint32 `json:"epoch"`
			Services map[string]struct {
				Daemons map[string]json.RawMessage `json:"daemons"`
			} `json:"services"`
		} `json:"servicemap"`
	}
	if err := json.Unmarshal(data, &native); err != nil {
		return 0, holders, fmt.Errorf("decode status: %w", err)
	}
	if native.ServiceMap == nil {
		return 0, holders, errors.New("status without a servicemap")
	}
	for name, raw := range native.ServiceMap.Services["ceph-msgr"].Daemons {
		var daemon struct {
			GID        uint64 `json:"gid"`
			StartEpoch uint32 `json:"start_epoch"`
		}
		// The service's "summary" entry is a string, not a daemon.
		if json.Unmarshal(raw, &daemon) == nil && daemon.GID != 0 {
			holders = append(holders, serviceMapLifecycleHolder{Daemon: name, GID: daemon.GID, StartEpoch: daemon.StartEpoch})
		}
	}
	slices.SortFunc(holders, func(a, b serviceMapLifecycleHolder) int { return strings.Compare(a.Daemon, b.Daemon) })
	return native.ServiceMap.Epoch, holders, nil
}

func decodeServiceMapLifecycleMonStatus(data []byte, err error) (string, uint64, error) {
	if err != nil {
		return "", 0, err
	}
	var native struct {
		State         string `json:"state"`
		ElectionEpoch uint64 `json:"election_epoch"`
	}
	if err := json.Unmarshal(data, &native); err != nil {
		return "", 0, fmt.Errorf("decode mon_status: %w", err)
	}
	return native.State, native.ElectionEpoch, nil
}

// decodeServiceMapLifecycleSessions keeps the MGR sessions and the
// sessions of the client global ID, by name and authentication state; the
// caps, addresses and features of a session are not kept.
func decodeServiceMapLifecycleSessions(data []byte, err error, client uint64) ([]serviceMapLifecycleSession, error) {
	sessions := []serviceMapLifecycleSession{}
	if err != nil {
		return sessions, err
	}
	var native []struct {
		EntityName    string `json:"entity_name"`
		ConType       string `json:"con_type"`
		Open          bool   `json:"open"`
		Authenticated bool   `json:"authenticated"`
		GlobalID      uint64 `json:"global_id"`
		GlobalIDState string `json:"global_id_status"`
	}
	if err := json.Unmarshal(data, &native); err != nil {
		return sessions, fmt.Errorf("decode sessions: %w", err)
	}
	for _, s := range native {
		if s.ConType != "mgr" && !strings.HasPrefix(s.EntityName, "mgr.") && (client == 0 || s.GlobalID != client) {
			continue
		}
		if len(sessions) == serviceMapLifecycleSessions {
			return sessions, errors.New("more matching sessions than the receipt keeps")
		}
		sessions = append(sessions, serviceMapLifecycleSession{Name: s.EntityName, GlobalID: s.GlobalID, Open: s.Open, Authenticated: s.Authenticated, GlobalIDState: s.GlobalIDState})
	}
	return sessions, nil
}

// serviceMapLifecycleWindow reads one daemon's complete container log and
// keeps its lines stamped within [since, until]; an unstamped line follows
// the stamp of the line before it.
func serviceMapLifecycleWindow(ctx context.Context, daemon string, open containerLogOpener, since, until time.Time) serviceMapLifecycleLog {
	l := serviceMapLifecycleLog{Daemon: daemon, Lines: []string{}}
	call, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	err := withContainerLog(call, open, func(r io.Reader) error {
		var scanErr error
		l.Lines, l.Truncated, scanErr = scanServiceMapLifecycleWindow(r, since, until, serviceMapLifecycleLogLimit, serviceMapLifecycleWindowBytes)
		return scanErr
	})
	if err != nil {
		l.Error = err.Error()
	}
	return l
}

func scanServiceMapLifecycleWindow(r io.Reader, since, until time.Time, limit, keep int) ([]string, bool, error) {
	counted := &countedReader{r: io.LimitReader(r, int64(limit)+1)}
	scanner := bufio.NewScanner(counted)
	scanner.Buffer(make([]byte, 64<<10), 1<<20)
	lines := []string{}
	inside, truncated, kept := false, false, 0
	for scanner.Scan() {
		line := scanner.Text()
		if stamp := handshakeStamp.FindStringSubmatch(line); stamp != nil {
			at, err := time.Parse("2006-01-02T15:04:05.999999999-0700", stamp[1])
			inside = err == nil && !at.Before(since) && !at.After(until)
		}
		if !inside || truncated {
			continue
		}
		if kept+len(line)+1 > keep {
			truncated = true
			continue
		}
		kept += len(line) + 1
		lines = append(lines, line)
	}
	if counted.n > int64(limit) {
		return lines, truncated, errContainerLogExceedsBound
	}
	return lines, truncated, scanner.Err()
}

var _ = defineRequestControl("service-map-lifecycle-state", controlAfterRanked, (*fixtureCluster).serviceMapLifecycleState)

var _ = collectDiagnosticFiles("service-map-lifecycle-state.json")
