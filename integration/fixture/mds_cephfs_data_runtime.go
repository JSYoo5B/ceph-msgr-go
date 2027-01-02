package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
)

// Only daemon-local runtime changes are used. Native references at
// v20.2.4: MDLog.cc _submit_thread (pause), Locker.cc
// handle_client_caps/_do_snap_update/file_update_finish (journaled FLUSHSNAP
// ACK), DispatchQueue.cc pre_dispatch and MClientCaps.h print (log identity).
// LGPL-2.1 source references; no native code copied. Pausing the journal does
// not pause Messenger/MDSMap processing; no central override survives respawn.
const (
	mdsCephFSDataCapLogBytes     = 16 << 20
	mdsCephFSDataCapLogGroups    = 64
	mdsCephFSDataCapLogLineBytes = 2048
)

var mdsCephFSDataRuntimeConfigNames = []string{"mds_log_pause", "debug_mds", "debug_ms", "ms_blackhole_client"}

type mdsCephFSDataRuntime struct {
	Kind             string            `json:"kind"`
	Settings         map[string]string `json:"settings"`
	Baseline         map[string]string `json:"baseline"`
	IncarnationGID   uint64            `json:"incarnation_gid"`
	RequestID        int64             `json:"request_id"`
	State            string            `json:"state"`
	Readback         map[string]string `json:"readback,omitempty"`
	RestoreRequestID int64             `json:"restore_request_id,omitempty"`
	RestoreReadback  map[string]string `json:"restore_readback,omitempty"`
	Error            string            `json:"error,omitempty"`
	// config is the adapter that applied the change; its debug windows are
	// restored through it.
	config *runtimeConfig
}

func (r *mdsCephFSDataRuntime) active() bool {
	return r != nil && (r.State == "intended" || r.State == "applied" || r.State == "uncertain" || r.State == "restore-intended" || r.State == "restore-uncertain")
}
func (x *mdsCephFSDataScope) activeRuntime(kind string, gid uint64) *mdsCephFSDataRuntime {
	for _, r := range x.runtime {
		if r.Kind == kind && r.IncarnationGID == gid && r.active() {
			return r
		}
	}
	return nil
}
func (x *mdsCephFSDataScope) nativeReady() error {
	if x.restart.pending() || x.activeRuntime("log-pause", x.current.GID) != nil || x.activeRuntime("blackhole-on", x.current.GID) != nil ||
		x.activeRuntime("client-drop-on", x.current.GID) != nil || x.osdDrop.active() || x.reader.running() || x.osdRestart.active() {
		return errors.New("MDS CephFS data native action refused while restart, journal pause, an MDS or OSD client blackhole, the background reader or an unproven OSD restart is in effect")
	}
	return nil
}

// The name is the exact owned container name, never a caller-provided daemon.
func (c *fixtureCluster) mdsCephFSDataDaemon() (*cephfs.MDS, error) {
	for _, d := range c.mdsFresh.fs.MDSs() {
		if d != nil && d.Container != nil && d.GetContainerID() != "" && d.DaemonName == c.mdsCephFSData.current.Name {
			return d, nil
		}
	}
	return nil, errors.New("owned MDS CephFS data daemon container is unavailable")
}
func (c *fixtureCluster) mdsCephFSDataAsok(ctx context.Context, args ...string) ([]byte, error) {
	return c.mdsCephFSDataAsokTimeout(ctx, 15*time.Second, args...)
}
func (c *fixtureCluster) mdsCephFSDataAsokTimeout(ctx context.Context, timeout time.Duration, args ...string) ([]byte, error) {
	d, err := c.mdsCephFSDataDaemon()
	if err != nil {
		return nil, err
	}
	return c.ownedMDSCommand(ctx, d, timeout, mdsCephFSDataJSONLimit, args...)
}
func (c *fixtureCluster) mdsCephFSDataCheckDaemon(ctx context.Context, d mdsFreshDaemon) error {
	data, err := c.mdsCephFSDataAsok(ctx, "status")
	if err != nil {
		return err
	}
	status, err := parseMDSCephFSCompletionDaemonStatus(data)
	if err != nil {
		return err
	}
	if status.GID != d.GID || status.Rank != 0 || status.FSName != c.mdsFresh.name || status.State != "up:active" {
		return errors.New("DATA admin socket no longer names the proven active incarnation")
	}
	return nil
}
func (c *fixtureCluster) mdsCephFSDataConfig(ctx context.Context, d mdsFreshDaemon) (map[string]string, error) {
	if err := c.mdsCephFSDataCheckDaemon(ctx, d); err != nil {
		return nil, err
	}
	values := map[string]string{}
	for _, name := range mdsCephFSDataRuntimeConfigNames {
		data, err := c.mdsCephFSDataAsok(ctx, "config", "get", name)
		if err != nil {
			return nil, err
		}
		value, err := parseMDSCephFSCompletionConfig(data, name)
		if err != nil {
			return nil, err
		}
		values[name] = value
	}
	return values, c.mdsCephFSDataCheckDaemon(ctx, d)
}

// mdsCephFSDataApplyRuntime applies r's settings, or restores its baseline,
// on the proven incarnation d. A restore goes through the adapter that applied
// r, so its debug windows are restored by their own handles.
func (c *fixtureCluster) mdsCephFSDataApplyRuntime(ctx context.Context, d mdsFreshDaemon, r *mdsCephFSDataRuntime, restore bool) error {
	if r.config == nil {
		r.config = c.mdsCephFSDataRuntimeConfig(d, r.Kind)
	}
	if restore {
		order := slices.Sorted(maps.Keys(r.Baseline))
		// Lift the blackhole even if closing a debug window fails.
		if i := slices.Index(order, "ms_blackhole_client"); i > 0 {
			order[0], order[i] = order[i], order[0]
		}
		return r.config.restore(ctx, order, r.Baseline, &r.RestoreReadback)
	}
	if err := c.mdsCephFSDataReleaseDiscarded(ctx); err != nil {
		return err
	}
	return r.config.apply(ctx, slices.Sorted(maps.Keys(r.Settings)), r.Settings, &r.Readback)
}

// mdsCephFSDataReleaseDiscarded ends the debug windows of changes that a
// restart discarded, so the provider admits a window on the new incarnation.
func (c *fixtureCluster) mdsCephFSDataReleaseDiscarded(ctx context.Context) error {
	var errs []error
	for _, r := range c.mdsCephFSData.runtime {
		if r.State == "discarded-by-restart" {
			errs = append(errs, r.config.discard(ctx))
		}
	}
	return errors.Join(errs...)
}

// mdsCephFSDataRuntimeConfig is the runtime config adapter of the proven
// incarnation d: each step and the end check that the admin socket still
// names it. The debug-on change opens override.SetDebugLevel windows for
// debug_mds and debug_ms. The cap-send client drop raises debug_ms while
// debug-on's window holds it, so that change sets debug_ms directly and its
// restore returns it to debug-on's level before debug-off closes the window.
// The other options keep the native admin socket path.
func (c *fixtureCluster) mdsCephFSDataRuntimeConfig(d mdsFreshDaemon, kind string) *runtimeConfig {
	var windowed []string
	if kind == "debug-on" {
		windowed = mdsDebugNames
	}
	r := mdsRuntimeConfig(c.cluster, func() (string, error) {
		daemon, err := c.mdsCephFSDataDaemon()
		if err != nil {
			return "", err
		}
		return daemon.DaemonName, nil
	}, "DATA daemon", windowed, c.mdsCephFSDataAsok)
	r.scope, r.scopeErr = mdsCephFSDataRuntimeConfigNames, errors.New("DATA runtime setting is outside closed scope")
	r.guard = func(ctx context.Context) error { return c.mdsCephFSDataCheckDaemon(ctx, d) }
	return r
}
func (x *mdsCephFSDataScope) newRuntime(id int64, kind string) (*mdsCephFSDataRuntime, error) {
	if x.restart.pending() || len(x.runtime) >= 4 || slices.ContainsFunc(x.runtime, func(r *mdsCephFSDataRuntime) bool { return r.Kind == kind && r.IncarnationGID == x.current.GID }) {
		return nil, errors.New("DATA runtime change was already issued or restart is pending")
	}
	// An MDS fault never starts beside the writeback-fence OSD drop, in any
	// active or uncertain state (the inverse of newOSDDrop's admission).
	// Restoration does not pass through here and stays available.
	if kind != "debug-on" && (x.osdDrop.active() || x.reader.running() || x.osdRestart.active()) {
		return nil, errors.New("DATA MDS fault refused while the OSD client drop, the background reader or an unproven OSD restart is active")
	}
	settings := map[string]string{}
	switch kind {
	case "log-pause":
		if x.baselineConfig["mds_log_pause"] != "false" {
			return nil, errors.New("DATA owned journal baseline must be false")
		}
		// The journal-pause recipe needs its own later blackhole-on, which an
		// active (even uncertain) cap-send client drop would refuse.
		if x.activeRuntime("client-drop-on", x.current.GID) != nil {
			return nil, errors.New("DATA journal pause refused while the cap-send client drop is active")
		}
		settings["mds_log_pause"] = "true"
	case "blackhole-on":
		pause := x.activeRuntime("log-pause", x.current.GID)
		if x.baselineConfig["ms_blackhole_client"] != "false" || pause == nil || pause.State != "applied" || pause.Readback["mds_log_pause"] != "true" ||
			x.activeRuntime("client-drop-on", x.current.GID) != nil {
			return nil, errors.New("DATA client blackhole requires a proven owned journal pause and false baseline")
		}
		settings["ms_blackhole_client"] = "true"
	case "client-drop-on":
		// The cap-send recovery recipe drops incoming client messages after
		// Messenger receipt and before dispatch (ProtocolV2::handle_message
		// logs that branch at debug_ms 10). It needs the owned debug change for
		// handler evidence and never combines with the journal-pause recipe.
		debug := x.activeRuntime("debug-on", x.current.GID)
		if x.baselineConfig["ms_blackhole_client"] != "false" || debug == nil || debug.State != "applied" || debug.Readback["debug_mds"] != "10/10" ||
			x.activeRuntime("log-pause", x.current.GID) != nil || x.activeRuntime("blackhole-on", x.current.GID) != nil {
			return nil, errors.New("DATA client drop requires the owned debug change, a false baseline and no journal-pause recipe")
		}
		settings["ms_blackhole_client"], settings["debug_ms"] = "true", "10/10"
	case "debug-on":
		settings["debug_mds"], settings["debug_ms"] = "10/10", "1/5"
	default:
		return nil, errors.New("DATA runtime kind is not admitted")
	}
	baseline := map[string]string{}
	for name := range settings {
		value := x.baselineConfig[name]
		if value == "" {
			return nil, errors.New("DATA runtime baseline unavailable")
		}
		baseline[name] = value
	}
	r := &mdsCephFSDataRuntime{Kind: kind, Settings: settings, Baseline: baseline, IncarnationGID: x.current.GID, RequestID: id, State: "intended"}
	x.runtime = append(x.runtime, r)
	return r, nil
}
func (c *fixtureCluster) mdsCephFSDataRuntimeAct(ctx context.Context, id int64, a mdsCephFSDataAction, result *mdsCephFSDataResult) error {
	switch a.name {
	case "debug-on", "log-pause", "blackhole-on", "client-drop-on":
		return c.enableDataRuntime(ctx, id, a, result)
	case "flush-journal":
		return c.mdsCephFSDataFlushJournal(ctx, id, result)
	case "debug-off", "log-resume":
		return c.disableDataRuntime(ctx, id, a, result)
	case "cap-log-mark":
		return c.markDataCapLog(ctx, result)
	case "cap-log":
		return c.readDataCapLog(ctx, a, result)
	}
	return errors.New("DATA runtime action is not admitted")
}

func (c *fixtureCluster) enableDataRuntime(ctx context.Context, id int64, a mdsCephFSDataAction, result *mdsCephFSDataResult) error {
	x := c.mdsCephFSData
	r, err := x.newRuntime(id, a.name)
	if err != nil {
		return err
	}
	result.Runtime = r
	if err := c.mdsCephFSDataJournal(); err != nil {
		return err
	}
	err = c.mdsCephFSDataApplyRuntime(ctx, x.current, r, false)
	r.State = "applied"
	if err != nil {
		r.State, r.Error = "uncertain", err.Error()
	}
	return errors.Join(err, c.mdsCephFSDataJournal())
}

func (c *fixtureCluster) disableDataRuntime(ctx context.Context, id int64, a mdsCephFSDataAction, result *mdsCephFSDataResult) error {
	x := c.mdsCephFSData
	kind := "debug-on"
	if a.name == "log-resume" {
		kind = "log-pause"
		if err := x.canResumeLog(); err != nil {
			return err
		}
	}
	r := x.activeRuntime(kind, x.current.GID)
	if r == nil {
		return errors.New("DATA has no owned runtime change on this incarnation")
	}
	if kind == "debug-on" && x.activeRuntime("client-drop-on", x.current.GID) != nil {
		// The drop's direct debug_ms change sits inside debug-on's window.
		return errors.New("DATA debug restore refused while the cap-send client drop holds debug_ms")
	}
	r.State, r.RestoreRequestID = "restore-intended", id
	result.Runtime = r
	if err := c.mdsCephFSDataJournal(); err != nil {
		return err
	}
	err := c.mdsCephFSDataApplyRuntime(ctx, x.current, r, true)
	r.State = "restored"
	if err != nil {
		r.State, r.Error = "restore-uncertain", err.Error()
	}
	return errors.Join(err, c.mdsCephFSDataJournal())
}

func (c *fixtureCluster) markDataCapLog(ctx context.Context, result *mdsCephFSDataResult) error {
	x := c.mdsCephFSData
	if x.activeRuntime("debug-on", x.current.GID) == nil {
		return errors.New("DATA cap log mark requires its owned debug change")
	}
	lines, err := c.mdsCephFSDataLogLines(ctx)
	if err != nil {
		return err
	}
	x.logMark, x.logMarkGID, x.haveLogMark = len(lines), x.current.GID, true
	result.CapLog = &mdsCephFSCompletionLog{Mark: x.logMark, Total: len(lines), Lines: []string{}}
	return nil
}

func (c *fixtureCluster) readDataCapLog(ctx context.Context, a mdsCephFSDataAction, result *mdsCephFSDataResult) error {
	x := c.mdsCephFSData
	if !x.haveLogMark || x.logMarkGID != x.current.GID || !x.capLogIdentity(a.gid, a.nonce) {
		return errors.New("DATA cap log requires a mark and exact registered owned Go identity")
	}
	lines, err := c.mdsCephFSDataLogLines(ctx)
	if err != nil {
		return err
	}
	if len(lines) < x.logMark {
		return errors.New("DATA daemon log shortened after mark")
	}
	kept, dropped := filterMDSCephFSDataCapLog(lines[x.logMark:], a.gid, a.nonce)
	result.CapLog = &mdsCephFSCompletionLog{Mark: x.logMark, Total: len(lines), Lines: kept, Dropped: dropped, GlobalID: a.gid, Nonce: a.nonce}
	return nil
}

func (x *mdsCephFSDataScope) capLogIdentity(gid uint64, nonce uint32) bool {
	if gid == 0 || nonce == 0 {
		return false
	}
	suffix := "/" + strconv.FormatUint(uint64(nonce), 10)
	for address, ownedGID := range x.owned {
		if ownedGID == gid && strings.HasSuffix(address, suffix) {
			return true
		}
	}
	return false
}
func (c *fixtureCluster) mdsCephFSDataLogLines(ctx context.Context) ([]string, error) {
	d, err := c.mdsCephFSDataDaemon()
	if err != nil {
		return nil, err
	}
	data, err := readCompleteContainerLog(ctx, d.Logs, mdsCephFSDataCapLogBytes)
	if err != nil {
		return nil, err
	}
	return strings.Split(strings.TrimRight(string(data), "\r\n"), "\n"), nil
}

// Sessions and status stay on the owned admin socket while client Messenger
// messages are deliberately blackholed; no native tell RPC is used here.
func (c *fixtureCluster) mdsCephFSDataSessions(ctx context.Context) ([]mdsSessionsNative, json.RawMessage, error) {
	data, err := c.mdsCephFSDataAsok(ctx, "session", "ls")
	if err != nil {
		return nil, nil, err
	}
	sessions, err := parseMDSSessionsList(data)
	if err == nil {
		err = nameMDSSessions(sessions, func(filter string) ([]byte, error) {
			return c.mdsCephFSDataAsok(ctx, "session", "ls", filter)
		}, "mds-cephfs-data-"+c.mdsFresh.token, "mds-cephfs-data-native-"+c.mdsFresh.token)
	}
	if err != nil {
		return nil, nil, err
	}
	return sessions, json.RawMessage(data), nil
}
func (x *mdsCephFSDataScope) canResumeLog() error {
	if x.restart.pending() {
		return errors.New("DATA log resume refused during restart")
	}
	pause := x.activeRuntime("log-pause", x.current.GID)
	blackhole := x.activeRuntime("blackhole-on", x.current.GID)
	if pause == nil || pause.State != "applied" || pause.Readback["mds_log_pause"] != "true" || pause.RestoreRequestID != 0 || blackhole == nil || blackhole.State != "applied" || blackhole.Readback["ms_blackhole_client"] != "true" {
		return errors.New("DATA log resume requires its unresumed pause and proven client blackhole")
	}
	return nil
}
func (x *mdsCephFSDataScope) canFlushJournal() error {
	if x.flushJournal != nil || x.restart.pending() {
		return errors.New("DATA journal barrier already issued or restart pending")
	}
	var pause *mdsCephFSDataRuntime
	for _, r := range x.runtime {
		if r.Kind == "log-pause" && r.IncarnationGID == x.current.GID {
			pause = r
		}
	}
	blackhole := x.activeRuntime("blackhole-on", x.current.GID)
	if pause == nil || pause.State != "restored" || pause.RestoreReadback["mds_log_pause"] != "false" || blackhole == nil || blackhole.State != "applied" || blackhole.Readback["ms_blackhole_client"] != "true" {
		return errors.New("DATA journal barrier requires a proven log resume and active client blackhole")
	}
	return nil
}

type mdsCephFSDataFlushJournal struct {
	RequestID      int64                     `json:"request_id"`
	IncarnationGID uint64                    `json:"incarnation_gid"`
	State          string                    `json:"state"`
	Result         *mdsCephFSCompletionFlush `json:"result,omitempty"`
	Error          string                    `json:"error,omitempty"`
}

func decodeMDSCephFSDataFlushJournal(data []byte) (*mdsCephFSCompletionFlush, error) {
	var native struct {
		ReturnCode *int64 `json:"return_code"`
		Message    string `json:"message"`
	}
	if len(data) == 0 || len(data) > 4096 || json.Unmarshal(data, &native) != nil || native.ReturnCode == nil || len(native.Message) > 2048 {
		return nil, errors.New("DATA journal barrier output differs or exceeds its bound")
	}
	result := &mdsCephFSCompletionFlush{ReturnCode: *native.ReturnCode, Message: native.Message}
	if result.ReturnCode != 0 {
		return result, fmt.Errorf("DATA journal barrier returned %d", result.ReturnCode)
	}
	return result, nil
}
func (c *fixtureCluster) mdsCephFSDataFlushJournal(ctx context.Context, id int64, result *mdsCephFSDataResult) error {
	x := c.mdsCephFSData
	if err := x.canFlushJournal(); err != nil {
		return err
	}
	f := &mdsCephFSDataFlushJournal{RequestID: id, IncarnationGID: x.current.GID, State: "intended"}
	x.flushJournal = f
	if err := c.mdsCephFSDataJournal(); err != nil {
		return err
	}
	err := c.mdsCephFSDataCheckDaemon(ctx, x.current)
	if err == nil {
		var data []byte
		data, err = c.mdsCephFSDataAsokTimeout(ctx, 60*time.Second, "flush", "journal")
		if err == nil {
			f.Result, err = decodeMDSCephFSDataFlushJournal(data)
			result.FlushJournal = f.Result
		}
	}
	if err == nil {
		err = c.mdsCephFSDataCheckDaemon(ctx, x.current)
	}
	f.State = "applied"
	if err != nil {
		f.State, f.Error = "uncertain", err.Error()
	}
	return errors.Join(err, c.mdsCephFSDataJournal())
}

var dataCapLogThread = regexp.MustCompile(`(?:^|\s)([0-9a-fA-F]{6,16})\s+-?[0-9]+\s`)
var dataCapLogMessage = regexp.MustCompile(`client_caps\(([a-z_]+) ino (0x[0-9a-fA-F]+|[0-9]+) .*\btid ([0-9]+) .*\bfollows ([0-9a-fA-F]+)\b`)
var dataCapLogHandler = regexp.MustCompile(`handle_client_caps\s+on (0x[0-9a-fA-F]+|[0-9]+) tid ([0-9]+) follows ([0-9a-fA-F]+) op ([a-z_]+)\b`)
var dataCapLogSnap = regexp.MustCompile(`\bflushsnap snap ([0-9a-fA-F]+) client\.([0-9]+) on .*\binode (0x[0-9a-fA-F]+|[0-9]+)\b`)
var dataCapLogDedupe = regexp.MustCompile(`handle_client_caps already flushed tid ([0-9]+) for client\.([0-9]+)\b`)
var dataCapLogFlush = regexp.MustCompile(`\bflush client\.([0-9]+) dirty ([A-Za-z]+) seq [0-9]+ on \[inode (0x[0-9a-fA-F]+|[0-9]+)\b`)

type dataCapLogTuple struct {
	op                string
	ino, tid, follows uint64
}

func dataCapLogNumber(value string) (uint64, error) {
	base := 10
	if strings.HasPrefix(value, "0x") {
		base = 16
		value = value[2:]
	}
	return strconv.ParseUint(value, base, 64)
}

// Native snapid_t prints hexadecimal without a 0x prefix; TID is decimal.
func dataCapLogTupleFrom(op, ino, tid, follows string) (dataCapLogTuple, bool) {
	i, e1 := dataCapLogNumber(ino)
	t, e2 := dataCapLogNumber(tid)
	f, e3 := strconv.ParseUint(follows, 16, 64)
	return dataCapLogTuple{op, i, t, f}, e1 == nil && e2 == nil && e3 == nil && i != 0 && t != 0
}

// Incoming evidence consists of a registered source, its exact handler on
// the same native thread and at most one expected-snap or completed-flush
// branch. Dropped ACK evidence is a separate same-thread triple: counted
// client GID, exact ACK tuple sent to the registered peer nonce, and native
// blackhole of that same tuple. A bare ACK/drop/dedupe line is never evidence.
// An incoming client message dropped after Messenger receipt is one
// ProtocolV2 handle_message blackhole line whose peer address carries the
// registered nonce; it has no GlobalID, so only the exact peer address and
// tuple attribute it. An UPDATE handler may be followed by its completed-flush
// branch or by the dirty-flush branch naming the client GID and inode.
func filterMDSCephFSDataCapLog(lines []string, gid uint64, nonce uint32) ([]string, int) {
	client := regexp.MustCompile(`\bclient\.` + strconv.FormatUint(gid, 10) + `(?:\s|\[|,|\)|:|$)`)
	address := regexp.MustCompile(`/` + strconv.FormatUint(uint64(nonce), 10) + `(?:\s|\]|,|\)|$)`)

	m := dataCapMatcher{gid: gid, client: client, address: address, contexts: map[string]*incomingCap{}, outgoingContexts: map[string]*outgoingCap{}, kept: []string{}}
	for _, raw := range lines {
		line := strings.TrimRight(raw, "\r\n")
		thread := dataCapLogThread.FindStringSubmatch(line)
		if thread == nil {
			continue
		}
		key := thread[1]
		switch {
		case strings.Contains(line, "<=="):
			m.incoming(key, line)
		case strings.Contains(line, "send_message_client_counted "), strings.Contains(line, " --> "):
			m.outgoing(key, line)
		case strings.Contains(line, " blackhole "):
			m.blackhole(key, line)
		default:
			m.handler(key, line)
		}
	}
	return m.kept, m.dropped
}

type dataCapMatcher struct {
	gid              uint64
	client, address  *regexp.Regexp
	contexts         map[string]*incomingCap
	outgoingContexts map[string]*outgoingCap
	kept             []string
	dropped, groups  int
}
type incomingCap struct {
	tuple           dataCapLogTuple
	source          string
	handled, branch bool
}
type outgoingCap struct {
	tuple         dataCapLogTuple
	counted, peer string
}

func capMessageTuple(line string) (dataCapLogTuple, bool) {
	m := dataCapLogMessage.FindStringSubmatch(line)
	if m == nil {
		return dataCapLogTuple{}, false
	}
	return dataCapLogTupleFrom(m[1], m[2], m[3], m[4])
}

func (filter *dataCapMatcher) incoming(key, line string) {
	delete(filter.contexts, key)
	// A different dispatch on this thread also ends any uncompleted send
	// attribution. Unrelated threads may legitimately interleave log lines.
	delete(filter.outgoingContexts, key)
	if !filter.client.MatchString(line) || !filter.address.MatchString(line) {
		return
	}
	if len(line) > mdsCephFSDataCapLogLineBytes {
		filter.dropped++
		return
	}
	tuple, ok := capMessageTuple(line)
	if !ok {
		return
	}
	if len(filter.contexts) >= 64 {
		filter.dropped++
		return
	}
	filter.contexts[key] = &incomingCap{tuple: tuple, source: line}
}

func (filter *dataCapMatcher) outgoing(key, line string) {
	if strings.Contains(line, "send_message_client_counted ") {
		delete(filter.outgoingContexts, key)
		tuple, ok := capMessageTuple(line)
		if !ok || tuple.op != "flushsnap_ack" || !filter.client.MatchString(line) {
			return
		}
		if len(line) > mdsCephFSDataCapLogLineBytes || len(filter.outgoingContexts) >= 64 {
			filter.dropped++
			return
		}
		filter.outgoingContexts[key] = &outgoingCap{tuple: tuple, counted: line}
		return
	}
	if strings.Contains(line, " --> ") {
		out := filter.outgoingContexts[key]
		if out == nil {
			return
		}
		out.peer = ""
		tuple, ok := capMessageTuple(line)
		parts := strings.SplitN(line, " --> ", 2)
		peer := strings.SplitN(parts[1], " -- ", 2)
		if !ok || tuple != out.tuple || len(peer) != 2 || !filter.address.MatchString(peer[0]+" ") {
			delete(filter.outgoingContexts, key)
			return
		}
		if len(line) > mdsCephFSDataCapLogLineBytes {
			filter.dropped++
			delete(filter.outgoingContexts, key)
			return
		}
		out.peer = line
	}
}

func (filter *dataCapMatcher) blackhole(key, line string) {
	if strings.Contains(line, ".handle_message blackhole ") {
		delete(filter.outgoingContexts, key)
		parts := strings.SplitN(line, " >> ", 2)
		if len(parts) != 2 {
			return
		}
		peer := strings.SplitN(parts[1], " conn(", 2)
		tuple, ok := capMessageTuple(line)
		if !ok || tuple.op != "update" && tuple.op != "flushsnap" || len(peer) != 2 || strings.Contains(peer[0], " ") || !filter.address.MatchString(peer[0]+" ") {
			return
		}
		if len(line) > mdsCephFSDataCapLogLineBytes || filter.groups == mdsCephFSDataCapLogGroups {
			filter.dropped++
			return
		}
		filter.kept = append(filter.kept, line)
		filter.groups++
		return
	}
	out := filter.outgoingContexts[key]
	delete(filter.outgoingContexts, key)
	if out == nil || out.peer == "" {
		return
	}
	tuple, ok := capMessageTuple(line)
	if !ok || tuple != out.tuple {
		return
	}
	if len(line) > mdsCephFSDataCapLogLineBytes || filter.groups == mdsCephFSDataCapLogGroups {
		filter.dropped++
		return
	}
	filter.kept = append(filter.kept, out.counted, out.peer, line)
	filter.groups++
}

func (filter *dataCapMatcher) handler(key, line string) {
	p := filter.contexts[key]
	if p == nil {
		return
	}
	if m := dataCapLogHandler.FindStringSubmatch(line); m != nil {
		tuple, ok := dataCapLogTupleFrom(m[4], m[1], m[2], m[3])
		if !ok || tuple != p.tuple || p.handled {
			delete(filter.contexts, key)
			return
		}
		if len(line) > mdsCephFSDataCapLogLineBytes || filter.groups == mdsCephFSDataCapLogGroups {
			filter.dropped++
			delete(filter.contexts, key)
			return
		}
		filter.kept = append(filter.kept, p.source, line)
		filter.groups++
		p.handled = true
		return
	}
	if !p.handled || p.branch || p.tuple.op != "flushsnap" && p.tuple.op != "update" {
		return
	}
	if m := dataCapLogDedupe.FindStringSubmatch(line); m != nil {
		tid, e1 := strconv.ParseUint(m[1], 10, 64)
		observedGID, e2 := strconv.ParseUint(m[2], 10, 64)
		if e1 != nil || e2 != nil || tid != p.tuple.tid || observedGID != filter.gid {
			return
		}
		if len(line) > mdsCephFSDataCapLogLineBytes {
			filter.dropped++
			return
		}
		filter.kept = append(filter.kept, line)
		p.branch = true
		return
	}
	if p.tuple.op == "update" {
		m := dataCapLogFlush.FindStringSubmatch(line)
		if m == nil {
			return
		}
		observedGID, e1 := strconv.ParseUint(m[1], 10, 64)
		ino, e2 := dataCapLogNumber(m[3])
		if e1 != nil || e2 != nil || observedGID != filter.gid || ino != p.tuple.ino {
			return
		}
		if len(line) > mdsCephFSDataCapLogLineBytes {
			filter.dropped++
			return
		}
		filter.kept = append(filter.kept, line)
		p.branch = true
		return
	}
	if m := dataCapLogSnap.FindStringSubmatch(line); m != nil {
		observedGID, e1 := strconv.ParseUint(m[2], 10, 64)
		ino, e2 := dataCapLogNumber(m[3])
		if e1 != nil || e2 != nil || observedGID != filter.gid || ino != p.tuple.ino {
			return
		}
		if len(line) > mdsCephFSDataCapLogLineBytes {
			filter.dropped++
			return
		}
		filter.kept = append(filter.kept, line)
		p.branch = true
	}
}

// A runtime change is discarded only after the new incarnation reports every
// baseline value, never merely because an exact-GID fail command returned.
func (x *mdsCephFSDataScope) discardRestartRuntime(gid uint64, config map[string]string) error {
	for _, name := range mdsCephFSDataRuntimeConfigNames {
		if config[name] != x.baselineConfig[name] || config[name] == "" {
			return fmt.Errorf("DATA new incarnation %s differs from baseline", name)
		}
	}
	for _, r := range x.runtime {
		if r.active() {
			if r.IncarnationGID == gid {
				return errors.New("DATA runtime incarnation did not change")
			}
		}
	}
	for _, r := range x.runtime {
		if r.active() {
			r.State = "discarded-by-restart"
		}
	}
	return nil
}

// Cleanup may run after promotion but before the test adopts rank zero.
// Only the pre-recorded standby may replace the original daemon by name.
func (x *mdsCephFSDataScope) cleanupRank(f mdsFreshOracle, status mdsCephFSRankStatus) error {
	rank := status.Rank0
	if rank == nil || rank.State != "up:active" || rank.Rank != 0 || rank.GID == 0 {
		return errors.New("DATA runtime cleanup cannot prove its active owned rank")
	}
	if rank.GID != x.current.GID && status.ArmedPresent {
		return errors.New("DATA old runtime incarnation remains mapped; refusing discard")
	}
	if rank.Name == x.current.Name {
		return nil
	}
	if x.restart == nil || x.restart.Armed.GID != x.current.GID || (x.restart.State != "applied" && x.restart.State != "uncertain") ||
		status.ArmedPresent || rank.GID == x.current.GID || !f.successor(x.current.Name, rank.Name, rank.GID) ||
		rank.Nonce == 0 || rank.Nonce == x.current.Nonce || rank.Incarnation == x.current.Incarnation || rank.Endpoint == "" {
		return errors.New("DATA cleanup cannot attribute promotion to the owned standby")
	}
	x.current = mdsFreshDaemon{Name: rank.Name, GID: rank.GID, Rank: rank.Rank, State: rank.State, Endpoint: rank.Endpoint, Nonce: rank.Nonce, Incarnation: rank.Incarnation}
	return nil
}

func (c *fixtureCluster) mdsCephFSDataRestoreRuntime(ctx context.Context, receipt *mdsCephFSDataCleanup) error {
	x := c.mdsCephFSData
	if len(x.runtime) == 0 {
		receipt.ConfigRestored = true
		return nil
	}
	status, err := c.mdsCephFSDataRankStatus(ctx)
	if err != nil {
		return err
	}
	if err := x.cleanupRank(c.mdsFresh.oracle, status); err != nil {
		return err
	}
	receipt.Source = c.rankSource(x.current.Name)
	d := x.current
	d.GID = status.Rank0.GID
	d.Incarnation = status.Rank0.Incarnation
	// Restore the latest change first: a nested change, such as the cap-send
	// drop's debug_ms inside debug-on's window, returns its option before the
	// outer window closes.
	var errs []error
	for _, r := range slices.Backward(x.runtime) {
		if !r.active() || r.IncarnationGID != d.GID {
			continue
		}
		r.State = "restore-intended"
		if err := c.mdsCephFSDataJournal(); err != nil {
			errs = append(errs, err)
			continue
		}
		err := c.mdsCephFSDataApplyRuntime(ctx, d, r, true)
		r.State = "restored"
		if err != nil {
			r.State, r.Error = "restore-uncertain", err.Error()
			errs = append(errs, err)
		}
	}
	config, err := c.mdsCephFSDataConfig(ctx, d)
	if err != nil {
		errs = append(errs, err)
	} else {
		receipt.Config = config
		for _, name := range mdsCephFSDataRuntimeConfigNames {
			if config[name] != x.baselineConfig[name] || config[name] == "" {
				errs = append(errs, fmt.Errorf("DATA cleanup %s differs from baseline", name))
			}
		}
		if len(errs) == 0 {
			for _, r := range x.runtime {
				if r.active() && r.IncarnationGID != d.GID {
					r.State = "discarded-by-restart"
				}
			}
			if err := c.mdsCephFSDataReleaseDiscarded(ctx); err != nil {
				errs = append(errs, err)
			}
		}
	}
	receipt.ConfigRestored = len(errs) == 0
	return errors.Join(errors.Join(errs...), c.mdsCephFSDataJournal())
}
