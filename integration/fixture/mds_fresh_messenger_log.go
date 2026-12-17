package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/override"
)

// The mds-fresh-messenger-log control lets a test read what the owned
// mds-fresh MDS (the MDS fresh helpers) itself logged about one client's Messenger
// connections. Requests are "<id> <label> <action> [<endpoint>]":
//
//	debug-on        open one override.SetDebugLevel window of debug_ms 5/5
//	                on that MDS (ceph-testcontainers-go), verified by
//	                its readback and bound to the MDS incarnation of the
//	                oracle's GID
//	scan <endpoint> scan the MDS container's complete log for connections
//	                of the client address "<ip>:<port>/<nonce>", as
//	                mgr-handshake-log does (scanMgrHandshakes)
//	debug-off       restore the window through its own Restore
//
// At debug_ms 5 the pinned ceph/ceph/blob/v20.2.4/src/msg/async/ProtocolV2.cc
// logs every SESSION_RECONNECT handle_reconnect receives with its global and
// connect sequences, and the branch that answers it: SESSION_RETRY ("stale
// connect_seq"), SESSION_RETRY_GLOBAL ("stale global_seq" or "racing
// replace happened"), SESSION_RESET or the reuse of the existing connection
// ("reconnect to existing"), then send_reconnect_ok. These are the daemon's
// own decisions, read from its log and never through the Go library.
//
// The control is admitted only on an mds-fresh fixture that declares
// capMDSSessionRetry and whose owned filesystem is up and not yet being
// cleaned up. Each request replaces
// mds-fresh-messenger-log.json; a failed action is recorded there with its
// error and acknowledged, so the test can still request debug-off. The window
// only changes the MDS's runtime debug_ms, never the central configuration;
// a window the test leaves open ends with the MDS container, which the
// mds-fresh cleanup removes.
const mdsFreshMessengerLogReceipt = "mds-fresh-messenger-log.json"

// capMDSSessionRetry admits the session retry acceptance alone on the owned
// mds-fresh fixture (the profile helpers), with the mds-fresh-messenger-log control.
var capMDSSessionRetry = defineExclusiveCapability(fixtureMDSFresh, "mds-session-retry",
	"run the MDS session retry acceptance alone on the owned mds-fresh fixture, with a debug_ms window on its MDS and a scan of its log",
	"MDS_FRESH=1", func(p profile) bool {
		return p.mdsCommands != "1" && p.mdsSessions != "1" && p.mdsCephFS != "1" && p.mdsCephFSRanks != "1" && p.mdsCephFSCompletion != "1" && p.mdsCephFSData != "1"
	})

// mdsFreshMessengerLogData is the public receipt of the last request: the
// MDS name and GID, the debug window's receipt and the scanned events, with
// cookies labelled as in mgr-handshake-log. It holds no key material.
type mdsFreshMessengerLogData struct {
	Label    string                      `json:"label"`
	Action   string                      `json:"action"`
	Admitted bool                        `json:"admitted"`
	MDS      string                      `json:"mds,omitempty"`
	GID      uint64                      `json:"gid,omitempty"`
	Debug    *override.DebugLevelReceipt `json:"debug,omitempty"`
	Log      *mgrHandshakeLogReceipt     `json:"log,omitempty"`
	Error    string                      `json:"error,omitempty"`
}

// mdsFreshMessengerDebug holds the open debug window of each mds-fresh
// scope; the scope's own mutex serializes its use.
var mdsFreshMessengerDebug = struct {
	sync.Mutex
	windows map[*mdsFreshScope]*override.DebugLevelHandle
}{windows: map[*mdsFreshScope]*override.DebugLevelHandle{}}

func saveMDSFreshMessengerLog(out string, receipt mdsFreshMessengerLogData) error {
	data, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	temporary := filepath.Join(out, "mds-fresh-messenger-log.tmp")
	if err := os.WriteFile(temporary, data, 0o644); err != nil {
		return err
	}
	return os.Rename(temporary, filepath.Join(out, mdsFreshMessengerLogReceipt))
}

// controlMDSFreshMessengerLog serves "mds-fresh-messenger-log <label>
// <debug-on|scan <endpoint>|debug-off>".
func (c *fixtureCluster) controlMDSFreshMessengerLog(ctx context.Context, out string, fields []string) error {
	if len(fields) < 3 || len(fields) > 4 || (fields[2] == "scan") != (len(fields) == 4) {
		return errors.New("invalid MDS fresh Messenger log request")
	}
	receipt := mdsFreshMessengerLogData{Label: fields[1], Action: fields[2]}
	s := c.mdsFresh
	receipt.Admitted = c.profile.admits(capMDSSessionRetry) && s != nil && s.fs != nil && s.oracle.MDS.Name != ""
	if !receipt.Admitted {
		return saveMDSFreshMessengerLog(out, receipt)
	}
	bounds := map[string]time.Duration{"debug-on": 2 * time.Minute, "scan": time.Minute, "debug-off": 2 * time.Minute}
	bound, ok := bounds[receipt.Action]
	if !ok {
		return errors.New("invalid MDS fresh Messenger log action")
	}
	call, stop := context.WithTimeout(ctx, bound)
	defer stop()
	if err := lockMDSFresh(call, &s.mu); err != nil {
		return err
	}
	defer s.mu.Unlock()
	receipt.MDS, receipt.GID = s.oracle.MDS.Name, s.oracle.MDS.GID
	var err error
	if s.cleanupAttempted {
		err = errors.New("MDS fresh Messenger log requested after cleanup began")
	} else {
		err = c.mdsFreshMessengerLog(call, s, &receipt, fields)
	}
	if err != nil {
		receipt.Error = receipt.Action + ": " + err.Error()
	}
	return saveMDSFreshMessengerLog(out, receipt)
}

func (c *fixtureCluster) mdsFreshMessengerLog(ctx context.Context, s *mdsFreshScope, receipt *mdsFreshMessengerLogData, fields []string) error {
	daemon := "mds." + receipt.MDS
	mdsFreshMessengerDebug.Lock()
	window := mdsFreshMessengerDebug.windows[s]
	mdsFreshMessengerDebug.Unlock()
	switch receipt.Action {
	case "debug-on":
		if window != nil {
			return errors.New("the debug_ms window is already open")
		}
		handle, err := override.SetDebugLevel(ctx, c.cluster, override.DebugLevelSetting{Daemon: daemon, Name: "debug_ms", Level: "5/5"})
		opened := handle.Receipt()
		receipt.Debug = &opened
		if opened.State != override.DebugLevelNotApplied {
			// A window that may have changed the level is kept for
			// debug-off, which restores or reconciles it.
			mdsFreshMessengerDebug.Lock()
			mdsFreshMessengerDebug.windows[s] = handle
			mdsFreshMessengerDebug.Unlock()
		}
		if err != nil {
			return err
		}
		if opened.State != override.DebugLevelApplied || opened.GID != receipt.GID {
			return fmt.Errorf("debug_ms window on %s is %s for GID %d, not applied for the oracle's GID %d", daemon, opened.State, opened.GID, receipt.GID)
		}
		return nil
	case "debug-off":
		if window == nil {
			return errors.New("no debug_ms window is open")
		}
		err := window.Restore(ctx)
		restored := window.Receipt()
		receipt.Debug = &restored
		mdsFreshMessengerDebug.Lock()
		delete(mdsFreshMessengerDebug.windows, s)
		mdsFreshMessengerDebug.Unlock()
		if err != nil {
			return err
		}
		if restored.State != override.DebugLevelRestored {
			return fmt.Errorf("debug_ms window on %s ended %s", daemon, restored.State)
		}
		return nil
	}
	endpoint, err := parseHandshakeEndpoint(fields[3])
	if err != nil {
		return err
	}
	scanned := &mgrHandshakeLogReceipt{Label: receipt.Label, Admitted: true, Daemon: daemon, Endpoints: []string{endpoint}, Processes: []mgrHandshakeProcess{}, Events: []mgrHandshakeEvent{}, Unattributed: []mgrHandshakeEvent{}}
	receipt.Log = scanned
	container, err := c.daemon(ctx, "mds", receipt.MDS)
	if err != nil {
		return err
	}
	return withContainerLog(ctx, container.Logs, func(r io.Reader) error {
		processes, events, unattributed, err := scanMgrHandshakes(r, scanned.Endpoints, mgrHandshakeLogLimit, mgrHandshakeEventLimit)
		if err == nil {
			scanned.Processes = append(scanned.Processes, processes...)
			scanned.Events = append(scanned.Events, events...)
			scanned.Unattributed = append(scanned.Unattributed, unattributed...)
		}
		return err
	})
}

var _ = defineRequestControl("mds-fresh-messenger-log", controlAfterRanked, (*fixtureCluster).controlMDSFreshMessengerLog)

var _ = collectDiagnosticFiles(mdsFreshMessengerLogReceipt)
