package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// The stock observers of the MDS role's inter-rank exchanges (part 2): a Go MDS
// daemon holds rank 1 of the owned
// filesystem of mgr-peer-mds beside its stock MDS at rank 0, and the test,
// as the consumer above the library, answers what the stock rank sends.
// This control acts on the owned filesystem and its stock MDS only; it
// runs no Go code and no fake daemon.
//
// Requests are "<id> <label> <action> [<argument>]":
//
//	admission     answer whether this run admits the control; reads nothing
//	max-mds <n>   the native `ceph fs set <fs> max_mds <n>` (1 or 2)
//	fs-fail       the native `ceph fs fail <fs>`: every rank fails and the
//	              filesystem is no longer joinable, so that mgr-peer-mds
//	              finish can stop and remove it without the Go rank, which
//	              has gone or answers no stopping
//	pin <name>    through libcephfs as client.admin: mkdir /<name>, write
//	              /<name>/f, set the ceph.dir.pin vxattr of /<name> to 1
//	              (src/mds/Server.cc handle_set_vxattr), read it back and
//	              stat the directory, then unmount; records the inode
//	mkdir <name>  as pin, without setting the vxattr (it reads back -1)
//	export <name> the stock MDS exports /<name> to rank 1 through its admin
//	              socket (`export dir`, MDSRank::_command_export_dir); the
//	              output carries its return_code
//	subtrees      the stock MDS's own subtree map through its admin socket
//	              (`get subtrees`, MDCache::dump_subtrees)
//	exports       the stock MDS's export states (`dump_export_states`,
//	              Migrator::dump_export_states)
//	services     enable balancing and rank service logs on the owned filesystem
//	trace-reset   enable session reset logging on the disposable rank
//	debug <level> set debug_mds of the stock MDS to <level> (0 to 20)
//	              through its admin socket, so that its Migrator and
//	              MDCache log what they send and handle; a respawned MDS
//	              starts again at its configured level
//	log           the last lines of the stock MDS container's log that name
//	              the migrator, the cache's resolve and rejoin, MDSMap
//	              handling, the stale-message guard or its messenger's
//	              mark-down
//
// A libcephfs mount sends its first request to a random up rank
// (src/client/Client.cc choose_target_mds, _get_random_up_mds), and the Go
// rank serves no client requests, so the test runs pin and mkdir while the
// stock MDS is the only up rank. A pin to a rank at or above max_mds is
// held in the stock rank's delayed export-pin queue until max_mds admits it
// (src/mds/MDCache.cc handle_mdsmap).
//
// Every action but admission requires a started, unfinished mgr-peer-mds
// scope. Each request replaces mds-role-peer.json; a failed native command
// is recorded there with its error and acknowledged.
var capMDSRolePeer = defineCapability("mds-role-peer",
	"run a Go MDS rank beside the stock rank of mgr-peer-mds: set max_mds, create or pin a directory through libcephfs, export it through the stock admin socket, and read the stock rank's subtree map, export states and log",
	"+mds-role-control", nil)

const (
	mdsRolePeerReceipt = "mds-role-peer.json"
	// mdsRolePeerLogLines bounds the log lines one log action returns, and
	// mdsRolePeerLogBytes the container log it reads.
	mdsRolePeerLogLines = 600
	mdsRolePeerLogBytes = 256 << 20
)

// mdsRolePeerLogPattern selects the stock MDS's log lines of interest.
var mdsRolePeerLogPattern = regexp.MustCompile(`got heartbeat |applying 0(?:\+0)? updates for rank=|received session reset full=|Migrator|export|import|resolve|rejoin|handle_mds_map|is_stale|stale|mark_down|MDSRank|mds\.[0-9]\.cache|discover`)

// mdsRolePeerDir is a directory name of the pin action.
var mdsRolePeerDir = regexp.MustCompile(`^[a-z][a-z0-9]{0,62}$`)

// mdsRolePeerPin is the result of the pin action.
type mdsRolePeerPin struct {
	Ino uint64 `json:"ino"`
	Pin string `json:"pin"`
}

// mdsRolePeerReceiptData is the public receipt of the last request: native
// JSON and log lines of the owned filesystem's stock MDS and the pin
// result, no key material.
type mdsRolePeerReceiptData struct {
	Label    string          `json:"label"`
	Admitted bool            `json:"admitted"`
	Action   string          `json:"action"`
	Output   json.RawMessage `json:"output,omitempty"`
	Pin      *mdsRolePeerPin `json:"pin,omitempty"`
	Log      []string        `json:"log,omitempty"`
	Error    string          `json:"error,omitempty"`
}

// mdsRolePeerPinPython creates the directory and pins it through the pinned
// binding (src/pybind/cephfs/cephfs.pyx: mount, mkdir, open, write,
// setxattr, getxattr, stat).
const mdsRolePeerPinPython = `import cephfs, json, sys
name, fsname, pin_it = sys.argv[1], sys.argv[2], sys.argv[3] == 'pin'
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.conf_set('client_mount_timeout', '30')
fs.conf_set('rados_mon_op_timeout', '30')
fs.init()
fs.mount(filesystem_name=fsname)
try:
    path = '/' + name
    fs.mkdir(path, 0o755)
    fd = fs.open(path + '/f', 'w', 0o644)
    fs.write(fd, b'mds role peer\n', 0)
    fs.close(fd)
    if pin_it:
        fs.setxattr(path, 'ceph.dir.pin', b'1', 0)
    pin = fs.getxattr(path, 'ceph.dir.pin')
    st = fs.stat(path)
finally:
    fs.unmount()
    fs.shutdown()
print(json.dumps({'ino': st.st_ino, 'pin': pin.decode()}))
`

func (c *fixtureCluster) mdsRolePeerSave(out string, r mdsRolePeerReceiptData) error {
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	return publishAckData(out, mdsRolePeerReceipt, data)
}

// mdsRolePeerArgument reports whether argument is valid for action.
func mdsRolePeerArgument(action, argument string) bool {
	switch action {
	case "services", "trace-reset", "subtrees", "exports", "log", "fs-fail":
		return argument == ""
	case "max-mds":
		return argument == "1" || argument == "2"
	case "pin", "mkdir", "export":
		return mdsRolePeerDir.MatchString(argument)
	case "debug":
		level, err := strconv.Atoi(argument)
		return err == nil && level >= 0 && level <= 20 && strconv.Itoa(level) == argument
	}
	return false
}

// controlMDSRolePeer serves "mds-role-peer <label> <action> [<argument>]".
func (c *fixtureCluster) controlMDSRolePeer(ctx context.Context, out string, fields []string) error {
	if len(fields) < 3 || len(fields) > 4 {
		return errors.New("invalid MDS role peer request")
	}
	label, action := fields[1], fields[2]
	r := mdsRolePeerReceiptData{Label: label, Admitted: c.profile.admits(capMDSRolePeer), Action: action}
	if action == "admission" {
		return c.mdsRolePeerSave(out, r)
	}
	if !r.Admitted {
		return errors.New("the MDS role peer control requires its capability")
	}
	argument := ""
	if len(fields) == 4 {
		argument = fields[3]
	}
	if !mdsRolePeerArgument(action, argument) {
		return errors.New("invalid MDS role peer action or argument")
	}
	s := c.mgrPeerMDS
	if s == nil || !s.started || s.finished || s.fs == nil || len(s.fs.MDSs()) != 1 {
		return errors.New("the MDS role peer control requires a started, unfinished mgr-peer-mds filesystem")
	}
	bounds := map[string]time.Duration{"services": time.Minute, "trace-reset": 30 * time.Second, "max-mds": 30 * time.Second, "fs-fail": 30 * time.Second, "pin": 2 * time.Minute, "mkdir": 2 * time.Minute, "export": 30 * time.Second, "subtrees": 30 * time.Second,
		"exports": 30 * time.Second, "debug": 30 * time.Second, "log": time.Minute}
	call, stop := context.WithTimeout(ctx, bounds[action])
	defer stop()
	var err error
	switch action {
	case "max-mds":
		_, err = c.cephCommand(call, "fs", "set", mgrPeerMDSFilesystem, "max_mds", argument)
	case "services":
		for _, setting := range [][2]string{{"debug_mds", "20"}, {"debug_mds_balancer", "25"}, {"mds_bal_interval", "3"}} {
			if _, err = mdsRolePeerAdminSocket(call, s, "config", "set", setting[0], setting[1]); err != nil {
				break
			}
		}
		if err == nil {
			_, err = c.cephCommand(call, "fs", "set", mgrPeerMDSFilesystem, "balance_automate", "true")
		}
	case "trace-reset":
		_, err = mdsRolePeerAdminSocket(call, s, "config", "set", "debug_ms", "1")
	case "fs-fail":
		_, err = c.cephCommand(call, "fs", "fail", mgrPeerMDSFilesystem)
	case "pin", "mkdir":
		r.Pin, err = c.mdsRolePeerPin(call, action, argument)
	case "export":
		r.Output, err = mdsRolePeerAdminSocket(call, s, "export", "dir", "/"+argument, "1")
	case "subtrees":
		r.Output, err = mdsRolePeerAdminSocket(call, s, "get", "subtrees")
	case "exports":
		r.Output, err = mdsRolePeerAdminSocket(call, s, "dump_export_states")
	case "debug":
		_, err = mdsRolePeerAdminSocket(call, s, "config", "set", "debug_mds", argument)
	case "log":
		r.Log, err = mdsRolePeerLog(call, s)
	}
	if err != nil {
		r.Error = action + ": " + err.Error()
	}
	return c.mdsRolePeerSave(out, r)
}

var _ = defineRequestControl("mds-role-peer", controlAfterRanked, (*fixtureCluster).controlMDSRolePeer)

var _ = collectDiagnosticFiles(mdsRolePeerReceipt)

func (c *fixtureCluster) mdsRolePeerPin(ctx context.Context, action, name string) (*mdsRolePeerPin, error) {
	target, err := c.cluster.ClientContainer(ctx)
	if err != nil {
		return nil, err
	}
	result, err := c.cluster.RunNativeCommand(ctx, target, ceph.NativeCommand{Argv: []string{"python3", "-c", mdsRolePeerPinPython, name, mgrPeerMDSFilesystem, action},
		Timeout: 90 * time.Second, MaxStdout: 4 << 10, MaxStderr: 16 << 10, Label: "MDS role peer pin"})
	if err != nil {
		return nil, err
	}
	if !result.Complete() || result.ExitCode != 0 {
		return nil, fmt.Errorf("libcephfs pin exit=%d complete=%t: %s", result.ExitCode, result.Complete(), bytes.TrimSpace(result.Stderr))
	}
	var pin mdsRolePeerPin
	if err := json.Unmarshal(bytes.TrimSpace(result.Stdout), &pin); err != nil || pin.Ino == 0 {
		return nil, fmt.Errorf("libcephfs pin result is malformed: %v %q", err, result.Stdout)
	}
	return &pin, nil
}

// mdsRolePeerAdminSocket runs one admin socket command of the owned
// filesystem's stock MDS in its container and returns its bounded JSON
// output. Only a silent config set may omit its result.
func mdsRolePeerAdminSocket(ctx context.Context, s *mgrPeerMDSScope, command ...string) (json.RawMessage, error) {
	mds := s.fs.MDSs()[0]
	code, stream, err := mds.Exec(ctx, append([]string{"ceph", "daemon", "mds." + mds.DaemonName}, command...), tcexec.Multiplexed())
	var data []byte
	if err == nil && stream != nil {
		data, err = io.ReadAll(io.LimitReader(stream, mdsRoleJSONLimit+1))
	}
	if err != nil {
		return nil, fmt.Errorf("mds.%s admin socket %v: %w", mds.DaemonName, command, err)
	}
	data = bytes.TrimSpace(data)
	if code != 0 || len(data) > mdsRoleJSONLimit {
		return nil, fmt.Errorf("mds.%s admin socket %v exited %d with %d bytes: %.256q", mds.DaemonName, command, code, len(data), data)
	}
	if len(data) == 0 && len(command) >= 2 && command[0] == "config" && command[1] == "set" {
		return json.RawMessage("null"), nil
	}
	if !json.Valid(data) {
		return nil, fmt.Errorf("mds.%s admin socket %v returned invalid JSON: %.256q", mds.DaemonName, command, data)
	}
	return data, nil
}

// mdsRolePeerLog returns the last matching lines of the stock MDS
// container's complete log.
func mdsRolePeerLog(ctx context.Context, s *mgrPeerMDSScope) ([]string, error) {
	mds := s.fs.MDSs()[0]
	data, err := readCompleteContainerLog(ctx, mds.Logs, mdsRolePeerLogBytes)
	if err != nil {
		return nil, err
	}
	var lines []string
	scanner := bufio.NewScanner(bytes.NewReader(data))
	scanner.Buffer(make([]byte, 64<<10), 1<<20)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if mdsRolePeerLogPattern.MatchString(line) {
			if len(line) > 1024 {
				line = line[:1024]
			}
			lines = append(lines, line)
			if len(lines) > mdsRolePeerLogLines {
				lines = lines[1:]
			}
		}
	}
	return lines, scanner.Err()
}
