package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
)

// The MDS daemon role's stock observers (part 1):
// the native CLI and libcephfs of the fixture's client container read and
// act on the owned filesystem of the mgr-peer-mds control, beside which the
// test runs a Go MDS daemon. Nothing here runs Go code or a fake daemon;
// the test is the consumer that implements the daemon.
//
// Requests are "<id> <label> <action> [<argument>]":
//
//	admission   answer whether this run admits the control; reads nothing
//	fs-dump     the native `ceph fs dump --format json`
//	fs-status   the native `ceph fs status --format json`, which the MGR's
//	            status module answers from the daemon metadata it loaded
//	tell <name> `session ls` sent to mds.<name> by libcephfs's
//	            Client::mds_command (what `ceph tell mds.<name>` uses), as
//	            client.admin; records the return code, status and output
//	fail <gid>  the native `ceph mds fail <gid>`, once per GID: the stock
//	            MON fails that daemon and blocklists its addresses
//	freeze <gid>
//	            the native `ceph mds freeze <gid> yes`: the MON neither
//	            promotes that standby (FSMap::get_available_standby skips a
//	            frozen daemon) nor drops it for a missed beacon
//	thaw <gid>  the native `ceph mds freeze <gid> no`, for a GID this
//	            control froze
//	restore     thaw every GID still frozen by this control, then confirm
//	            that the owned filesystem is ready again with its stock MDS
//	            active (cephfs.Filesystem.WaitReady and MDSStatus)
//	objects <pool>:<namespace>:<object>
//	            read one object back through native librados and the rados
//	            CLI of the client container, as client.admin: its bytes,
//	            size, xattrs, omap values and omap header (part 3 of the
//	            MDS role: an independent reader of what the Go daemon wrote)
//
//	stock-file   create and sync a file through libcephfs on the owned filesystem
//	stock-unlink remove that file through the same native client library
//	data-object <pool>:<namespace>:<object>   read bytes and xattrs without OMAP
//
// Every action but admission requires a started, unfinished mgr-peer-mds
// scope; the test removes the filesystem with mgr-peer-mds finish. Each
// request replaces mds-role.json. A failed native command is recorded with
// its error and acknowledged, so the test can still restore and finish.
var capMDSRoleControl = defineCapability("mds-role-control",
	"run a Go MDS daemon beside the owned filesystem of mgr-peer-mds: read fs dump and fs status, send it tell commands through libcephfs, fail MDS GIDs and confirm the filesystem's recovery",
	"+mgr-peer-mds", nil)

var capMDSRoleData = defineExclusiveCapability(fixtureOSDErasureCapacity, "mds-role-data",
	"trace stock MDS operations and verify MDS data objects on four OSDs", "+mds-role-control OSD_REPLICAS=4", nil)

const (
	mdsRoleReceipt   = "mds-role.json"
	mdsRoleJSONLimit = 1 << 20
)

// mdsRoleName is a daemon name the test may address: lower-case words, as
// the test's unique names are.
var mdsRoleName = regexp.MustCompile(`^[a-z][a-z0-9]{0,62}$`)

var mdsRoleGID = regexp.MustCompile(`^[1-9][0-9]{0,19}$`)

// mdsRoleTell is the result of one libcephfs mds_command.
type mdsRoleTell struct {
	Return int    `json:"ret"`
	Status string `json:"outs"`
	Output string `json:"outb"`
}

// mdsRoleReceiptData is the public receipt of the last request. It holds
// native map and status JSON (names, GIDs, addresses, states, metadata the
// test supplied) and command results, no key material.
type mdsRoleReceiptData struct {
	Label    string          `json:"label"`
	Admitted bool            `json:"admitted"`
	Action   string          `json:"action"`
	Output   json.RawMessage `json:"output,omitempty"`
	Tell     *mdsRoleTell    `json:"tell,omitempty"`
	Active   []string        `json:"active,omitempty"`
	Objects  json.RawMessage `json:"objects,omitempty"`
	Error    string          `json:"error,omitempty"`
}

// Both controls take pool:namespace:object. Only data-object admits
// the default namespace (@) for the stock file.
var mdsRoleDataObject = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}:(@|gonative):[A-Za-z0-9._-]{1,128}$`)

var mdsRoleObject = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}:[A-Za-z0-9._-]{1,64}:[A-Za-z0-9._-]{1,128}$`)

// mdsRoleObjectsPython reads one object as client.admin through the pinned
// python binding (src/pybind/rados/rados.pyx: read, stat, get_xattrs,
// get_omap_vals) and its omap header through the rados CLI's
// getomapheader, which the binding does not offer. Values are base64.
const mdsRoleObjectsPython = `import base64, json, rados, subprocess, sys, tempfile
pool, ns, name = sys.argv[1].split(':')
b = lambda v: base64.b64encode(v).decode()
c = rados.Rados(conffile='/etc/ceph/ceph.conf', name='client.admin')
c.connect(timeout=30)
out = {'exists': False}
try:
    io = c.open_ioctx(pool)
    if ns != '@':
        io.set_namespace(ns)
    try:
        size, _ = io.stat(name)
    except rados.ObjectNotFound:
        size = None
    if size is not None:
        out = {'exists': True, 'size': size, 'data': b(io.read(name, length=max(size, 1))),
               'xattrs': {k: b(v) for k, v in io.get_xattrs(name)}}
        if sys.argv[2] == 'objects':
            # The binding omits the OSD's more flag. Entry and byte caps
            # can both shorten a page, so only an empty page ends the read.
            omap = {}
            after = ''
            while True:
                with rados.ReadOpCtx() as op:
                    it, _ = io.get_omap_vals(op, after, '', 4097 - len(omap))
                    io.operate_read_op(op, name)
                    before = len(omap)
                    for key, value in it:
                        if key <= after:
                            raise ValueError('omap cursor did not advance')
                        if len(omap) == 4096:
                            raise ValueError('omap exceeds 4096 entries')
                        omap[key] = b(value)
                        after = key
                if len(omap) == before:
                    break
            out['omap'] = omap
            with tempfile.NamedTemporaryFile() as f:
                subprocess.run(['rados', '-p', pool, '-N', ns, 'getomapheader', name, f.name], check=True, timeout=60,
                               stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
                out['omap_header'] = b(open(f.name, 'rb').read())
    io.close()
finally:
    c.shutdown()
print(json.dumps(out))
`

// mdsRoleTellPython asks one MDS a `session ls` through Client::mds_command
// on an initialized, unmounted libcephfs client. The pinned binding
// (src/pybind/cephfs/cephfs.pyx, LibCephFS.mds_command) takes the command
// as one JSON string and returns (status, output, status string), whatever
// its docstring says.
const mdsRoleTellPython = `import cephfs, json, sys
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.conf_set('client_mount_timeout', '30')
fs.conf_set('rados_mon_op_timeout', '30')
fs.init()
try:
    ret, outb, outs = fs.mds_command(sys.argv[1], json.dumps({'prefix': 'session ls'}), b'')
finally:
    fs.shutdown()
text = lambda v: v.decode('utf-8', 'replace') if isinstance(v, bytes) else str(v)
print(json.dumps({'ret': ret, 'outs': text(outs), 'outb': text(outb)}))
`

func (c *fixtureCluster) mdsRoleSave(out string, r mdsRoleReceiptData) error {
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	temporary := filepath.Join(out, "mds-role.tmp")
	if err := os.WriteFile(temporary, data, 0o644); err != nil {
		return err
	}
	return os.Rename(temporary, filepath.Join(out, mdsRoleReceipt))
}

// controlMDSRole serves "mds-role <label> <action> [<argument>]".
func (c *fixtureCluster) controlMDSRole(ctx context.Context, out string, fields []string) error {
	if len(fields) < 3 || len(fields) > 4 {
		return errors.New("invalid MDS role request")
	}
	label, action := fields[1], fields[2]
	r := mdsRoleReceiptData{Label: label, Admitted: c.profile.admits(capMDSRoleControl), Action: action}
	if action == "admission" {
		return c.mdsRoleSave(out, r)
	}
	if !r.Admitted {
		return errors.New("the MDS role control requires its capability")
	}
	argument := ""
	if len(fields) == 4 {
		argument = fields[3]
	}
	switch {
	case (action == "fs-dump" || action == "fs-status" || action == "restore") && argument == "":
	case action == "tell" && mdsRoleName.MatchString(argument):
	case (action == "fail" || action == "freeze" || action == "thaw") && mdsRoleGID.MatchString(argument):
	case (action == "stock-file" || action == "stock-unlink") && argument == "" && c.profile.admits(capMDSRoleData):
	case action == "data-object" && mdsRoleDataObject.MatchString(argument) && c.profile.admits(capMDSRoleData):
	case action == "objects" && mdsRoleObject.MatchString(argument):
	default:
		return errors.New("invalid MDS role action or argument")
	}
	s := c.mgrPeerMDS
	if s == nil || !s.started || s.finished {
		return errors.New("the MDS role control requires a started, unfinished mgr-peer-mds filesystem")
	}
	if action == "fail" {
		if c.mdsRoleFailed == nil {
			c.mdsRoleFailed = map[string]bool{}
		}
		if c.mdsRoleFailed[argument] {
			return fmt.Errorf("MDS GID %s was already failed", argument)
		}
		c.mdsRoleFailed[argument] = true
	}
	if action == "thaw" && !c.mdsRoleFrozen[argument] {
		return fmt.Errorf("MDS GID %s was not frozen by this control", argument)
	}
	bounds := map[string]time.Duration{"fs-dump": 30 * time.Second, "fs-status": 60 * time.Second, "tell": 2 * time.Minute, "fail": 30 * time.Second,
		"freeze": 30 * time.Second, "thaw": 30 * time.Second, "restore": 5 * time.Minute, "objects": 2 * time.Minute, "stock-file": 2 * time.Minute, "stock-unlink": 2 * time.Minute, "data-object": 2 * time.Minute}
	call, stop := context.WithTimeout(ctx, bounds[action])
	defer stop()
	var err error
	switch action {
	case "fs-dump":
		r.Output, err = c.mdsRoleJSON(call, "fs", "dump", "--format", "json")
	case "fs-status":
		r.Output, err = c.mdsRoleJSON(call, "fs", "status", "--format", "json")
	case "tell":
		r.Tell, err = c.mdsRoleTell(call, argument)
	case "fail":
		_, err = c.cluster.Ceph(call, "mds", "fail", argument)
	case "freeze":
		if c.mdsRoleFrozen == nil {
			c.mdsRoleFrozen = map[string]bool{}
		}
		// Recorded before the command, so restore thaws a GID whose
		// freeze the MON applied although the reply was lost.
		c.mdsRoleFrozen[argument] = true
		_, err = c.cluster.Ceph(call, "mds", "freeze", argument, "yes")
	case "thaw":
		err = c.mdsRoleThaw(call, argument)
	case "restore":
		for gid := range c.mdsRoleFrozen {
			if err = c.mdsRoleThaw(call, gid); err != nil {
				break
			}
		}
		if err == nil {
			r.Active, err = mdsRoleRestore(call, s.fs)
		}
	case "objects", "data-object":
		r.Objects, err = c.mdsRolePython(call, mdsRoleObjectsPython, argument, action)
	case "stock-file", "stock-unlink":
		r.Output, err = c.mdsRolePython(call, mdsRoleStockFile, mgrPeerMDSFilesystem, action)
		if err == nil {
			// Flush after libcephfs shutdown releases the file's capabilities.
			daemon := s.fs.MDSs()[0]
			proc, runErr := c.cluster.RunNativeCommand(call, daemon.Container, ceph.NativeCommand{
				Argv:    []string{"ceph", "daemon", "mds." + daemon.DaemonName, "flush", "journal"},
				Timeout: 45 * time.Second, MaxStdout: mdsRoleJSONLimit, MaxStderr: 16 << 10, Label: "flush stock MDS journal",
			})
			if runErr != nil || !proc.Complete() || proc.ExitCode != 0 {
				err = errors.Join(runErr, fmt.Errorf("flush stock MDS journal exit %d", proc.ExitCode))
			}
		}
	}
	if err != nil {
		r.Error = action + ": " + err.Error()
	}
	return c.mdsRoleSave(out, r)
}

var _ = defineRequestControl("mds-role", controlAfterRanked, (*fixtureCluster).controlMDSRole)

var _ = collectDiagnosticFiles(mdsRoleReceipt)

// mdsRoleThaw unfreezes gid and forgets it.
func (c *fixtureCluster) mdsRoleThaw(ctx context.Context, gid string) error {
	if _, err := c.cluster.Ceph(ctx, "mds", "freeze", gid, "no"); err != nil {
		return err
	}
	delete(c.mdsRoleFrozen, gid)
	return nil
}

func (c *fixtureCluster) mdsRoleJSON(ctx context.Context, args ...string) (json.RawMessage, error) {
	data, err := c.cluster.Ceph(ctx, args...)
	if err != nil {
		return nil, err
	}
	data = bytes.TrimSpace(data)
	if len(data) > mdsRoleJSONLimit || !json.Valid(data) {
		return nil, fmt.Errorf("native %v is not bounded JSON", args)
	}
	return data, nil
}

func (c *fixtureCluster) mdsRoleTell(ctx context.Context, name string) (*mdsRoleTell, error) {
	target, err := c.cluster.ClientContainer(ctx)
	if err != nil {
		return nil, err
	}
	result, err := c.cluster.RunNativeCommand(ctx, target, ceph.NativeCommand{Argv: []string{"python3", "-c", mdsRoleTellPython, name},
		Timeout: 90 * time.Second, MaxStdout: 64 << 10, MaxStderr: 16 << 10, Label: "MDS role tell"})
	if err != nil {
		return nil, err
	}
	if !result.Complete() || result.ExitCode != 0 {
		return nil, fmt.Errorf("libcephfs mds_command exit=%d complete=%t: %s", result.ExitCode, result.Complete(), bytes.TrimSpace(result.Stderr))
	}
	var tell mdsRoleTell
	if err := json.Unmarshal(bytes.TrimSpace(result.Stdout), &tell); err != nil {
		return nil, fmt.Errorf("libcephfs mds_command result is malformed: %w", err)
	}
	return &tell, nil
}

const mdsRoleStockFile = `import cephfs, json, os, sys
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.mount(filesystem_name=sys.argv[1].encode())
path = b'/mds-role-trace'
try:
    if sys.argv[2] == 'stock-file':
        fd = fs.open(path, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
        try:
            fs.write(fd, b'role', 0)
            fs.fsync(fd, False)
        finally:
            fs.close(fd)
        print(json.dumps({'object': '%x.00000000' % fs.stat(path).st_ino}))
    else:
        fs.unlink(path)
        print('{}')
finally:
    fs.shutdown()
`

func (c *fixtureCluster) mdsRolePython(ctx context.Context, script, object, action string) (json.RawMessage, error) {
	target, err := c.cluster.ClientContainer(ctx)
	if err != nil {
		return nil, err
	}
	result, err := c.cluster.RunNativeCommand(ctx, target, ceph.NativeCommand{Argv: []string{"python3", "-c", script, object, action},
		Timeout: 90 * time.Second, MaxStdout: mdsRoleJSONLimit, MaxStderr: 16 << 10, Label: "MDS role objects"})
	if err != nil {
		return nil, err
	}
	if !result.Complete() || result.ExitCode != 0 {
		return nil, fmt.Errorf("native object read exit=%d complete=%t: %s", result.ExitCode, result.Complete(), bytes.TrimSpace(result.Stderr))
	}
	data := bytes.TrimSpace(result.Stdout)
	if !json.Valid(data) {
		return nil, errors.New("native object read result is malformed")
	}
	return data, nil
}

// mdsRoleRestore confirms that fs is ready with only its stock MDS active.
func mdsRoleRestore(ctx context.Context, fs *cephfs.Filesystem) ([]string, error) {
	if err := fs.WaitReady(ctx); err != nil {
		return nil, fmt.Errorf("owned filesystem ready: %w", err)
	}
	status, err := fs.MDSStatus(ctx)
	if err != nil {
		return nil, err
	}
	var active []string
	for _, d := range status.Active {
		active = append(active, d.Name)
	}
	if len(status.Active) != 1 || len(fs.MDSs()) != 1 || fs.MDSs()[0].DaemonName != status.Active[0].Name {
		return active, fmt.Errorf("the owned filesystem's stock MDS is not its one active MDS: %+v", status)
	}
	return active, nil
}
