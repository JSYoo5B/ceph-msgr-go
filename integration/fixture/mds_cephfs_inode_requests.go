package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// The CephFS inode-request acceptance runs alone on a fresh completion
// fixture. The Go client issues the inode and snapshot requests whose op
// codes the product exports without any other live use: LOOKUPINO,
// LOOKUPHASH, LOOKUPPARENT, LOOKUPNAME, SETATTR, RMXATTR, SETLAYOUT,
// SETDIRLAYOUT, MKSNAP, LSSNAP, LOOKUPSNAP, RENAMESNAP and RMSNAP. The Go
// identity of this run alone holds the MDS "p" (layouts) and "s" (snapshots)
// flags. The native identity keeps its completion caps and only reads: one
// closed action, inode-read, stats the owned child directory, its layout
// subdirectory and its two files, reads the plan's user xattr of the file,
// the directory layout of the subdirectory and the file layouts of both
// files, and lists the subdirectory's snapshots with each one's id and
// metadata (ceph_get_snap_info), btime (ceph.snap.btime) and stat. Every
// value the stock client returns here comes from its own MDS requests and
// decoding. Native behavior relied upon: mds/Server.cc
// (handle_client_lookup_ino, handle_client_setattr, handle_client_setlayout,
// handle_client_setdirlayout, handle_client_removexattr,
// handle_client_lssnap, handle_client_mksnap, handle_client_rmsnap,
// handle_client_renamesnap), client/Client.cc (get_snap_info,
// _vxattrcb_snap_btime, the layout vxattrs) and pybind/cephfs/cephfs.pyx at
// mdsFreshSource (LGPL-2.1 references; no code copied).

// capMDSInodeRequests admits one test alone on a fresh completion fixture
// with the inode-request oracle and the Go identity's "p" and "s" flags.
var capMDSInodeRequests = defineExclusiveCapability(fixtureMDSCephFSCompletion, "mds-inode-requests",
	"run one test alone on a fresh MDS CephFS completion fixture with the inode and snapshot request native oracle",
	"MDS_FRESH=1 MDS_CEPHFS_COMPLETION=1", nil)

var mdsCephFSInodeActions = []string{"inode-read"}

// admitMDSCephFSInode refuses an inode-request action without its
// capability.
func admitMDSCephFSInode(action string, p profile) error {
	if slices.Contains(mdsCephFSInodeActions, action) && !p.admits(capMDSInodeRequests) {
		return errors.New("MDS CephFS completion inode-request action requires capability " + capMDSInodeRequests.name)
	}
	return nil
}

// mdsCephFSCompletionGoCapsFor adds "p" and "s" to the Go identity of an
// inode-request run; every other completion run keeps its caps.
func mdsCephFSCompletionGoCapsFor(p profile, fsName string) ceph.ClientCaps {
	caps := mdsCephFSCompletionGoCaps(fsName)
	if p.admits(capMDSInodeRequests) {
		caps.MDS = "allow rwps fsname=" + fsName
	}
	return caps
}

// mdsCephFSInodePlan is the fixed namespace of one run: Dir is a child of the
// owned directory, Sub and the two files are children of Dir, and both
// snapshots are of Sub (the first created, then renamed to the second).
// Metadata is the snapshot metadata the Go client sends with MKSNAP.
type mdsCephFSInodePlan struct {
	Dir        string            `json:"dir"`
	Sub        string            `json:"sub"`
	File       string            `json:"file"`
	LayoutFile string            `json:"layout_file"`
	Xattr      string            `json:"xattr"`
	Snapshots  []string          `json:"snapshots"`
	Metadata   map[string]string `json:"metadata"`
	ObjectSize uint32            `json:"object_size"`
}

func mdsCephFSInodePlanFor(token string) mdsCephFSInodePlan {
	return mdsCephFSInodePlan{Dir: "inode", Sub: "layout", File: "file", LayoutFile: "layout-file", Xattr: "user.ceph-msgr-inode",
		Snapshots: []string{"inode-a-" + token[:8], "inode-b-" + token[:8]}, Metadata: map[string]string{"ceph-msgr": "inode-" + token[:8]}, ObjectSize: 64 << 10}
}

// valid reports whether the plan names only owned paths and bounded values.
func (p mdsCephFSInodePlan) valid() bool {
	name := func(n string) bool { return n != "" && len(n) <= 64 && !strings.ContainsAny(n, "/. \x00") }
	// The MDS refuses a snapshot name that starts with "_" (a parent's).
	snapshot := func(n string) bool { return name(n) && n[0] != '_' }
	ok := p.Dir == "inode" && p.Sub == "layout" && p.File == "file" && p.LayoutFile == "layout-file" && p.Xattr == "user.ceph-msgr-inode" &&
		len(p.Snapshots) == 2 && snapshot(p.Snapshots[0]) && snapshot(p.Snapshots[1]) && p.Snapshots[0] != p.Snapshots[1] &&
		len(p.Metadata) == 1 && p.ObjectSize == 64<<10
	for k, v := range p.Metadata {
		ok = ok && name(k) && len(v) <= 64 && !strings.ContainsAny(v, "\x00")
	}
	return ok
}

// inodePath is the inode-request directory, a direct child of the owned
// directory.
func (p mdsCephFSCompletionPlan) inodePath() (string, error) {
	root, err := p.path("dir")
	if err != nil || !p.Inode.valid() {
		return "", errors.Join(err, errors.New("MDS CephFS inode-request directory is not owned"))
	}
	return root + "/" + p.Inode.Dir, nil
}

// mdsCephFSInodeValue is one native getxattr: the value, or the errno (61,
// ENODATA) the stock client returned.
type mdsCephFSInodeValue struct {
	Errno    int    `json:"errno"`
	ValueHex string `json:"value_hex"`
}

// mdsCephFSInodeSnapshot is one entry of the native snapshot listing.
type mdsCephFSInodeSnapshot struct {
	Name     string            `json:"name"`
	ID       uint64            `json:"id"`
	Metadata map[string]string `json:"metadata"`
	BTime    string            `json:"btime"`
	Stat     mdsCephFSStat     `json:"stat"`
}

// mdsCephFSInodeNative is the output of one inode-read.
type mdsCephFSInodeNative struct {
	Action         string                   `json:"action"`
	Path           string                   `json:"path"`
	NativeGlobalID uint64                   `json:"native_global_id"`
	Stat           *mdsCephFSStat           `json:"stat"`
	SubStat        *mdsCephFSStat           `json:"sub_stat"`
	FileStat       *mdsCephFSStat           `json:"file_stat"`
	LayoutFileStat *mdsCephFSStat           `json:"layout_file_stat"`
	Xattr          *mdsCephFSInodeValue     `json:"xattr"`
	DirLayout      *mdsCephFSInodeValue     `json:"dir_layout"`
	FileLayout     *mdsCephFSInodeValue     `json:"file_layout"`
	DefaultLayout  *mdsCephFSInodeValue     `json:"default_layout"`
	Snapshots      []mdsCephFSInodeSnapshot `json:"snapshots"`
}

// The inode-request driver. It admits only the inode child of the owned
// directory and the plan's names; every value comes from the plan argument,
// which the Go side checked. It never changes the namespace.
// Source: pybind/cephfs/cephfs.pyx at mdsFreshSource; independent driver.
const mdsCephFSInodeNativePython = `
import cephfs, json, sys
identity, fsname, directory, action, spec = sys.argv[1:6]
p = json.loads(spec)
def name_ok(n):
    return isinstance(n, str) and 0 < len(n) <= 64 and not any(c in n for c in '/. \x00')
if not directory.startswith('ceph-msgr-completion-') or any(c in directory for c in '/. ') or p['dir'] != 'inode' or p['sub'] != 'layout' or p['file'] != 'file' or p['layout_file'] != 'layout-file' or p['xattr'] != 'user.ceph-msgr-inode' or len(p['snapshots']) != 2 or not all(name_ok(s) for s in p['snapshots']):
    raise ValueError('path outside the owned directory')
base = '/' + directory + '/' + p['dir']
sub, path, layout = base + '/' + p['sub'], base + '/' + p['file'], base + '/' + p['layout_file']
MASK = 0x30f
fs = cephfs.LibCephFS(conffile='/tmp/ceph-msgr-test/ceph.conf', auth_id=identity.removeprefix('client.'), conf={'key': NATIVE_KEY})
def stat(q):
    try:
        s = fs.statx(q, MASK, 0)
    except cephfs.ObjectNotFound as e:
        return {'exists': False, 'errno': abs(e.errno), 'ino': 0, 'mode': 0, 'uid': 0, 'gid': 0, 'nlink': 0, 'size': 0}
    return {'exists': True, 'errno': 0, 'ino': s['ino'], 'mode': s['mode'], 'uid': s['uid'], 'gid': s['gid'], 'nlink': s['nlink'], 'size': s['size']}
def value(q, name):
    try:
        return {'errno': 0, 'value_hex': fs.getxattr(q, name, 4096).hex()}
    except cephfs.NoData:
        return {'errno': 61, 'value_hex': ''}
out = {'action': action, 'path': base}
try:
    fs.mount(filesystem_name=fsname)
    out['native_global_id'] = fs.get_instance_id()
    if action != 'read':
        raise ValueError('native CephFS inode-request action is not admitted')
    out['stat'], out['sub_stat'], out['file_stat'], out['layout_file_stat'] = stat(base), stat(sub), stat(path), stat(layout)
    out['xattr'] = value(path, p['xattr'])
    out['dir_layout'] = value(sub, 'ceph.dir.layout.json')
    out['file_layout'] = value(layout, 'ceph.file.layout.json')
    out['default_layout'] = value(path, 'ceph.file.layout.json')
    names = []
    handle = fs.opendir(sub + '/.snap')
    try:
        while True:
            entry = fs.readdir(handle)
            if entry is None:
                break
            n = entry.d_name.decode('utf-8')
            if n not in ('.', '..'):
                names.append(n)
    finally:
        fs.closedir(handle)
    if len(names) > 4:
        raise ValueError('snapshot listing exceeds its bound')
    out['snapshots'] = []
    for n in names:
        q = sub + '/.snap/' + n
        info = fs.snap_info(q)
        btime = fs.getxattr(q, 'ceph.snap.btime', 64).decode('ascii')
        out['snapshots'].append({'name': n, 'id': info['id'], 'metadata': info['metadata'], 'btime': btime, 'stat': stat(q)})
    out['snapshots'].sort(key=lambda s: s['id'])
finally:
    fs.shutdown()
print(json.dumps(out))
`

// decodeMDSCephFSInodeNative accepts exactly the shape of one inode-read. The
// values are evidence for the test to compare; here each is present, bounded
// and of the right kind.
func decodeMDSCephFSInodeNative(action, path string, plan mdsCephFSInodePlan, data []byte) (mdsCephFSInodeNative, error) {
	var result mdsCephFSInodeNative
	if len(data) == 0 || len(data) > mdsCephFSJSONLimit || !json.Valid(data) {
		return result, errors.New("native CephFS inode-request output exceeds its bound or is invalid")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&result); err != nil || result.Action != action || result.Path != path || result.NativeGlobalID == 0 {
		return mdsCephFSInodeNative{}, errors.New("native CephFS inode-request output identity differs")
	}
	kind := func(s *mdsCephFSStat, mode uint32) bool {
		return s != nil && s.Exists && validMDSCephFSStat(*s) && s.Mode&0o170000 == mode
	}
	value := func(v *mdsCephFSInodeValue) bool {
		if v == nil {
			return false
		}
		raw, err := hex.DecodeString(v.ValueHex)
		return err == nil && len(raw) <= 4096 && (v.Errno == 0 || v.Errno == 61 && v.ValueHex == "")
	}
	ok := action == "read" && kind(result.Stat, 0o040000) && kind(result.SubStat, 0o040000) && kind(result.FileStat, 0o100000) &&
		kind(result.LayoutFileStat, 0o100000) && value(result.Xattr) && value(result.DirLayout) && value(result.FileLayout) && value(result.DefaultLayout) &&
		result.Snapshots != nil && len(result.Snapshots) <= 2
	for i, s := range result.Snapshots {
		ok = ok && slices.Contains(plan.Snapshots, s.Name) && s.ID != 0 && len(s.Metadata) <= 4 && len(s.BTime) <= 32 && s.BTime != "" &&
			kind(&s.Stat, 0o040000) && s.Stat.Ino == result.SubStat.Ino && (i == 0 || result.Snapshots[i-1].ID < s.ID)
	}
	if !ok {
		return mdsCephFSInodeNative{}, fmt.Errorf("native CephFS inode-request %s output shape differs", action)
	}
	return result, nil
}

// mdsCephFSInodeAct runs one inode-read. It changes nothing, so it is not
// journaled.
func (c *fixtureCluster) mdsCephFSInodeAct(ctx context.Context, action mdsCephFSCompletionAction, result *mdsCephFSCompletionResult) error {
	s, x := c.mdsFresh, c.mdsCephFSCompletion
	if err := admitMDSCephFSInode(action.name, c.profile); err != nil {
		return err
	}
	if err := x.quiesced(x.current.GID); err != nil {
		return err
	}
	path, err := x.plan.inodePath()
	if err != nil {
		return err
	}
	spec, err := json.Marshal(x.plan.Inode)
	if err != nil {
		return err
	}
	driver, _ := strings.CutPrefix(action.name, "inode-")
	argv := []string{"python3", "-c", mdsCephFSInodeNativePython, "client.mds-cephfs-completion-native-" + s.token, s.name, x.plan.Directory, driver, string(spec)}
	process, err := c.runKeyedNative(ctx, c.Container, ceph.NativeCommand{Argv: argv, Timeout: 60 * time.Second, MaxStdout: mdsCephFSJSONLimit, MaxStderr: 16 << 10,
		Label: "owned native CephFS inode request " + driver}, x.native)
	result.Process = &process
	if err == nil && (!process.Complete() || process.ExitCode != 0) {
		err = fmt.Errorf("native CephFS inode-request %s did not complete (exit %d, timed out %v)", driver, process.ExitCode, process.TimedOut)
	}
	if err != nil {
		return err
	}
	native, err := decodeMDSCephFSInodeNative(driver, path, x.plan.Inode, bytes.TrimSpace(process.Stdout))
	if err != nil {
		return err
	}
	result.Inode = &native
	return nil
}

// saveMetadata (diagnostics.go) collects the public receipt the CephFS
// inode-request test writes into the control directory.
var _ = collectDiagnosticFiles(
	"mds-cephfs-inode-requests-results.json",
)
