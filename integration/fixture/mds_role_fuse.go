package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// The stock CephFS client of the MDS daemon role's client traffic (part 4):
// ceph-fuse of the pinned image mounts the
// owned filesystem of mgr-peer-mds while the test's Go MDS daemon holds its
// rank 0, and plain file system calls on the mount are the stock client's
// observed outcome. Nothing here runs Go code or answers for the MDS; the
// test is the consumer that does.
//
// ceph-fuse needs the FUSE device and the mount system call, which the
// fixture's client container has neither of, so this control runs it in one
// helper container of the same image, attached to the cluster's network
// with the client container's extra hosts and a copy of its /etc/ceph
// (configuration and the client.admin keyring), with /dev/fuse, CAP_SYS_ADMIN
// added to Docker's default set and the AppArmor profile lifted (Docker's
// default profile refuses mount). The helper is created at the first mount
// and removed by finish or by the fixture's termination.
//
// Requests are "<id> <label> <action> [<instance>]", instance 1 to 4:
//
//	admission    answer whether this run admits the control; reads nothing
//	mount <n>    start ceph-fuse instance n in the foreground of its own
//	             session (setsid) on /mnt/cephfs-<n> as client.admin, with
//	             --client_fs naming the owned filesystem, client debug
//	             logging to its own file and its admin socket and PID file,
//	             and wait up to 150 s until /proc/mounts lists the mount or
//	             the process exits; records that output
//	ops <n>      on mount n, as root: whether it is mounted, os.stat of the
//	             root, os.listdir and `ls -a` of it, os.stat of the absent
//	             name "absent" and os.mkdir of "created" (each with its
//	             value or its errno), and the instance's admin socket
//	             `status` (its global ID and address)
//	unmount <n>  unmount with the image's FUSE helper (`fusermount3 -u`, or
//	             `fusermount -u` where ceph-fuse is built on FUSE 2), wait up
//	             to 60 s for the instance to exit (a graceful client unmount)
//	             and confirm that /proc/mounts no longer lists the mount
//	kill <n>     SIGKILL the instance, lazily unmount its dead mount (a
//	             client that vanishes without closing its session) and
//	             confirm the same
//	log <n>      the session, request, reply and reset lines of the
//	             instance's client log, bounded
//	finish       kill what is still mounted, copy the last 256 KiB of each log to
//	             mds-role-fuse-<n>.log, remove the helper and confirm that
//	             Docker lists no helper
//
// Every action but admission requires the mds-role-control capability's
// started, unfinished mgr-peer-mds filesystem; mount is admitted once per
// instance, and nothing after finish. Each request replaces
// mds-role-fuse.json; a failed action is recorded with its error.
var capMDSRoleFuse = defineCapability("mds-role-fuse",
	"mount the owned filesystem of mgr-peer-mds with stock ceph-fuse instances from a helper container with /dev/fuse and CAP_SYS_ADMIN, run file system calls on them, unmount or kill them, and read their client logs",
	"+mds-role-control", nil)

const (
	mdsRoleFuseReceipt     = "mds-role-fuse.json"
	mdsRoleFuseLabel       = "ceph-msgr-go.mds-role-fuse"
	mdsRoleFuseOutputLimit = 256 << 10
	mdsRoleFuseInstances   = 4
)

var _ = collectDiagnosticFiles(mdsRoleFuseReceipt, "mds-role-fuse-1.log", "mds-role-fuse-2.log", "mds-role-fuse-3.log", "mds-role-fuse-4.log")

var mdsRoleFuseInstance = regexp.MustCompile(`^[1-4]$`)

// mdsRoleFuseReceiptData is the public receipt of the last request: exit
// codes, the instance's own output, the file system calls' results, its
// admin socket status (global ID, addresses) and log lines. It holds no key
// material.
type mdsRoleFuseReceiptData struct {
	Label    string          `json:"label"`
	Admitted bool            `json:"admitted"`
	Action   string          `json:"action"`
	Instance int             `json:"instance,omitempty"`
	Exit     int             `json:"exit"`
	Output   string          `json:"output,omitempty"`
	Ops      json.RawMessage `json:"ops,omitempty"`
	Log      string          `json:"log,omitempty"`
	Helpers  int             `json:"helpers"`
	Error    string          `json:"error,omitempty"`
}

// mdsRoleFuseScope owns the helper and the state of each instance.
type mdsRoleFuseScope struct {
	// out is the control directory, where finish keeps the client logs.
	out      string
	helper   testcontainers.Container
	ready    bool
	helperID string
	mounted  map[int]bool
	started  map[int]bool
	finished bool
}

// mdsRoleFuseOps runs the file system calls of the ops action.
const mdsRoleFuseOps = `import json, os, subprocess, sys
root, sock = sys.argv[1], sys.argv[2]
out = {'mounted': any(l.split()[1] == root and l.split()[2].startswith('fuse') for l in open('/proc/mounts'))}
def call(name, fn):
    try:
        out[name] = {'value': fn()}
    except OSError as e:
        out[name] = {'errno': e.errno, 'error': os.strerror(e.errno)}
def st(p):
    s = os.stat(p)
    return {'ino': s.st_ino, 'mode': s.st_mode, 'nlink': s.st_nlink, 'uid': s.st_uid, 'gid': s.st_gid, 'size': s.st_size,
            'mtime_ns': s.st_mtime_ns, 'ctime_ns': s.st_ctime_ns}
call('stat', lambda: st(root))
call('listdir', lambda: sorted(os.listdir(root)))
ls = subprocess.run(['ls', '-a', root], capture_output=True, timeout=60)
out['ls'] = {'exit': ls.returncode, 'stdout': ls.stdout.decode('utf-8', 'replace'), 'stderr': ls.stderr.decode('utf-8', 'replace')}
call('lookup', lambda: st(os.path.join(root, 'absent')))
call('mkdir', lambda: os.mkdir(os.path.join(root, 'created')))
status = subprocess.run(['ceph', '--admin-daemon', sock, 'status'], capture_output=True, timeout=30)
try:
    out['status'] = json.loads(status.stdout)
except ValueError:
    out['status'] = {'error': status.stderr.decode('utf-8', 'replace')[-400:]}
print(json.dumps(out))
`

// mdsRoleFuseLogPattern selects the client log lines the log action
// returns (client/Client.cc at the pinned tag).
const mdsRoleFuseLogPattern = `handle_client_session|handle_client_reply|ms_handle_remote_reset|ms_handle_reset|send_reconnect|kick_requests|_closed_mds_session|_open_mds_session|renew_caps|Client::mount|unmount|rejected|mds_command|send_request `

// mdsRoleFuseShell defines what the unmount and kill scripts share:
// fuse_unmount runs the unmount helper of the FUSE version the image's
// ceph-fuse package depends on, and unmounted reports whether /proc/mounts
// lists no mount on a path.
const mdsRoleFuseShell = `fuse_unmount() { if command -v fusermount3 > /dev/null; then fusermount3 "$@"; else fusermount "$@"; fi; }
unmounted() { awk -v m="$1" '$2 == m {f=1} END {exit f}' /proc/mounts; }
`

func mdsRoleFusePaths(n int) (mount, socket, pid, log, out string) {
	s := strconv.Itoa(n)
	return "/mnt/cephfs-" + s, "/run/ceph-fuse-" + s + ".asok", "/run/ceph-fuse-" + s + ".pid", "/var/log/ceph/ceph-fuse-" + s + ".log", "/run/ceph-fuse-" + s + ".out"
}

func (c *fixtureCluster) mdsRoleFuseSave(out string, r mdsRoleFuseReceiptData) error {
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	return publishAckData(out, mdsRoleFuseReceipt, data)
}

// controlMDSRoleFuse serves "mds-role-fuse <label> <action> [<instance>]".
func (c *fixtureCluster) controlMDSRoleFuse(ctx context.Context, out string, fields []string) error {
	if len(fields) < 3 || len(fields) > 4 {
		return errors.New("invalid MDS role FUSE request")
	}
	label, action := fields[1], fields[2]
	r := mdsRoleFuseReceiptData{Label: label, Admitted: c.profile.admits(capMDSRoleFuse), Action: action}
	if action == "admission" && len(fields) == 3 {
		return c.mdsRoleFuseSave(out, r)
	}
	if !r.Admitted {
		return errors.New("the MDS role FUSE control requires its capability")
	}
	switch {
	case action == "finish" && len(fields) == 3:
	case slices.Contains([]string{"mount", "ops", "unmount", "kill", "log"}, action) && len(fields) == 4 && mdsRoleFuseInstance.MatchString(fields[3]):
		r.Instance, _ = strconv.Atoi(fields[3])
	default:
		return errors.New("invalid MDS role FUSE action or instance")
	}
	p := c.mgrPeerMDS
	if p == nil || !p.started || p.finished || p.receipt.Filesystem == "" {
		return errors.New("the MDS role FUSE control requires a started, unfinished mgr-peer-mds filesystem")
	}
	if c.mdsRoleFuse == nil {
		c.mdsRoleFuse = &mdsRoleFuseScope{out: out, mounted: map[int]bool{}, started: map[int]bool{}}
	}
	s := c.mdsRoleFuse
	if s.finished {
		return errors.New("the MDS role FUSE control has finished")
	}
	if action == "mount" && s.started[r.Instance] {
		return fmt.Errorf("ceph-fuse instance %d was already started", r.Instance)
	}
	if action != "mount" && action != "finish" && !s.started[r.Instance] {
		return fmt.Errorf("ceph-fuse instance %d was not started", r.Instance)
	}
	var err error
	switch action {
	case "mount":
		s.started[r.Instance] = true
		err = c.mdsRoleFuseMount(ctx, s, &r, p.receipt.Filesystem)
	case "ops":
		mount, socket, _, _, _ := mdsRoleFusePaths(r.Instance)
		var data string
		r.Exit, data, err = mdsRoleFuseExec(ctx, s.helper, 3*time.Minute, "python3", "-I", "-c", mdsRoleFuseOps, mount, socket)
		if err == nil && r.Exit == 0 && json.Valid([]byte(strings.TrimSpace(data))) {
			r.Ops = json.RawMessage(strings.TrimSpace(data))
		} else if err == nil {
			r.Output, err = data, errors.New("the file system calls did not complete")
		}
	case "unmount":
		mount, _, pid, _, _ := mdsRoleFusePaths(r.Instance)
		script := mdsRoleFuseShell + `fuse_unmount -u "$1" || exit 3; p=$(cat "$2"); i=0; while kill -0 "$p" 2>/dev/null; do i=$((i+1)); [ $i -gt 120 ] && exit 4; sleep 0.5; done; unmounted "$1" || exit 5`
		r.Exit, r.Output, err = mdsRoleFuseExec(ctx, s.helper, 2*time.Minute, "sh", "-c", script, "sh", mount, pid)
		if err == nil && r.Exit == 0 {
			s.mounted[r.Instance] = false
		}
	case "kill":
		r.Exit, r.Output, err = c.mdsRoleFuseKill(ctx, s, r.Instance)
	case "log":
		_, _, _, log, _ := mdsRoleFusePaths(r.Instance)
		r.Exit, r.Log, err = mdsRoleFuseExec(ctx, s.helper, time.Minute, "bash", "-o", "pipefail", "-c", `{ grep -E "$1" "$2" || test "$?" = 1; } | tail -c 60000`, "bash", mdsRoleFuseLogPattern, log)
	case "finish":
		r.Helpers, err = c.mdsRoleFuseFinish(ctx)
	}
	if err != nil {
		r.Error = action + ": " + err.Error()
	}
	return c.mdsRoleFuseSave(out, r)
}

var _ = defineRequestControl("mds-role-fuse", controlAfterRanked, (*fixtureCluster).controlMDSRoleFuse)

// mdsRoleFuseExec runs cmd in the helper within bound and returns its exit
// code and bounded combined output.
func mdsRoleFuseExec(ctx context.Context, helper testcontainers.Container, bound time.Duration, cmd ...string) (int, string, error) {
	return readFuseOutput(ctx, helper, bound, mdsRoleFuseOutputLimit, cmd...)
}

func readFuseOutput(ctx context.Context, helper testcontainers.Container, bound time.Duration, limit int, cmd ...string) (int, string, error) {
	if helper == nil {
		return 0, "", errors.New("no ceph-fuse helper")
	}
	call, cancel := context.WithTimeout(ctx, bound)
	defer cancel()
	code, stream, err := helper.Exec(call, cmd, tcexec.Multiplexed())
	var data []byte
	if err == nil && stream != nil {
		data, err = io.ReadAll(io.LimitReader(stream, int64(limit)+1))
	}
	if err != nil {
		return 0, "", fmt.Errorf("%s: %w", cmd[0], err)
	}
	if len(data) > limit {
		return code, "", fmt.Errorf("%s output exceeds its bound", cmd[0])
	}
	return code, string(data), nil
}

// mdsRoleFuseHelper starts the helper on first use.
func (c *fixtureCluster) mdsRoleFuseHelper(ctx context.Context, s *mdsRoleFuseScope) error {
	if s.helper != nil {
		if !s.ready {
			return errors.New("previous ceph-fuse helper preparation failed")
		}
		return nil
	}
	target, err := c.cluster.ClientContainer(ctx)
	if err != nil {
		return err
	}
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = docker.Close() }()
	inspected, err := docker.ContainerInspect(ctx, target.GetContainerID(), client.ContainerInspectOptions{})
	if err != nil {
		return fmt.Errorf("inspect the client container: %w", err)
	}
	var extraHosts []string
	if inspected.Container.HostConfig != nil {
		extraHosts = slices.Clone(inspected.Container.HostConfig.ExtraHosts)
	}
	network := clusterNetworkName(c.cluster)
	if network == "" {
		return errors.New("the cluster has no network")
	}
	code, stream, err := target.Exec(ctx, []string{"tar", "-C", "/etc/ceph", "-cf", "-", "."}, tcexec.Multiplexed())
	var config []byte
	if err == nil && stream != nil {
		config, err = io.ReadAll(io.LimitReader(stream, 1<<20+1))
	}
	if err != nil || code != 0 || len(config) > 1<<20 {
		return fmt.Errorf("copy /etc/ceph from the client container: exit %d %v", code, err)
	}
	// The multiplexed stream carries the tar archive on stdout; tar writes
	// nothing to stderr on success.
	ctr, err := testcontainers.Run(ctx, c.profile.roleRelease(oracleCeph).Image,
		testcontainers.WithEntrypoint("sleep"),
		testcontainers.WithCmd("infinity"),
		testcontainers.WithLabels(map[string]string{mdsRoleFuseLabel: "true", "ceph-msgr-go.integration": "true"}),
		testcontainers.WithConfigModifier(func(config *container.Config) { config.User = "0:0" }),
		testcontainers.WithHostConfigModifier(func(host *container.HostConfig) {
			enabled := true
			host.Init = &enabled
			host.NetworkMode = container.NetworkMode(network)
			host.ExtraHosts = extraHosts
			host.CapAdd = []string{"SYS_ADMIN"}
			host.SecurityOpt = []string{"apparmor=unconfined"}
			host.Devices = []container.DeviceMapping{{PathOnHost: "/dev/fuse", PathInContainer: "/dev/fuse", CgroupPermissions: "rwm"}}
		}))
	if ctr != nil {
		s.helper = ctr
		s.helperID = ctr.GetContainerID()
	}
	if err != nil {
		return fmt.Errorf("start the ceph-fuse helper: %w", err)
	}
	if err := ctr.CopyToContainer(ctx, config, "/run/etc-ceph.tar", 0o600); err != nil {
		return fmt.Errorf("copy the client configuration: %w", err)
	}
	if code, output, err := mdsRoleFuseExec(ctx, ctr, time.Minute, "sh", "-c", `mkdir -p /etc/ceph /var/log/ceph && tar -C /etc/ceph -xf /run/etc-ceph.tar && rm /run/etc-ceph.tar && test -c /dev/fuse`); err != nil || code != 0 {
		return fmt.Errorf("prepare the ceph-fuse helper: exit %d %v %s", code, err, bytes.TrimSpace([]byte(output)))
	}
	s.ready = true
	return nil
}

func (c *fixtureCluster) mdsRoleFuseMount(ctx context.Context, s *mdsRoleFuseScope, r *mdsRoleFuseReceiptData, fs string) error {
	if err := c.mdsRoleFuseHelper(ctx, s); err != nil {
		return err
	}
	mount, socket, pid, log, out := mdsRoleFusePaths(r.Instance)
	// The launching shell records its own PID and then becomes ceph-fuse,
	// so the PID file names the instance from its start. The fixture's
	// ceph.conf logs to stderr only, so the command line turns the log
	// file on.
	start := `mkdir -p "$1" && rm -f "$4" && setsid -f sh -c 'echo $$ > "$4"; exec ceph-fuse -f "$1" -n client.admin --client_fs "$2" --admin-socket "$3" --log-file "$5" --log_to_file true --log_to_stderr false --debug-client 20 --debug-ms 1 --client_mount_timeout 120 > "$6" 2>&1 < /dev/null' sh "$@"`
	if code, output, err := mdsRoleFuseExec(ctx, s.helper, time.Minute, "sh", "-c", start, "sh", mount, fs, socket, pid, log, out); err != nil || code != 0 {
		return fmt.Errorf("start ceph-fuse: exit %d %v %s", code, err, strings.TrimSpace(output))
	}
	wait := `i=0; while :; do
  if awk -v m="$1" '$2 == m && $3 ~ /^fuse/ {f=1} END {exit !f}' /proc/mounts; then cat "$3"; exit 0; fi
  if [ -s "$2" ] && ! kill -0 "$(cat "$2")" 2>/dev/null; then cat "$3"; exit 2; fi
  i=$((i+1)); if [ $i -gt 300 ]; then cat "$3"; exit 3; fi
  sleep 0.5
done`
	var err error
	r.Exit, r.Output, err = mdsRoleFuseExec(ctx, s.helper, 3*time.Minute, "sh", "-c", wait, "sh", mount, pid, out)
	if err == nil && r.Exit == 0 {
		s.mounted[r.Instance] = true
	}
	return err
}

func (c *fixtureCluster) mdsRoleFuseKill(ctx context.Context, s *mdsRoleFuseScope, n int) (int, string, error) {
	mount, _, pid, _, _ := mdsRoleFusePaths(n)
	script := mdsRoleFuseShell + `p=$(cat "$2") || exit 3; kill -9 "$p" || exit 4; i=0; while kill -0 "$p" 2>/dev/null; do i=$((i+1)); [ $i -gt 60 ] && exit 5; sleep 0.5; done; fuse_unmount -uz "$1" || umount -l "$1" || exit 6; unmounted "$1" || exit 7`
	code, output, err := mdsRoleFuseExec(ctx, s.helper, 2*time.Minute, "sh", "-c", script, "sh", mount, pid)
	if err == nil && code == 0 {
		s.mounted[n] = false
	}
	return code, output, err
}

func (s *mdsRoleFuseScope) saveLogTail(ctx context.Context, n int) error {
	_, _, _, log, _ := mdsRoleFusePaths(n)
	const probe = mdsRoleFuseOutputLimit + 1
	code, data, err := readFuseOutput(ctx, s.helper, time.Minute, probe, "tail", "-c", strconv.Itoa(probe), log)
	if err == nil && code != 0 {
		err = fmt.Errorf("tail exit=%d: %.200s", code, strings.TrimSpace(data))
	}
	if err != nil {
		return err
	}
	if len(data) == probe {
		data = "[truncated to last 256 KiB]\n" + data[1:]
	}
	return os.WriteFile(filepath.Join(s.out, fmt.Sprintf("mds-role-fuse-%d.log", n)), []byte(data), 0o644)
}

// mdsRoleFuseFinish kills every instance still mounted, keeps each
// instance's bounded log tail, removes the helper and returns how many helper
// containers Docker still lists.
func (c *fixtureCluster) mdsRoleFuseFinish(ctx context.Context) (int, error) {
	s := c.mdsRoleFuse
	if s == nil || s.finished {
		return 0, nil
	}
	s.ready = false
	var problems []string
	if s.helper != nil {
		for n := 1; n <= mdsRoleFuseInstances; n++ {
			if s.mounted[n] {
				if code, output, err := c.mdsRoleFuseKill(ctx, s, n); err != nil || code != 0 {
					problems = append(problems, fmt.Sprintf("kill ceph-fuse %d: exit %d %v %s", n, code, err, strings.TrimSpace(output)))
				}
			}
			if !s.started[n] {
				continue
			}
			err := s.saveLogTail(ctx, n)
			if err != nil {
				problems = append(problems, fmt.Sprintf("keep the log of ceph-fuse %d: %v", n, err))
			}
		}
		if err := s.helper.Terminate(ctx); err != nil {
			problems = append(problems, "remove the ceph-fuse helper: "+err.Error())
		}
	}
	remaining, err := mdsRoleFuseHelpers(ctx, s.helperID)
	if err != nil {
		problems = append(problems, "list the ceph-fuse helpers: "+err.Error())
	} else if remaining != 0 {
		problems = append(problems, fmt.Sprintf("%d ceph-fuse helper containers remain", remaining))
	}
	if len(problems) != 0 {
		return remaining, errors.New(strings.Join(problems, "; "))
	}
	s.finished = true
	return remaining, nil
}

// mdsRoleFuseHelpers counts the containers, running or not, that carry the
// helper label and belong to this run.
func mdsRoleFuseHelpers(ctx context.Context, id string) (int, error) {
	if id == "" {
		return 0, nil
	}
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = docker.Close() }()
	listed, err := docker.ContainerList(ctx, client.ContainerListOptions{All: true, Filters: client.Filters{}.Add("label", mdsRoleFuseLabel).Add("id", id)})
	if err != nil {
		return 0, err
	}
	return len(listed.Items), nil
}

// terminateMDSRoleFuse is the fixture's fallback when the test did not
// finish the control; it runs before the owned filesystem is removed.
func (c *fixtureCluster) terminateMDSRoleFuse(ctx context.Context) error {
	if c.mdsRoleFuse == nil || c.mdsRoleFuse.finished {
		return nil
	}
	_, err := c.mdsRoleFuseFinish(ctx)
	if err != nil {
		return fmt.Errorf("MDS role FUSE teardown: %w", err)
	}
	return nil
}
