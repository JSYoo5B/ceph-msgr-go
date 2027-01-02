package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// Run a private two-member MonMap on loopback inside the client container.
// Only the stock member has a store. Keep its first bootstrap probe queued
// while the test chooses which handshake to admit. Export counts only:
// debug_ms includes session cookies and the private log must stay here.
const monPeerSessionWorker = monRolePeerInput + `
import json, os, subprocess, sys, tempfile, time
path = '/out/mon-session-input.json'
with open(path, 'rb') as f:
    raw = f.read(4097)
os.unlink(path)
r = json.loads(raw) if len(raw) <= 4096 else {}
if not isinstance(r, dict) or not valid_request(r) or r['id'] not in ('first','smaller','larger','partial','quorum') or r.get('mode') not in ('secure','crc'):
    raise SystemExit('bad MON session input')
port = {'first':21000, 'smaller':21001, 'larger':21002, 'partial':21003, 'quorum':21004}[r['id']]
if r['address'] != 'v2:127.0.0.1:%d/0' % (port + (-100 if r['id']=='smaller' else 100)):
    raise SystemExit('bad MON session address')
with tempfile.TemporaryDirectory() as w:
    keyring, monmap, log, data = [w + '/' + n for n in ('keyring','map','log','data')]
    with open(keyring, 'x') as f:
        f.write('[mon.]\n key = %s\n' % r['key'])
    os.mkdir(data)
    def setup(args):
        # A keyring parse error can quote the key in the daemon diagnostic.
        try:
            subprocess.run(args, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                           stderr=subprocess.DEVNULL, timeout=20, check=True)
        except subprocess.CalledProcessError as e:
            raise SystemExit('%s setup exit=%d' % (args[0], e.returncode)) from None
    setup(['monmaptool','--create','--enable-all-features','--set-min-mon-release',json.load(open('/out/daemon-releases.json'))['oracle']['family'],
           '--fsid',r['fsid'],'--addv','a','[v2:127.0.0.1:%d/0]' % port,'--addv','b','['+r['address']+']',monmap])
    if r['id'] == 'quorum':
        # One vote for stock rank zero and an empty voter store. Stop
        # before accepting a value. Never join the provider's real map.
        with open('/out/mon-vote.json', 'w') as plan:
            json.dump({'fsid':r['fsid'], 'voter':'b', 'vote_for':0, 'last_committed':0}, plan)
    args = ['ceph-mon','-c','/dev/null','-i','a','--mon-data',data,'--keyring',keyring,
            '--log-file',log,'--run-dir',w,'--admin-socket',w+'/asok','--pid-file',w+'/pid']
    setup(args + ['--mkfs','--monmap',monmap])
    with subprocess.Popen(args + ['-f','--debug-ms','20','--debug-mon','10','--mon-probe-timeout','120',
                                  '--ms-mon-cluster-mode',r['mode']], stdin=subprocess.DEVNULL,
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) as proc:
        try:
            end = time.monotonic() + 45
            while not os.path.exists('/out/mon-session-stop.json'):
                if proc.poll() is not None or time.monotonic() > end:
                    raise SystemExit('stock MON stopped or timed out')
                time.sleep(.05)
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
    markers = {'identified':'received server identification:', 'wait':'received WAIT (connection race)',
               'lost':'connection race detected, this connection loses', 'won':'connection race detected, replacing',
               'partial':'Asking peer to resume session establishment', 'ping':'handle_ping reply payload len'}
    # MPing ignores its payload. Distinguish the two requests in the
    # stock ProtocolV2 receive log even though replies do not echo a TID.
    markers.update(first=' got 31 + 0 + 0 byte message.', second=' got 47 + 0 + 0 byte message.')
    counts = dict.fromkeys(markers, 0)
    with open(log, errors='replace') as f:
        for line in f:
            # Signal diagnostics can quote the invoking Python command,
            # including the marker literals. Count only dated daemon records.
            if not re.match(r'^[0-9]{4}-', line) or 'signal' in line:
                continue
            for name, marker in markers.items():
                counts[name] += marker in line
    json.dump(counts,sys.stdout)
`

func (c *fixtureCluster) controlMonSession(ctx context.Context, out string, fields []string) error {
	if len(fields) != 1 {
		return errors.New("unexpected MON session arguments")
	}
	result, err := c.cluster.RunNativeCommand(ctx, c.Container, ceph.NativeCommand{
		Argv: []string{"python3", "-c", monPeerSessionWorker}, Timeout: 100 * time.Second, MaxStdout: 4096, MaxStderr: 4096, Label: "stock MON session"})
	if err != nil {
		return err
	}
	if !result.Complete() || result.ExitCode != 0 || !json.Valid(result.Stdout) {
		return fmt.Errorf("stock MON session exit=%d complete=%t: %s", result.ExitCode, result.Complete(), result.Stderr)
	}
	return os.WriteFile(filepath.Join(out, "mon-session.json"), result.Stdout, 0644)
}

var _ = defineRequestControl("mon-session", controlAfterRanked, (*fixtureCluster).controlMonSession)
var _ = collectDiagnosticFiles("mon-vote.json", "mon-session.json", "mon-session-stop.json")
