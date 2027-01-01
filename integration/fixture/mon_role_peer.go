package main

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// Control mon-role-peer points stock Ceph programs at a Go MON-role
// listener the test bound (TestCephMonRoleIntegration): the native `ceph`
// CLI, Python librados and rados df as client.<id>, or the stock ceph-osd, ceph-mds or ceph-mgr daemon as
// osd.<id>, mds.<id> or mgr.<id>. Kind monmap builds,
// with the stock monmaptool, the MonMap the test's fake MON serves (one
// member, mon.<id>, at the listener address, with the given fsid) and
// returns it base64-encoded, so the map a stock peer receives is a native
// encoding and the fake-MON decision of what to serve stays here. The program authenticates with the test's own throwaway key,
// which only the test's MON-role key server knows. The test passes the
// listener address, the ID and that key in the private input
// mon-role-peer-input.json (0600, written by the test's root process); the
// worker, root in the client container, reads it from /out and removes it
// before it starts anything, and writes the key only into a keyring in its
// own private directory, removed when it exits. The daemons start with
// no_mon_config, so their first MON connection is the daemon's own
// messenger (ceph_osd.cc and ceph_mds.cc set the TYPE_MON policy
// lossy_client with UID and PGID64, and OSDENC for the OSD), not the CLIENT
// messenger of MonClient::get_monmap_and_config. The OSD needs an object
// store before it reaches its MON (OSD::peek_meta), so the worker makes a
// memstore with --mkfs first under the input fsid, which contacts no MON.
//
// Each program runs until it exits or reaches its bound: the client exits
// once the test's fake MON answered its command, and the daemons run until
// the bound, since the fake MON never completes their boot. The receipt mon-role-peer-<kind>.json records the exits, the
// bound and the last lines of the program's own log (debug_ms 1, debug_monc
// 10). Client steps retain separate event lists. The Python step records only
// fixed progress markers and fault locations in the inline script.
// For the MGR the receipt also records debug_mgr 20 dispatch lines
// to verify which keys the stock daemon applied before initialization.

// monRolePeerInput is the worker's input check. The listener address is the
// test's fmt.Sprintf("v2:%s/%d", endpoint, nonce) of a netip.AddrPort: a
// dotted IPv4 address, or an IPv6 address in brackets, as entity_addr_t::parse
// reads both (ceph/ceph/blob/v20.2.4/src/msg/msg_types.cc:109-218). An
// IPv4-mapped IPv6 form is refused: its dotted tail is not one Ceph parses
// inside brackets.
const monRolePeerInput = `
import ipaddress, re
def valid_address(address):
    m = re.fullmatch(r'v2:(?:([0-9]{1,3}(?:\.[0-9]{1,3}){3})|\[([0-9a-f:]{2,39})\]):([0-9]{1,5})/([0-9]{1,10})', address)
    if not m or not 0 < int(m.group(3)) < 65536 or int(m.group(4)) >= 1 << 32:
        return False
    try:
        ip = ipaddress.ip_address(m.group(1) or m.group(2))
    except ValueError:
        return False
    return ip.version == (4 if m.group(1) else 6)
def valid_request(request):
    address, ident, key = request.get('address', ''), request.get('id', ''), request.get('key', '')
    fsid = request.get('fsid', '')
    return all(isinstance(v, str) for v in (address, ident, key, fsid)) and valid_address(address) and \
        re.fullmatch(r'[a-z0-9]{1,16}', ident) is not None and re.fullmatch(r'[A-Za-z0-9+/=]{20,128}', key) is not None and \
        re.fullmatch(r'[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}', fsid) is not None
`

// Native map bodies for the rankless MDS and initializing MGR. The
// container has no source checkout. TestMonRoleMaps verifies the copy.
//
//go:embed mon_role_maps.json
var monRoleMaps json.RawMessage

const monRolePeerWorker = monRolePeerInput + `
import atexit, base64, json, os, re, shutil, subprocess, sys, tempfile
from collections import deque
kind, bound = sys.argv[1], float(sys.argv[2])
path = '/out/mon-role-peer-input.json'
with open(path, 'rb') as f:
    raw = f.read(4097)
os.remove(path)
request = json.loads(raw) if len(raw) <= 4096 else {}
if not isinstance(request, dict) or not valid_request(request):
    raise SystemExit('MON-role peer input is malformed')
address, ident, key, fsid = request['address'], request['id'], request['key'], request['fsid']
work = tempfile.mkdtemp(prefix='ceph-msgr-monrole-')
atexit.register(shutil.rmtree, work, True)
if kind == 'monmap':
    path = os.path.join(work, 'monmap')
    subprocess.run(['monmaptool', '--create', '--fsid', fsid, '--enable-all-features', '--set-min-mon-release', json.load(open('/out/daemon-releases.json'))['oracle']['family'],
                    '--addv', ident, '[' + address + ']', path], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                   stderr=subprocess.DEVNULL, timeout=30, check=True)
    with open(path, 'rb') as f:
        json.dump({'kind': kind, 'monmap': base64.b64encode(f.read()).decode(),
                   'ping':'fixture-pong', 'version':'fixture-version', 'pool':'fixture-pool',
                   'statfs':{'Version':1, 'KB':1000, 'KBAvail':900, 'KBUsed':100, 'Objects':317},
                   'epochs':{'mdsmap':2, 'fsmap':1, 'servicemap':9},
                   'health':{'status':'HEALTH_OK'}, 'status':{'quorum':[0]},
                   'log':{'NameType':1, 'NameID':'fixture', 'RankType':1, 'Sequence':87,
                          'Priority':1, 'Channel':'cluster', 'Message':'fixture log'}}, sys.stdout)
    raise SystemExit(0)
name = {'client': 'client.', 'osd': 'osd.', 'mds': 'mds.', 'mgr': 'mgr.'}[kind] + ident
keyring = os.path.join(work, 'keyring')
with os.fdopen(os.open(keyring, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'w') as f:
    f.write('[%s]\n\tkey = %s\n' % (name, key))
common = ['-c', '/dev/null', '-m', address, '--keyring', keyring,
          '--run-dir', work, '--admin-socket', os.path.join(work, 'asok'),
          '--log-file', os.path.join(work, 'log'), '--debug-ms', '1', '--debug-monc', '10']
steps = []
def run(argv, limit, stdout=subprocess.DEVNULL):
    try:
        p = subprocess.run(argv, stdin=subprocess.DEVNULL, stdout=stdout, stderr=subprocess.DEVNULL, timeout=limit)
        steps.append({'program': argv[0], 'exit': p.returncode})
        return p.returncode
    except subprocess.TimeoutExpired:
        steps.append({'program': argv[0], 'timeout': limit})
        return None
if kind == 'client':
    # debug_ms may include session cookies. Keep only bounded event names.
    def client_events(path):
        events = deque(maxlen=24)
        markers = ('handle_config', 'handle_monmap', 'mon_subscribe(', 'mon_command(',
                   'mon_command_ack(', 'getpoolstats(', 'getpoolstatsreply(', 'statfs(',
                   'statfs_reply(', 'monclient: shutdown')
        try:
            with open(path, errors='replace') as f:
                for line in f:
                    if re.match(r'^[0-9]{4}-', line) and 'signal' not in line:
                        events.extend(marker.rstrip('(') for marker in markers if marker in line)
        except OSError:
            pass
        return list(events)
    health_log = os.path.join(work, 'health.log')
    health = common.copy()
    health[health.index('--log-file') + 1] = health_log
    run(['ceph', '-n', name, '--connect-timeout', str(int(bound))] + health + ['health'], bound + 5)
    steps[-1]['log_tail'] = client_events(health_log)
    # Keep each client program's evidence even when the next one succeeds.
    with tempfile.TemporaryFile(dir=work) as trace:
        run(['python3', '-c', """
import faulthandler, sys
faulthandler.enable(file=sys.stdout)
def mark(stage):
    print('librados ' + stage, flush=True)
mark('import')
import rados
name, address, keyring, ident = sys.argv[1:]
mark('init')
cluster = rados.Rados(name=name, conffile='', conf={'mon_host':address, 'keyring':keyring,
                      'rados_mon_op_timeout':'10', 'admin_socket':''})
mark('connect')
with cluster as client:
    mark('ping_monitor')
    if client.ping_monitor(ident) != 'fixture-pong':
        raise SystemExit(2)
    mark('mon_command')
    rc, data, _ = client.mon_command('{"prefix":"version"}', b'', target=ident)
    if rc or data != b'fixture-version':
        raise SystemExit(3)
    mark('create_pool')
    # The fake service acknowledges creation without publishing a new map.
    client.create_pool('fixture-pool')
    mark('shutdown')
mark('done')
""", name, address, keyring, ident], bound, stdout=trace)
        # Never export arbitrary stderr, exception text, or module paths.
        trace.seek(0)
        allowed = re.compile(rb'librados (?:import|init|connect|ping_monitor|mon_command|create_pool|shutdown|done)'
                             rb'|Fatal Python error: (?:Segmentation fault|Aborted|Bus error|Illegal instruction|Floating point exception)'
                             rb'|  File "<string>", line [0-9]{1,5} in <module>')
        steps[-1]['log_tail'] = [line.decode('ascii') for line in trace.read(65536).splitlines()
                                 if allowed.fullmatch(line)][:24]
    try:
        df = subprocess.run(['rados', '-n', name] + common + ['df', '--format=json'],
                            stdin=subprocess.DEVNULL, stderr=subprocess.DEVNULL, stdout=subprocess.PIPE, timeout=bound)
        stats = json.loads(df.stdout) if df.returncode == 0 else {}
        if stats.get('pools') != [] or stats.get('total_objects') != 317:
            raise SystemExit('unexpected rados df result')
        steps.append({'program':'rados', 'exit':df.returncode, 'log_tail':client_events(os.path.join(work, 'log'))})
    except subprocess.TimeoutExpired:
        steps.append({'program':'rados', 'timeout':bound, 'log_tail':client_events(os.path.join(work, 'log'))})
elif kind == 'osd':
    data = os.path.join(work, 'osd')
    os.mkdir(data, 0o700)
    store = ['--osd-data', data, '--osd-objectstore', 'memstore', '--pid-file', os.path.join(work, 'pid')]
    if run(['ceph-osd', '--mkfs', '-i', ident, '--no-mon-config', '--fsid', fsid] + store + common, 60) == 0:
        run(['ceph-osd', '-f', '-i', ident, '--no-mon-config'] + store + common, bound)
elif kind == 'mds':
    run(['ceph-mds', '--debug-mds', '10', '-f', '-i', ident, '--no-mon-config', '--pid-file', os.path.join(work, 'pid')] + common, bound)
else:
    data = os.path.join(work, 'mgr')
    os.mkdir(data, 0o700)
    # Keep MgrStandby from declaring availability while the fake MON
    # deliberately holds initialization before active modules exist.
    run(['ceph-mgr', '-f', '-i', ident, '--no-mon-config', '--debug-mgr', '20',
         '--mgr-module-load-expiration', str(int(bound * 1000) + 10000),
         '--mgr-data', data, '--pid-file', os.path.join(work, 'pid')] + common, bound)
tail, kv = [], []
markers = {'mdsmap':'Updating MDS map to version 2 from ', 'log_ack':'handle_log_ack log(last ',
           'fsmap':'mgr ms_dispatch2 fsmap(e 1)', 'servicemap':'mgr ms_dispatch2 service_map(e9 ',
           'digest':'mgr ms_dispatch2 mgrdigest', 'log':'mgr ms_dispatch2 log(1 entries from seq 87'}
observed = set()
try:
    with open(os.path.join(work, 'log'), errors='replace') as f:
        tail = deque(maxlen=40)
        for line in f:
            line = line.rstrip('\r\n')[:400]
            if kind != 'client':
                tail.append(line)
            if re.match(r'^[0-9]{4}-', line) and 'signal' not in line:
                observed.update(k for k, marker in markers.items() if marker in line)
            if kind == 'mgr' and len(kv) < 64 and 'mgr ms_dispatch2 ' in line and any(
                    op in line for op in ('update on ', ' set ', ' rm ')):
                kv.append(line)
except OSError:
    pass
json.dump({'kind': kind, 'name': name, 'steps': steps, 'log_tail': list(tail), 'kv_log': kv, 'observed': sorted(observed)}, sys.stdout)
`

// monRolePeerBound is how long a program runs against the Go listener.
const monRolePeerBound = 25 * time.Second

func (c *fixtureCluster) controlMonRolePeer(ctx context.Context, out string, fields []string) error {
	if len(fields) != 2 || (fields[1] != "client" && fields[1] != "osd" && fields[1] != "mds" && fields[1] != "mgr" && fields[1] != "monmap") {
		return errors.New("invalid MON-role peer request")
	}
	kind := fields[1]
	result, err := c.cluster.RunNativeCommand(ctx, c.Container, ceph.NativeCommand{
		Argv:    []string{"python3", "-c", monRolePeerWorker, kind, strconv.Itoa(int(monRolePeerBound / time.Second))},
		Timeout: monRolePeerBound + 90*time.Second, MaxStdout: 64 << 10, MaxStderr: 16 << 10, Label: "MON-role " + kind + " peer",
	})
	if err != nil {
		return fmt.Errorf("MON-role %s peer: %w", kind, err)
	}
	if !result.Complete() || result.ExitCode != 0 || !json.Valid(result.Stdout) {
		return fmt.Errorf("MON-role %s peer worker exit=%d complete=%t: %s", kind, result.ExitCode, result.Complete(), result.Stderr)
	}
	receipt := result.Stdout
	if kind == "monmap" {
		var plan map[string]json.RawMessage
		if err := json.Unmarshal(receipt, &plan); err != nil {
			return err
		}
		plan["maps"] = monRoleMaps
		receipt, err = json.Marshal(plan)
		if err != nil {
			return err
		}
	}
	return os.WriteFile(filepath.Join(out, "mon-role-peer-"+kind+".json"), receipt, 0644)
}

var _ = defineRequestControl("mon-role-peer", controlAfterRanked, (*fixtureCluster).controlMonRolePeer)

var _ = collectDiagnosticFiles(
	"mon-role-peer-client.json",
	"mon-role-peer-osd.json",
	"mon-role-peer-mds.json",
	"mon-role-peer-mgr.json",
	"mon-role-peer-monmap.json",
)
