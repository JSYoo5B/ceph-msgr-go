import hashlib, json, os, re, struct, subprocess, sys, time
import rados, rbd
identity, action, token, request_id, plan_json = sys.argv[1:6]
plan = json.loads(plan_json)
ACTIONS = ('setup', 'observe-registered', 'write', 'observe-committed', 'inspect', 'replay', 'concurrent',
           'observe-locked', 'checkpoint', 'observe-recorded', 'change-primary', 'observe-resubmitted',
           'observe-appended', 'force-break', 'observe-fenced', 'takeover', 'observe-pending', 'observe-new-connection', 'disconnect-oracle',
           'observe-answered', 'produce', 'observe-restarted')
if (len(token) != 32 or any(c not in '0123456789abcdef' for c in token) or identity != 'client.rbd-base-native-' + token
        or plan.get('pool') != 'ceph-msgr-rbd-' + token or plan.get('base_image') != 'ceph-msgr-image-' + token
        or plan.get('image') != 'ceph-msgr-journal-' + token or plan.get('features') != 69
        or plan.get('oracle_client') != 'ceph-msgr-oracle-' + token[:8] or plan.get('go_client') != 'ceph-msgr-mirror-' + token[:8]
        or plan.get('journal_order') not in (0, 12) or plan.get('journal_pool', '') not in ('', 'ceph-msgr-rbd2-' + token)
        or plan.get('journal_split_pgs', 0) not in (0, 2, 4) or plan.get('journal_split_pgs', 0) and not plan.get('journal_pool')
        or action not in ACTIONS or not request_id.isdecimal()):
    raise ValueError('native RBD journal driver scope is not owned')
OUT = '/out'
CONF = '/tmp/ceph-msgr-test/ceph.conf'
# The consumer plan journals into four object sets; every other plan stays in
# the first two.
CONSUMER = bool(plan.get('produce_events'))
OBJECTS = 16 if CONSUMER else 8
OBJECT_LIMIT = 256 * 1024
pool, name = plan['pool'], plan['image']
# The erasure-hold plan's journal data objects are in their own pool, named
# after the header's pool (journal/Journaler.cc); every other plan's are in
# the image's pool.
JOURNAL_POOL = plan.get('journal_pool', '')
SPLIT_TRIES = 16

def rjenkins(data):
    # ceph_str_hash_rjenkins (common/ceph_hash.cc): Bob Jenkins' lookup2 with
    # the golden ratio initial values, 12 bytes per round, the length added
    # to c before the last mix. Independent restatement, no code copied.
    m = 0xffffffff
    def mix(a, b, c):
        a = ((a - b - c) & m) ^ (c >> 13)
        b = ((b - c - a) & m) ^ ((a << 8) & m)
        c = ((c - a - b) & m) ^ (b >> 13)
        a = ((a - b - c) & m) ^ (c >> 12)
        b = ((b - c - a) & m) ^ ((a << 16) & m)
        c = ((c - a - b) & m) ^ (b >> 5)
        a = ((a - b - c) & m) ^ (c >> 3)
        b = ((b - c - a) & m) ^ ((a << 10) & m)
        c = ((c - a - b) & m) ^ (b >> 15)
        return a, b, c
    a = b = 0x9e3779b9
    c, i, left = 0, 0, len(data)
    word = lambda j: data[j] | data[j + 1] << 8 | data[j + 2] << 16 | data[j + 3] << 24
    while left >= 12:
        a, b, c = (a + word(i)) & m, (b + word(i + 4)) & m, (c + word(i + 8)) & m
        a, b, c = mix(a, b, c)
        i, left = i + 12, left - 12
    c = (c + len(data)) & m
    tail = data[i:]
    for k, shift in ((10, 24), (9, 16), (8, 8)):
        if left > k:
            c = (c + (tail[k] << shift)) & m
    for k, shift in ((7, 24), (6, 16), (5, 8), (4, 0)):
        if left > k:
            b = (b + (tail[k] << shift)) & m
    for k, shift in ((3, 24), (2, 16), (1, 8), (0, 0)):
        if left > k:
            a = (a + (tail[k] << shift)) & m
    return mix(a, b, c)[2]
journal_io = None
PREFIX = 'rbd-journal-%s-' % action
# The trim plan creates the journal with small objects; its takeover waits
# for its own journal trimmer and keeps the trimmer's debug lines.
TRIM = plan['journal_order'] != 0

def lstr(value):
    data = value.encode() if isinstance(value, str) else value
    return struct.pack('<I', len(data)) + data


def pattern(phase, offset, length):
    data, counter = bytearray(), 0
    while len(data) < length:
        data += hashlib.sha256(('ceph-msgr-rbd-journal:%s:%s:%d:%d' % (token, phase, offset, counter)).encode()).digest()
        counter += 1
    return bytes(data[:length])


def call(ioctx, oid, cls, method, data):
    entry = {'object': oid, 'class': cls, 'method': method, 'input_hex': data.hex()}
    try:
        length, output = ioctx.execute(oid, cls, method, data, 65536)
        output = bytes(output)
        if length != len(output):
            raise ValueError('native class output length differs')
        entry.update(code=0, output_hex=output.hex())
    except rados.Error as error:
        if not isinstance(error.errno, int) or error.errno <= 0:
            raise
        entry.update(code=-error.errno, output_hex='')
    return entry

def journal_calls(ioctx, oid):
    # cls_journal_client.cc inputs: client_list(start_after, max_return),
    # get_client(id), tag_list(start_after_tag_tid, max_return, client_id,
    # optional tag class 0).
    clients = ('', plan['go_client'], plan['oracle_client'])
    calls = [call(ioctx, oid, 'journal', m, b'') for m in ('get_order', 'get_splay_width', 'get_pool_id', 'get_minimum_set', 'get_active_set')]
    calls.append(call(ioctx, oid, 'journal', 'client_list', lstr('') + struct.pack('<Q', 256)))
    calls += [call(ioctx, oid, 'journal', 'get_client', lstr(c)) for c in clients]
    calls.append(call(ioctx, oid, 'journal', 'get_next_tag_tid', b''))
    calls.append(call(ioctx, oid, 'journal', 'tag_list', struct.pack('<QQ', 0, 256) + lstr('') + b'\x01' + struct.pack('<Q', 0)))
    return calls

def cli(args, parse):
    argv = ['rbd', '--conf', CONF, '--id', identity[len('client.'):], '--keyring', native_keyring_file(identity), '--rbd_cache=false', '--log_to_stderr=false', '--err_to_stderr=true'] + args
    started = time.monotonic_ns()
    done = subprocess.run(argv, stdin=subprocess.DEVNULL, capture_output=True, timeout=60)
    elapsed = time.monotonic_ns() - started
    if len(done.stdout) > 65536 or len(done.stderr) > 4096:
        raise ValueError('rbd journal output exceeds its bound')
    out = {'argv': argv[7:], 'returncode': done.returncode, 'stdout': text(done.stdout), 'stderr': text(done.stderr), 'elapsed_ns': elapsed}
    if done.returncode == 0:
        out['parsed'] = parse(text(done.stdout))
    return out

def parse_inspect(stdout):
    # tools/rbd/action/Journal.cc JournalInspector --verbose: per entry a line
    # "Entry: tag_id=<t>, commit_tid=<c>" and a pretty JSON event_entry
    # object, then "Summary:" and "  <n> entries inspected, <e> errors".
    entries, pending, body, summary = [], None, [], None
    lines = stdout.split('\n')
    for index, line in enumerate(lines):
        if pending is not None:
            body.append(line)
            try:
                event = json.loads('\n'.join(body))
            except ValueError:
                continue
            entries.append(dict(pending, event=event))
            pending, body = None, []
            continue
        if line.startswith('Entry: tag_id='):
            tag, commit = line[len('Entry: tag_id='):].split(', commit_tid=')
            pending = {'tag_id': int(tag), 'commit_tid': int(commit)}
        elif line == 'Summary:':
            words = lines[index + 1].split()
            summary = {'total': int(words[0]), 'errors': int(words[3])}
            break
        elif line.strip():
            raise ValueError('unexpected rbd journal inspect line')
    if pending is not None or summary is None or len(entries) > 64:
        raise ValueError('rbd journal inspect output is incomplete')
    return {'entries': entries, 'summary': summary}

def journal_objects(ioctx, prefix):
    objects, blob = [], bytearray()
    for number in range(OBJECTS):
        oid = prefix + str(number)
        entry = {'number': number, 'object': oid}
        try:
            length, _ = ioctx.stat(oid)
            data = ioctx.read(oid, length, 0) if length else b''
        except rados.ObjectNotFound:
            entry.update(exists=False, size=0, offset=len(blob), sha256='')
            objects.append(entry)
            continue
        if len(data) != length or length > OBJECT_LIMIT:
            raise ValueError('journal object read differs from its stat or exceeds its bound')
        entry.update(exists=True, size=length, offset=len(blob), sha256=hashlib.sha256(data).hexdigest())
        blob += data
        objects.append(entry)
    return objects, bytes(blob)

def lockers(image):
    value = image.list_lockers()
    if not value:
        return {'empty': True, 'tag': '', 'exclusive': False, 'lockers': []}
    return {'empty': False, 'tag': text(value['tag']), 'exclusive': bool(value['exclusive']),
            'lockers': [{'client': text(c), 'cookie': text(k), 'addr': text(a)} for c, k, a in value['lockers']]}

def observe(ioctx, out):
    with rbd.Image(ioctx, name, read_only=True) as image:
        stat = image.stat()
        image_id = text(image.id())
        out['image_id'] = image_id
        out['stat'] = {k: text(stat[k]) for k in ('size', 'obj_size', 'num_objs', 'order', 'block_name_prefix')}
        out['features'], out['flags'] = image.features(), image.flags()
        out['lockers'] = lockers(image)
        out['watchers'] = [{'addr': text(w['addr']), 'id': w['id'], 'cookie': w['cookie']} for w in image.watchers_list()]
        head = image.read(0, stat['size'])
    header = 'journal.' + image_id
    prefix = 'journal_data.%d.%s.' % (ioctx.get_pool_id(), image_id)
    out['header_object'], out['journal_header'], out['journal_prefix'] = 'rbd_header.' + image_id, header, prefix
    out['class_calls'] = journal_calls(ioctx, header)
    objects, view = journal_objects(journal_io or ioctx, prefix)
    out['journal_objects'] = objects
    spec = pool + '/' + image_id
    out['info'] = cli(['journal', 'info', '--format', 'json', spec], json.loads)
    out['status'] = cli(['journal', 'status', '--format', 'json', spec], json.loads)
    if action in ('setup', 'inspect', 'replay', 'concurrent', 'checkpoint', 'takeover', 'disconnect-oracle'):
        out['inspect'] = cli(['journal', 'inspect', '--verbose', spec], parse_inspect)
    if action in ('observe-appended', 'observe-pending', 'force-break', 'observe-fenced', 'observe-new-connection', 'takeover'):
        out['blocklist'] = blocklist()
    out['blobs'] = {'image_head': publish(PREFIX + 'image-head.bin', head), 'journal_objects': publish(PREFIX + 'journal-objects.bin', view)}

def apply(image, phase, event):
    started = time.time_ns()
    if event['kind'] == 'write':
        data = pattern(phase, event['offset'], event['length'])
        if image.write(data, event['offset']) != len(data):
            raise ValueError('native RBD write was short')
        digest = hashlib.sha256(data).hexdigest()
    elif event['kind'] == 'discard':
        image.discard(event['offset'], event['length'])
        digest = ''
    else:
        raise ValueError('unplanned native RBD journal event')
    return {'phase': phase, 'kind': event['kind'], 'offset': event['offset'], 'length': event['length'], 'sha256': digest,
            'started_ns': started, 'finished_ns': time.time_ns()}


def owners(image):
    return [{'mode': o['mode'], 'owner': text(o['owner'])} for o in image.lock_get_owners()]

def blocklist():
    # The OSDMap blocklist as the MON reports it to this identity. librbd
    # adds a lock owner's address here before it breaks the lock. The MON
    # flushes two JSON arrays one after the other: exact entries, then
    # ranges.
    code, output, status = cluster.mon_command(json.dumps({'prefix': 'osd blocklist ls', 'format': 'json'}), b'', timeout=30)
    if code != 0:
        raise ValueError('native osd blocklist ls failed: %d' % code)
    document, decoder, sections = text(output).strip(), json.JSONDecoder(), []
    while document:
        section, consumed = decoder.raw_decode(document)
        sections.append(section)
        document = document[consumed:].lstrip()
    if len(sections) > 2 or any(not isinstance(s, list) for s in sections) or sum(len(s) for s in sections) > 64:
        raise ValueError('native osd blocklist ls output differs or exceeds its bound')
    entries = [{'addr': ('range:' if index else '') + e['addr'], 'until': e['until']} for index, s in enumerate(sections) for e in s]
    return sorted(entries, key=lambda e: e['addr'])

def wait_proceed(step):
    path, expected = os.path.join(OUT, 'rbd-journal-proceed-%d' % step), '%s %s %d' % (token, request_id, step)
    started, deadline = time.monotonic_ns(), time.monotonic() + 30
    while True:
        try:
            with open(path) as f:
                value = f.read(256).strip()
        except FileNotFoundError:
            value = None
        if value is not None:
            if value != expected:
                raise ValueError('proceed signal belongs to another request')
            os.remove(path)
            return time.monotonic_ns() - started
        if time.monotonic() > deadline:
            raise TimeoutError('proceed signal %d missing' % step)
        time.sleep(0.02)

def trim_wait(ioctx, header):
    # The takeover's journal trimmer removes an object set and then raises
    # the journal header's minimum set (journal/JournalTrimmer.cc
    # handle_set_removed); the image stays open until the minimum set has
    # moved or the bound passes.
    started, deadline, polls = time.monotonic_ns(), time.monotonic() + 60, 0
    while True:
        polls += 1
        length, output = ioctx.execute(header, 'journal', 'get_minimum_set', b'', 64)
        minimum = struct.unpack('<Q', bytes(output)[:8])[0]
        if minimum != 0 or time.monotonic() > deadline:
            return {'polls': polls, 'waited_ns': time.monotonic_ns() - started, 'minimum_set': minimum, 'moved': minimum != 0}
        time.sleep(0.2)

def parse_client(data):
    # cls::journal::Client (cls/journal/cls_journal_types.cc): ENCODE_START(1, 1),
    # id, data, commit_position (ENCODE_START(1, 1), a list of ObjectPosition,
    # each ENCODE_START(1, 1) object_number, tag_tid, entry_tid) and state.
    at = [0]
    def take(n):
        if at[0] + n > len(data):
            raise ValueError('journal client record is short')
        value = data[at[0]:at[0] + n]
        at[0] += n
        return value
    u8 = lambda: take(1)[0]
    u32 = lambda: struct.unpack('<I', take(4))[0]
    u64 = lambda: struct.unpack('<Q', take(8))[0]
    def header():
        u8(), u8(), u32()
    header()
    client_id = text(take(u32()))
    take(u32())
    header()
    count = u32()
    if count > 64:
        raise ValueError('journal commit position too long')
    positions = []
    for _ in range(count):
        header()
        positions.append([u64(), u64(), u64()])
    return {'id': client_id, 'positions': positions, 'state': u8()}

def produce(ioctx, out):
    # One read-write image instance owns the lock and journals the plan's
    # writes in two batches while the Go test consumes the journal as a
    # registered client. Each phase is published with the journal header's
    # exec outputs and the journal objects (rbd-journal-state.json and one
    # binary view per phase); the waits are bounded and reported, not judged.
    state = {'token': token, 'request_id': int(request_id), 'native_global_id': out['native_global_id'], 'phases': []}
    image = rbd.Image(ioctx, name)
    try:
        image_id = text(image.id())
        header, prefix = 'journal.' + image_id, 'journal_data.%d.%s.' % (ioctx.get_pool_id(), image_id)
        splay = call(ioctx, header, 'journal', 'get_splay_width', b'')
        width = bytes.fromhex(splay['output_hex'])[0] if splay['code'] == 0 and len(splay['output_hex']) == 2 else 0
        if width == 0:
            raise ValueError('native journal splay width unavailable')
        def client(client_id):
            entry = call(ioctx, header, 'journal', 'get_client', lstr(client_id))
            if entry['code'] != 0:
                raise ValueError('native journal client %s unavailable' % client_id)
            return parse_client(bytes.fromhex(entry['output_hex']))
        def object_set(method):
            entry = call(ioctx, header, 'journal', method, b'')
            if entry['code'] != 0 or len(entry['output_hex']) != 16:
                raise ValueError('native journal %s unavailable' % method)
            return struct.unpack('<Q', bytes.fromhex(entry['output_hex']))[0]
        minimum = lambda: object_set('get_minimum_set')
        active = lambda: object_set('get_active_set')
        def committed(last):
            # The image client's position names its last entry first and
            # one entry per splay offset, all past object set 0.
            positions = client('')['positions']
            return len(positions) == width and positions[0][2] == last and all(p[0] // width >= 1 for p in positions)
        def until(test, bound):
            started, deadline, polls = time.monotonic_ns(), time.monotonic() + bound, 0
            while True:
                polls += 1
                met = test()
                if met or time.monotonic() > deadline:
                    return {'polls': polls, 'waited_ns': time.monotonic_ns() - started, 'met': bool(met)}
                time.sleep(0.2)
        def phase(label, **extra):
            objects, view = journal_objects(ioctx, prefix)
            entry = dict(phase=label, time_ns=time.time_ns(), is_owner=image.is_exclusive_lock_owner(), class_calls=journal_calls(ioctx, header),
                         journal_objects=objects, blob=publish(PREFIX + label + '-journal-objects.bin', view), **extra)
            state['phases'].append(entry)
            publish('rbd-journal-state.json', json.dumps(state, sort_keys=True).encode())
        events = [apply(image, 'produce', e) for e in plan['produce_events']]
        # The image client's position leaves object set 0 once its commits
        # are flushed; the Go client's position still names set 0.
        waited = until(lambda: committed(len(plan['produce_events']) - 1), 60)
        phase('produced', events=events, wait=waited)
        proceed = wait_proceed(1)
        # The Go client committed a position past object set 0: the
        # producer's trimmer removes the set and raises the minimum set.
        waited = until(lambda: minimum() >= 1, 60)
        phase('trimmed', wait=waited, proceed_ns=proceed)
        proceed = wait_proceed(2)
        laggy = [apply(image, 'laggy', e) for e in plan['laggy_events']]
        # A new list: the published first phase keeps its own.
        events = events + laggy
        # The Go client is now more object sets behind than the plan admits:
        # the producer flags it disconnected and trims up to the active set,
        # which its own image client's position names once all of its entries
        # are committed.
        last = len(plan['produce_events']) + len(plan['laggy_events']) - 1
        waited = until(lambda: client(plan['go_client'])['state'] == 1 and committed(last) and minimum() == active(), 90)
        phase('disconnected', events=laggy, wait=waited, proceed_ns=proceed)
        out['final_wait_ns'] = wait_proceed(3)
        out['events'] = events
    except BaseException:
        image.close()
        raise
    started = time.monotonic_ns()
    image.close()
    out['close_ns'] = time.monotonic_ns() - started
    out['phases_produce'] = state['phases']

def concurrent(ioctx, out):
    # One read-write image instance for the whole session. Its first
    # synchronous write takes the exclusive lock (automatic policy), opens
    # the journal and allocates a local tag; librbd hands the lock to the Go
    # test on its RequestLock. After the first proceed signal the aio writes
    # are issued while Go owns the lock: librbd queues them, asks Go for the
    # lock and, once Go has released it, reacquires it, opens the journal
    # (replaying whatever the image client has not committed), allocates a
    # new local tag and appends and applies the queued writes. No flush is
    # requested: a user flush would journal an AioFlush event.
    state = {'token': token, 'request_id': int(request_id), 'native_global_id': out['native_global_id'], 'phases': []}
    def phase(label, image, **extra):
        entry = dict(phase=label, time_ns=time.time_ns(), **extra)
        if image is not None:
            entry.update(is_owner=image.is_exclusive_lock_owner(), owners=[{'mode': o['mode'], 'owner': text(o['owner'])} for o in image.lock_get_owners()],
                         watchers=watchers(image))
        else:
            entry.update(is_owner=False, owners=[], watchers=[])
        state['phases'].append(entry)
        state['phase'] = label
        publish('rbd-journal-state.json', json.dumps(state, sort_keys=True).encode())
    image = rbd.Image(ioctx, name)
    try:
        owner = [apply(image, 'concurrent-owner', e) for e in plan['concurrent_owner_events']]
        phase('owner', image, events=owner)
        waited = wait_proceed(1)
        issued, returns = [], {}
        def issue(index, event):
            data = pattern('concurrent', event['offset'], event['length'])
            record = {'phase': 'concurrent', 'kind': 'write', 'offset': event['offset'], 'length': event['length'], 'sha256': hashlib.sha256(data).hexdigest(),
                      'started_ns': time.time_ns()}
            def complete(completion):
                returns[index] = (completion.get_return_value(), time.time_ns())
            completion = image.aio_write(data, event['offset'], complete)
            issued.append((record, completion))
        for index, event in enumerate(plan['concurrent_events']):
            issue(index, event)
        phase('issued', image, wait_ns=waited, events=[dict(r) for r, _ in issued])
        deadline = time.monotonic() + 60
        while len(returns) < len(issued):
            if time.monotonic() > deadline:
                raise TimeoutError('native aio writes did not complete')
            time.sleep(0.01)
        for index, (record, completion) in enumerate(issued):
            completion.wait_for_complete_and_cb()
            record['finished_ns'] = returns[index][1]
        out['aio_return_values'] = [returns[i][0] for i in range(len(issued))]
        out['events'] = owner + [r for r, _ in issued]
        phase('completed', image, events=[r for r, _ in issued], aio_return_values=out['aio_return_values'])
        waited = wait_proceed(2)
    except BaseException:
        image.close()
        raise
    started = time.monotonic_ns()
    image.close()
    out['close_ns'] = time.monotonic_ns() - started
    phase('closed', None, wait_ns=waited)
    out['phases'] = state['phases']
    out['final_wait_ns'] = wait_proceed(3)

# The lock break and the takeover keep librbd's debug log at level 10 in a
# private file; after the shutdown the driver keeps only the lines of the
# lock state machines (lock_log). ManagedLock.cc, ExclusiveLock.cc,
# ImageWatcher.cc and managed_lock/AcquireRequest.cc and BreakRequest.cc log
# every step and its result at that level.
LOCK_LOG = '/tmp/ceph-msgr-rbd-journal-%s-%s.log' % (token, request_id)
LOCK_COMPONENTS = ('librbd::ManagedLock', 'librbd::ExclusiveLock', 'librbd::ImageWatcher', 'librbd::managed_lock::AcquireRequest', 'librbd::managed_lock::BreakRequest')
LOCK_LINES, LOCK_TEXT, LOCK_BYTES = 320, 240, 64 << 20
LOG_LINE = re.compile(r'^\S+ +[0-9a-f]+ +(-?[0-9]+) (librbd::[A-Za-z_:]+): (.*)$')
# journal/JournalTrimmer.cc logs every step at level 20 under the prefix
# "JournalTrimmer: <this> " (subsystem journaler).
TRIM_LINE = re.compile(r'^\S+ +[0-9a-f]+ +(-?[0-9]+) JournalTrimmer: 0x[0-9a-f]+ (.*)$')
TRIM_LINES = 256
trim_lines, trim_matched = [], [0]
# journal/JournalMetadata.cc logs the laggy-client disconnect at levels 1 and
# 10 under the prefix "JournalMetadata: <this> " (the second from inside a
# lambda, whose function name is operator()).
LAGGY_LINE = re.compile(r'^\S+ +[0-9a-f]+ +(-?[0-9]+) JournalMetadata: 0x[0-9a-f]+ ((?:schedule_laggy_clients_disconnect|operator\(\)): \S+: (?:scheduling disconnect|flagging disconnected))$')
LAGGY_LINES = 16
laggy_lines, laggy_matched = [], [0]
conf = {'key': NATIVE_KEY, 'client_mount_timeout': '30', 'rbd_cache': 'false', 'log_to_stderr': 'false', 'err_to_stderr': 'true'}
if JOURNAL_POOL:
    # librbd creates the journal's data objects in rbd_journal_pool
    # (librbd/image/CreateRequest.cc, librbd/journal/CreateRequest.cc).
    conf['rbd_journal_pool'] = JOURNAL_POOL
if action in ('force-break', 'takeover'):
    conf.update(debug_rbd='10/10', log_to_file='true', log_file=LOCK_LOG)
if TRIM and action == 'takeover':
    conf.update(debug_journaler='20/20')
if action == 'produce':
    # The producer's journaler logs its trimmer and its laggy-client
    # disconnect; it disconnects a client the plan's number of object sets
    # behind (librbd/Journal.cc create_journaler) and commits its own
    # position a second after an entry is safe.
    conf.update(debug_journaler='20/20', log_to_file='true', log_file=LOCK_LOG,
                rbd_journal_max_concurrent_object_sets=str(plan['max_concurrent_object_sets']), rbd_journal_commit_age='1')
if TRIM and action == 'setup':
    # librbd/image/CreateRequest.cc reads rbd_journal_order when the
    # journaling feature is enabled at creation.
    conf.update(rbd_journal_order=str(plan['journal_order']))

def lock_log():
    # Pointers become per-run ordinals (@0, @1, ...), so that one request
    # object stays recognizable without publishing an address. A file longer
    # than LOCK_BYTES is read no further: its later lines are lost, so the
    # log says so (over_cap) and counts as truncated whatever the prefix holds.
    try:
        with open(LOCK_LOG, 'rb') as f:
            data = f.read(LOCK_BYTES + 1)
    except FileNotFoundError:
        return {'present': False, 'matched': 0, 'truncated': False, 'over_cap': False, 'lines': []}
    os.remove(LOCK_LOG)
    over_cap = len(data) > LOCK_BYTES
    data = data[:LOCK_BYTES]
    lines, matched, pointers = [], 0, {}
    for raw in data.split(b'\n'):
        line = raw.decode('utf-8', 'replace')
        laggy = LAGGY_LINE.match(line)
        if laggy is not None:
            laggy_matched[0] += 1
            if len(laggy_lines) < LAGGY_LINES:
                laggy_lines.append({'level': int(laggy.group(1)), 'text': laggy.group(2)[:LOCK_TEXT]})
            continue
        trimmed = TRIM_LINE.match(line)
        if trimmed is not None:
            trim_matched[0] += 1
            if len(trim_lines) < TRIM_LINES:
                trim_lines.append({'level': int(trimmed.group(1)), 'text': trimmed.group(2)[:LOCK_TEXT]})
            continue
        found = LOG_LINE.match(line)
        if found is None or found.group(2) not in LOCK_COMPONENTS:
            continue
        if found.group(2) == 'librbd::ImageWatcher' and 'lock' not in found.group(3):
            continue
        matched += 1
        if len(lines) < LOCK_LINES:
            body = re.sub(r'0x[0-9a-f]+', lambda m: '@%d' % pointers.setdefault(m.group(0), len(pointers)), found.group(3))
            lines.append({'level': int(found.group(1)), 'component': found.group(2), 'text': body[:LOCK_TEXT]})
    return {'present': True, 'matched': matched, 'truncated': over_cap or matched > len(lines), 'over_cap': over_cap, 'lines': lines}

cluster = rados.Rados(conffile=CONF, rados_id=identity[len('client.'):], conf=conf)
cluster.connect()
out = {'action': action, 'token': token, 'request_id': int(request_id), 'pool': pool, 'image': name, 'native_global_id': cluster.get_instance_id(),
       'started_ns': time.time_ns()}
try:
    ioctx = cluster.open_ioctx(pool)
    try:
        out['pool_id'] = ioctx.get_pool_id()
        if JOURNAL_POOL:
            journal_io = cluster.open_ioctx(JOURNAL_POOL)
            out['journal_pool_id'] = journal_io.get_pool_id()
        if action == 'setup':
            # The clone acceptance's parent and clone may precede this image.
            listed = sorted(text(i) for i in rbd.RBD().list(ioctx))
            planned = (plan['base_image'], 'ceph-msgr-parent-' + token, 'ceph-msgr-clone-' + token)
            if plan['base_image'] not in listed or any(i not in planned for i in listed):
                raise ValueError('owned RBD pool holds an unplanned image')
            split = plan.get('journal_split_pgs', 0)
            for attempt in range(1, SPLIT_TRIES + 1):
                rbd.RBD().create(ioctx, name, plan['size'], order=plan['order'], old_format=False, features=plan['features'])
                with rbd.Image(ioctx, name, read_only=True) as image:
                    image_id = text(image.id())
                if not split:
                    break
                # The multi-PG plan keeps the image only when its first journal
                # objects, two in a two-PG pool and three in a four-PG one,
                # hash to different PGs of the journal pool (no HASHPSPOOL and
                # a power-of-two pg_num: the PG is the name's hash modulo
                # pg_num).
                count = {2: 2, 4: 3}[split]
                names = ['journal_data.%d.%s.%d' % (out['pool_id'], image_id, n) for n in range(count)]
                hashes = [rjenkins(n.encode()) for n in names]
                pgs = [h % split for h in hashes]
                out['split'] = {'attempts': attempt, 'objects': names, 'hashes': hashes, 'pgs': pgs}
                if len(set(pgs)) == count:
                    break
                rbd.RBD().remove(ioctx, name)
            else:
                raise ValueError('no journal image split its first journal objects across PGs')
            # A native journal client at an empty commit position, as
            # cls_journal client_register records it, keeps every entry
            # replayable for rbd journal inspect.
            out['oracle_register'] = call(ioctx, 'journal.' + image_id, 'journal', 'client_register', lstr(plan['oracle_client']) + lstr(b''))
            if out['oracle_register']['code'] != 0:
                raise ValueError('native oracle journal client registration failed')
        if action == 'concurrent':
            concurrent(ioctx, out)
        elif action == 'produce':
            produce(ioctx, out)
        elif action in ('setup', 'write'):
            phase = 'setup' if action == 'setup' else 'write'
            image = rbd.Image(ioctx, name)
            try:
                out['events'] = [apply(image, phase, e) for e in plan[phase + '_events']]
            finally:
                started = time.monotonic_ns()
                image.close()
                out['close_ns'] = time.monotonic_ns() - started
        elif action == 'force-break':
            # A read-write instance that does not own the lock breaks it
            # with lock_break, naming the one owner it lists: librbd
            # blocklists that address and removes the lock without checking
            # whether the owner's watch is still listed. The instance takes
            # no lock itself (no write), and its close releases nothing.
            image = rbd.Image(ioctx, name)
            try:
                listed, live, held = owners(image), watchers(image), lockers(image)
                before = blocklist()
                if len(listed) != 1:
                    raise ValueError('the image does not have exactly one lock owner to break')
                started = time.monotonic_ns()
                image.lock_break(rbd.RBD_LOCK_MODE_EXCLUSIVE, listed[0]['owner'])
                out['force_break'] = {'owners': listed, 'watchers_before': live, 'lockers_before': held, 'blocklist_before': before,
                                      'break_ns': time.monotonic_ns() - started, 'owners_after': owners(image), 'is_owner': image.is_exclusive_lock_owner()}
            finally:
                image.close()
        elif action == 'takeover':
            # The takeover's writes take the exclusive lock (automatic
            # policy): librbd asks a listed owner, breaks the lock of an
            # owner whose watch is gone (blocklist, then break_lock) or
            # takes a free lock, opens the journal and replays every entry
            # after the image client's commit position, then journals and
            # applies its own writes. Closing commits their positions. The
            # boundary is the lock record and the header watchers this
            # instance lists after its open and right before its first
            # write, which is when its lock acquisition starts.
            before = blocklist()
            image = rbd.Image(ioctx, name)
            try:
                out['boundary'] = {'lockers': lockers(image), 'watchers': watchers(image)}
                started = time.monotonic_ns()
                out['events'] = [apply(image, 'takeover', e) for e in plan['takeover_events']]
                out['write_ns'] = time.monotonic_ns() - started
                out['owner'] = image.is_exclusive_lock_owner()
                if TRIM:
                    out['trim_wait'] = trim_wait(ioctx, 'journal.' + text(image.id()))
            finally:
                started = time.monotonic_ns()
                image.close()
                out['close_ns'] = time.monotonic_ns() - started
            out['blocklist_before'] = before
        elif action == 'disconnect-oracle':
            # tools/rbd/action/Journal.cc do_disconnect_journal_client: the
            # client's state becomes DISCONNECTED, then a header notify.
            with rbd.Image(ioctx, name, read_only=True) as image:
                image_id = text(image.id())
            out['disconnect'] = cli(['journal', 'client', 'disconnect', '--client-id', plan['oracle_client'], pool + '/' + image_id],
                                    lambda stdout: stdout.rstrip('\n').split('\n'))
        elif action == 'replay':
            # Acquiring the exclusive lock opens the journal, which replays
            # every entry after the image client's commit position.
            image = rbd.Image(ioctx, name)
            try:
                started = time.monotonic_ns()
                image.lock_acquire(rbd.RBD_LOCK_MODE_EXCLUSIVE)
                out['acquire_ns'] = time.monotonic_ns() - started
                out['owner'] = image.is_exclusive_lock_owner()
            finally:
                started = time.monotonic_ns()
                image.close()
                out['close_ns'] = time.monotonic_ns() - started
        observe(ioctx, out)
    finally:
        if journal_io is not None:
            journal_io.close()
        ioctx.close()
finally:
    cluster.shutdown()
if action in ('force-break', 'takeover'):
    out['lock_log'] = lock_log()
if action == 'produce':
    over_cap = lock_log()['over_cap']
    out['laggy_log'] = {'matched': laggy_matched[0], 'truncated': over_cap or laggy_matched[0] > len(laggy_lines), 'lines': laggy_lines}
if TRIM and action in ('takeover', 'produce'):
    if action == 'takeover':
        over_cap = out['lock_log']['over_cap']
    out['trim_log'] = {'matched': trim_matched[0], 'truncated': over_cap or trim_matched[0] > len(trim_lines), 'lines': trim_lines}
out['finished_ns'] = time.time_ns()
print(json.dumps(out, sort_keys=True))
