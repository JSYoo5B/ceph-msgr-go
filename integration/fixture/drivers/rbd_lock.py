import hashlib, json, os, signal, struct, subprocess, sys, time
import rados, rbd
identity, action, token, request_id, plan_json = sys.argv[1:6]
plan = json.loads(plan_json)
ACTIONS = ('setup', 'lock', 'observe-released', 'observe-go-owner', 'takeover', 'observe-go-broke', 'observe-answered', 'final')
if (len(token) != 32 or any(c not in '0123456789abcdef' for c in token) or identity != 'client.rbd-base-native-' + token
        or plan.get('pool') != 'ceph-msgr-rbd-' + token or plan.get('base_image') != 'ceph-msgr-image-' + token
        or plan.get('write_image') != 'ceph-msgr-write-' + token or plan.get('image') != 'ceph-msgr-lock-' + token
        or plan.get('features') != 29 or action not in ACTIONS or not request_id.isdecimal()):
    raise ValueError('native RBD lock driver scope is not owned')
OUT = '/out'
CONF = '/tmp/ceph-msgr-test/ceph.conf'
NOSNAP = 0xfffffffffffffffe
# cls_lock_get_info_op{name="rbd_lock"}: ENCODE_START(1, 1) and a string.
LOCK_INFO = b'\x01\x01' + struct.pack('<II', 12, 8) + b'rbd_lock'
RETURNVEC = 1024  # LIBRADOS_OPERATION_RETURNVEC
WRONG_COOKIE = 'ceph-msgr-wrong-cookie'
SET_ID = {'native': ('rbd_id.ceph-msgr-setid-native-' + token, 'f00d' + token[:8]),
          'go': ('rbd_id.ceph-msgr-setid-go-' + token, 'beef' + token[:8])}
pool, name = plan['pool'], plan['image']
PREFIX = 'rbd-lock-%s-' % action


# cls_lock_assert_op: ENCODE_START(1, 1), name, u8 type (1 exclusive),
# cookie and tag; cls_rbd object_map_update: start, end, new state and an
# absent boost::optional current state.
def assert_locked_input(cookie):
    body = lstr('rbd_lock') + b'\x01' + lstr(cookie) + lstr('')
    return b'\x01\x01' + struct.pack('<I', len(body)) + body

def map_update_input(start, end, state):
    return struct.pack('<QQB', start, end, state) + b'\x00'

def write_vector(ioctx, oid, build):
    # One librados write op with RETURNVEC and the current time; python
    # rados exposes only the aggregate (no per-op prval).
    with rados.WriteOpCtx() as op:
        build(op)
        try:
            ioctx.operate_write_op(op, oid, mtime=int(time.time()), flags=RETURNVEC)
        except rados.Error as error:
            if not isinstance(error.errno, int) or error.errno <= 0:
                raise
            return -error.errno
    return 0


def pattern(phase, offset, length):
    data, counter = bytearray(), 0
    while len(data) < length:
        data += hashlib.sha256(('ceph-msgr-rbd-lock:%s:%s:%d:%d' % (token, phase, offset, counter)).encode()).digest()
        counter += 1
    return bytes(data[:length])


def raw_object(ioctx, oid):
    try:
        length, _ = ioctx.stat(oid)
        data = ioctx.read(oid, length, 0) if length else b''
    except rados.ObjectNotFound:
        return {'object': oid, 'exists': False, 'hex': ''}
    if len(data) != length or length > 4096:
        raise ValueError('object map object read differs from its stat or exceeds its bound')
    return {'object': oid, 'exists': True, 'hex': data.hex()}

def versioned(ioctx, oid):
    entry = raw_object(ioctx, oid)
    entry['version'] = ioctx.get_last_version() if entry['exists'] else 0
    return entry

def set_id_compound(ioctx, who):
    # librbd CreateRequest::create_id_object: create(exclusive) then
    # rbd.set_id(id) in one write; sent twice, the second must find the object.
    oid, image_id = SET_ID[who]
    data = lstr(image_id)
    def build(op):
        op.new(rados.LIBRADOS_CREATE_EXCLUSIVE)
        op.execute('rbd', 'set_id', data)
    first = write_vector(ioctx, oid, build)
    first_view = versioned(ioctx, oid)
    second = write_vector(ioctx, oid, build)
    return {'object': oid, 'image_id': image_id, 'input_hex': data.hex(), 'first': first, 'first_view': first_view,
            'second': second, 'second_view': versioned(ioctx, oid), 'get_id': call(ioctx, oid, 'rbd', 'get_id', b'')}

def negative_compound(ioctx, oid):
    # librbd's object-map update vector (UpdateRequest) asserting a cookie
    # that is not the instance's object-map lock cookie (empty).
    inputs = [assert_locked_input(WRONG_COOKIE), map_update_input(4, 5, 1)]
    before = raw_object(ioctx, oid)
    def build(op):
        op.execute('lock', 'assert_locked', inputs[0])
        op.execute('rbd', 'object_map_update', inputs[1])
    code = write_vector(ioctx, oid, build)
    return {'object': oid, 'inputs_hex': [i.hex() for i in inputs], 'code': code, 'map_before': before, 'map_after': raw_object(ioctx, oid)}

def class_calls(ioctx, image_id):
    header, omap = 'rbd_header.' + image_id, 'rbd_object_map.' + image_id
    return [call(ioctx, 'rbd_id.' + name, 'rbd', 'get_id', b''),
            call(ioctx, header, 'rbd', 'get_size', struct.pack('<Q', NOSNAP)),
            call(ioctx, header, 'rbd', 'get_object_prefix', b''),
            call(ioctx, header, 'rbd', 'get_features', struct.pack('<QB', NOSNAP, 0)),
            call(ioctx, header, 'rbd', 'get_snapcontext', b''),
            call(ioctx, header, 'lock', 'get_info', LOCK_INFO),
            call(ioctx, omap, 'lock', 'get_info', LOCK_INFO),
            call(ioctx, omap, 'rbd', 'object_map_load', b'')]

def lock_view(ioctx, image_id):
    header, omap = 'rbd_header.' + image_id, 'rbd_object_map.' + image_id
    return {'header_lock': call(ioctx, header, 'lock', 'get_info', LOCK_INFO), 'map_lock': call(ioctx, omap, 'lock', 'get_info', LOCK_INFO),
            'map_raw': raw_object(ioctx, omap)}


def diff(image, size):
    # Whole-object diff from the beginning of time: with fast-diff valid,
    # librbd answers it from the on-disk head object map (object_map_load).
    extents = []
    def collect(offset, length, exists):
        extents.append({'offset': offset, 'length': length, 'exists': bool(exists)})
        if len(extents) > 64:
            raise ValueError('owned RBD image diff has too many extents')
        return 0
    image.diff_iterate(0, size, None, collect, include_parent=False, whole_object=True)
    return extents

def fresh(ioctx):
    # A read-only open registers no watch, takes no lock and refreshes the
    # header; the read-write instance keeps lockers and flags cached.
    with rbd.Image(ioctx, name, read_only=True) as image:
        size = image.size()
        return {'lockers': lockers(image), 'flags': image.flags(), 'size': size, 'diff': diff(image, size)}

def object_views(ioctx, prefix, count):
    objects, blob = [], bytearray()
    for index in range(count):
        oid = '%s.%016x' % (prefix, index)
        entry = {'index': index, 'name': oid}
        try:
            length, _ = ioctx.stat(oid)
            data = ioctx.read(oid, length, 0) if length else b''
        except rados.ObjectNotFound:
            entry['head'] = {'exists': False, 'errno': 2, 'size': 0, 'offset': len(blob), 'sha256': ''}
            objects.append(entry)
            continue
        if len(data) != length:
            raise ValueError('native object read is shorter than its stat')
        entry['head'] = {'exists': True, 'errno': 0, 'size': length, 'offset': len(blob), 'sha256': hashlib.sha256(data).hexdigest()}
        blob += data
        objects.append(entry)
    return objects, bytes(blob)

def observe(ioctx, out):
    with rbd.Image(ioctx, name, read_only=True) as image:
        stat = image.stat()
        out['image_id'] = text(image.id())
        # image_info_t's fixed parent_name array reaches Python as bytes.
        out['stat'] = {k: text(stat[k]) for k in ('size', 'obj_size', 'num_objs', 'order', 'block_name_prefix', 'parent_pool', 'parent_name')}
        out['features'], out['op_features'], out['flags'] = image.features(), image.op_features(), image.flags()
        out['stripe_unit'], out['stripe_count'], out['data_pool_id'] = image.stripe_unit(), image.stripe_count(), image.data_pool_id()
        out['snapshots'] = [{'id': s['id'], 'name': text(s['name']), 'size': s['size'], 'namespace': s['namespace']} for s in image.list_snaps()]
        out['lockers'], out['watchers'] = lockers(image), watchers(image)
        out['diff'] = diff(image, stat['size'])
        head = image.read(0, stat['size'])
    out['header_object'], out['id_object'], out['map_object'] = 'rbd_header.' + out['image_id'], 'rbd_id.' + name, 'rbd_object_map.' + out['image_id']
    out['class_calls'] = class_calls(ioctx, out['image_id'])
    out['map_raw'] = raw_object(ioctx, out['map_object'])
    objects, view = object_views(ioctx, stat['block_name_prefix'], stat['num_objs'])
    out['objects'] = objects
    out['blobs'] = {'image_head': publish(PREFIX + 'image-head.bin', head), 'objects_head': publish(PREFIX + 'objects-head.bin', view)}

def write(image, phase, extent):
    data = pattern(phase, extent['offset'], extent['length'])
    started = time.monotonic_ns()
    written = image.write(data, extent['offset'])
    elapsed = time.monotonic_ns() - started
    if written != len(data):
        raise ValueError('native RBD write was short')
    return {'phase': phase, 'offset': extent['offset'], 'length': extent['length'], 'written': written, 'sha256': hashlib.sha256(data).hexdigest(), 'elapsed_ns': elapsed}

def read_go(image):
    # librbd reads need no exclusive lock: the native instance reads the Go
    # extents whoever holds the lock.
    return [{'offset': e['offset'], 'length': e['length'], 'sha256': hashlib.sha256(image.read(e['offset'], e['length'])).hexdigest()} for e in plan['go_writes']]

def blocklist():
    # The OSDMap blocklist as the MON reports it to this identity (profile
    # rbd grants osd r). librbd adds a dead lock owner's address here before
    # it breaks the lock.
    code, output, status = cluster.mon_command(json.dumps({'prefix': 'osd blocklist ls', 'format': 'json'}), b'', timeout=30)
    if code != 0:
        raise ValueError('native osd blocklist ls failed: %d' % code)
    # The MON flushes two JSON arrays one after the other: exact entries,
    # then ranges.
    document, decoder, sections = text(output).strip(), json.JSONDecoder(), []
    while document:
        section, consumed = decoder.raw_decode(document)
        sections.append(section)
        document = document[consumed:].lstrip()
    if len(sections) > 2 or any(not isinstance(s, list) for s in sections) or sum(len(s) for s in sections) > 64:
        raise ValueError('native osd blocklist ls output differs or exceeds its bound')
    entries = [{'addr': ('range:' if index else '') + e['addr'], 'until': e['until']} for index, s in enumerate(sections) for e in s]
    return sorted(entries, key=lambda e: e['addr'])

def publish_phase(state, image, image_id, label, **extra):
    owners = [{'mode': o['mode'], 'owner': text(o['owner'])} for o in image.lock_get_owners()]
    entry = dict(phase=label, is_owner=image.is_exclusive_lock_owner(), owners=owners, watchers=watchers(image), **extra)
    entry.update(fresh(ioctx))
    entry.update(lock_view(ioctx, image_id))
    state['phases'].append(entry)
    state['phase'] = label
    publish('rbd-lock-state.json', json.dumps(state, sort_keys=True).encode())

def wait_proceed(step):
    path, expected = os.path.join(OUT, 'rbd-lock-proceed-%d' % step), '%s %s %d' % (token, request_id, step)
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

def object_map_check():
    # rbd object-map check (librbd Image::check_object_map, C++ only) takes
    # the exclusive lock, compares every object with the head object map and
    # invalidates the map on an object the map does not account for.
    argv = ['rbd', '--conf', CONF, '--id', identity[len('client.'):], '--keyring', native_keyring_file(identity), '--rbd_cache=false', '--log_to_stderr=false', '--err_to_stderr=true',
            'object-map', 'check', '--no-progress', pool + '/' + name]
    started = time.monotonic_ns()
    done = subprocess.run(argv, stdin=subprocess.DEVNULL, capture_output=True, timeout=60)
    elapsed = time.monotonic_ns() - started
    if len(done.stdout) > 4096 or len(done.stderr) > 4096:
        raise ValueError('rbd object-map check output exceeds its bound')
    return {'argv': argv[7:], 'returncode': done.returncode, 'stdout': text(done.stdout), 'stderr': text(done.stderr), 'elapsed_ns': elapsed}

cluster = rados.Rados(conffile=CONF, rados_id=identity[len('client.'):],
                      conf={'key': NATIVE_KEY, 'client_mount_timeout': '30', 'rbd_cache': 'false', 'log_to_stderr': 'false', 'err_to_stderr': 'true'})
cluster.connect()
out = {'action': action, 'token': token, 'request_id': int(request_id), 'pool': pool, 'image': name, 'native_global_id': cluster.get_instance_id()}
try:
    ioctx = cluster.open_ioctx(pool)
    try:
        out['pool_id'] = ioctx.get_pool_id()
        if action == 'setup':
            # The clone acceptance's parent and clone precede this image.
            listed = sorted(text(i) for i in rbd.RBD().list(ioctx))
            planned = (plan['base_image'], plan['write_image'], 'ceph-msgr-parent-' + token, 'ceph-msgr-clone-' + token, 'ceph-msgr-journal-' + token)
            if plan['base_image'] not in listed or any(i not in planned for i in listed):
                raise ValueError('owned RBD pool holds an unplanned image')
            rbd.RBD().create(ioctx, name, plan['size'], order=plan['order'], old_format=False, features=plan['features'])
            with rbd.Image(ioctx, name) as image:
                out['writes'] = [write(image, 'setup', e) for e in plan['setup_writes']]
                image.flush()
            out['set_id'] = set_id_compound(ioctx, 'native')
        elif action == 'lock':
            state = {'token': token, 'request_id': int(request_id), 'native_global_id': out['native_global_id'], 'phases': []}
            image = rbd.Image(ioctx, name)
            try:
                image_id = text(image.id())
                def phase(label, **extra):
                    publish_phase(state, image, image_id, label, **extra)
                # The first write takes the exclusive lock (automatic policy).
                owner = [write(image, 'owner', e) for e in plan['owner_writes']]
                image.flush()
                phase('owner', writes=owner, negative_compound=negative_compound(ioctx, 'rbd_object_map.' + image_id))
                phase('released', wait_ns=wait_proceed(1))
                phase('go-owner', wait_ns=wait_proceed(2), go_extents=read_go(image))
                waited = wait_proceed(3)
                started = time.monotonic_ns()
                reacquire = [write(image, 'reacquire', e) for e in plan['reacquire_writes']]
                image.flush()
                phase('reacquired', wait_ns=waited, writes=reacquire, write_ns=time.monotonic_ns() - started, go_extents=read_go(image))
                waited = wait_proceed(4)
            except BaseException:
                image.close()
                raise
            started = time.monotonic_ns()
            image.close()
            closed = dict(phase='closed', wait_ns=waited, close_ns=time.monotonic_ns() - started, **lock_view(ioctx, image_id))
            closed.update(fresh(ioctx))
            state['phases'].append(closed)
            state['phase'] = 'closed'
            publish('rbd-lock-state.json', json.dumps(state, sort_keys=True).encode())
            out['phases'] = state['phases']
            out['check'] = object_map_check()
        elif action == 'observe-released':
            oid = SET_ID['go'][0]
            out['set_id_go'] = {'object': oid, 'view': versioned(ioctx, oid), 'get_id': call(ioctx, oid, 'rbd', 'get_id', b'')}
        elif action in ('observe-go-owner', 'observe-go-broke', 'observe-answered'):
            out['blocklist'] = blocklist()
        elif action == 'takeover':
            # The header lock names an owner whose watch is no longer renewed.
            # librbd's write asks that owner for the lock while its watch is
            # still listed and breaks the lock once it is gone
            # (managed_lock::BreakRequest: blocklist, then break_lock). The
            # write returns only then.
            state = {'token': token, 'request_id': int(request_id), 'native_global_id': out['native_global_id'], 'phases': []}
            before = blocklist()
            image = rbd.Image(ioctx, name)
            try:
                image_id = text(image.id())
                started = time.monotonic_ns()
                owner = [write(image, 'owner', e) for e in plan['owner_writes']]
                image.flush()
                publish_phase(state, image, image_id, 'acquired', writes=owner, write_ns=time.monotonic_ns() - started,
                              blocklist_before=before, blocklist=blocklist())
                waited = wait_proceed(1)
                state['phases'][0]['wait_ns'] = waited
                out['phases'] = state['phases']
                out['blocklist'] = blocklist()
                observe(ioctx, out)
            except BaseException:
                # A failed takeover is not a dead owner: it closes the image,
                # which releases whatever it holds, and fails.
                image.close()
                raise
            # The owner dies here: no close, no unlock, no unwatch. The output
            # is complete before the signal.
            sys.stdout.write(json.dumps(out, sort_keys=True) + '\n')
            sys.stdout.flush()
            os.kill(os.getpid(), signal.SIGKILL)
        elif action == 'final':
            with rbd.Image(ioctx, name) as image:
                out['writes'] = [write(image, 'reacquire', e) for e in plan['reacquire_writes']]
                image.flush()
                # The owner reads through its loaded object map.
                out['go_extents'] = read_go(image)
            out['check'] = object_map_check()
            out['blocklist'] = blocklist()
        observe(ioctx, out)
    finally:
        ioctx.close()
finally:
    cluster.shutdown()
print(json.dumps(out, sort_keys=True))
