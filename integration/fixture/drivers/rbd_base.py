import hashlib, json, os, struct, sys, time
import rados, rbd
identity, action, token, request_id, plan_json = sys.argv[1:6]
plan = json.loads(plan_json)
ACTIONS = ('setup', 'watch')
if (len(token) != 32 or any(c not in '0123456789abcdef' for c in token) or identity != 'client.rbd-base-native-' + token
        or plan.get('pool') != 'ceph-msgr-rbd-' + token or plan.get('image') != 'ceph-msgr-image-' + token
        or plan.get('snapshot') != 'ceph-msgr-snap-' + token[:8] or action not in ACTIONS or not request_id.isdecimal()):
    raise ValueError('native RBD driver scope is not owned')
OUT = '/out'
NOSNAP = 0xfffffffffffffffe
pool, name, snap_name, size = plan['pool'], plan['image'], plan['snapshot'], plan['size']


def pattern(phase, offset, length):
    data, counter = bytearray(), 0
    while len(data) < length:
        data += hashlib.sha256(('ceph-msgr-rbd:%s:%s:%d:%d' % (token, phase, offset, counter)).encode()).digest()
        counter += 1
    return bytes(data[:length])


def call(ioctx, oid, method, data):
    entry = {'object': oid, 'method': method, 'input_hex': data.hex()}
    try:
        length, output = ioctx.execute(oid, 'rbd', method, data, 4096)
        output = bytes(output)
        if length != len(output):
            raise ValueError('native class output length differs')
        entry.update(code=0, output_hex=output.hex())
    except rados.Error as error:
        if not isinstance(error.errno, int) or error.errno <= 0:
            raise
        entry.update(code=-error.errno, output_hex='')
    return entry

def header_calls(ioctx, image_id, snap_id):
    header = 'rbd_header.' + image_id
    return [call(ioctx, 'rbd_id.' + name, 'get_id', b''),
            call(ioctx, header, 'get_size', struct.pack('<Q', NOSNAP)),
            call(ioctx, header, 'get_size', struct.pack('<Q', snap_id)),
            call(ioctx, header, 'get_object_prefix', b''),
            call(ioctx, header, 'get_features', struct.pack('<QB', NOSNAP, 0)),
            call(ioctx, header, 'get_snapcontext', b''),
            call(ioctx, header, 'get_snapshot_name', struct.pack('<Q', snap_id)),
            call(ioctx, header, 'snapshot_get', struct.pack('<Q', snap_id))]


def observe(ioctx, out, data):
    with rbd.Image(ioctx, name, read_only=True) as image:
        stat = image.stat()
        out['image_id'] = text(image.id())
        # image_info_t's fixed parent_name array reaches Python as bytes.
        out['stat'] = {k: text(stat[k]) for k in ('size', 'obj_size', 'num_objs', 'order', 'block_name_prefix', 'parent_pool', 'parent_name')}
        out['features'], out['op_features'], out['flags'] = image.features(), image.op_features(), image.flags()
        out['stripe_unit'], out['stripe_count'], out['data_pool_id'] = image.stripe_unit(), image.stripe_count(), image.data_pool_id()
        out['snapshots'] = [{'id': s['id'], 'name': text(s['name']), 'size': s['size'], 'namespace': s['namespace']} for s in image.list_snaps()]
        snap_id = image.snap_get_id(snap_name)
        head = image.read(0, stat['size']) if data else None
    out['header_object'], out['id_object'] = 'rbd_header.' + out['image_id'], 'rbd_id.' + name
    out['class_calls'] = header_calls(ioctx, out['image_id'], snap_id)
    if not data:
        return
    with rbd.Image(ioctx, name, snapshot=snap_name, read_only=True) as image:
        snap = image.read(0, image.size())
    objects, views = object_views(ioctx, stat['block_name_prefix'], stat['num_objs'], snap_id)
    out['objects'] = objects
    out['blobs'] = {'image_head': publish('rbd-base-image-head.bin', head), 'image_snap': publish('rbd-base-image-snap.bin', snap),
                    'objects_head': publish('rbd-base-objects-head.bin', bytes(views['head'])), 'objects_snap': publish('rbd-base-objects-snap.bin', bytes(views['snap']))}
    listed = sorted(text(o.key) for o in ioctx.list_objects())
    if len(listed) > 64:
        raise ValueError('owned RBD pool lists too many objects')
    out['pool_objects'] = listed

def write(image, phase, extent):
    data = pattern(phase, extent['offset'], extent['length'])
    written = image.write(data, extent['offset'])
    if written != len(data):
        raise ValueError('native RBD write was short')
    return {'phase': phase, 'offset': extent['offset'], 'length': extent['length'], 'written': written, 'sha256': hashlib.sha256(data).hexdigest()}

def wait_proceed(step):
    path, expected = os.path.join(OUT, 'rbd-base-watch-proceed-%d' % step), '%s %s %d' % (token, request_id, step)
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

cluster = rados.Rados(conffile='/tmp/ceph-msgr-test/ceph.conf', rados_id=identity[len('client.'):],
                      conf={'key': NATIVE_KEY, 'client_mount_timeout': '30', 'rbd_cache': 'false', 'log_to_stderr': 'false', 'err_to_stderr': 'true'})
cluster.connect()
out = {'action': action, 'token': token, 'request_id': int(request_id), 'pool': pool, 'image': name, 'native_global_id': cluster.get_instance_id()}
try:
    ioctx = cluster.open_ioctx(pool)
    try:
        out['pool_id'] = ioctx.get_pool_id()
        if action == 'setup':
            if list(rbd.RBD().list(ioctx)):
                raise ValueError('owned RBD pool already holds an image')
            rbd.RBD().create(ioctx, name, size, order=plan['order'], old_format=False, features=plan['features'])
            writes = []
            with rbd.Image(ioctx, name) as image:
                writes += [write(image, 'pre', e) for e in plan['pre_snapshot_writes']]
                image.flush()
                image.create_snap(snap_name)
                writes += [write(image, 'post', e) for e in plan['post_snapshot_writes']]
                image.flush()
            out['writes'] = writes
            observe(ioctx, out, True)
        else:
            state = {'token': token, 'request_id': int(request_id), 'native_global_id': out['native_global_id'], 'phases': []}
            # A read-write open registers librbd's header watch.
            with rbd.Image(ioctx, name) as image:
                def phase(label, **extra):
                    watchers = [{'addr': text(w['addr']), 'id': w['id'], 'cookie': w['cookie']} for w in image.watchers_list()]
                    state['phases'].append(dict(phase=label, size=image.size(), watchers=watchers, **extra))
                    state['phase'] = label
                    publish('rbd-base-watch-state.json', json.dumps(state, sort_keys=True).encode())
                phase('opened')
                waited = wait_proceed(1)
                started = time.monotonic_ns()
                image.resize(plan['resize_acknowledged'])
                phase('resized-acknowledged', resize_ns=time.monotonic_ns() - started, wait_ns=waited)
                waited = wait_proceed(2)
                started = time.monotonic_ns()
                image.resize(plan['resize_unacknowledged'])
                phase('resized-unacknowledged', resize_ns=time.monotonic_ns() - started, wait_ns=waited)
            state['phase'] = 'closed'
            publish('rbd-base-watch-state.json', json.dumps(state, sort_keys=True).encode())
            out['phases'] = state['phases']
            observe(ioctx, out, False)
    finally:
        ioctx.close()
finally:
    cluster.shutdown()
print(json.dumps(out, sort_keys=True))
