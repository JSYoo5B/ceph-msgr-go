import hashlib, json, os, struct, sys, time
import rados, rbd
identity, action, token, request_id, plan_json = sys.argv[1:6]
plan = json.loads(plan_json)
ACTIONS = ('setup', 'observe-written', 'observe-resized', 'observe-locked', 'observe-unlocked', 'watch')
if (len(token) != 32 or any(c not in '0123456789abcdef' for c in token) or identity != 'client.rbd-base-native-' + token
        or plan.get('pool') != 'ceph-msgr-rbd-' + token or plan.get('base_image') != 'ceph-msgr-image-' + token
        or plan.get('image') != 'ceph-msgr-write-' + token or plan.get('snapshot') != 'ceph-msgr-wsnap-' + token[:8]
        or action not in ACTIONS or not request_id.isdecimal()):
    raise ValueError('native RBD write driver scope is not owned')
OUT = '/out'
NOSNAP = 0xfffffffffffffffe
# cls_lock_get_info_op{name="rbd_lock"}: ENCODE_START(1, 1) and a string.
LOCK_INFO = b'\x01\x01' + struct.pack('<II', 12, 8) + b'rbd_lock'
pool, name, snap_name = plan['pool'], plan['image'], plan['snapshot']
PREFIX = 'rbd-write-%s-' % action


def pattern(phase, offset, length):
    data, counter = bytearray(), 0
    while len(data) < length:
        data += hashlib.sha256(('ceph-msgr-rbd-write:%s:%s:%d:%d' % (token, phase, offset, counter)).encode()).digest()
        counter += 1
    return bytes(data[:length])


def class_calls(ioctx, image_id, snap_id):
    header = 'rbd_header.' + image_id
    return [call(ioctx, 'rbd_id.' + name, 'rbd', 'get_id', b''),
            call(ioctx, header, 'rbd', 'get_size', struct.pack('<Q', NOSNAP)),
            call(ioctx, header, 'rbd', 'get_size', struct.pack('<Q', snap_id)),
            call(ioctx, header, 'rbd', 'get_object_prefix', b''),
            call(ioctx, header, 'rbd', 'get_features', struct.pack('<QB', NOSNAP, 0)),
            call(ioctx, header, 'rbd', 'get_snapcontext', b''),
            call(ioctx, header, 'rbd', 'metadata_list', struct.pack('<IQ', 0, 64)),
            call(ioctx, header, 'lock', 'get_info', LOCK_INFO)]


def metadata(image):
    entries = []
    for key, value in image.metadata_list():
        entries.append({'key': text(key), 'value': text(value)})
        if len(entries) > 16:
            raise ValueError('owned RBD image holds too much metadata')
    return entries

def observe(ioctx, out):
    with rbd.Image(ioctx, name, read_only=True) as image:
        stat = image.stat()
        out['image_id'] = text(image.id())
        # image_info_t's fixed parent_name array reaches Python as bytes.
        out['stat'] = {k: text(stat[k]) for k in ('size', 'obj_size', 'num_objs', 'order', 'block_name_prefix', 'parent_pool', 'parent_name')}
        out['features'], out['op_features'], out['flags'] = image.features(), image.op_features(), image.flags()
        out['stripe_unit'], out['stripe_count'], out['data_pool_id'] = image.stripe_unit(), image.stripe_count(), image.data_pool_id()
        out['snapshots'] = [{'id': s['id'], 'name': text(s['name']), 'size': s['size'], 'namespace': s['namespace']} for s in image.list_snaps()]
        out['metadata'], out['lockers'], out['watchers'] = metadata(image), lockers(image), watchers(image)
        snap_id = image.snap_get_id(snap_name)
        head = image.read(0, stat['size'])
    out['header_object'], out['id_object'] = 'rbd_header.' + out['image_id'], 'rbd_id.' + name
    out['class_calls'] = class_calls(ioctx, out['image_id'], snap_id)
    with rbd.Image(ioctx, name, snapshot=snap_name, read_only=True) as image:
        snap = image.read(0, image.size())
    objects, views = object_views(ioctx, stat['block_name_prefix'], stat['num_objs'], snap_id)
    out['objects'] = objects
    out['blobs'] = {'image_head': publish(PREFIX + 'image-head.bin', head), 'image_snap': publish(PREFIX + 'image-snap.bin', snap),
                    'objects_head': publish(PREFIX + 'objects-head.bin', bytes(views['head'])), 'objects_snap': publish(PREFIX + 'objects-snap.bin', bytes(views['snap']))}

def write(image, phase, extent):
    data = pattern(phase, extent['offset'], extent['length'])
    written = image.write(data, extent['offset'])
    if written != len(data):
        raise ValueError('native RBD write was short')
    return {'phase': phase, 'offset': extent['offset'], 'length': extent['length'], 'written': written, 'sha256': hashlib.sha256(data).hexdigest()}

def wait_proceed(step):
    path, expected = os.path.join(OUT, 'rbd-write-watch-proceed-%d' % step), '%s %s %d' % (token, request_id, step)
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
            # The exclusive-lock and clone acceptances' images may already
            # exist.
            listed = sorted(text(i) for i in rbd.RBD().list(ioctx))
            planned = (plan['base_image'], 'ceph-msgr-lock-' + token, 'ceph-msgr-parent-' + token, 'ceph-msgr-clone-' + token, 'ceph-msgr-journal-' + token)
            if plan['base_image'] not in listed or any(i not in planned for i in listed):
                raise ValueError('owned RBD pool holds an unplanned image')
            rbd.RBD().create(ioctx, name, plan['size'], order=plan['order'], old_format=False, features=plan['features'])
            writes = []
            with rbd.Image(ioctx, name) as image:
                writes += [write(image, 'pre', e) for e in plan['pre_snapshot_writes']]
                image.flush()
                image.create_snap(snap_name)
                writes += [write(image, 'post', e) for e in plan['post_snapshot_writes']]
                image.flush()
            out['writes'] = writes
        elif action == 'watch':
            state = {'token': token, 'request_id': int(request_id), 'native_global_id': out['native_global_id'], 'phases': []}
            # A read-write open registers librbd's header watch. size() and
            # stat() refresh the image only after a header update notify.
            with rbd.Image(ioctx, name) as image:
                header = 'rbd_header.' + text(image.id())
                def phase(label, **extra):
                    size = image.size()
                    stat_size = image.stat()['size']
                    state['phases'].append(dict(phase=label, size=size, stat_size=stat_size, watchers=watchers(image), **extra))
                    state['phase'] = label
                    publish('rbd-write-watch-state.json', json.dumps(state, sort_keys=True).encode())
                phase('opened')
                waited = wait_proceed(1)
                on_disk = call(ioctx, header, 'rbd', 'get_size', struct.pack('<Q', NOSNAP))
                phase('stale', wait_ns=waited, header_size=on_disk)
                waited = wait_proceed(2)
                phase('refreshed', wait_ns=waited)
            state['phase'] = 'closed'
            publish('rbd-write-watch-state.json', json.dumps(state, sort_keys=True).encode())
            out['phases'] = state['phases']
        observe(ioctx, out)
    finally:
        ioctx.close()
finally:
    cluster.shutdown()
print(json.dumps(out, sort_keys=True))
