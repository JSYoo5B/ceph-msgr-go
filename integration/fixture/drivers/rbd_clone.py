import faulthandler, hashlib, json, os, struct, sys, time
faulthandler.enable(file=sys.stderr, all_threads=True)
import rados, rbd
identity, action, token, request_id, plan_json = sys.argv[1:6]
plan = json.loads(plan_json)
ACTIONS = ('setup', 'observe-copyup', 'write', 'snapshot', 'observe-snapshot', 'flatten')
if (len(token) != 32 or any(c not in '0123456789abcdef' for c in token) or identity != 'client.rbd-base-native-' + token
        or plan.get('pool') != 'ceph-msgr-rbd-' + token or plan.get('base_image') != 'ceph-msgr-image-' + token
        or plan.get('parent') != 'ceph-msgr-parent-' + token or plan.get('clone') != 'ceph-msgr-clone-' + token
        or plan.get('parent_snapshot') != 'ceph-msgr-psnap-' + token[:8] or plan.get('clone_snapshot') != 'ceph-msgr-csnap-' + token[:8]
        or plan.get('features') != 1 or plan.get('clone_format') != 2 or action not in ACTIONS or not request_id.isdecimal()):
    raise ValueError('native RBD clone driver scope is not owned')
OUT = '/out'
CONF = '/tmp/ceph-msgr-test/ceph.conf'
NOSNAP = 0xfffffffffffffffe
# cls_lock_get_info_op{name="rbd_lock"}: ENCODE_START(1, 1) and a string.
LOCK_INFO = b'\x01\x01' + struct.pack('<II', 12, 8) + b'rbd_lock'
TRACE_LIMIT, TRACE_WIDTH, COPYUP_LIMIT = 96, 600, 16
BASE = {'key': NATIVE_KEY, 'client_mount_timeout': '30', 'rbd_cache': 'false', 'log_to_stderr': 'false', 'err_to_stderr': 'true'}
pool, parent, clone = plan['pool'], plan['parent'], plan['clone']
psnap, csnap = plan['parent_snapshot'], plan['clone_snapshot']
PREFIX = 'rbd-clone-%s-' % action

def phase(name):
    # The controller can read this record even if a native signal kills Python.
    # Diagnostics must not suppress cleanup or replace the action's exception.
    try:
        path = OUT + '/rbd-clone-' + action + '-phase.json'
        with open(path + '.tmp', 'w') as f:
            json.dump({'token': token, 'action': action, 'request_id': int(request_id), 'phase': name}, f)
            f.flush()
        os.replace(path + '.tmp', path)
    except OSError:
        pass


def u64(value):
    return struct.pack('<Q', value)

def pattern(phase, offset, length):
    data, counter = bytearray(), 0
    while len(data) < length:
        data += hashlib.sha256(('ceph-msgr-rbd-clone:%s:%s:%d:%d' % (token, phase, offset, counter)).encode()).digest()
        counter += 1
    return bytes(data[:length])


def clone_calls(ioctx, image_id):
    header = 'rbd_header.' + image_id
    return [call(ioctx, 'rbd_id.' + clone, 'rbd', 'get_id', b''),
            call(ioctx, header, 'rbd', 'get_size', u64(NOSNAP)),
            call(ioctx, header, 'rbd', 'get_features', struct.pack('<QB', NOSNAP, 0)),
            call(ioctx, header, 'rbd', 'get_flags', u64(NOSNAP)),
            call(ioctx, header, 'rbd', 'get_snapcontext', b''),
            call(ioctx, header, 'lock', 'get_info', LOCK_INFO),
            call(ioctx, header, 'rbd', 'parent_get', b''),
            call(ioctx, header, 'rbd', 'parent_overlap_get', u64(NOSNAP)),
            call(ioctx, header, 'rbd', 'get_parent', u64(NOSNAP)),
            call(ioctx, header, 'rbd', 'get_object_prefix', b''),
            call(ioctx, header, 'rbd', 'op_features_get', b'')]

def clone_snapshot_calls(ioctx, image_id, snap_id):
    header = 'rbd_header.' + image_id
    return [call(ioctx, header, 'rbd', method, u64(snap_id))
            for method in ('snapshot_get', 'parent_overlap_get', 'get_flags', 'get_protection_status', 'get_parent', 'get_size')]

def parent_calls(ioctx, image_id, snap_id):
    header = 'rbd_header.' + image_id
    return [call(ioctx, 'rbd_id.' + parent, 'rbd', 'get_id', b''),
            call(ioctx, header, 'rbd', 'get_object_prefix', b''),
            call(ioctx, header, 'rbd', 'get_size', u64(snap_id)),
            call(ioctx, header, 'rbd', 'get_snapcontext', b''),
            call(ioctx, header, 'rbd', 'snapshot_get', u64(snap_id)),
            call(ioctx, header, 'rbd', 'children_list', u64(snap_id)),
            call(ioctx, header, 'rbd', 'op_features_get', b'')]

def view(image):
    stat = image.stat()
    result = {'image_id': text(image.id()),
              # image_info_t's fixed parent_name array reaches Python as bytes.
              'stat': {k: text(stat[k]) for k in ('size', 'obj_size', 'num_objs', 'order', 'block_name_prefix', 'parent_pool', 'parent_name')},
              'features': image.features(), 'op_features': image.op_features(), 'flags': image.flags(),
              'snapshots': [{'id': s['id'], 'name': text(s['name']), 'size': s['size'], 'namespace': s['namespace']} for s in image.list_snaps()]}
    try:
        spec = image.get_parent_image_spec()
        result['parent'] = {'pool_id': spec['pool_id'], 'pool_name': text(spec['pool_name']), 'pool_namespace': text(spec['pool_namespace']),
                            'image_id': text(spec['image_id']), 'image_name': text(spec['image_name']), 'trash': bool(spec['trash']),
                            'snap_id': spec['snap_id'], 'snap_name': text(spec['snap_name']), 'snap_namespace_type': spec['snap_namespace_type']}
    except rbd.ImageNotFound:
        result['parent'] = None
    try:
        result['overlap'] = image.overlap()
    except rbd.ImageNotFound:
        result['overlap'] = None
    return result

def object_views(ioctx, prefix, count, reads):
    objects, blobs = [], {label: bytearray() for label, _ in reads}
    try:
        for index in range(count):
            oid = '%s.%016x' % (prefix, index)
            entry = {'index': index, 'name': oid}
            for label, snap in reads:
                ioctx.set_read(snap)
                blob = blobs[label]
                try:
                    length, _ = ioctx.stat(oid)
                    data = ioctx.read(oid, length, 0) if length else b''
                except rados.ObjectNotFound:
                    entry[label] = {'exists': False, 'errno': 2, 'size': 0, 'offset': len(blob), 'sha256': ''}
                    continue
                if len(data) != length:
                    raise ValueError('native object read is shorter than its stat')
                entry[label] = {'exists': True, 'errno': 0, 'size': length, 'offset': len(blob), 'sha256': hashlib.sha256(data).hexdigest()}
                blob += data
            objects.append(entry)
    finally:
        ioctx.set_read(rados.LIBRADOS_SNAP_HEAD)
    return objects, {label: bytes(blob) for label, blob in blobs.items()}

def snap_id_of(snapshots, name):
    ids = [s['id'] for s in snapshots if s['name'] == name]
    return ids[0] if ids else None

def observe(ioctx, out):
    blobs = {}
    with rbd.Image(ioctx, clone, read_only=True) as image:
        out['clone_view'] = view(image)
        head = image.read(0, out['clone_view']['stat']['size'])
    clone_id = out['clone_view']['image_id']
    snap_id = snap_id_of(out['clone_view']['snapshots'], csnap)
    if snap_id is not None:
        with rbd.Image(ioctx, clone, snapshot=csnap, read_only=True) as image:
            out['clone_snapshot_view'] = view(image)
            blobs['clone_snap'] = publish(PREFIX + 'clone-snap.bin', image.read(0, out['clone_snapshot_view']['stat']['size']))
    with rbd.Image(ioctx, parent, read_only=True) as image:
        out['parent_view'] = view(image)
        blobs['parent_head'] = publish(PREFIX + 'parent-head.bin', image.read(0, out['parent_view']['stat']['size']))
    with rbd.Image(ioctx, parent, snapshot=psnap, read_only=True) as image:
        out['parent_snapshot_view'] = view(image)
        blobs['parent_snap'] = publish(PREFIX + 'parent-snap.bin', image.read(0, out['parent_snapshot_view']['stat']['size']))
        out['children'] = [{'pool': text(c['pool']), 'pool_namespace': text(c['pool_namespace']), 'image': text(c['image']), 'id': text(c['id']),
                            'trash': bool(c['trash'])} for c in image.list_children2()]
    parent_snap_id = snap_id_of(out['parent_view']['snapshots'], psnap)
    if parent_snap_id is None:
        raise ValueError('owned parent snapshot is missing')
    out['clone_calls'] = clone_calls(ioctx, clone_id)
    if snap_id is not None:
        out['clone_snapshot_calls'] = clone_snapshot_calls(ioctx, clone_id, snap_id)
    out['parent_calls'] = parent_calls(ioctx, out['parent_view']['image_id'], parent_snap_id)
    reads = [('head', rados.LIBRADOS_SNAP_HEAD)] + ([('snap', snap_id)] if snap_id is not None else [])
    stat = out['clone_view']['stat']
    out['clone_objects'], views = object_views(ioctx, stat['block_name_prefix'], stat['num_objs'], reads)
    blobs['clone_head'] = publish(PREFIX + 'clone-head.bin', head)
    blobs['clone_objects_head'] = publish(PREFIX + 'clone-objects-head.bin', views['head'])
    if snap_id is not None:
        blobs['clone_objects_snap'] = publish(PREFIX + 'clone-objects-snap.bin', views['snap'])
    stat = out['parent_view']['stat']
    out['parent_objects'], views = object_views(ioctx, stat['block_name_prefix'], stat['num_objs'], [('snap', parent_snap_id)])
    blobs['parent_objects_snap'] = publish(PREFIX + 'parent-objects-snap.bin', views['snap'])
    out['blobs'] = blobs

def write(image, phase, extent):
    data = pattern(phase, extent['offset'], extent['length'])
    started = time.monotonic_ns()
    written = image.write(data, extent['offset'])
    elapsed = time.monotonic_ns() - started
    if written != len(data):
        raise ValueError('native RBD write was short')
    return {'phase': phase, 'offset': extent['offset'], 'length': extent['length'], 'written': written, 'sha256': hashlib.sha256(data).hexdigest(), 'elapsed_ns': elapsed}

def traced(label, run):
    # A separate client logs its Messenger traffic (debug_ms 1) and librbd
    # (debug_rbd 20) to a private file; only request ("-->") and reply ("<==")
    # lines of data objects are kept, cut to the message print, and librbd's
    # copy-up extent maps from the method name on.
    path = '/tmp/ceph-msgr-rbd-clone-%s-%s.log' % (token, label)
    if os.path.exists(path):
        os.remove(path)
    phase('traced-client-create')
    traced_cluster = rados.Rados(conffile=CONF, rados_id=identity[len('client.'):], conf=dict(BASE, log_file=path, log_to_file='true', debug_ms='1', debug_rbd='20'))
    phase('traced-client-connect')
    traced_cluster.connect()
    try:
        phase('traced-ioctx-open')
        traced_ioctx = traced_cluster.open_ioctx(pool)
        try:
            result = run(traced_ioctx)
        finally:
            phase('traced-ioctx-close')
            traced_ioctx.close()
    finally:
        phase('traced-client-shutdown')
        traced_cluster.shutdown()
    phase('trace-extract')
    lines, copyups = [], []
    with open(path, errors='replace') as f:
        for line in f:
            marker = line.find('librbd::io::CopyupRequest: ')
            start = line.find('convert_copyup_extent_map: rbd_data.', marker) if marker >= 0 else -1
            if start >= 0:
                message = line[start:].rstrip('\n')
                if len(message) > TRACE_WIDTH or len(copyups) >= COPYUP_LIMIT:
                    raise ValueError('native copy-up trace exceeds its bound')
                copyups.append({'message': message})
                continue
            start = line.find('osd_op')
            if start < 0 or 'rbd_data.' not in line[start:]:
                continue
            direction = 'send' if ' --> ' in line[:start] else 'receive' if '<== ' in line[:start] else None
            if direction is None:
                continue
            message = line[start:].rstrip('\n')
            for cut in (' -- 0x', ' ==== '):
                end = message.find(cut)
                if end >= 0:
                    message = message[:end]
            if len(message) > TRACE_WIDTH or len(lines) >= TRACE_LIMIT:
                raise ValueError('native data-object trace exceeds its bound')
            lines.append({'direction': direction, 'message': message})
    os.remove(path)
    return result, lines, copyups

phase('client-create')
cluster = rados.Rados(conffile=CONF, rados_id=identity[len('client.'):], conf=BASE)
phase('client-connect')
cluster.connect()
out = {'action': action, 'token': token, 'request_id': int(request_id), 'pool': pool, 'parent': parent, 'clone': clone, 'native_global_id': cluster.get_instance_id()}
try:
    ioctx = cluster.open_ioctx(pool)
    try:
        out['pool_id'] = ioctx.get_pool_id()
        if action == 'setup':
            # The clone acceptance runs right after the base acceptance.
            listed = sorted(text(i) for i in rbd.RBD().list(ioctx))
            if listed != [plan['base_image']]:
                raise ValueError('owned RBD pool holds an unplanned image')
            rbd.RBD().create(ioctx, parent, plan['size'], order=plan['order'], old_format=False, features=plan['features'])
            writes = []
            with rbd.Image(ioctx, parent) as image:
                writes += [write(image, 'parent-pre', e) for e in plan['parent_pre_snapshot_writes']]
                image.flush()
                image.create_snap(psnap)
                writes += [write(image, 'parent-post', e) for e in plan['parent_post_snapshot_writes']]
                image.flush()
            rbd.RBD().clone(ioctx, parent, psnap, ioctx, clone, features=plan['features'], order=plan['order'], clone_format=plan['clone_format'])
            out['writes'] = writes
        elif action == 'write':
            def run(traced_ioctx):
                with rbd.Image(traced_ioctx, clone) as image:
                    writes = [write(image, 'native', e) for e in plan['native_writes']]
                    image.flush()
                return writes
            out['writes'], out['trace'], out['copyup_trace'] = traced('write', run)
        elif action == 'snapshot':
            with rbd.Image(ioctx, clone) as image:
                image.create_snap(csnap)
        elif action == 'flatten':
            def run(traced_ioctx):
                started = time.monotonic_ns()
                phase('flatten-image-open')
                with rbd.Image(traced_ioctx, clone) as image:
                    phase('flatten-call')
                    image.flatten()
                    phase('flatten-returned')
                phase('flatten-image-closed')
                return time.monotonic_ns() - started
            out['flatten_ns'], out['trace'], out['copyup_trace'] = traced('flatten', run)
        phase('observe')
        observe(ioctx, out)
    finally:
        phase('ioctx-close')
        ioctx.close()
finally:
    phase('client-shutdown')
    cluster.shutdown()
phase('complete')
print(json.dumps(out, sort_keys=True))
