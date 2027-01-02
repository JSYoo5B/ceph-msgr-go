import hashlib, json, os, struct, sys, time
import rados, rbd
identity, action, token, request_id, plan_json, ids_json = sys.argv[1:7]
plan, known = json.loads(plan_json), json.loads(ids_json)
ACTIONS = ('setup', 'watched', 'group-snapshot', 'prepare', 'execute', 'commit', 'abort-prepare', 'abort-watched', 'abort', 'cleanup')
short = '-' + token[:8]
if (len(token) != 32 or any(c not in '0123456789abcdef' for c in token) or identity != 'client.rbd-base-native-' + token
        or plan.get('pool') != 'ceph-msgr-rbd-' + token or plan.get('second_pool') != 'ceph-msgr-rbd2-' + token
        or plan.get('base_image') != 'ceph-msgr-image-' + token or plan.get('group') != 'ceph-msgr-mgroup-' + token
        or plan.get('group_snapshot') != 'ceph-msgr-mgsnap' + short or plan.get('snapshot') != 'ceph-msgr-msnap' + short
        or plan.get('source') != 'ceph-msgr-msrc-' + token or plan.get('destination') != 'ceph-msgr-mdst-' + token
        or plan.get('abort_source') != 'ceph-msgr-masrc-' + token or plan.get('abort_destination') != 'ceph-msgr-madst-' + token
        or plan.get('list_page') != 16 or action not in ACTIONS or not request_id.isdecimal()
        or any(k not in ('s', 'd', 'a', 'b') or not isinstance(v, str) or not v or len(v) > 64 for k, v in known.items())):
    raise ValueError('native RBD migration driver scope is not owned')
OUT = '/out'
pool, second = plan['pool'], plan['second_pool']
IMAGES = {'s': (plan['source'], pool), 'd': (plan['destination'], second), 'a': (plan['abort_source'], pool), 'b': (plan['abort_destination'], second)}
CEPH_NOSNAP = 0xfffffffffffffffe
# group_image_list input: an empty cls::rbd::GroupImageSpec (ENCODE_START(1,
# 1), empty image ID, pool -1) and the page size.
GROUP_START = b'\x01\x01' + struct.pack('<I', 12) + struct.pack('<Iq', 0, -1)


def pattern(key, phase, offset, length):
    data, counter = bytearray(), 0
    while len(data) < length:
        data += hashlib.sha256(('ceph-msgr-rbd-migration:%s:%s:%s:%d:%d' % (token, key, phase, offset, counter)).encode()).digest()
        counter += 1
    return bytes(data[:length])


def write(image, key, phase, extent):
    data = pattern(key, phase, extent['offset'], extent['length'])
    written = image.write(data, extent['offset'])
    if written != len(data):
        raise ValueError('native RBD write was short')
    return {'image': key, 'phase': phase, 'offset': extent['offset'], 'length': extent['length'], 'written': written, 'sha256': hashlib.sha256(data).hexdigest()}

TRASH_SOURCES = ('USER', 'MIRRORING', 'MIGRATION', 'REMOVING', 'USER_PARENT')

def trash_records(ioctx):
    # The rbd_trash omap: an id_<image id> key per entry, its value a
    # cls::rbd::TrashImageSpec (ENCODE_START, the u8 source, the name). The
    # binding's trash_list iterator names only the USER and MIRRORING sources
    # and fails on a MIGRATION entry (pybind/rbd/rbd.pyx TrashIterator).
    with rados.ReadOpCtx() as op:
        values, _ = ioctx.get_omap_vals(op, '', 'id_', 64)
        try:
            ioctx.operate_read_op(op, 'rbd_trash')
        except rados.ObjectNotFound:
            return []
        records = []
        for key, value in values:
            source, n = value[6], struct.unpack_from('<I', value, 7)[0]
            records.append((key[len('id_'):], text(value[11:11 + n]), TRASH_SOURCES[source] if source < len(TRASH_SOURCES) else str(source)))
    return records

def trash_entries(ioctx):
    return sorted('%s/%s/%s' % r for r in trash_records(ioctx))

def listed(out):
    out['images_listed'] = sorted('%s/%s' % (p, text(i)) for p in (pool, second) for i in rbd.RBD().list(ioctxs[p]))
    out['groups_listed'] = sorted(text(g) for p in (pool, second) for g in rbd.RBD().group_list(ioctxs[p]))
    out['trash_listed'] = sorted('%s/%s' % (p, e) for p in (pool, second) for e in trash_entries(ioctxs[p]))

def image_id(key):
    # The directory entry's ID, else the trash entry's, else the one an
    # earlier action reported.
    name, p = IMAGES[key]
    ioctx = ioctxs[p]
    entry = call(ioctx, 'rbd_directory', 'rbd', 'dir_get_id', lstr(name))
    if entry['code'] == 0:
        output = bytes.fromhex(entry['output_hex'])
        return text(output[4:4 + struct.unpack_from('<I', output, 0)[0]]), 'directory', entry
    for iid, trashed, _ in trash_records(ioctx):
        if trashed == name:
            return iid, 'trash', entry
    return known.get(key, ''), ('known' if key in known else ''), entry

def data_view(ioctx, key, label, snap, prefix, count):
    objects, blob = [], bytearray()
    ioctx.set_read(snap)
    try:
        for index in range(count):
            oid = '%s.%016x' % (prefix, index)
            try:
                length, _ = ioctx.stat(oid)
                data = ioctx.read(oid, length, 0) if length else b''
            except rados.ObjectNotFound:
                objects.append({'index': index, 'exists': False, 'errno': 2, 'size': 0, 'offset': len(blob), 'sha256': ''})
                continue
            if len(data) != length:
                raise ValueError('native object read is shorter than its stat')
            objects.append({'index': index, 'exists': True, 'errno': 0, 'size': length, 'offset': len(blob), 'sha256': hashlib.sha256(data).hexdigest()})
            blob += data
    finally:
        ioctx.set_read(rados.LIBRADOS_SNAP_HEAD)
    return {'label': label, 'snap_id': 0 if snap == rados.LIBRADOS_SNAP_HEAD else snap, 'objects': objects,
            'object_bytes': publish('rbd-migration-%s-%s-%s-objects.bin' % (action, key, label), bytes(blob))}

def snap_ids(entry):
    # get_snapcontext output: the u64 snap_seq, then the snapshot IDs.
    if entry['code'] != 0:
        return []
    output = bytes.fromhex(entry['output_hex'])
    count = struct.unpack_from('<I', output, 8)[0]
    return list(struct.unpack_from('<%dQ' % count, output, 12))

def observe_image(key):
    name, p = IMAGES[key]
    ioctx = ioctxs[p]
    view = {'key': key, 'name': name, 'pool': p, 'pool_id': ioctx.get_pool_id()}
    view['image_id'], view['id_source'], view['directory_call'] = image_id(key)
    view['trash'], view['status'], view['reads'] = None, None, None
    if not view['image_id']:
        return view
    iid = view['image_id']
    header = 'rbd_header.' + iid
    view['header_object'], view['header_errno'] = header, errno_of(ioctx, header)
    view['trash_call'] = call(ioctx, 'rbd_trash', 'rbd', 'trash_get', lstr(iid))
    try:
        t = rbd.RBD().trash_get(ioctx, iid)
        view['trash'] = {'id': text(t['id']), 'name': text(t['name']), 'source': text(t['source'])}
    except rbd.Error as error:
        view['trash_errno'] = error_number(error)
    view['calls'] = {}
    if view['header_errno'] == 0:
        view['calls'] = {'migration_get': call(ioctx, header, 'rbd', 'migration_get', b''),
                         'get_features': call(ioctx, header, 'rbd', 'get_features', struct.pack('<Q', CEPH_NOSNAP)),
                         'get_snapcontext': call(ioctx, header, 'rbd', 'get_snapcontext', b''),
                         'image_group_get': call(ioctx, header, 'rbd', 'image_group_get', b'')}
    if view['calls'].get('migration_get', {'code': -2})['code'] == 0:
        # librbd's migration status, only for an image with a migration
        # record: without one librbd logs its failed lookups as errors.
        try:
            info = rbd.RBD().migration_status(ioctx, name)
            view['status'] = {k: (text(v) if isinstance(v, (str, bytes)) else v) for k, v in info.items()}
        except rbd.Error as error:
            view['status_errno'] = error_number(error)
    snaps = snap_ids(view['calls'].get('get_snapcontext', {'code': -2}))
    view['snapshot_calls'] = [call(ioctx, header, 'rbd', 'snapshot_get', struct.pack('<Q', s)) for s in snaps]
    prefix, count = 'rbd_data.' + iid, plan['size'] >> plan['order']
    view['views'] = [data_view(ioctx, key, 'head', rados.LIBRADOS_SNAP_HEAD, prefix, count)] + [data_view(ioctx, key, 's%d' % s, s, prefix, count) for s in snaps]
    if view['directory_call']['code'] == 0:
        # What a native librbd reader of the image sees, head and snapshots.
        reads = {}
        try:
            with rbd.Image(ioctx, name, read_only=True) as image:
                reads['features'], reads['op_features'] = image.features(), image.op_features()
                reads['snapshots'] = [{'id': s['id'], 'name': text(s['name']), 'size': s['size'], 'namespace': s['namespace']} for s in image.list_snaps()]
                reads['head'] = publish('rbd-migration-%s-%s-head-image.bin' % (action, key), image.read(0, image.size()))
            reads['snapshot_images'] = []
            for s in reads['snapshots']:
                with rbd.Image(ioctx, name, read_only=True) as image:
                    image.set_snap_by_id(s['id'])
                    reads['snapshot_images'].append(publish('rbd-migration-%s-%s-s%d-image.bin' % (action, key, s['id']), image.read(0, image.size())))
            reads['errno'] = 0
        except rbd.Error as error:
            reads = {'errno': error_number(error)}
        view['reads'] = reads
    return view

def observe_group(out):
    ioctx = ioctxs[pool]
    with rbd.Group(ioctx, plan['group']) as group:
        gid = text(group.id())
        members = [{'name': text(m['name']), 'pool': m['pool'], 'state': m['state']} for m in group.list_images()]
        snaps = [text(s['name']) for s in group.list_snaps()]
    header = 'rbd_group_header.' + gid
    out['group'] = {'name': plan['group'], 'id': gid, 'header_object': header, 'members': members, 'snapshots': snaps,
                    'directory_call': call(ioctx, 'rbd_group_directory', 'rbd', 'dir_get_id', lstr(plan['group'])),
                    'image_list_call': call(ioctx, header, 'rbd', 'group_image_list', GROUP_START + struct.pack('<Q', plan['list_page']))}

def refuse(out, fn, *args):
    # One native call librbd must refuse; its errno, never retried.
    started = time.monotonic_ns()
    try:
        fn(*args)
        out['refusal'] = {'errno': 0}
    except rbd.Error as error:
        out['refusal'] = {'errno': error_number(error)}
    out['refusal']['elapsed_ns'] = time.monotonic_ns() - started

cluster = rados.Rados(conffile='/tmp/ceph-msgr-test/ceph.conf', rados_id=identity[len('client.'):],
                      conf={'key': NATIVE_KEY, 'client_mount_timeout': '30', 'rbd_cache': 'false', 'log_to_stderr': 'false', 'err_to_stderr': 'true'})
cluster.connect()
out = {'action': action, 'token': token, 'request_id': int(request_id), 'pool': pool, 'native_global_id': cluster.get_instance_id()}
ioctxs = {}
try:
    for p in (pool, second):
        ioctxs[p] = cluster.open_ioctx(p)
    out['pool_id'], out['second_pool_id'] = ioctxs[pool].get_pool_id(), ioctxs[second].get_pool_id()
    src_io, dst_io = ioctxs[pool], ioctxs[second]
    if action == 'setup':
        # The acceptance runs alone on its fixture: only the base image and
        # no group or trash entry may exist before it.
        listed(out)
        if out['images_listed'] != [pool + '/' + plan['base_image']] or out['groups_listed'] or out['trash_listed']:
            raise ValueError('owned RBD pools hold an unplanned image, group or trash entry')
        writes = []
        for key, extents in (('s', None), ('a', plan['abort_writes'])):
            name = IMAGES[key][0]
            rbd.RBD().create(src_io, name, plan['size'], order=plan['order'], old_format=False, features=plan['features'])
            with rbd.Image(src_io, name) as image:
                if key == 's':
                    writes += [write(image, key, 'pre', e) for e in plan['pre_snapshot_writes']]
                    image.flush()
                    image.create_snap(plan['snapshot'])
                    writes += [write(image, key, 'post', e) for e in plan['post_snapshot_writes']]
                else:
                    writes += [write(image, key, 'pre', e) for e in extents]
                image.flush()
        rbd.RBD().group_create(src_io, plan['group'])
        with rbd.Group(src_io, plan['group']) as group:
            group.add_image(src_io, plan['source'])
        out['writes'] = writes
    elif action == 'watched':
        refuse(out, rbd.RBD().migration_prepare, src_io, plan['source'], dst_io, plan['destination'])
    elif action == 'group-snapshot':
        with rbd.Group(src_io, plan['group']) as group:
            group.create_snap(plan['group_snapshot'])
        with rbd.Image(src_io, plan['source'], read_only=True) as image:
            out['source_snapshots_during'] = [{'id': s['id'], 'name': text(s['name']), 'size': s['size'], 'namespace': s['namespace']} for s in image.list_snaps()]
        refuse(out, rbd.RBD().migration_prepare, src_io, plan['source'], dst_io, plan['destination'])
        with rbd.Group(src_io, plan['group']) as group:
            group.remove_snap(plan['group_snapshot'])
    elif action == 'prepare':
        rbd.RBD().migration_prepare(src_io, plan['source'], dst_io, plan['destination'])
    elif action == 'execute':
        rbd.RBD().migration_execute(src_io, plan['source'])
    elif action == 'commit':
        rbd.RBD().migration_commit(src_io, plan['source'])
    elif action == 'abort-prepare':
        rbd.RBD().migration_prepare(src_io, plan['abort_source'], dst_io, plan['abort_destination'])
    elif action == 'abort-watched':
        refuse(out, rbd.RBD().migration_abort, src_io, plan['abort_source'])
    elif action == 'abort':
        rbd.RBD().migration_abort(src_io, plan['abort_source'])
    if action != 'cleanup':
        listed(out)
        observe_group(out)
        out['images'] = [observe_image(key) for key in ('s', 'd', 'a', 'b')]
    else:
        # Identities first, then each removal with its own native absence
        # read before the next one.
        with rbd.Group(src_io, plan['group']) as group:
            gid = text(group.id())
        removal = {'group_id': gid, 'group_header': 'rbd_group_header.' + gid, 'images': []}
        for key in ('d', 'a'):
            name, p = IMAGES[key]
            with rbd.Image(ioctxs[p], name, read_only=True) as image:
                removal['images'].append({'key': key, 'name': name, 'pool': p, 'image_id': text(image.id()), 'objects': plan['size'] >> plan['order']})
        with rbd.Group(src_io, plan['group']) as group:
            group.remove_image(dst_io, plan['destination'])
            removal['members_after'] = [{'name': text(m['name']), 'pool': m['pool'], 'state': m['state']} for m in group.list_images()]
        rbd.RBD().group_remove(src_io, plan['group'])
        removal['group_header_errno'] = errno_of(src_io, removal['group_header'])
        removal['directory_call'] = call(src_io, 'rbd_group_directory', 'rbd', 'dir_get_id', lstr(plan['group']))
        for image in removal['images']:
            io = ioctxs[image['pool']]
            with rbd.Image(io, image['name']) as opened:
                for s in list(opened.list_snaps()):
                    opened.remove_snap_by_id(s['id'])
            rbd.RBD().remove(io, image['name'])
            iid = image['image_id']
            image['header_errno'] = errno_of(io, 'rbd_header.' + iid)
            image['id_errno'] = errno_of(io, 'rbd_id.' + image['name'])
            image['object_map_errno'] = errno_of(io, 'rbd_object_map.' + iid)
            image['data_errno'] = [errno_of(io, 'rbd_data.%s.%016x' % (iid, i)) for i in range(image['objects'])]
        listed(out)
        out['removed'] = removal
finally:
    for io in ioctxs.values():
        io.close()
    cluster.shutdown()
print(json.dumps(out, sort_keys=True))
