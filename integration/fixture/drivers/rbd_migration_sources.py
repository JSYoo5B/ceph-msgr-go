import hashlib, json, os, struct, subprocess, sys
import rados, rbd
identity, action, token, request_id, plan_json, ids_json = sys.argv[1:7]
plan, known = json.loads(plan_json), json.loads(ids_json)
ACTIONS = ('setup', 'prepare-clone', 'execute-clone', 'commit-clone', 'prepare-flatten', 'execute-flatten', 'commit-flatten', 'prepare-mirror',
           'execute-mirror', 'commit-mirror', 'prepare-snapshot', 'prepare-mode', 'execute-mode', 'commit-mode', 'prepare-revert', 'write-revert',
           'execute-revert', 'abort-revert', 'cleanup')
KEYS = ('p', 'c', 'c2', 'f', 'f2', 'j', 'j2', 's', 's2', 'm', 'm2', 'r', 'r2')
short = '-' + token[:8]
if (len(token) != 32 or any(c not in '0123456789abcdef' for c in token) or identity != 'client.rbd-base-native-' + token
        or plan.get('pool') != 'ceph-msgr-rbd-' + token or plan.get('second_pool') != 'ceph-msgr-rbd2-' + token
        or plan.get('base_image') != 'ceph-msgr-image-' + token or plan.get('parent') != 'ceph-msgr-mpar-' + token
        or plan.get('parent_snapshot') != 'ceph-msgr-mpsnap' + short or plan.get('clone') != 'ceph-msgr-mcln-' + token
        or plan.get('clone_destination') != 'ceph-msgr-mclnd-' + token or plan.get('journaled') != 'ceph-msgr-mjnl-' + token
        or plan.get('journaled_destination') != 'ceph-msgr-mjnld-' + token or plan.get('flattened') != 'ceph-msgr-mflt-' + token
        or plan.get('flattened_destination') != 'ceph-msgr-mfltd-' + token or plan.get('snapshotted') != 'ceph-msgr-msnp-' + token
        or plan.get('snapshotted_destination') != 'ceph-msgr-msnpd-' + token or plan.get('moded') != 'ceph-msgr-mmod-' + token
        or plan.get('moded_destination') != 'ceph-msgr-mmodd-' + token or plan.get('reverted') != 'ceph-msgr-mrev-' + token
        or plan.get('reverted_destination') != 'ceph-msgr-mrevd-' + token or action not in ACTIONS or not request_id.isdecimal()
        or any(k not in KEYS or not isinstance(v, str) or not v or len(v) > 64 for k, v in known.items())):
    raise ValueError('native RBD migration-sources driver scope is not owned')
pool, second = plan['pool'], plan['second_pool']
IMAGES = {'p': (plan['parent'], pool), 'c': (plan['clone'], pool), 'c2': (plan['clone_destination'], second),
          'f': (plan['flattened'], pool), 'f2': (plan['flattened_destination'], second),
          'j': (plan['journaled'], pool), 'j2': (plan['journaled_destination'], second),
          's': (plan['snapshotted'], pool), 's2': (plan['snapshotted_destination'], second),
          'm': (plan['moded'], pool), 'm2': (plan['moded_destination'], second),
          'r': (plan['reverted'], pool), 'r2': (plan['reverted_destination'], second)}
MIRRORED = ('s', 's2', 'm', 'm2')
CEPH_NOSNAP = 0xfffffffffffffffe


def pattern(key, offset, length):
    data, counter = bytearray(), 0
    while len(data) < length:
        data += hashlib.sha256(('ceph-msgr-rbd-migration-sources:%s:%s:%d:%d' % (token, key, offset, counter)).encode()).digest()
        counter += 1
    return bytes(data[:length])


def write(image, key, extent):
    data = pattern(key, extent['offset'], extent['length'])
    if image.write(data, extent['offset']) != len(data):
        raise ValueError('native RBD write was short')
    return {'image': key, 'offset': extent['offset'], 'length': extent['length'], 'sha256': hashlib.sha256(data).hexdigest()}

def trash_id(ioctx, name):
    # The rbd_trash omap: an id_<image id> key per entry, its value a
    # cls::rbd::TrashImageSpec (ENCODE_START, the u8 source, the name).
    with rados.ReadOpCtx() as op:
        values, _ = ioctx.get_omap_vals(op, '', 'id_', 64)
        try:
            ioctx.operate_read_op(op, 'rbd_trash')
        except rados.ObjectNotFound:
            return ''
        for key, value in values:
            n = struct.unpack_from('<I', value, 7)[0]
            if text(value[11:11 + n]) == name:
                return text(key[len('id_'):])
    return ''

def snap_id(ioctx):
    with rbd.Image(ioctx, plan['parent'], read_only=True) as image:
        for s in image.list_snaps():
            if text(s['name']) == plan['parent_snapshot']:
                return s['id']
    return 0

def observe(key, parent_snap):
    name, p = IMAGES[key]
    ioctx = ioctxs[p]
    view = {'key': key, 'name': name, 'pool': p, 'pool_id': ioctx.get_pool_id(), 'calls': [], 'objects': [], 'native': {}}
    entry = call(ioctx, 'rbd_directory', 'rbd', 'dir_get_id', lstr(name))
    view['calls'].append(entry)
    iid, source = '', ''
    if entry['code'] == 0:
        output = bytes.fromhex(entry['output_hex'])
        iid, source = text(output[4:4 + struct.unpack_from('<I', output, 0)[0]]), 'directory'
    else:
        iid = trash_id(ioctx, name)
        source = 'trash' if iid else ''
        if not iid and key in known:
            iid, source = known[key], 'known'
    view['image_id'], view['id_source'] = iid, source
    if not iid:
        return view
    header = 'rbd_header.' + iid
    view['header_errno'] = errno_of(ioctx, header)
    if view['header_errno'] == 0:
        view['calls'] += [call(ioctx, header, 'rbd', 'migration_get', b''),
                          call(ioctx, header, 'rbd', 'get_features', struct.pack('<Q', CEPH_NOSNAP)),
                          call(ioctx, header, 'rbd', 'parent_get', b''),
                          call(ioctx, header, 'rbd', 'parent_overlap_get', struct.pack('<Q', CEPH_NOSNAP))]
        if key == 'p' and parent_snap:
            view['calls'].append(call(ioctx, header, 'rbd', 'children_list', struct.pack('<Q', parent_snap)))
    if key in ('j', 'j2'):
        view['calls'].append(call(ioctx, 'rbd_mirroring', 'rbd', 'mirror_image_get', lstr(iid)))
        view['calls'].append(call(ioctx, 'journal.' + iid, 'journal', 'client_list', lstr('') + struct.pack('<Q', 16)))
    if key in MIRRORED:
        view['calls'].append(call(ioctx, 'rbd_mirroring', 'rbd', 'mirror_image_get', lstr(iid)))
        if view['header_errno'] == 0:
            # get_snapcontext: the u64 sequence, then a u32 count of u64 IDs;
            # snapshot_get of each ID in ascending order.
            entry = call(ioctx, header, 'rbd', 'get_snapcontext', b'')
            view['calls'].append(entry)
            if entry['code'] == 0:
                output = bytes.fromhex(entry['output_hex'])
                count = struct.unpack_from('<I', output, 8)[0]
                for snap in sorted(struct.unpack_from('<%dQ' % count, output, 12)):
                    view['calls'].append(call(ioctx, header, 'rbd', 'snapshot_get', struct.pack('<Q', snap)))
    prefix = 'rbd_data.' + iid
    for index in range(plan['size'] >> plan['order']):
        oid = '%s.%016x' % (prefix, index)
        try:
            length, _ = ioctx.stat(oid)
            data = ioctx.read(oid, length, 0) if length else b''
            if len(data) != length:
                raise ValueError('migration object read differs from stat size')
            view['objects'].append({'index': index, 'errno': 0, 'size': length, 'sha256': hashlib.sha256(data).hexdigest()})
        except rados.ObjectNotFound:
            view['objects'].append({'index': index, 'errno': 2, 'size': 0, 'sha256': ''})
    if source != 'directory':
        return view
    n = view['native']
    try:
        with rbd.Image(ioctx, name, read_only=True) as image:
            n['features'] = image.features()
            n['head_sha256'] = hashlib.sha256(image.read(0, image.size())).hexdigest()
            try:
                spec = image.get_parent_image_spec()
                n['parent'] = {'pool': text(spec['pool_name']), 'image_id': text(spec['image_id']), 'snap_id': spec['snap_id']}
            except rbd.ImageNotFound:
                n['parent'] = None
            if key == 'p':
                n['children'] = sorted('%s/%s' % (text(c['pool']), text(c['id'])) for c in image.list_children2())
            if key in ('j', 'j2') + MIRRORED:
                info = image.mirror_image_get_info()
                n['mirror'] = {'state': info['state'], 'global_id': text(info['global_id']), 'primary': bool(info['primary'])}
                if info['state'] == rbd.RBD_MIRROR_IMAGE_ENABLED:
                    n['mirror']['mode'] = image.mirror_image_get_mode()
            if key in MIRRORED:
                n['snaps'] = [{'id': s['id'], 'name': text(s['name']), 'namespace': s['namespace']} for s in image.list_snaps()]
        n['errno'] = 0
    except rbd.Error as error:
        n.clear()
        n['errno'] = error_number(error)
    return view

cluster = rados.Rados(conffile='/tmp/ceph-msgr-test/ceph.conf', rados_id=identity[len('client.'):],
                      conf={'key': NATIVE_KEY, 'client_mount_timeout': '30', 'rbd_cache': 'false', 'log_to_stderr': 'false', 'err_to_stderr': 'true', 'rbd_default_clone_format': '2'})
cluster.connect()
out = {'action': action, 'token': token, 'request_id': int(request_id), 'pool': pool, 'native_global_id': cluster.get_instance_id()}
ioctxs = {}
try:
    for p in (pool, second):
        ioctxs[p] = cluster.open_ioctx(p)
    out['pool_id'], out['second_pool_id'] = ioctxs[pool].get_pool_id(), ioctxs[second].get_pool_id()
    src_io, dst_io = ioctxs[pool], ioctxs[second]
    if action == 'setup':
        if sorted(text(i) for i in rbd.RBD().list(src_io)) != [plan['base_image']] or rbd.RBD().list(dst_io):
            raise ValueError('owned RBD pools hold an unplanned image')
        writes = []
        rbd.RBD().create(src_io, plan['parent'], plan['size'], order=plan['order'], old_format=False, features=plan['features'])
        with rbd.Image(src_io, plan['parent']) as image:
            writes += [write(image, 'p', e) for e in plan['parent_writes']]
            image.flush()
            image.create_snap(plan['parent_snapshot'])
        for key, name in (('c', 'clone'), ('f', 'flattened')):
            rbd.RBD().clone(src_io, plan['parent'], plan['parent_snapshot'], src_io, plan[name], features=plan['features'], order=plan['order'], clone_format=2)
            with rbd.Image(src_io, plan[name]) as image:
                writes += [write(image, key, e) for e in plan[{'c': 'clone_writes', 'f': 'flatten_writes'}[key]]]
                image.flush()
        for io in (src_io, dst_io):
            rbd.RBD().mirror_mode_set(io, rbd.RBD_MIRROR_MODE_IMAGE)
        rbd.RBD().create(src_io, plan['journaled'], plan['size'], order=plan['order'], old_format=False, features=plan['journal_features'])
        with rbd.Image(src_io, plan['journaled']) as image:
            writes += [write(image, 'j', e) for e in plan['journal_writes']]
            image.flush()
            image.mirror_image_enable(rbd.RBD_MIRROR_IMAGE_MODE_JOURNAL)
        rbd.RBD().create(src_io, plan['snapshotted'], plan['size'], order=plan['order'], old_format=False, features=plan['snapshot_features'])
        with rbd.Image(src_io, plan['snapshotted']) as image:
            writes += [write(image, 's', e) for e in plan['snapshot_writes']]
            image.flush()
            image.mirror_image_enable(rbd.RBD_MIRROR_IMAGE_MODE_SNAPSHOT)
        rbd.RBD().create(src_io, plan['moded'], plan['size'], order=plan['order'], old_format=False, features=plan['snapshot_features'])
        with rbd.Image(src_io, plan['moded']) as image:
            writes += [write(image, 'm', e) for e in plan['mode_writes']]
            image.flush()
        rbd.RBD().create(src_io, plan['reverted'], plan['size'], order=plan['order'], old_format=False, features=plan['snapshot_features'])
        with rbd.Image(src_io, plan['reverted']) as image:
            writes += [write(image, 'r', e) for e in plan['revert_writes']]
            image.flush()
        out['writes'] = writes
    elif action != 'cleanup':
        step, kind = action.split('-')
        source, dest = {'clone': ('clone', 'clone_destination'), 'flatten': ('flattened', 'flattened_destination'),
                        'mirror': ('journaled', 'journaled_destination'), 'snapshot': ('snapshotted', 'snapshotted_destination'),
                        'mode': ('moded', 'moded_destination'), 'revert': ('reverted', 'reverted_destination')}[kind]
        if step == 'prepare' and kind == 'mode':
            # The destination's mirror image mode is an image option of the
            # rbd CLI only.
            done = subprocess.run(['rbd', '--conf', '/tmp/ceph-msgr-test/ceph.conf', '--id', identity[len('client.'):], '--keyring', native_keyring_file(identity),
                                   '--rbd_default_clone_format=2', '--log_to_stderr=false', '--err_to_stderr=true', 'migration', 'prepare', '--mirror-image-mode',
                                   'snapshot', '%s/%s' % (pool, plan[source]), '%s/%s' % (second, plan[dest])], stdin=subprocess.DEVNULL, capture_output=True, timeout=60)
            if done.returncode != 0 or len(done.stderr) > 4096:
                raise ValueError('rbd migration prepare --mirror-image-mode snapshot failed: %r' % done.stderr[-2000:])
            if done.stderr:
                sys.stderr.write(text(done.stderr))
        elif step == 'prepare' and kind == 'snapshot':
            # The refusal is the observation: its errno, 0 if admitted.
            try:
                rbd.RBD().migration_prepare(src_io, plan[source], dst_io, plan[dest])
                out['refusal_errno'] = 0
            except rbd.Error as error:
                out['refusal_errno'] = error_number(error)
        elif step == 'prepare':
            rbd.RBD().migration_prepare(src_io, plan[source], dst_io, plan[dest], flatten=(kind == 'flatten'))
        elif step == 'write':
            # The prepared destination is written through librbd, which
            # copies up the source's object first.
            with rbd.Image(dst_io, plan[dest]) as image:
                out['writes'] = [write(image, 'r2', e) for e in plan['revert_destination_writes']]
                image.flush()
        elif step == 'execute':
            rbd.RBD().migration_execute(src_io, plan[source])
        elif step == 'abort':
            rbd.RBD().migration_abort(src_io, plan[source])
        else:
            rbd.RBD().migration_commit(src_io, plan[source])
    if action != 'cleanup':
        parent_snap = snap_id(src_io)
        out['parent_snap_id'] = parent_snap
        out['images'] = [observe(key, parent_snap) for key in KEYS]
    else:
        removed = []
        for key in ('j2', 'c2', 'f2', 'm2', 's', 'r'):
            name, p = IMAGES[key]
            io = ioctxs[p]
            with rbd.Image(io, name) as image:
                iid = text(image.id())
                if key in ('m2', 's'):
                    # Its primary mirror snapshot goes with its mirroring.
                    image.mirror_image_disable(False)
            rbd.RBD().remove(io, name)
            removed.append({'key': key, 'image_id': iid, 'header_errno': errno_of(io, 'rbd_header.' + iid), 'id_errno': errno_of(io, 'rbd_id.' + name)})
        with rbd.Image(src_io, plan['parent']) as image:
            iid = text(image.id())
            image.remove_snap(plan['parent_snapshot'])
        rbd.RBD().remove(src_io, plan['parent'])
        removed.append({'key': 'p', 'image_id': iid, 'header_errno': errno_of(src_io, 'rbd_header.' + iid), 'id_errno': errno_of(src_io, 'rbd_id.' + plan['parent'])})
        for io in (src_io, dst_io):
            rbd.RBD().mirror_mode_set(io, rbd.RBD_MIRROR_MODE_DISABLED)
        out['removed'] = removed
        out['mirror_modes'] = [rbd.RBD().mirror_mode_get(io) for io in (src_io, dst_io)]
        out['images_listed'] = sorted('%s/%s' % (p, text(i)) for p in (pool, second) for i in rbd.RBD().list(ioctxs[p]))
finally:
    for io in ioctxs.values():
        io.close()
    cluster.shutdown()
print(json.dumps(out, sort_keys=True))
