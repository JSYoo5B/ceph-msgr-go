import hashlib, json, os, struct, sys, threading, time
import rados, rbd
identity, action, token, request_id, plan_json = sys.argv[1:6]
plan = json.loads(plan_json)
ACTIONS = ('setup', 'modify', 'refused', 'accepted', 'timed-out', 'retried', 'over-limit', 'lock-refused', 'complete-refused', 'rollback', 'cleanup')
short = '-' + token[:8]
if (len(token) != 32 or any(c not in '0123456789abcdef' for c in token) or identity != 'client.rbd-base-native-' + token
        or plan.get('pool') != 'ceph-msgr-rbd-' + token or plan.get('second_pool') != 'ceph-msgr-rbd2-' + token
        or plan.get('base_image') != 'ceph-msgr-image-' + token or plan.get('group') != 'ceph-msgr-group-' + token
        or plan.get('group_snapshot') != 'ceph-msgr-gsnap' + short or plan.get('refused_snapshot') != 'ceph-msgr-gsnap-refused' + short
        or plan.get('second_snapshot') != 'ceph-msgr-gsnap-second' + short
        or plan.get('timed_out_snapshot') != 'ceph-msgr-gsnap-timedout' + short
        or plan.get('retried_snapshot') != 'ceph-msgr-gsnap-retried' + short
        or plan.get('over_limit_snapshot') != 'ceph-msgr-gsnap-overlimit' + short
        or plan.get('lock_refused_snapshot') != 'ceph-msgr-gsnap-lockrefused' + short
        or plan.get('complete_refused_snapshot') != 'ceph-msgr-gsnap-completerefused' + short
        or plan.get('quiesce_attempts') != 2
        or [i.get('key') for i in plan.get('images', [])] != ['a', 'b']
        or [i.get('name') for i in plan['images']] != ['ceph-msgr-gimage-a-' + token, 'ceph-msgr-gimage-b-' + token]
        or [i.get('pool') for i in plan['images']] != [plan['pool'], plan['second_pool']]
        or plan.get('list_page') != 1 or plan.get('poll_page') != 16 or action not in ACTIONS or not request_id.isdecimal()):
    raise ValueError('native RBD group driver scope is not owned')
OUT = '/out'
pool, group_name, page, poll_page = plan['pool'], plan['group'], plan['list_page'], plan['poll_page']
CREATED = {'refused': plan['refused_snapshot'], 'accepted': plan['second_snapshot'], 'timed-out': plan['timed_out_snapshot'],
           'retried': plan['retried_snapshot'], 'over-limit': plan['over_limit_snapshot'], 'lock-refused': plan['lock_refused_snapshot'],
           'complete-refused': plan['complete_refused_snapshot']}
# The creations that retry a timed-out quiesce with the plan's attempt count.
RETRYING = ('timed-out', 'retried')
# group_snap_list input: cls::rbd::GroupSnapshot (ENCODE_START(1, 1), empty id
# and name, state INCOMPLETE, no member snapshots) and the page size.
START = b'\x01\x01' + struct.pack('<I', 13) + struct.pack('<IIBI', 0, 0, 0, 0)
# cls_lock_get_info_op: ENCODE_START(1, 1) and the lock name.
LOCK_INFO = b'\x01\x01' + struct.pack('<I', 12) + struct.pack('<I', 8) + b'rbd_lock'


def pattern(key, phase, offset, length):
    data, counter = bytearray(), 0
    while len(data) < length:
        data += hashlib.sha256(('ceph-msgr-rbd-group:%s:%s:%s:%d:%d' % (token, key, phase, offset, counter)).encode()).digest()
        counter += 1
    return bytes(data[:length])


def group_records(output):
    # The (id, name, state) of each GroupSnapshot in a group_snap_list output.
    count, pos, records = struct.unpack_from('<I', output, 0)[0], 4, []
    for _ in range(count):
        version, compat, length = struct.unpack_from('<BBI', output, pos)
        body, pos = output[pos + 6:pos + 6 + length], pos + 6 + length
        n = struct.unpack_from('<I', body, 0)[0]
        snap_id, p = body[4:4 + n].decode(), 4 + n
        n = struct.unpack_from('<I', body, p)[0]
        name, p = body[p + 4:p + 4 + n].decode(), p + 4 + n
        records.append({'id': snap_id, 'name': name, 'state': body[p]})
    if pos != len(output):
        raise ValueError('group_snap_list output has trailing bytes')
    return records

def group_snap(s):
    return {'id': text(s['id']), 'name': text(s['name']), 'state': s['state'], 'namespace_type': s['namespace_type'],
            'image_snap_name': text(s['image_snap_name']),
            'image_snaps': [{'pool_id': i['pool_id'], 'snap_id': i['snap_id'], 'image_name': text(i['image_name'])} for i in s['image_snaps']]}

def members_of(group):
    return [{'name': text(m['name']), 'pool': m['pool'], 'state': m['state']} for m in group.list_images()]

def data_view(ioctx, key, label, snap, image_bytes, prefix, count):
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
            'image': publish('rbd-group-%s-%s-%s-image.bin' % (action, key, label), image_bytes),
            'object_bytes': publish('rbd-group-%s-%s-%s-objects.bin' % (action, key, label), bytes(blob))}

def observe_group(out):
    ioctx = ioctxs[pool]
    with rbd.Group(ioctx, group_name) as group:
        group_id = text(group.id())
        members = members_of(group)
        snaps = [group_snap(s) for s in group.list_snaps()]
        infos = [group_snap(group.get_snap_info(s['name'])) for s in snaps]
    header = 'rbd_group_header.' + group_id
    # Page by page from the empty start record: each next page starts after
    # the previous page's only record, until an empty page.
    calls, start = [], START
    while len(calls) < 8:
        entry = call(ioctx, header, 'rbd', 'group_snap_list', start + struct.pack('<Q', page))
        calls.append(entry)
        output = bytes.fromhex(entry['output_hex'])
        if entry['code'] != 0 or len(output) <= 4 or struct.unpack('<I', output[:4])[0] != 1:
            break
        start = output[4:]
    out['group'] = {'name': group_name, 'id': group_id, 'header_object': header, 'members': members, 'snapshots': snaps, 'snapshot_infos': infos,
                    'directory_call': call(ioctx, 'rbd_group_directory', 'rbd', 'dir_get_id', struct.pack('<I', len(group_name)) + group_name.encode()),
                    'list_calls': calls}

def observe_image(entry):
    ioctx, name = ioctxs[entry['pool']], entry['name']
    view = {'key': entry['key'], 'name': name, 'pool': entry['pool'], 'pool_id': ioctx.get_pool_id()}
    with rbd.Image(ioctx, name, read_only=True) as image:
        stat = image.stat()
        view['image_id'] = text(image.id())
        view['stat'] = {k: text(stat[k]) for k in ('size', 'obj_size', 'num_objs', 'order', 'block_name_prefix', 'parent_pool', 'parent_name')}
        view['features'], view['op_features'] = image.features(), image.op_features()
        snaps = []
        for s in image.list_snaps():
            snap = {'id': s['id'], 'name': text(s['name']), 'size': s['size'], 'namespace': s['namespace']}
            if s['namespace'] == rbd.RBD_SNAP_NAMESPACE_TYPE_GROUP:
                g = image.snap_get_group_namespace(s['id'])
                snap['group'] = {'pool': g['pool'], 'name': text(g['name']), 'snap_name': text(g['snap_name'])}
            snaps.append(snap)
        view['snapshots'] = snaps
        head = image.read(0, stat['size'])
    header = 'rbd_header.' + view['image_id']
    view['header_object'], view['id_object'] = header, 'rbd_id.' + name
    view['snapshot_calls'] = [call(ioctx, header, 'rbd', 'snapshot_get', struct.pack('<Q', s['id'])) for s in snaps]
    view['snapcontext_call'] = call(ioctx, header, 'rbd', 'get_snapcontext', b'')
    view['lock_call'] = call(ioctx, header, 'lock', 'get_info', LOCK_INFO)
    prefix, count = stat['block_name_prefix'], stat['num_objs']
    views = [data_view(ioctx, entry['key'], 'head', rados.LIBRADOS_SNAP_HEAD, head, prefix, count)]
    for s in snaps:
        with rbd.Image(ioctx, name, read_only=True) as image:
            image.set_snap_by_id(s['id'])
            data = image.read(0, image.size())
        views.append(data_view(ioctx, entry['key'], 's%d' % s['id'], s['id'], data, prefix, count))
    view['views'] = views
    return view

def write(image, key, phase, extent):
    data = pattern(key, phase, extent['offset'], extent['length'])
    written = image.write(data, extent['offset'])
    if written != len(data):
        raise ValueError('native RBD write was short')
    return {'image': key, 'phase': phase, 'offset': extent['offset'], 'length': extent['length'], 'written': written, 'sha256': hashlib.sha256(data).hexdigest()}

def listed(out):
    out['images_listed'] = sorted('%s/%s' % (p, text(i)) for p in (pool, plan['second_pool']) for i in rbd.RBD().list(ioctxs[p]))
    out['groups_listed'] = sorted(text(g) for p in (pool, plan['second_pool']) for g in rbd.RBD().group_list(ioctxs[p]))

def create_under_quiesce(out):
    # Snapshot creation on a second thread; this thread reads and publishes.
    name, ioctx = CREATED[action], ioctxs[pool]
    with rbd.Group(ioctx, group_name) as group:
        group_id = text(group.id())
    header = 'rbd_group_header.' + group_id
    image_ids = {}
    for entry in plan['images']:
        with rbd.Image(ioctxs[entry['pool']], entry['name'], read_only=True) as image:
            image_ids[entry['key']] = text(image.id())
    creation = {'snapshot': name, 'group_id': group_id, 'image_ids': image_ids, 'phases': []}
    headers = {entry['key']: (ioctxs[entry['pool']], 'rbd_header.' + image_ids[entry['key']]) for entry in plan['images']}
    if action in RETRYING:
        cluster.conf_set('rbd_quiesce_notification_attempts', str(plan['quiesce_attempts']))
    creation['quiesce_attempts'] = int(cluster.conf_get('rbd_quiesce_notification_attempts'))
    limited = plan['images'][0]
    if action == 'over-limit':
        # cls_rbd's snapshot_add refuses a snapshot once the image holds
        # snap_limit snapshots: member a's next snapshot gets EDQUOT.
        with rbd.Image(ioctxs[limited['pool']], limited['name']) as image:
            count = len(list(image.list_snaps()))
            image.set_snap_limit(count)
            limit = image.get_snap_limit()
        creation['snap_limit'] = {'image': limited['key'], 'snapshots': count, 'limit': limit,
                                  'set_call': call(*headers[limited['key']], 'rbd', 'snapshot_get_limit', b'')}
    def snapshot_ids(key):
        # get_snapcontext output: the u64 snap_seq and the snapshot IDs.
        entry = call(*headers[key], 'rbd', 'get_snapcontext', b'')
        if entry['code'] != 0:
            raise ValueError('native get_snapcontext failed')
        output = bytes.fromhex(entry['output_hex'])
        count = struct.unpack_from('<I', output, 8)[0]
        return list(struct.unpack_from('<%dQ' % count, output, 12))
    member_before = len(snapshot_ids('b'))
    members_before = {key: len(snapshot_ids(key)) for key in headers}
    result = {}
    creator_ioctx = cluster.open_ioctx(pool)
    def create():
        started = time.monotonic_ns()
        try:
            with rbd.Group(creator_ioctx, group_name) as group:
                group.create_snap(name)
            result['errno'] = 0
        except Exception as error:
            try:
                result['errno'] = error_number(error)
            except Exception as other:
                result['error'] = repr(other)
        finally:
            result['elapsed_ns'] = time.monotonic_ns() - started
    started = time.monotonic_ns()
    worker = threading.Thread(target=create, daemon=True)
    state = {'token': token, 'request_id': int(request_id), 'native_global_id': out['native_global_id'], 'snapshot': name, 'group_id': group_id,
             'image_ids': image_ids, 'phase': 'started', 'phases': creation['phases']}
    def listing():
        return call(ioctx, header, 'rbd', 'group_snap_list', START + struct.pack('<Q', poll_page))
    def wait_record(want):
        deadline = time.monotonic() + 30
        while True:
            entry = listing()
            if entry['code'] == 0 and any(r['name'] == name and r['state'] == want for r in group_records(bytes.fromhex(entry['output_hex']))):
                return
            if not worker.is_alive():
                raise ValueError('group snapshot creation returned before its record reached state %d' % want)
            if time.monotonic() > deadline:
                raise TimeoutError('group snapshot record did not reach state %d' % want)
            time.sleep(0.005)
    def wait_member_snapshot():
        # Member b's group-namespace snapshot exists before the over-limit
        # creation's unquiesce, which the Go watcher holds.
        deadline = time.monotonic() + 30
        while len(snapshot_ids('b')) <= member_before:
            if not worker.is_alive():
                raise ValueError('group snapshot creation returned before member b held its snapshot')
            if time.monotonic() > deadline:
                raise TimeoutError('member b did not hold its group snapshot')
            time.sleep(0.005)
    def wait_member_snapshots():
        # Both members hold their group snapshot before the complete-refused
        # creation's unquiesce, which the Go watcher holds.
        deadline = time.monotonic() + 30
        while any(len(snapshot_ids(key)) <= members_before[key] for key in headers):
            if not worker.is_alive():
                raise ValueError('group snapshot creation returned before both members held their snapshot')
            if time.monotonic() > deadline:
                raise TimeoutError('the members did not hold their group snapshots')
            time.sleep(0.005)
    def wait_member_lock(key):
        # lock.get_info output: ENCODE_START's six bytes, then the u32 count
        # of lockers. Member a's lock is the creating client's before the
        # lock-refused creation's unquiesce, which the Go watcher holds.
        deadline = time.monotonic() + 30
        while True:
            entry = call(*headers[key], 'lock', 'get_info', LOCK_INFO)
            output = bytes.fromhex(entry['output_hex'])
            if entry['code'] == 0 and len(output) < 10:
                raise ValueError('native lock.get_info output is too short')
            if entry['code'] == 0 and struct.unpack_from('<I', output, 6)[0] == 1:
                return
            if not worker.is_alive():
                raise ValueError('group snapshot creation returned before member %s was locked' % key)
            if time.monotonic() > deadline:
                raise TimeoutError('member %s was not locked' % key)
            time.sleep(0.005)
    def observe(label, rollback):
        phase = {'phase': label, 'after_ns': time.monotonic_ns() - started, 'list_call': listing(), 'images': []}
        for entry in plan['images']:
            io, header_object = headers[entry['key']]
            phase['images'].append({'key': entry['key'], 'snapcontext_call': call(io, header_object, 'rbd', 'get_snapcontext', b''),
                                    'lock_call': call(io, header_object, 'lock', 'get_info', LOCK_INFO),
                                    'limit_call': call(io, header_object, 'rbd', 'snapshot_get_limit', b'')})
        if label == 'member-snapshot-observed':
            phase['member_snapshot_call'] = call(*headers['b'], 'rbd', 'snapshot_get', struct.pack('<Q', max(snapshot_ids('b'))))
        if rollback:
            try:
                with rbd.Group(ioctx, group_name) as group:
                    group.rollback_to_snap(name)
                phase['rollback_errno'] = 0
            except Exception as error:
                phase['rollback_errno'] = error_number(error)
        creation['phases'].append(phase)
        state['phase'] = label
        publish('rbd-group-%s-state.json' % action, json.dumps(state, sort_keys=True).encode())
    worker.start()
    try:
        # INCOMPLETE (0) is written before the quiesce, COMPLETE (1) after the
        # member snapshots and before the unquiesce; the Go watcher holds its
        # answer to each until this thread has published.
        wait_record(0)
        observe('incomplete-observed', True)
        if action in ('accepted', 'retried'):
            wait_record(1)
            observe('complete-observed', False)
        elif action == 'over-limit':
            wait_member_snapshot()
            observe('member-snapshot-observed', False)
        elif action == 'lock-refused':
            wait_member_lock(plan['images'][0]['key'])
            observe('member-lock-observed', False)
        elif action == 'complete-refused':
            wait_member_snapshots()
            observe('member-snapshots-observed', False)
    finally:
        worker.join(60)
        if worker.is_alive():
            raise TimeoutError('group snapshot creation did not return')
        creator_ioctx.close()
    if action == 'over-limit':
        with rbd.Image(ioctxs[limited['pool']], limited['name']) as image:
            image.remove_snap_limit()
            creation['snap_limit']['removed_limit'] = image.get_snap_limit()
        creation['snap_limit']['removed_call'] = call(*headers[limited['key']], 'rbd', 'snapshot_get_limit', b'')
    if 'error' in result:
        raise ValueError('group snapshot creation raised without an errno: ' + result['error'])
    creation['errno'], creation['elapsed_ns'] = result['errno'], result['elapsed_ns']
    out['creation'] = creation

cluster = rados.Rados(conffile='/tmp/ceph-msgr-test/ceph.conf', rados_id=identity[len('client.'):],
                      conf={'key': NATIVE_KEY, 'client_mount_timeout': '30', 'rbd_cache': 'false', 'log_to_stderr': 'false', 'err_to_stderr': 'true'})
cluster.connect()
out = {'action': action, 'token': token, 'request_id': int(request_id), 'pool': pool, 'native_global_id': cluster.get_instance_id()}
ioctxs = {}
try:
    for p in (pool, plan['second_pool']):
        ioctxs[p] = cluster.open_ioctx(p)
    out['pool_id'], out['second_pool_id'] = ioctxs[pool].get_pool_id(), ioctxs[plan['second_pool']].get_pool_id()
    group_ioctx = ioctxs[pool]
    if action == 'setup':
        # The acceptance runs alone on its fixture: only the base image and
        # no group may exist before it.
        listed(out)
        if out['images_listed'] != [pool + '/' + plan['base_image']] or out['groups_listed']:
            raise ValueError('owned RBD pools hold an unplanned image or group')
        writes = []
        for entry in plan['images']:
            rbd.RBD().create(ioctxs[entry['pool']], entry['name'], plan['size'], order=plan['order'], old_format=False, features=plan['features'])
            with rbd.Image(ioctxs[entry['pool']], entry['name']) as image:
                writes += [write(image, entry['key'], 'pre', e) for e in entry['pre_snapshot_writes']]
                image.flush()
        rbd.RBD().group_create(group_ioctx, group_name)
        with rbd.Group(group_ioctx, group_name) as group:
            for entry in plan['images']:
                group.add_image(ioctxs[entry['pool']], entry['name'])
            group.create_snap(plan['group_snapshot'])
        out['writes'] = writes
    elif action == 'modify':
        writes = []
        for entry in plan['images']:
            with rbd.Image(ioctxs[entry['pool']], entry['name']) as image:
                writes += [write(image, entry['key'], 'post', e) for e in entry['post_snapshot_writes']]
                image.flush()
        out['writes'] = writes
    elif action in CREATED:
        create_under_quiesce(out)
    elif action == 'rollback':
        with rbd.Group(group_ioctx, group_name) as group:
            group.rollback_to_snap(plan['group_snapshot'])
        out['rolled_back_to'] = plan['group_snapshot']
    if action != 'cleanup':
        listed(out)
        observe_group(out)
        out['images'] = [observe_image(entry) for entry in plan['images']]
    else:
        # Identities first, then each removal with its own native absence
        # read before the next one.
        with rbd.Group(group_ioctx, group_name) as group:
            group_id = text(group.id())
        removal = {'group_id': group_id, 'group_header': 'rbd_group_header.' + group_id, 'images': [], 'group_snapshots_after': []}
        for entry in plan['images']:
            with rbd.Image(ioctxs[entry['pool']], entry['name'], read_only=True) as image:
                stat = image.stat()
                removal['images'].append({'key': entry['key'], 'name': entry['name'], 'pool': entry['pool'], 'image_id': text(image.id()),
                                          'prefix': text(stat['block_name_prefix']), 'objects': stat['num_objs']})
        with rbd.Group(group_ioctx, group_name) as group:
            for snap_name in (plan['retried_snapshot'], plan['second_snapshot'], plan['group_snapshot']):
                group.remove_snap(snap_name)
                removal['group_snapshots_after'].append([group_snap(s) for s in group.list_snaps()])
            for image in removal['images']:
                with rbd.Image(ioctxs[image['pool']], image['name'], read_only=True) as opened:
                    image['snapshots_after'] = [{'id': s['id'], 'name': text(s['name']), 'size': s['size'], 'namespace': s['namespace']} for s in opened.list_snaps()]
            for entry in plan['images']:
                group.remove_image(ioctxs[entry['pool']], entry['name'])
            removal['members_after'] = members_of(group)
        rbd.RBD().group_remove(group_ioctx, group_name)
        removal['group_header_errno'] = errno_of(group_ioctx, removal['group_header'])
        removal['directory_call'] = call(group_ioctx, 'rbd_group_directory', 'rbd', 'dir_get_id', struct.pack('<I', len(group_name)) + group_name.encode())
        for image in removal['images']:
            io = ioctxs[image['pool']]
            rbd.RBD().remove(io, image['name'])
            image['header_errno'] = errno_of(io, 'rbd_header.' + image['image_id'])
            image['id_errno'] = errno_of(io, 'rbd_id.' + image['name'])
            image['object_map_errno'] = errno_of(io, 'rbd_object_map.' + image['image_id'])
            image['data_errno'] = [errno_of(io, '%s.%016x' % (image['prefix'], i)) for i in range(image['objects'])]
        listed(out)
        out['removed'] = removal
finally:
    for io in ioctxs.values():
        io.close()
    cluster.shutdown()
print(json.dumps(out, sort_keys=True))
