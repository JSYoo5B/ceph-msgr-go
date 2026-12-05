package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// The RBD migration-sources acceptance follows native librbd migration of
// the two kinds of source image the migration acceptance (rbd_migration.go)
// leaves out, in the same RBD base scope with its second owned pool, every
// mutation left to native librbd:
//
//   - a clone: the parent p (layering, exclusive-lock, object-map, fast-diff)
//     with writes and one snapshot, and the clone c of that snapshot (clone
//     format 2) with writes of its own, migrated to c2 in the second pool by
//     prepare-clone, execute-clone and commit-clone;
//   - a second clone f of the same snapshot with writes of its own,
//     migrated with flatten to f2 in the second pool by prepare-flatten,
//     execute-flatten and commit-flatten;
//   - a journaling image mirrored in journal mode: both owned pools in the
//     image mirror mode, the image j (layering, exclusive-lock, journaling)
//     with writes and journal-mode mirroring enabled, migrated to j2 in the
//     second pool by prepare-mirror, execute-mirror and commit-mirror;
//   - an image mirrored in snapshot mode: the image s (layering,
//     exclusive-lock) with writes and snapshot-mode mirroring enabled, which
//     takes its first primary mirror snapshot; prepare-snapshot asks to
//     migrate it to s2 in the second pool, which v20.2.4 refuses with EBUSY
//     before any change (librbd/api/Migration.cc list_src_snaps refuses a
//     source with a non-user snapshot, and validate_src_snaps runs before
//     disable_mirroring), and records the refusal's errno;
//   - an image that is not mirrored, m (layering, exclusive-lock) with
//     writes, migrated to m2 in the second pool with the destination's
//     mirror image mode set to snapshot, by prepare-mode (the rbd CLI's
//     `migration prepare --mirror-image-mode snapshot`, an image option
//     pybind/rbd/rbd.pyx does not offer), execute-mode and commit-mode;
//   - an aborted migration: the image r (layering, exclusive-lock) with
//     writes, migrated to r2 in the second pool by prepare-revert, then
//     written through r2 while it is prepared (write-revert), executed
//     (execute-revert) and aborted (abort-revert): Migration::abort copies
//     r2's head back to r (revert_data), removes r2 and relinks r.
//
// After every action the driver lists, for every image of the plan, the
// librados exec results of the read class methods the Go test sends (the
// image's directory entry, its header's migration record, features, parent
// and parent overlap, the parent's children of its snapshot, the image's
// mirror record and its journal's registered clients, and for s and s2 the
// snapshot context and each snapshot's record) and the head data objects'
// sizes and digests, and what native librbd reports for the same image.
// cleanup removes j2, c2, f2, m2, s and r (each after disabling its
// mirroring where it has a mirror snapshot), the parent
// snapshot and p and disables the pools' mirror mode, each followed by a
// native absence read.
//
// Native behavior relied upon, at rbdBaseSource: librbd/api/Migration.cc
// (prepare, execute, commit and abort; revert_data; disable_mirroring of the source and
// enable_mirroring of the destination; the parent of a clone destination,
// the parentless destination of a flattening migration and the
// reattachment of children), librbd/image/AttachChildRequest.cc,
// librbd/mirror/DisableRequest.cc (the removal of the mirror snapshots) and
// EnableRequest.cc, cls/rbd/cls_rbd.cc (parent_get, parent_overlap_get,
// children_list, mirror_image_get, migration_get, get_features, dir_get_id,
// get_snapcontext, snapshot_get),
// cls/journal/cls_journal.cc (client_list) and pybind/rbd/rbd.pyx
// (LGPL-2.1 references; no code copied).

// capRBDMigrationSources admits the migration-sources acceptance. Its test
// runs alone on a fresh RBD fixture with the second owned pool.
var capRBDMigrationSources = defineExclusiveCapability(fixtureRBD, "rbd-migration-sources",
	"run one test alone on a fresh RBD fixture with a second owned pool and the native migration of clones, with and without flatten, and of journal- and snapshot-mirrored images",
	"RBD=1", nil)

// rbdMigrationSourcesActions is the closed, ordered action sequence.
var rbdMigrationSourcesActions = []string{"setup", "prepare-clone", "execute-clone", "commit-clone", "prepare-flatten", "execute-flatten", "commit-flatten", "prepare-mirror",
	"execute-mirror", "commit-mirror", "prepare-snapshot", "prepare-mode", "execute-mode", "commit-mode", "prepare-revert", "write-revert", "execute-revert", "abort-revert",
	"cleanup"}

// rbdMigrationSourcesKeys are the image keys: the parent p, the clone c and
// its destination c2, the flattened clone f and its destination f2, the
// mirrored journaling image j and its destination j2, and the
// snapshot-mirrored image s and its destination s2, and the image m and its
// destination m2 that the migration mirrors in snapshot mode, and the image
// r and its destination r2 whose migration is aborted.
var rbdMigrationSourcesKeys = []string{"p", "c", "c2", "f", "f2", "j", "j2", "s", "s2", "m", "m2", "r", "r2"}

// rbdMigrationSourcesPlan is the fixed recipe. Pool holds p, c, f, j, s and
// m; SecondPool holds c2, f2, j2 and m2, and would hold s2.
type rbdMigrationSourcesPlan struct {
	Pool             string          `json:"pool"`
	SecondPool       string          `json:"second_pool"`
	BaseImage        string          `json:"base_image"`
	Parent           string          `json:"parent"`
	ParentSnapshot   string          `json:"parent_snapshot"`
	Clone            string          `json:"clone"`
	CloneDest        string          `json:"clone_destination"`
	Flattened        string          `json:"flattened"`
	FlattenedDest    string          `json:"flattened_destination"`
	Journaled        string          `json:"journaled"`
	JournaledDest    string          `json:"journaled_destination"`
	Snapshotted      string          `json:"snapshotted"`
	SnapshottedDest  string          `json:"snapshotted_destination"`
	Moded            string          `json:"moded"`
	ModedDest        string          `json:"moded_destination"`
	Reverted         string          `json:"reverted"`
	RevertedDest     string          `json:"reverted_destination"`
	Order            int             `json:"order"`
	Size             uint64          `json:"size"`
	Features         uint64          `json:"features"`
	JournalFeatures  uint64          `json:"journal_features"`
	SnapshotFeatures uint64          `json:"snapshot_features"`
	ParentWrites     []rbdBaseExtent `json:"parent_writes"`
	CloneWrites      []rbdBaseExtent `json:"clone_writes"`
	FlattenWrites    []rbdBaseExtent `json:"flatten_writes"`
	JournalWrites    []rbdBaseExtent `json:"journal_writes"`
	SnapshotWrites   []rbdBaseExtent `json:"snapshot_writes"`
	ModeWrites       []rbdBaseExtent `json:"mode_writes"`
	RevertWrites     []rbdBaseExtent `json:"revert_writes"`
	RevertDestWrites []rbdBaseExtent `json:"revert_destination_writes"`
}

// rbdMigrationSourcesPlanFor places three-object images: the parent has
// objects 0 and 1 partly written before its snapshot, the clone rewrites
// part of object 1 and writes object 2, the flattened clone rewrites part of
// object 0 and writes object 2 elsewhere, the journaling image has parts of
// objects 0 and 2, the snapshot-mirrored image parts of objects 1 and 2, m
// parts of objects 0 and 1, and r parts of objects 0 and 2, which its
// prepared destination overwrites in part in object 0 and extends with
// object 1.
func rbdMigrationSourcesPlanFor(token string) rbdMigrationSourcesPlan {
	const k = 1 << 10
	short := ""
	if len(token) >= 8 {
		short = "-" + token[:8]
	}
	return rbdMigrationSourcesPlan{Pool: "ceph-msgr-rbd-" + token, SecondPool: rbdGroupSecondPoolName(token), BaseImage: "ceph-msgr-image-" + token,
		Parent: "ceph-msgr-mpar-" + token, ParentSnapshot: "ceph-msgr-mpsnap" + short, Clone: "ceph-msgr-mcln-" + token, CloneDest: "ceph-msgr-mclnd-" + token,
		Flattened: "ceph-msgr-mflt-" + token, FlattenedDest: "ceph-msgr-mfltd-" + token, Journaled: "ceph-msgr-mjnl-" + token, JournaledDest: "ceph-msgr-mjnld-" + token,
		Snapshotted: "ceph-msgr-msnp-" + token, SnapshottedDest: "ceph-msgr-msnpd-" + token, Moded: "ceph-msgr-mmod-" + token, ModedDest: "ceph-msgr-mmodd-" + token,
		Reverted: "ceph-msgr-mrev-" + token, RevertedDest: "ceph-msgr-mrevd-" + token, Order: 16, Size: 192 * k, Features: rbdGroupFeatures, JournalFeatures: 1 | 4 | 64,
		SnapshotFeatures: 1 | 4, ParentWrites: []rbdBaseExtent{{0, 40 * k}, {72 * k, 24 * k}}, CloneWrites: []rbdBaseExtent{{80 * k, 8 * k}, {136 * k, 16 * k}},
		FlattenWrites: []rbdBaseExtent{{8 * k, 8 * k}, {160 * k, 12 * k}}, JournalWrites: []rbdBaseExtent{{4 * k, 12 * k}, {140 * k, 20 * k}},
		SnapshotWrites: []rbdBaseExtent{{68 * k, 16 * k}, {130 * k, 6 * k}}, ModeWrites: []rbdBaseExtent{{20 * k, 4 * k}, {100 * k, 12 * k}},
		RevertWrites: []rbdBaseExtent{{12 * k, 20 * k}, {150 * k, 10 * k}}, RevertDestWrites: []rbdBaseExtent{{24 * k, 16 * k}, {90 * k, 8 * k}}}
}

func (p rbdMigrationSourcesPlan) owned(token string) bool {
	if len(token) != 32 {
		return false
	}
	want := rbdMigrationSourcesPlanFor(token)
	return p.Pool == want.Pool && p.SecondPool == want.SecondPool && p.BaseImage == want.BaseImage && p.Parent == want.Parent && p.ParentSnapshot == want.ParentSnapshot &&
		p.Clone == want.Clone && p.CloneDest == want.CloneDest && p.Flattened == want.Flattened && p.FlattenedDest == want.FlattenedDest && p.Journaled == want.Journaled &&
		p.JournaledDest == want.JournaledDest && p.Snapshotted == want.Snapshotted && p.SnapshottedDest == want.SnapshottedDest && p.Moded == want.Moded &&
		p.ModedDest == want.ModedDest && p.Reverted == want.Reverted && p.RevertedDest == want.RevertedDest && p.Order == want.Order &&
		p.Size == want.Size && p.Features == want.Features && p.JournalFeatures == want.JournalFeatures && p.SnapshotFeatures == want.SnapshotFeatures &&
		slices.Equal(p.ParentWrites, want.ParentWrites) && slices.Equal(p.CloneWrites, want.CloneWrites) && slices.Equal(p.FlattenWrites, want.FlattenWrites) &&
		slices.Equal(p.JournalWrites, want.JournalWrites) && slices.Equal(p.SnapshotWrites, want.SnapshotWrites) && slices.Equal(p.ModeWrites, want.ModeWrites) &&
		slices.Equal(p.RevertWrites, want.RevertWrites) && slices.Equal(p.RevertDestWrites, want.RevertDestWrites)
}

// rbdMigrationSourcesState is the control's part of the RBD base scope.
type rbdMigrationSourcesState struct {
	plan          rbdMigrationSourcesPlan
	lastRequestID int64
	next          int
	ids           map[string]string
}

// The fixed native driver. The fixture passes only the token-bound plan, a
// closed action and the image IDs earlier actions reported; the driver
// re-checks every name. Every native class call is a librados exec of a read
// method. Sources: pybind/rbd/rbd.pyx and pybind/rados/rados.pyx at
// rbdBaseSource; independent driver, no code copied.
const rbdMigrationSourcesNativePython = `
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

def text(value):
    return value.decode('utf-8') if isinstance(value, bytes) else value

def pattern(key, offset, length):
    data, counter = bytearray(), 0
    while len(data) < length:
        data += hashlib.sha256(('ceph-msgr-rbd-migration-sources:%s:%s:%d:%d' % (token, key, offset, counter)).encode()).digest()
        counter += 1
    return bytes(data[:length])

def lstr(value):
    data = value.encode()
    return struct.pack('<I', len(data)) + data

def call(ioctx, oid, cls, method, data):
    entry = {'object': oid, 'class': cls, 'method': method, 'input_hex': data.hex()}
    try:
        length, output = ioctx.execute(oid, cls, method, data, 8192)
        output = bytes(output)
        if length != len(output):
            raise ValueError('native class output length differs')
        entry.update(code=0, output_hex=output.hex())
    except rados.Error as error:
        if not isinstance(error.errno, int) or error.errno <= 0:
            raise
        entry.update(code=-error.errno, output_hex='')
    return entry

def error_number(error):
    number = getattr(error, 'errno', None)
    if not isinstance(number, int) or number == 0:
        raise error
    return abs(number)

def errno_of(ioctx, oid):
    try:
        ioctx.stat(oid)
        return 0
    except rados.ObjectNotFound:
        return 2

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
`

// rbdMigrationSourcesObject is one head data object as native librados read
// it.
type rbdMigrationSourcesObject struct {
	Index  uint64 `json:"index"`
	Errno  int    `json:"errno"`
	Size   uint64 `json:"size"`
	SHA256 string `json:"sha256"`
}

// rbdMigrationSourcesImage is one image's observation.
type rbdMigrationSourcesImage struct {
	Key         string                      `json:"key"`
	Name        string                      `json:"name"`
	Pool        string                      `json:"pool"`
	PoolID      int64                       `json:"pool_id"`
	ImageID     string                      `json:"image_id"`
	IDSource    string                      `json:"id_source"`
	HeaderErrno int                         `json:"header_errno"`
	Calls       []rbdWriteClassCall         `json:"calls"`
	Objects     []rbdMigrationSourcesObject `json:"objects"`
	Native      struct {
		Errno      int    `json:"errno"`
		Features   uint64 `json:"features"`
		HeadSHA256 string `json:"head_sha256"`
		Parent     *struct {
			Pool    string `json:"pool"`
			ImageID string `json:"image_id"`
			SnapID  uint64 `json:"snap_id"`
		} `json:"parent"`
		Children []string `json:"children"`
		Mirror   *struct {
			State    int    `json:"state"`
			GlobalID string `json:"global_id"`
			Primary  bool   `json:"primary"`
			Mode     *int   `json:"mode"`
		} `json:"mirror"`
		Snaps []struct {
			ID        uint64 `json:"id"`
			Name      string `json:"name"`
			Namespace int    `json:"namespace"`
		} `json:"snaps"`
	} `json:"native"`
}

// rbdMigrationSourcesNative is the driver's output.
type rbdMigrationSourcesNative struct {
	Action         string                     `json:"action"`
	Token          string                     `json:"token"`
	RequestID      int64                      `json:"request_id"`
	Pool           string                     `json:"pool"`
	PoolID         int64                      `json:"pool_id"`
	SecondPoolID   int64                      `json:"second_pool_id"`
	NativeGlobalID uint64                     `json:"native_global_id"`
	ParentSnapID   uint64                     `json:"parent_snap_id"`
	Writes         []rbdMigrationSourcesWrite `json:"writes"`
	Images         []rbdMigrationSourcesImage `json:"images"`
	Removed        []struct {
		Key         string `json:"key"`
		ImageID     string `json:"image_id"`
		HeaderErrno int    `json:"header_errno"`
		IDErrno     int    `json:"id_errno"`
	} `json:"removed"`
	MirrorModes  []int    `json:"mirror_modes"`
	ImagesListed []string `json:"images_listed"`
	// RefusalErrno is prepare-snapshot's errno, 0 when it was admitted.
	RefusalErrno *int `json:"refusal_errno"`
}

type rbdMigrationSourcesWrite struct {
	Image  string `json:"image"`
	Offset uint64 `json:"offset"`
	Length uint64 `json:"length"`
	SHA256 string `json:"sha256"`
}

// rbdMigrationSourcesImageValid checks one image observation's structure.
func rbdMigrationSourcesImageValid(v rbdMigrationSourcesImage, key string, plan rbdMigrationSourcesPlan) bool {
	name, pool := plan.image(key)
	ok := v.Key == key && v.Name == name && v.Pool == pool && v.PoolID >= 0 && len(v.Calls) >= 1 && len(v.Calls) <= 12 && len(v.Native.Snaps) <= 4 &&
		rbdGroupCallValid(&v.Calls[0], "rbd_directory", "rbd", "dir_get_id") && (v.HeaderErrno == 0 || v.HeaderErrno == 2) && v.Native.Errno >= 0 && v.Native.Errno < 4096 &&
		len(v.Native.Children) <= 8
	if v.ImageID == "" {
		return ok && v.IDSource == "" && len(v.Calls) == 1 && len(v.Objects) == 0
	}
	ok = ok && rbdGroupIDValid(v.ImageID) && slices.Contains([]string{"directory", "trash", "known"}, v.IDSource) && len(v.Objects) == int(plan.Size>>plan.Order)
	for i, call := range v.Calls[1:] {
		ok = ok && call.Code <= 0 && len(call.OutputHex) <= 16384 && call.Class != "" && call.Method != "" && i < 11
	}
	for i, o := range v.Objects {
		ok = ok && o.Index == uint64(i) && o.Size <= 1<<plan.Order && (o.Errno == 0 && len(o.SHA256) == 64 || o.Errno == 2 && o.Size == 0 && o.SHA256 == "")
	}
	return ok
}

// image returns the name and pool of the image with key k.
func (p rbdMigrationSourcesPlan) image(k string) (name, pool string) {
	switch k {
	case "p":
		return p.Parent, p.Pool
	case "c":
		return p.Clone, p.Pool
	case "c2":
		return p.CloneDest, p.SecondPool
	case "f":
		return p.Flattened, p.Pool
	case "f2":
		return p.FlattenedDest, p.SecondPool
	case "j":
		return p.Journaled, p.Pool
	case "j2":
		return p.JournaledDest, p.SecondPool
	case "s":
		return p.Snapshotted, p.Pool
	case "s2":
		return p.SnapshottedDest, p.SecondPool
	case "m":
		return p.Moded, p.Pool
	case "m2":
		return p.ModedDest, p.SecondPool
	case "r":
		return p.Reverted, p.Pool
	case "r2":
		return p.RevertedDest, p.SecondPool
	}
	return "", ""
}

// decodeRBDMigrationSourcesNative accepts exactly the shape of one admitted
// action; the records and contents are the test's judgment.
func decodeRBDMigrationSourcesNative(action, token string, request int64, plan rbdMigrationSourcesPlan, data []byte) (rbdMigrationSourcesNative, error) {
	var result rbdMigrationSourcesNative
	if len(data) == 0 || len(data) > rbdBaseJSONLimit || !json.Valid(data) {
		return result, errors.New("native RBD migration-sources output exceeds its bound or is invalid")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&result); err != nil {
		return rbdMigrationSourcesNative{}, fmt.Errorf("native RBD migration-sources output decoding: %w", err)
	}
	if result.Action != action || result.Token != token || result.RequestID != request || result.Pool != plan.Pool || result.PoolID < 0 || result.SecondPoolID < 0 ||
		result.PoolID == result.SecondPoolID || result.NativeGlobalID == 0 {
		return rbdMigrationSourcesNative{}, errors.New("native RBD migration-sources output identity differs")
	}
	ok := action == "setup" && len(result.Writes) == len(plan.ParentWrites)+len(plan.CloneWrites)+len(plan.FlattenWrites)+len(plan.JournalWrites)+len(plan.SnapshotWrites)+
		len(plan.ModeWrites)+len(plan.RevertWrites) ||
		action == "write-revert" && len(result.Writes) == len(plan.RevertDestWrites) ||
		action != "setup" && action != "write-revert" && result.Writes == nil
	ok = ok && (action == "prepare-snapshot") == (result.RefusalErrno != nil) && (result.RefusalErrno == nil || *result.RefusalErrno >= 0 && *result.RefusalErrno < 4096)
	if action != "cleanup" {
		ok = ok && result.Removed == nil && result.MirrorModes == nil && result.ImagesListed == nil && len(result.Images) == len(rbdMigrationSourcesKeys)
		for i, v := range result.Images {
			if i < len(rbdMigrationSourcesKeys) {
				ok = ok && rbdMigrationSourcesImageValid(v, rbdMigrationSourcesKeys[i], plan)
			}
		}
	} else {
		ok = ok && result.Images == nil && len(result.Removed) == 7 && len(result.MirrorModes) == 2 && len(result.ImagesListed) <= 16
		for _, r := range result.Removed {
			ok = ok && rbdGroupIDValid(r.ImageID) && (r.HeaderErrno == 0 || r.HeaderErrno == 2) && (r.IDErrno == 0 || r.IDErrno == 2)
		}
	}
	if !ok {
		return rbdMigrationSourcesNative{}, fmt.Errorf("native RBD migration-sources %s output shape differs", action)
	}
	return result, nil
}

func (c *fixtureCluster) rbdMigrationSourcesRunNative(ctx context.Context, action string, request int64) (*ceph.NativeCommandResult, rbdMigrationSourcesNative, error) {
	x := c.rbdBase
	plan, err := json.Marshal(x.migrationSources.plan)
	if err != nil {
		return nil, rbdMigrationSourcesNative{}, err
	}
	ids, err := json.Marshal(x.migrationSources.ids)
	if err != nil {
		return nil, rbdMigrationSourcesNative{}, err
	}
	argv := []string{"python3", "-c", rbdMigrationSourcesNativePython, "client.rbd-base-native-" + x.token, action, x.token, strconv.FormatInt(request, 10), string(plan), string(ids)}
	process, err := c.runKeyedNative(ctx, c.Container, ceph.NativeCommand{Argv: argv, Timeout: 90 * time.Second, MaxStdout: rbdBaseJSONLimit, MaxStderr: 16 << 10,
		Label: "owned native RBD migration-sources " + action}, x.native)
	if err != nil || !process.Complete() || process.ExitCode != 0 {
		return &process, rbdMigrationSourcesNative{}, errors.Join(err, fmt.Errorf("native RBD migration-sources %s did not complete (exit %d, timed out %v)", action, process.ExitCode,
			process.TimedOut))
	}
	native, err := decodeRBDMigrationSourcesNative(action, x.token, request, x.migrationSources.plan, bytes.TrimSpace(process.Stdout))
	return &process, native, err
}

// parseRBDMigrationSourcesRequest admits <id> <ownership token> <action>
// where the action is the next one of rbdMigrationSourcesActions.
func parseRBDMigrationSourcesRequest(fields []string, token string, previousID int64, next int) (int64, string, error) {
	if len(fields) != 3 || len(token) != 32 || fields[1] != token {
		return 0, "", errors.New("invalid owned RBD migration-sources request scope")
	}
	if _, err := hex.DecodeString(token); err != nil {
		return 0, "", errors.New("invalid owned RBD migration-sources request token")
	}
	id, err := strconv.ParseInt(fields[0], 10, 64)
	if err != nil || id <= 0 || id <= previousID || strconv.FormatInt(id, 10) != fields[0] {
		return 0, "", errors.New("invalid RBD migration-sources request identity")
	}
	if next >= len(rbdMigrationSourcesActions) || fields[2] != rbdMigrationSourcesActions[next] {
		return 0, "", errors.New("RBD migration-sources action is not admitted, out of order or already issued")
	}
	return id, fields[2], nil
}

// rbdMigrationSourcesTarget names what one action changes in the mutation
// journal.
func rbdMigrationSourcesTarget(plan rbdMigrationSourcesPlan, action string) string {
	switch action {
	case "setup":
		return plan.Pool + "/" + plan.Parent + "@" + plan.ParentSnapshot + "," + plan.Pool + "/" + plan.Clone + "," + plan.Pool + "/" + plan.Flattened + "," + plan.Pool + "/" +
			plan.Journaled + "," + plan.Pool + "/" + plan.Snapshotted + "," + plan.Pool + "/" + plan.Moded + "," + plan.Pool + "/" + plan.Reverted + ",mirror-mode"
	case "prepare-clone", "execute-clone", "commit-clone":
		return plan.Pool + "/" + plan.Clone + "->" + plan.SecondPool + "/" + plan.CloneDest + ":" + action
	case "prepare-flatten", "execute-flatten", "commit-flatten":
		return plan.Pool + "/" + plan.Flattened + "->" + plan.SecondPool + "/" + plan.FlattenedDest + ":" + action
	case "prepare-mirror", "execute-mirror", "commit-mirror":
		return plan.Pool + "/" + plan.Journaled + "->" + plan.SecondPool + "/" + plan.JournaledDest + ":" + action
	case "prepare-snapshot":
		return plan.Pool + "/" + plan.Snapshotted + "->" + plan.SecondPool + "/" + plan.SnapshottedDest + ":" + action
	case "prepare-mode", "execute-mode", "commit-mode":
		return plan.Pool + "/" + plan.Moded + "->" + plan.SecondPool + "/" + plan.ModedDest + ":" + action
	case "prepare-revert", "write-revert", "execute-revert", "abort-revert":
		return plan.Pool + "/" + plan.Reverted + "->" + plan.SecondPool + "/" + plan.RevertedDest + ":" + action
	}
	return plan.SecondPool + "/" + plan.JournaledDest + "," + plan.SecondPool + "/" + plan.CloneDest + "," + plan.SecondPool + "/" + plan.FlattenedDest + "," + plan.SecondPool + "/" +
		plan.ModedDest + "," + plan.Pool + "/" + plan.Snapshotted + "," + plan.Pool + "/" + plan.Reverted + "," + plan.Pool + "/" + plan.Parent + ",mirror-mode:removed"
}

// rbdMigrationSourcesControl runs one native action of the closed sequence,
// only on a profile that admits capRBDMigrationSources and after the second
// owned pool was created. Every action is journaled as a mutation.
func (c *fixtureCluster) rbdMigrationSourcesControl(ctx context.Context, out string, fields []string) (resultErr error) {
	x := c.rbdBase
	if c.profile.rbdBase != "1" || !c.profile.admits(capRBDMigrationSources) || x == nil || x.out != out || x.setup == nil || x.native == nil || !x.plan.owned(x.token) ||
		!x.group.secondPoolIntent || x.group.secondPool == nil || x.group.secondPoolName != rbdGroupSecondPoolName(x.token) {
		return errors.New("invalid owned RBD migration-sources control scope")
	}
	ctx, stop := context.WithTimeout(ctx, 120*time.Second)
	defer stop()
	if err := lockMDSFresh(ctx, &x.mu); err != nil {
		return err
	}
	defer x.mu.Unlock()
	if x.cleanupAttempted {
		return errors.New("RBD migration-sources control requested after cleanup began")
	}
	s := &x.migrationSources
	if s.plan.Pool == "" {
		s.plan, s.ids = rbdMigrationSourcesPlanFor(x.token), map[string]string{}
	}
	if !s.plan.owned(x.token) {
		return errors.New("RBD migration-sources plan is not bound to its token")
	}
	id, action, err := parseRBDMigrationSourcesRequest(fields, x.token, s.lastRequestID, s.next)
	if err != nil {
		return err
	}
	s.lastRequestID = id
	s.next++
	started := time.Now()
	result := map[string]any{"source_commit": rbdBaseSource, "token": x.token, "request_id": id, "action": action, "plan": s.plan, "known_ids": maps.Clone(s.ids)}
	defer func() {
		result["elapsed_ms"] = time.Since(started).Milliseconds()
		result["observed_utc"] = time.Now().UTC().Format(time.RFC3339Nano)
		result["complete"] = resultErr == nil
		if resultErr != nil {
			result["error"] = resultErr.Error()
		}
		resultErr = errors.Join(resultErr, writeMDSFreshJSON(out, "rbd-migration-sources-"+action+".json", result))
	}()
	m, err := c.rbdBaseBegin("native-migration-sources-"+action, rbdMigrationSourcesTarget(s.plan, action), id)
	result["mutation"] = m
	if err != nil {
		return err
	}
	process, native, err := c.rbdMigrationSourcesRunNative(ctx, action, id)
	result["native_process"] = process
	if err == nil && (native.PoolID != x.poolID || native.SecondPoolID != x.group.secondPool.ID) {
		err = errors.New("native RBD migration-sources action used another pool")
	}
	if err != nil {
		return c.rbdBaseFinish(m, err)
	}
	// The IDs later actions pass on: an image keeps the ID it first had.
	for _, image := range native.Images {
		if image.ImageID != "" && s.ids[image.Key] == "" {
			s.ids[image.Key] = image.ImageID
		}
	}
	result["native"] = native
	return c.rbdBaseFinish(m, nil)
}

var _ = defineRequestControl("rbd-migration-sources", controlAfterRanked, (*fixtureCluster).rbdMigrationSourcesControl)

// saveMetadata (diagnostics.go) collects these public receipts of this
// file's control when they exist.
var _ = collectDiagnosticFiles(
	"rbd-migration-sources-abort-revert.json",
	"rbd-migration-sources-cleanup.json",
	"rbd-migration-sources-execute-revert.json",
	"rbd-migration-sources-prepare-revert.json",
	"rbd-migration-sources-write-revert.json",
	"rbd-migration-sources-commit-clone.json",
	"rbd-migration-sources-commit-flatten.json",
	"rbd-migration-sources-commit-mirror.json",
	"rbd-migration-sources-commit-mode.json",
	"rbd-migration-sources-execute-clone.json",
	"rbd-migration-sources-execute-flatten.json",
	"rbd-migration-sources-execute-mirror.json",
	"rbd-migration-sources-execute-mode.json",
	"rbd-migration-sources-prepare-clone.json",
	"rbd-migration-sources-prepare-flatten.json",
	"rbd-migration-sources-prepare-mirror.json",
	"rbd-migration-sources-prepare-mode.json",
	"rbd-migration-sources-prepare-snapshot.json",
	"rbd-migration-sources-results.json",
	"rbd-migration-sources-setup.json",
)
