package main

// Basic identity, mode, ownership and size for namespace probes.
// DATA and flock read version and timestamps as well.
const cephFSProbeConfig = `
CONF = '/tmp/ceph-msgr-test/ceph.conf'
STAT_BASIC = 0x30f
STAT_VERSIONED = 0x13cf
`
const cephFSProbeMount = `fs = cephfs.LibCephFS(conffile=CONF, auth_id=identity.removeprefix('client.'), conf={'key': NATIVE_KEY})
`
const cephFSProbeStat = cephFSProbeConfig + cephFSProbeMount + `def stat(p):
    try:
        s = fs.statx(p, STAT_BASIC, STAT_FLAGS)
    except cephfs.ObjectNotFound as e:
        return {'exists': False, 'errno': abs(e.errno), 'ino': 0, 'mode': 0, 'uid': 0, 'gid': 0, 'nlink': 0, 'size': 0}
    return {'exists': True, 'errno': 0, 'ino': s['ino'], 'mode': s['mode'], 'uid': s['uid'], 'gid': s['gid'], 'nlink': s['nlink'], 'size': s['size']}
`

// The completion lock probe must see an empty file. The base probe can
// also read the short payload written under the held lock.
const cephFSProbeFlock = `def flock_state():
    s = fs.statx(path, STAT_VERSIONED, 0)
    if s['size'] > FLOCK_BYTES:
        raise ValueError('flock probe file exceeds its byte bound')
    fd = fs.open(path, os.O_RDONLY, 0)
    try:
        data = fs.read(fd, 0, FLOCK_BYTES + 1)
    finally:
        fs.close(fd)
    if len(data) != s['size']:
        raise ValueError('flock probe file changed while reading')
    return {'ino': s['ino'], 'size': s['size'], 'version': s['version'],
            'mtime': int(s['mtime'].timestamp()), 'data_hex': data.hex()}
`
