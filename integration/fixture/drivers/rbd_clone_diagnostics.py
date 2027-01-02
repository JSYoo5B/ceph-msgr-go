import json, os, stat, sys
INPUT_LIMIT, TRACE_LIMIT, TRACE_WIDTH, COPYUP_LIMIT = 4 << 20, 96, 600, 16

def collect(root, token, action):
    out = dict(status='invalid', truncated=False, trace=[], copyup_trace=[])
    if len(token) != 32 or any(c not in '0123456789abcdef' for c in token) or action not in ('write', 'flatten'):
        return out
    path = root + '/ceph-msgr-rbd-clone-%s-%s.log' % (token, action)
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        out['status'] = 'missing'
        return out
    except OSError:
        return out
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            return out
        with os.fdopen(fd, 'rb', closefd=False) as f:
            if info.st_size > INPUT_LIMIT:
                f.seek(info.st_size - INPUT_LIMIT)
                out['truncated'] = True
            data = f.read(INPUT_LIMIT)
        if out['truncated']:
            data = data.partition(b'\n')[2]
        if data and not data.endswith(b'\n'):
            data = data.rpartition(b'\n')[0]
            out['truncated'] = True
        for raw in data.splitlines():
            line = raw.decode('utf-8', errors='replace')
            marker = line.find('librbd::io::CopyupRequest: ')
            start = line.find('convert_copyup_extent_map: rbd_data.', marker) if marker >= 0 else -1
            if start >= 0:
                message = line[start:]
                if len(message.encode('utf-8')) > TRACE_WIDTH or len(out['copyup_trace']) >= COPYUP_LIMIT:
                    out['truncated'] = True
                else:
                    out['copyup_trace'].append(dict(message=message))
                continue
            start = line.find('osd_op')
            if start < 0 or 'rbd_data.' not in line[start:]:
                continue
            direction = 'send' if ' --> ' in line[:start] else 'receive' if '<== ' in line[:start] else None
            if direction is None:
                continue
            message = line[start:]
            for cut in (' -- 0x', ' ==== '):
                message = message.split(cut, 1)[0]
            if len(message.encode('utf-8')) > TRACE_WIDTH or len(out['trace']) >= TRACE_LIMIT:
                out['truncated'] = True
            else:
                out['trace'].append(dict(direction=direction, message=message))
        out['status'] = 'captured'
    except OSError:
        out = dict(status='read-error', truncated=False, trace=[], copyup_trace=[])
    finally:
        os.close(fd)
    return out
