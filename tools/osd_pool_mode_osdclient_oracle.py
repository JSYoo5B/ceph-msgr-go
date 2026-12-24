"""Owned-pool oracle mode osdclient: stock librados against a Go OSD role.

Test-only; never product code. It drives the pinned Ceph 20.2.4 (commit
7f793731f1b39eb4f465e960113d2363c311b964) librados C API, on cluster handles
of its own, against a pool whose only OSD is the Go OSD role of
integration/osd_role_client_traffic_test.go, and reports what the native
client observed. The test's consumer answers every operation; this mode
judges nothing. Sources: ceph/ceph/blob/v20.2.4/src/librados/librados_c.cc,
ceph/ceph/blob/v20.2.4/src/librados/IoCtxImpl.cc (watch, notify,
notify_ack), ceph/ceph/blob/v20.2.4/src/osdc/Objecter.cc (handle_osd_map,
handle_osd_backoff, osd_command) and
ceph/ceph/blob/v20.2.4/src/osd/PrimaryLogPG.cc (start_copy, _copy_some).

Steps, each on the handle named:

1. Handle A, whose own messenger log (debug_ms 1, a private file) records
   every message it receives: WRITEFULL, WRITE at an offset, READ and STAT
   of the object, and READ of a missing object (return code reported).
2. Handle A writes the backoff object; the consumer blocks it with
   MOSDBackoff and unblocks it after the client's ACK_BLOCK, after which
   the Objecter resends the write. Its return code and data are reported.
3. Handle A watches the object; handle B notifies it with a payload; the
   watch callback acknowledges with a reply. The notify return code, the
   decoded reply buffer and the callback's view are reported; then A
   unwatches.
4. Handle A sends an OSD command (MCommand) to the Go OSD.
5. Handle B bumps the OSDMap epoch with `osd pool application set` on the
   Go pool; handle A, which asks the MON for no map on its own (Objecter
   subscribes once), then stats the object with its older epoch, and its
   log must show the MOSDMap the Go OSD shared. The Go OSD receives the new
   epoch on its own MON session at a time this mode cannot see, so the
   stat is repeated (at most 20 times, half a second apart) until the log
   shows the map; the number of stats is reported.
6. The rados tool (`rados cp` with a target pool; the C API has no
   COPY_FROM) copies the object into the stock pool with COPY_FROM: the
   stock primary's own Objecter reads it from the Go OSD with COPY_GET.
   The tool's exit code and the destination's bytes (read by handle A) are
   reported, and the destination is removed again.
7. Seed a fresh source on the stock primary and read its bytes and metadata
   independently for the reverse COPY_GET. Handle A deletes the object and reports a later STAT.

Every operation is bounded by rados_osd_op_timeout; nothing is resent by
this oracle (the Objecter itself resends after a backoff).
"""
import ctypes as C
import json
import os
import pathlib
import struct
import subprocess
import tempfile
import threading
import time

from osd_pool_oracle import oracle_mode

MAX_LOG = 16 << 20
MAX_DATA = 64 << 10
NAME_BOUND = 64
KEYS = {"pool", "stock_pool", "osd", "object", "backoff_object", "copy_object", "data", "patch", "patch_offset",
        "notify", "ack", "command", "epoch_key"}


def connect(rados, options):
    lib, cluster = rados.lib, C.c_void_p()
    rados.native.check(lib.rados_create2(C.byref(cluster), b"ceph", b"client.test", 0))
    try:
        rados.native.check(lib.rados_conf_read_file(cluster, os.fsencode(rados.root / "ceph.conf")))
        rados.native.check(lib.rados_conf_set(cluster, b"keyring", os.fsencode(rados.root / "keyring")))
        for key, value in dict({"rados_osd_op_timeout": "60", "rados_mon_op_timeout": "30"}, **options).items():
            rados.native.check(lib.rados_conf_set(cluster, key.encode(), value.encode()))
        rados.native.check(lib.rados_connect(cluster))
    except BaseException:
        lib.rados_shutdown(cluster)
        raise
    return cluster


def map_lines(text, osd):
    """The MOSDMap lines a debug_ms 1 log shows received from osd.<osd>."""
    source, count, epochs = "<== osd.%d " % osd, 0, []
    for line in text.splitlines():
        if source in line and " osd_map(" in line:
            count += 1
            part = line.split(" osd_map(", 1)[1].split(" ", 1)[0].rstrip(")")
            first, _, last = part.partition("..")
            if first.isdigit() and last.isdigit():
                epochs.append([int(first), int(last)])
    return count, epochs


def notify_replies(data):
    """The notify reply buffer (librados notify2): u32 count of (gid u64,
    cookie u64, u32 length, bytes), then u32 count of missed (gid, cookie)."""
    replies, missed, offset = [], [], 0

    def take(fmt):
        nonlocal offset
        size = struct.calcsize(fmt)
        if offset + size > len(data):
            raise ValueError("notify reply buffer truncated")
        value = struct.unpack_from(fmt, data, offset)
        offset += size
        return value

    (count,) = take("<I")
    if count > 64:
        raise ValueError("notify reply count exceeds bound")
    for _ in range(count):
        gid, cookie, length = take("<QQI")
        if length > MAX_DATA or offset + length > len(data):
            raise ValueError("notify reply exceeds bound")
        replies.append({"gid": gid, "cookie": cookie, "data": data[offset:offset + length].decode(errors="replace")})
        offset += length
    (count,) = take("<I")
    if count > 64:
        raise ValueError("notify missed count exceeds bound")
    for _ in range(count):
        gid, cookie = take("<QQ")
        missed.append({"gid": gid, "cookie": cookie})
    if offset != len(data):
        raise ValueError("notify reply buffer has trailing bytes")
    return replies, missed


def check_request(request):
    if set(request) != KEYS:
        raise ValueError("osdclient takes " + ", ".join(sorted(KEYS)))
    for key in ("pool", "stock_pool", "object", "backoff_object", "copy_object", "data", "patch", "notify", "ack", "command", "epoch_key"):
        if type(request[key]) is not str or not 0 < len(request[key]) <= (NAME_BOUND if key not in ("data", "command") else 4096):
            raise ValueError("invalid osdclient " + key)
    for key in ("osd", "patch_offset"):
        if type(request[key]) is not int or not 0 <= request[key] <= 4096:
            raise ValueError("invalid osdclient " + key)


@oracle_mode
def mode_osdclient(rados, cluster, request, out, run=subprocess.run):
    """Stock librados and the stock primary's Objecter against a Go OSD role."""
    check_request(request)
    lib = rados.lib
    p, i, s, u64, char = C.c_void_p, C.c_int, C.c_size_t, C.c_uint64, C.c_char_p
    watch_cb = C.CFUNCTYPE(None, p, u64, u64, u64, p, s)
    error_cb = C.CFUNCTYPE(None, p, u64, i)
    for name, (args, result) in {
        "write": ([p, char, char, s, u64], i), "read": ([p, char, char, s, u64], i),
        "stat": ([p, char, C.POINTER(u64), C.POINTER(C.c_long)], i), "remove": ([p, char], i),
        "watch3": ([p, char, C.POINTER(u64), watch_cb, error_cb, C.c_uint32, p], i), "unwatch2": ([p, u64], i),
        "notify2": ([p, char, char, i, u64, C.POINTER(p), C.POINTER(s)], i),
        "notify_ack": ([p, char, u64, u64, char, i], i),
    }.items():
        function = getattr(lib, "rados_" + name)
        function.argtypes, function.restype = args, result
    log = pathlib.Path("/tmp/ceph-msgr-osdclient-%d.log" % os.getpid())
    log.unlink(missing_ok=True)
    obj, data, patch = request["object"].encode(), request["data"].encode(), request["patch"].encode()
    result = {}
    a = connect(rados, {"log_file": str(log), "log_to_file": "true", "debug_ms": "1/1", "log_to_stderr": "false", "err_to_stderr": "false"})
    b = None
    try:
        b = connect(rados, {})
        io_a, io_b = rados.ioctx(a, request["pool"]), rados.ioctx(b, request["pool"])
        stock = rados.ioctx(a, request["stock_pool"])

        def read(io, name, length=MAX_DATA):
            buffer = C.create_string_buffer(length)
            code = lib.rados_read(io, name, buffer, length, 0)
            return code, buffer.raw[:code].decode(errors="replace") if code > 0 else ""

        def stat(io, name):
            size, mtime = u64(), C.c_long()
            code = lib.rados_stat(io, name, C.byref(size), C.byref(mtime))
            return {"code": code, "size": size.value if code == 0 else 0, "mtime": mtime.value if code == 0 else 0}

        # 1. Data operations.
        result["write_full"] = lib.rados_write_full(io_a, obj, data, len(data))
        result["write"] = lib.rados_write(io_a, obj, patch, len(patch), request["patch_offset"])
        result["read_code"], result["read"] = read(io_a, obj)
        result["stat"] = stat(io_a, obj)
        result["missing_read_code"], _ = read(io_a, b"ceph-msgr-missing")

        # 2. A write the consumer backs off once.
        backoff = request["backoff_object"].encode()
        started = time.monotonic()
        result["backoff_write"] = lib.rados_write_full(io_a, backoff, data, len(data))
        result["backoff_seconds"] = round(time.monotonic() - started, 3)
        result["backoff_read_code"], result["backoff_read"] = read(io_a, backoff)

        # 3. Watch and notify.
        seen, ack = [], request["ack"].encode()

        def on_notify(_arg, notify_id, cookie, notifier, payload, length):
            body = C.string_at(payload, min(length, MAX_DATA)) if payload and length else b""
            code = lib.rados_notify_ack(io_a, obj, notify_id, cookie, ack, len(ack))
            seen.append({"notify_id": notify_id, "cookie": cookie, "notifier": notifier,
                         "payload": body.decode(errors="replace"), "ack_code": code})

        errors = []
        callback, on_error = watch_cb(on_notify), error_cb(lambda _a, cookie, err: errors.append([cookie, err]))
        cookie = u64()
        result["watch"] = lib.rados_watch3(io_a, obj, C.byref(cookie), callback, on_error, 30, None)
        if result["watch"] == 0:
            reply, reply_length = C.c_void_p(), C.c_size_t()
            payload = request["notify"].encode()
            result["notify"] = lib.rados_notify2(io_b, obj, payload, len(payload), 20000, C.byref(reply), C.byref(reply_length))
            try:
                raw = C.string_at(reply, reply_length.value) if reply.value and reply_length.value <= MAX_DATA else b""
            finally:
                if reply.value:
                    lib.rados_buffer_free(reply)
            replies, missed = notify_replies(raw) if raw else ([], [])
            result["notify_replies"], result["notify_missed"] = replies, missed
            result["watch_cookie"], result["watch_seen"] = cookie.value, list(seen)
            result["unwatch"] = lib.rados_unwatch2(io_a, cookie.value)
        result["watch_errors"] = errors

        # 4. An OSD command.
        code, text, status, oversized = rados.osd(a, request["osd"], json.loads(request["command"]), MAX_DATA)
        result["command"] = {"code": code, "output": text.decode(errors="replace"), "status": status, "oversized": oversized}

        # 5. A map the Go OSD shares.
        value = str(time.time_ns())
        code, _ = rados.mon(b, {"prefix": "osd pool application set", "pool": request["pool"], "app": "rados",
                                "key": request["epoch_key"], "value": value})
        result["epoch_bump"] = code
        # The Go OSD learns the new epoch from its own MON subscription, at
        # a time this mode cannot see, and shares maps only once it holds
        # them; so handle A stats again, at most 20 times half a second
        # apart, until its log shows a map from the Go OSD.
        result["stale_stats"] = 0
        for _ in range(20):
            result["stale_stat"] = stat(io_a, obj)
            result["stale_stats"] += 1
            if map_lines(log.read_text(errors="replace") if log.stat().st_size <= MAX_LOG else "", request["osd"])[0]:
                break
            time.sleep(0.5)

        # 6. Copy into the stock pool through the stock primary's Objecter.
        copy = request["copy_object"].encode()
        # The C API has no COPY_FROM write op; the rados tool's cp sends it
        # (ceph/ceph/blob/v20.2.4/src/tools/rados/rados.cc do_copy).
        args = ["rados", "-c", str(rados.root / "ceph.conf"), "-n", "client.test", "--keyring", str(rados.root / "keyring"),
                "-p", request["pool"], "--target-pool", request["stock_pool"], "cp", request["object"], request["copy_object"]]
        proc = run(args, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=90)
        result["copy_from"] = proc.returncode
        result["copy_stderr"] = proc.stderr.decode(errors="replace")[-512:]
        result["copy_read_code"], result["copy_read"] = read(stock, copy)
        result["copy_remove"] = lib.rados_remove(stock, copy)

        # Reverse direction. The Go session removes this object after copying.
        source = request["copy_object"]
        payload = data * 32
        rados.native.check(lib.rados_write_full(stock, copy, payload, len(payload)))
        base = args[:args.index("-p")] + ["-p", request["stock_pool"]]

        def cli(*parts):
            return run(base + list(parts), check=True, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                       stderr=subprocess.PIPE, timeout=30).stdout

        attrs, entries = {}, {}
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory) / "value"
            for key in ("first", "second"):
                cli("setxattr", source, key, "attr-" + key)
                attrs[key] = cli("getxattr", source, key).decode()
                cli("setomapval", source, key, "omap-" + key)
                cli("getomapval", source, key, str(path))
                entries[key] = path.read_text()
                path.unlink()
            cli("setomapheader", source, "header")
            cli("getomapheader", source, str(path))
            header = path.read_text()
        n, content = read(stock, copy)
        metadata = stat(stock, copy)
        if n != len(payload) or metadata["code"] != 0 or metadata["size"] != n:
            raise ValueError("stock copy source readback failed")
        result["source"] = dict(name=source, data=content, attrs=attrs, entries=entries,
                                header=header, mtime=metadata["mtime"], size=n)

        # 7. Delete.
        result["remove"] = lib.rados_remove(io_a, obj)
        result["removed_stat"] = stat(io_a, obj)
        for io in (io_a, io_b, stock):
            lib.rados_ioctx_destroy(io)
    finally:
        if b is not None:
            lib.rados_shutdown(b)
        lib.rados_shutdown(a)
    try:
        if log.stat().st_size > MAX_LOG:
            raise ValueError("native messenger log exceeds bound")
        result["shared_maps"], result["shared_epochs"] = map_lines(log.read_text(errors="replace"), request["osd"])
    finally:
        log.unlink(missing_ok=True)
    return {"osd_client": result}
