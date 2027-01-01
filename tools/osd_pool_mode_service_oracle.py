"""Owned-pool oracle for service."""
import ctypes as C
import json
import osd_xattr_native as xattr
from osd_pool_oracle import integer, oracle_mode


@oracle_mode
def mode_service(rados, cluster, request, out):
    # Register a service daemon as a native client does (an RGW or mirror
    # daemon uses the same call), keep the connection long enough for the MGR
    # to publish it, then read the MON's service map dump.
    import time
    daemon = request["daemon"]
    xattr.identity(daemon, "daemon")
    hold = integer(request["hold_seconds"], 1, 60, "hold_seconds")
    rados.lib.rados_service_register.argtypes = [C.c_void_p, C.c_char_p, C.c_char_p, C.c_char_p]
    rados.lib.rados_service_register.restype = C.c_int
    metadata = b"ceph_msgr_role\x00oracle\x00ceph_msgr_daemon\x00" + daemon.encode() + b"\x00\x00"
    rados.native.check(rados.lib.rados_service_register(cluster, b"ceph-msgr", daemon.encode(), metadata))
    # Hold the registration for the whole window so a concurrent watcher sees
    # it; record the first MON dump that lists the daemon.
    deadline = time.monotonic() + hold
    dump = None
    while time.monotonic() < deadline:
        if dump is None:
            code, text = rados.mon(cluster, {"prefix": "service dump", "format": "json"})
            if code == 0:
                current = json.loads(text)
                if daemon in current.get("services", {}).get("ceph-msgr", {}).get("daemons", {}):
                    dump = current
        time.sleep(1)
    return {"service_dump": dump}
