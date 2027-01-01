"""Owned-pool oracle for snapshot."""
import ctypes as C
import osd_xattr_native as xattr
from osd_pool_oracle import oracle_mode, pool_name


@oracle_mode
def mode_snapshot(rados, cluster, request, out):
    pool = pool_name(request["slot"])
    snap = request["name"]
    xattr.identity(snap, "snapshot")
    action = request["action"]
    if action not in ("create", "remove"):
        raise ValueError("invalid pool snapshot action")
    io = rados.ioctx(cluster, pool)
    try:
        function = rados.lib.rados_ioctx_snap_create if action == "create" else rados.lib.rados_ioctx_snap_remove
        rados.native.check(function(io, snap.encode()))
        result = {"pool": pool, "name": snap, "action": action}
        if action == "create":
            snap_id = C.c_uint64()
            rados.native.check(rados.lib.rados_ioctx_snap_lookup(io, snap.encode(), C.byref(snap_id)))
            result["snap_id"] = snap_id.value
        return result
    finally:
        rados.lib.rados_ioctx_destroy(io)
