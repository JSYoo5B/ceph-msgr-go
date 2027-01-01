"""Owned-pool oracle for selfmanaged."""
import ctypes as C
from osd_pool_oracle import integer, oracle_mode, pool_name


@oracle_mode
def mode_selfmanaged(rados, cluster, request, out):
    pool = pool_name(request["slot"])
    action = request["action"]
    io = rados.ioctx(cluster, pool)
    try:
        if action == "create":
            snap_id = C.c_uint64()
            code = rados.lib.rados_ioctx_selfmanaged_snap_create(io, C.byref(snap_id))
            rados.native.check(code)
            return {"pool": pool, "action": action, "snap_id": snap_id.value}
        if action == "remove":
            snap = integer(request["snap_id"], 1, (1 << 64) - 3, "snap_id")
            rados.native.check(rados.lib.rados_ioctx_selfmanaged_snap_remove(io, snap))
            return {"pool": pool, "action": action, "snap_id": snap}
        raise ValueError("invalid self-managed snapshot action")
    finally:
        rados.lib.rados_ioctx_destroy(io)
