"""Owned-pool oracle for observe."""
import ctypes as C
from osd_pool_oracle import integer, object_request, oracle_mode, pool_name


@oracle_mode
def mode_observe(rados, cluster, request, out):
    pool = pool_name(request["slot"])
    name, namespace = object_request(request)
    io = rados.ioctx(cluster, pool, namespace)
    try:
        snap_id = request.get("snap_id")
        if snap_id:
            rados.lib.rados_ioctx_snap_set_read(io, integer(snap_id, 1, (1 << 64) - 3, "snap_id"))
        snap = request.get("snap")
        if snap:
            snap_id = C.c_uint64()
            rados.native.check(rados.lib.rados_ioctx_snap_lookup(io, snap.encode(), C.byref(snap_id)))
            rados.lib.rados_ioctx_snap_set_read(io, snap_id.value)
        return {"pool": pool, "object": request["object"], "state": rados.native.snapshot(io, name, [])}
    finally:
        rados.lib.rados_ioctx_destroy(io)
