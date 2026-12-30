"""Read the first owned pool through the stock librados C client."""
import ctypes as C
import json

from osd_pool_oracle import oracle_mode, pool_name


class PoolStat(C.Structure):
    # Layout determined from Ceph v20.2.4 src/include/rados/librados.h,
    # 7f793731f1b39eb4f465e960113d2363c311b964 (LGPL-2.1).
    _fields_ = [(field, C.c_uint64) for field in (
        "num_bytes", "num_kb", "num_objects", "num_object_clones",
        "num_object_copies", "num_objects_missing_on_primary",
        "num_objects_unfound", "num_objects_degraded", "num_rd", "num_rd_kb",
        "num_wr", "num_wr_kb", "num_user_bytes", "compressed_bytes_orig",
        "compressed_bytes", "compressed_bytes_alloc")]


@oracle_mode
def mode_poolstats(rados, cluster, request, out):
    """Return the librados object count and the pool's entry in the MGR's PG dump.

    The entry is what `ceph pg dump pools --format json` prints. It is null
    until the MGR has the pool's statistics.
    """
    if request:
        raise ValueError("poolstats takes no arguments")
    stat = PoolStat()
    read = rados.lib.rados_ioctx_pool_stat
    read.argtypes = [C.c_void_p, C.POINTER(PoolStat)]
    read.restype = C.c_int
    pool_id = rados.lib.rados_ioctx_get_id
    pool_id.argtypes, pool_id.restype = [C.c_void_p], C.c_int64
    name = pool_name(1)
    io = rados.ioctx(cluster, name)
    try:
        rados.native.check(read(io, C.byref(stat)))
        code, raw = rados.mgr(cluster, {"prefix": "pg dump", "dumpcontents": ["pools"], "format": "json"})
        rados.native.check(code)
        pool = pool_id(io)
        entries = [e for e in json.loads(raw)["pool_stats"] if e["poolid"] == pool]
        return {"pool": name, "num_objects": stat.num_objects, "pool_stats": entries[0] if entries else None}
    finally:
        rados.lib.rados_ioctx_destroy(io)
