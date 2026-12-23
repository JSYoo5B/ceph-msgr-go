"""Read the first owned pool through the stock librados C client."""
import ctypes as C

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
    """Return object count without converting librados storage accounting."""
    if request:
        raise ValueError("poolstats takes no arguments")
    stat = PoolStat()
    read = rados.lib.rados_ioctx_pool_stat
    read.argtypes = [C.c_void_p, C.POINTER(PoolStat)]
    read.restype = C.c_int
    name = pool_name(1)
    io = rados.ioctx(cluster, name)
    try:
        rados.native.check(read(io, C.byref(stat)))
        return {"pool": name, "num_objects": stat.num_objects}
    finally:
        rados.lib.rados_ioctx_destroy(io)
