"""Owned-pool oracle for quota."""
from osd_pool_oracle import integer, oracle_mode, pool_name


@oracle_mode
def mode_quota(rados, cluster, request, out):
    name = pool_name(request["slot"])
    limit = integer(request["max_objects"], 0, 1 << 20, "max_objects")
    code, _ = rados.mon(cluster, {"prefix": "osd pool set-quota", "pool": name, "field": "max_objects", "val": str(limit)})
    if code < 0:
        raise RuntimeError("native quota change failed: %d" % code)
    return {"pool": name, "max_objects": limit}
