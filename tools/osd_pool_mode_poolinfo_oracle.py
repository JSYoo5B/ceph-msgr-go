"""Owned-pool oracle for poolinfo."""
from osd_pool_oracle import find_pool, oracle_mode, pool_name


@oracle_mode
def mode_poolinfo(rados, cluster, request, out):
    name = pool_name(request["slot"])
    dump = rados.dump(cluster)
    pool = find_pool(dump, name)
    if pool is None:
        raise RuntimeError("owned pool is missing")
    return {"pool": name, "pool_id": pool["pool"], "flags": pool["flags"], "flag_names": pool.get("flags_names", ""),
            "epoch": dump["epoch"], "quota_max_objects": pool.get("quota_max_objects"),
            "snap_seq": pool.get("snap_seq"), "snap_mode": pool.get("snap_mode"), "pool_snaps": pool.get("pool_snaps", []),
            "removed_snaps": pool.get("removed_snaps"), "removed_snaps_queue": pool.get("removed_snaps_queue", [])}
