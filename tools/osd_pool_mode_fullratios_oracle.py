"""Owned-pool oracle for fullratios."""
from osd_pool_oracle import RATIO_COMMANDS, SLOTS, find_pool, oracle_mode, pool_name


# fullratios changes the cluster-wide nearfull/backfillfull/full ratios of the
# disposable fixture; the caller restores the values it reported first.
@oracle_mode
def mode_fullratios(rados, cluster, request, out):
    wanted = request.get("set")
    if wanted is not None:
        if not isinstance(wanted, dict) or set(wanted) != {name for name, _ in RATIO_COMMANDS}:
            raise ValueError("set needs exactly nearfull, backfillfull and full")
        values = [wanted[name] for name, _ in RATIO_COMMANDS]
        if any(type(v) is not float or not 0 < v <= 1 for v in values) or not values[0] <= values[1] <= values[2]:
            raise ValueError("ratios must be ordered floats in (0, 1]")
        # Raise full first and lower it last so the order never inverts.
        order = RATIO_COMMANDS if wanted["full"] <= rados.dump(cluster)["full_ratio"] else tuple(reversed(RATIO_COMMANDS))
        for name, prefix in order:
            code, _ = rados.mon(cluster, {"prefix": prefix, "ratio": wanted[name]})
            if code < 0:
                raise RuntimeError("native %s failed: %d %s" % (prefix, code, rados.last_status))
    dump = rados.dump(cluster)
    owned = {}
    for slot in SLOTS:
        pool = find_pool(dump, pool_name(slot))
        if pool is not None:
            owned[str(slot)] = pool.get("flags_names", "")
    full = sorted(o["osd"] for o in dump.get("osds", []) if isinstance(o, dict) and "full" in o.get("state", []))
    return {"nearfull_ratio": dump["nearfull_ratio"], "backfillfull_ratio": dump["backfillfull_ratio"],
            "full_ratio": dump["full_ratio"], "epoch": dump["epoch"], "full_osds": full, "owned_flags": owned}
