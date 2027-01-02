"""Owned-pool oracle for osdflags."""
from osd_pool_oracle import RECOVERY_FLAGS, oracle_mode


# osdflags sets or unsets only the norecover and nobackfill OSDMap flags; the
# caller unsets them again.
@oracle_mode
def mode_osdflags(rados, cluster, request, out):
    action = request.get("action")
    if action not in ("set", "unset", "show"):
        raise ValueError("action must be set, unset or show")
    if action != "show":
        for flag in RECOVERY_FLAGS:
            code, _ = rados.mon(cluster, {"prefix": "osd " + action, "key": flag})
            if code < 0:
                raise RuntimeError("native osd %s %s failed: %d %s" % (action, flag, code, rados.last_status))
    dump = rados.dump(cluster)
    flags = [f for f in str(dump.get("flags", "")).split(",") if f]
    return {"epoch": dump["epoch"], "osdmap_flags": flags}
