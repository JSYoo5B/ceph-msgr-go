"""Owned-pool oracle for mgrstate."""
import json
from osd_pool_oracle import integer, oracle_mode


# mgrstate projects native MON MgrMap identity and flags without contacting a
# MGR.
@oracle_mode
def mode_mgrstate(rados, cluster, request, out):
    # MON-only observation remains usable while MGR activation is disabled.
    code, text = rados.mon(cluster, {"prefix": "mgr dump", "format": "json"})
    if code != 0:
        raise RuntimeError("native MGR state observation failed: %d" % code)
    raw = json.loads(text)
    state = {key: raw[key] for key in ("epoch", "flags", "available", "active_name", "active_gid")}
    integer(state["epoch"], 1, (1 << 32) - 1, "MGR epoch")
    integer(state["flags"], 0, (1 << 64) - 1, "MGR flags")
    integer(state["active_gid"], 0, (1 << 64) - 1, "MGR GID")
    if (type(state["available"]) is not bool or type(state["active_name"]) is not str
            or len(state["active_name"]) > 255 or "\0" in state["active_name"]
            or bool(state["active_gid"]) != bool(state["active_name"])
            or state["available"] and not state["active_gid"]):
        raise ValueError("inconsistent native MGR identity")
    return {"manager_map": state}
