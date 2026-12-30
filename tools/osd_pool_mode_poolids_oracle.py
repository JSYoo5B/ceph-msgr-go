"""List the pools of one OSD map by ID through the stock librados C client."""
from osd_pool_oracle import integer, json_mon, oracle_mode


@oracle_mode
def mode_poolids(rados, cluster, request, out):
    """Return every pool of the current map, or of the map of a given epoch."""
    if set(request) - {"epoch"}:
        raise ValueError("poolids takes only an epoch")
    command = {"prefix": "osd dump"}
    if "epoch" in request:
        command["epoch"] = integer(request["epoch"], 1, 2**31 - 1, "epoch")
    dump = json_mon(rados, cluster, command, "osd dump")
    if "epoch" in request and dump["epoch"] != request["epoch"]:
        raise RuntimeError("native osd dump answered with another epoch")
    return {"epoch": dump["epoch"], "pool_names": {str(pool["pool"]): pool["pool_name"] for pool in dump["pools"]}}
