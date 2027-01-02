"""Owned-pool oracle for versions."""
import json
from osd_pool_oracle import oracle_mode


@oracle_mode
def mode_versions(rados, cluster, request, out):
    # Map epochs as the native CLI path reports them: each is the committed
    # version of the MON service MMonGetVersion reads.
    result = {}
    for key, prefix in (("osdmap", "osd dump"), ("monmap", "mon dump"), ("fsmap", "fs dump")):
        code, text = rados.mon(cluster, {"prefix": prefix, "format": "json"})
        if code < 0:
            raise RuntimeError("native %s failed: %d" % (prefix, code))
        result[key] = json.loads(text)["epoch"]
    return {"epochs": result}
