"""Owned-pool oracle for inconsistent."""
import json
import re
import subprocess
from osd_pool_oracle import SLOTS, find_pool, oracle_mode, pool_name


# inconsistent runs the native `rados list-inconsistent-obj` for one
# owned-pool PG and reports its interval and object names.
@oracle_mode
def mode_inconsistent(rados, cluster, request, out):
    pgid = request.get("pgid")
    if not isinstance(pgid, str) or not re.fullmatch(r"[0-9]{1,10}\.[0-9a-f]{1,8}", pgid):
        raise ValueError("pgid must be <pool>.<hex seed>")
    dump = rados.dump(cluster)
    owned = {find_pool(dump, pool_name(slot))["pool"] for slot in SLOTS if find_pool(dump, pool_name(slot))}
    if int(pgid.split(".")[0]) not in owned:
        raise ValueError("pgid is not in an owned pool")
    result = {"pgid": pgid}
    for key, command in (("objects", "list-inconsistent-obj"), ("snapsets", "list-inconsistent-snapset")):
        proc = subprocess.run(["rados", "-c", str(rados.root / "ceph.conf"), "--keyring", str(rados.root / "keyring"), "--id", "test",
                               command, pgid, "--format=json"], stdin=subprocess.DEVNULL, capture_output=True, timeout=60)
        if proc.returncode != 0:
            text = proc.stderr.decode("utf-8", "replace")[-300:]
            result[key] = {"code": -2 if "No scrub information" in text else -1, "stderr": text}
            continue
        raw = json.loads(proc.stdout)
        if key == "objects":
            names = [item.get("object", {}).get("name", "") for item in raw.get("inconsistents", [])]
        else:
            names = [item.get("name", "") for item in raw.get("inconsistents", [])]
        result[key] = {"code": 0, "interval": raw.get("epoch"), "names": names}
    return result
