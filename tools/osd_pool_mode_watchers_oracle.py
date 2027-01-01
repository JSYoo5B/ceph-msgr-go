"""Owned-pool oracle for watchers."""
import subprocess
from osd_pool_oracle import WATCHER_LINE, object_request, oracle_mode, pool_name


# watchers runs the pinned `rados listwatchers` for one owned object and
# reports its entries.
@oracle_mode
def mode_watchers(rados, cluster, request, out, run=subprocess.run):
    """The native watcher list of one owned object (`rados listwatchers`).

    Read-only: the pinned CLI sends one LIST_WATCHERS read to the object's
    primary. Output beyond its bounds or a line of another shape fails.
    """
    if set(request) - {"slot", "object", "namespace"}:
        raise ValueError("watchers takes only slot, object and namespace")
    pool = pool_name(request["slot"])
    _, namespace = object_request(request)
    args = ["rados", "-c", str(rados.root / "ceph.conf"), "-n", "client.test", "--keyring", str(rados.root / "keyring"), "-p", pool]
    if namespace:
        args += ["-N", namespace]
    result = run(args + ["listwatchers", request["object"]], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=30)
    if result.returncode != 0 or len(result.stdout) > 65536 or len(result.stderr) > 4096:
        raise RuntimeError("native listwatchers failed (%d) or exceeded its output bound" % result.returncode)
    entries = []
    for line in result.stdout.decode().splitlines():
        match = WATCHER_LINE.fullmatch(line)
        if not match:
            raise ValueError("unexpected pinned listwatchers output")
        entries.append({"address": match[1], "global_id": int(match[2]), "cookie": int(match[3])})
    return {"watchers": {"pool": pool, "object": request["object"], "namespace": namespace, "entries": entries}}
