"""Owned-pool oracle for servicemetadata."""
import json
from osd_pool_oracle import SERVICE_NAME, integer, oracle_mode, string_map


# servicemetadata prepares/restores the native selftest module and reads only
# a fixed get_metadata expression for the exclusive MGR service fixture.
@oracle_mode
def mode_servicemetadata(rados, cluster, request, out):
    # get_metadata is not exposed by cli_api. The disposable fixture alone
    # enables the upstream selftest module, using only a fixed read expression.
    # No source text or arbitrary command is accepted from the requester.
    import time
    action = request["action"]
    if action in ("prepare", "restore"):
        code, text = rados.mon(cluster, {"prefix": "mgr module ls", "format": "json"})
        if code != 0:
            raise RuntimeError("native module inventory failed: %d" % code)
        enabled = "selftest" in json.loads(text)["enabled_modules"]
        if action == "restore":
            if enabled:
                code, _ = rados.mon(cluster, {"prefix": "mgr module disable", "module": "selftest"})
                if code != 0:
                    raise RuntimeError("native selftest restoration failed: %d" % code)
            code, text = rados.mon(cluster, {"prefix": "mgr module ls", "format": "json"})
            if code != 0 or "selftest" in json.loads(text)["enabled_modules"]:
                raise RuntimeError("native selftest removal was not observed")
            return {"restored": True}
        if not enabled:
            code, _ = rados.mon(cluster, {"prefix": "mgr module enable", "module": "selftest"})
            if code != 0:
                raise RuntimeError("native selftest preparation failed: %d" % code)
        deadline = time.monotonic() + 45
        while True:
            code, _ = rados.mgr(cluster, {"prefix": "mgr self-test python-version"})
            if code == 0:
                return {"ready": True, "module_enabled_by_test": not enabled}
            if time.monotonic() >= deadline:
                raise RuntimeError("native selftest command did not become ready: %d" % code)
            time.sleep(1)
    if action != "observe":
        raise ValueError("invalid metadata action")
    service, daemon = request["service"], request["daemon"]
    if type(service) is not str or type(daemon) is not str or not SERVICE_NAME.fullmatch(service) or not SERVICE_NAME.fullmatch(daemon):
        raise ValueError("invalid service or daemon name")
    wanted = string_map(request["metadata"], "metadata")
    if "hostname" in wanted:
        raise ValueError("hostname is reserved by the native metadata projection")
    wait = integer(request["wait_seconds"], 1, 45, "wait_seconds")
    expression = "print(__import__('json').dumps(mgr.get_metadata(%r, %r)))" % (service, daemon)
    deadline, observations = time.monotonic() + wait, 0
    while True:
        code, text = rados.mgr(cluster, {"prefix": "mgr self-test eval", "s": expression})
        metadata = json.loads(text) if code == 0 else None
        observations += 1
        # The native projection adds hostname separately. All caller-supplied
        # metadata must match exactly, including removal of previous keys.
        matched = (type(metadata) is dict
                   and {k: v for k, v in metadata.items() if k != "hostname"} == wanted)
        if matched or time.monotonic() >= deadline:
            return {"matched": matched, "metadata_code": code,
                    "daemon_metadata": metadata, "observations": observations}
        time.sleep(1)
