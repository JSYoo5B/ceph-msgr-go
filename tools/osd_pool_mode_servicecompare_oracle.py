"""Owned-pool oracle for servicecompare."""
import ctypes as C
import json

from osd_pool_oracle import SERVICE_NAME, oracle_mode, service_dictionary


# servicecompare independently registers a native service with the Go caller's
# fields, observes exact status replacements and confirms removal after
# shutdown.
@oracle_mode
def mode_servicecompare(rados, cluster, request, out):
    from osd_pool_mode_servicewatch_oracle import mode_servicewatch
    # A separate native registration handle is shut down exactly once. The
    # original handle remains an independent MON/MGR observer of its removal.
    import time
    service, daemon = request["service"], request["daemon"]
    if type(service) is not str or type(daemon) is not str or not SERVICE_NAME.fullmatch(service) or not SERVICE_NAME.fullmatch(daemon):
        raise ValueError("invalid service or daemon name")
    metadata = service_dictionary(request["metadata"], "metadata")
    statuses = request["statuses"]
    if type(statuses) is not dict or set(statuses) != {"initial", "replacement", "empty"} or statuses["empty"] != {}:
        raise ValueError("invalid comparison status phases")
    encoded = {phase: service_dictionary(statuses[phase], "status") for phase in statuses}
    register, update = rados.lib.rados_service_register, rados.lib.rados_service_update_status
    register.argtypes, register.restype = [C.c_void_p, C.c_char_p, C.c_char_p, C.c_char_p], C.c_int
    update.argtypes, update.restype = [C.c_void_p, C.c_char_p], C.c_int
    native = rados.connect()
    result = {"metadata": {}, "statuses": {}}
    try:
        rados.native.check(register(native, service.encode(), daemon.encode(), metadata))
        for phase in ("initial", "replacement", "empty"):
            rados.native.check(update(native, encoded[phase]))
            observed = mode_servicewatch(rados, cluster, {
                "service": service, "daemon": daemon, "expect": "present", "wait_seconds": 20,
                "metadata": request["metadata"], "status": statuses[phase], "exact_status": True}, out)
            if not observed["matched"]:
                raise RuntimeError("native comparison status did not match: " + phase)
            entry = observed["entry"]
            if phase == "initial":
                # librados also collects system metadata. Retain only fields
                # supplied for comparison, never the native host inventory.
                result.update(gid=entry["gid"], start_epoch=entry["start_epoch"], dump_epoch=observed["dump_epoch"])
                result["metadata"] = {k: entry["metadata"][k] for k in request["metadata"]}
            elif entry["gid"] != result["gid"] or entry["start_epoch"] != result["start_epoch"]:
                raise RuntimeError("native registration identity changed during comparison")
            result["statuses"][phase] = observed["status_entry"]["status"]
    finally:
        rados.lib.rados_shutdown(native)
    # The void shutdown API is not a removal acknowledgement. Preserve an
    # independent post-return observation and allow the native beacon grace.
    started = time.monotonic()
    code, text = rados.mon(cluster, {"prefix": "service dump", "format": "json"})
    if code != 0:
        raise RuntimeError("native post-shutdown observation failed: %d" % code)
    entry = json.loads(text).get("services", {}).get(service, {}).get("daemons", {}).get(daemon)
    result["present_after_shutdown"] = entry is not None
    if entry is not None and entry["gid"] != result["gid"]:
        raise RuntimeError("native identity changed after shutdown")
    gone = mode_servicewatch(rados, cluster, {"service": service, "daemon": daemon,
        "expect": "absent", "wait_seconds": 90, "stable_seconds": 3}, out)
    result["removed"] = gone["matched"]
    result["absence_seconds"] = gone["matched_for_seconds"]
    result["removal_seconds"] = time.monotonic() - started
    if not result["removed"]:
        raise RuntimeError("native registration remains after shutdown")
    return {"comparison": result}
