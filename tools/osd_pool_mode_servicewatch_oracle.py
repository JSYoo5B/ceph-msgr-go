"""Owned-pool oracle for servicewatch."""
import json
from osd_pool_oracle import SERVICE_NAME, integer, oracle_mode, string_map


# servicewatch polls the native MON `service dump` and MGR `service status`
# until a named service daemon matches the expected metadata/status/task
# status, or is absent, and reports the last native observation; it registers
# nothing.
@oracle_mode
def mode_servicewatch(rados, cluster, request, out):
    # Observe a service daemon registered by another client (the Go client under
    # test) through the native MON service map and the MGR's service status.
    import time
    service, daemon = request["service"], request["daemon"]
    if type(service) is not str or type(daemon) is not str or not SERVICE_NAME.fullmatch(service) or not SERVICE_NAME.fullmatch(daemon):
        raise ValueError("invalid service or daemon name")
    if request["expect"] not in ("present", "absent"):
        raise ValueError("invalid expectation")
    wait = integer(request["wait_seconds"], 1, 90, "wait_seconds")
    stable = integer(request.get("stable_seconds", 0), 0, 10, "stable_seconds")
    if stable >= wait:
        raise ValueError("stable_seconds must be shorter than wait_seconds")
    want_metadata = string_map(request.get("metadata", {}), "metadata")
    want_status = string_map(request.get("status", {}), "status")
    want_task = string_map(request.get("task_status", {}), "task_status")
    exact_status = request.get("exact_status", False)
    if type(exact_status) is not bool:
        raise ValueError("invalid exact_status")
    after_beacon = request.get("after_beacon", "")
    if type(after_beacon) is not str or len(after_beacon) > 64 or "\0" in after_beacon:
        raise ValueError("invalid after_beacon")
    deadline = time.monotonic() + wait
    observed = {}
    matched_since, observations = None, 0
    while True:
        code, text = rados.mon(cluster, {"prefix": "service dump", "format": "json"})
        dump = json.loads(text) if code == 0 else {}
        entry = dump.get("services", {}).get(service, {}).get("daemons", {}).get(daemon)
        status_entry, status_code = None, None
        if entry is not None:
            status_code, status_text = rados.mgr(cluster, {"prefix": "service status", "format": "json"})
            if status_code == 0:
                document = json.loads(status_text)
                status_entry = document.get("service_status", document).get(service, {}).get(daemon)
        observed = {"dump_code": code, "dump_epoch": dump.get("epoch"), "entry": entry,
                    "status_code": status_code, "status_entry": status_entry}
        if request["expect"] == "absent":
            matched = code == 0 and entry is None
        else:
            status_matches = (status_entry is not None and status_entry.get("status") == want_status
                              if exact_status else (not want_status or (status_entry is not None
                                  and all(status_entry.get("status", {}).get(k) == v for k, v in want_status.items()))))
            beacon = status_entry.get("last_beacon") if status_entry is not None else None
            beacon_matches = not after_beacon or (type(beacon) is str and beacon > after_beacon)
            matched = (entry is not None
                       and all(entry.get("metadata", {}).get(k) == v for k, v in want_metadata.items())
                       and all(entry.get("task_status", {}).get(k) == v for k, v in want_task.items())
                       and status_matches and beacon_matches)
        observations += 1
        now = time.monotonic()
        if not matched:
            matched_since = None
        elif matched_since is None:
            matched_since = now
        duration = 0 if matched_since is None else now - matched_since
        settled = matched and duration >= stable
        if settled or now >= deadline:
            return dict(observed, matched=settled, expect=request["expect"],
                        matched_for_seconds=duration, observations=observations)
        time.sleep(1)
