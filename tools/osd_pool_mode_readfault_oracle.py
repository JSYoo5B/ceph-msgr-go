"""Owned-pool oracle mode readfault: store read faults on one owned object.

Test-only; never product code. Each call does exactly one of:

- ``config``: set (value "true") or remove (value null) one OSD's
  ``bluestore_debug_inject_read_err`` through the MON (``config set`` or
  ``config rm`` for who ``osd.<id>``), then read the OSD's effective value
  once with ``config get``. Without that option BlueStore ignores injected
  data errors (Ceph v20.2.4, src/os/bluestore/BlueStore.h
  _debug_data_eio).
- ``inject``: the pinned test hook ``injectdataerr`` on one OSD for one
  object of an owned pool, or for one shard of it: BlueStore reads of that
  object (shard) return -EIO while the option is set, until the object is
  removed (src/osd/OSD.cc TestOpsSocketHook::test_ops,
  src/os/bluestore/BlueStore.cc read and readv). The pinned EC read inject
  ``injectecreaderr`` type 0 is not offered: in Ceph v20.2.4 it aborted the
  EC primary in ECBackend::handle_sub_read_reply (std::out_of_range) on
  the first sub-read reply it failed. The OSD's reply text is returned as
  it is.
- ``historic``: one ``dump_historic_ops`` of one OSD and the client ops on
  the head of one owned object in it, each with its request ID and its
  complete event list, and the descriptions of the EC sub-reads (an EC
  primary's MOSDECSubOpRead to that OSD) that name the head. The history is bounded (osd_op_history_size and
  osd_op_history_duration), so an op it does not hold is not shown absent.
- ``pgstats``: one ``pg query`` of an owned PG's primary and its state and
  the stat_sum counters num_objects_recovered and num_objects_repaired
  (src/osd/osd_types.cc object_stat_sum_t::dump).

It judges nothing; the caller restores what it set.
"""
import json
import re

import osd_pg_history_oracle as history
import osd_xattr_native as xattr
from osd_pool_oracle import SLOTS, find_pool, integer, oracle_mode, pool_name

MAX_HISTORY = 4 << 20
MAX_QUERY = 4 << 20
MAX_OPS = 4096
MAX_EVENTS = 128
MAX_DESCRIPTION = 16384
OPTION = "bluestore_debug_inject_read_err"
PGID = re.compile(r"[0-9]{1,10}\.[0-9a-f]{1,8}")
REQID = re.compile(r"osd_op\((client\.[0-9]{1,20}\.[0-9]{1,10}:[0-9]{1,20}) ")


def object_name(request):
    """The object name as text: the hooks and the op descriptions print it."""
    xattr.identity(request.get("object"), "object")
    name = request["object"]
    if "/" in name or ":" in name or not name.isprintable():
        raise ValueError("a read-fault object is a printable name without '/' or ':'")
    return name


def osd_id(request):
    return integer(request.get("osd"), 0, (1 << 20), "osd")


def fields(request, allowed, action):
    if set(request) - allowed - {"action"}:
        raise ValueError("readfault %s takes only %s" % (action, ", ".join(sorted(allowed))))


def owned_pool(rados, cluster, slot):
    descriptor = find_pool(rados.dump(cluster), pool_name(slot))
    if descriptor is None:
        raise RuntimeError("owned pool is missing")
    return descriptor


def config(rados, cluster, request):
    fields(request, {"osd", "value"}, "config")
    osd, value = osd_id(request), request.get("value")
    if value not in ("true", None):
        raise ValueError("config sets true or removes the option")
    command = {"prefix": "config set", "who": "osd.%d" % osd, "name": OPTION, "value": value} if value else \
        {"prefix": "config rm", "who": "osd.%d" % osd, "name": OPTION}
    code, _ = rados.mon(cluster, command)
    if code < 0:
        raise RuntimeError("native %s failed: %d %s" % (command["prefix"], code, rados.last_status))
    code, raw, status, oversized = rados.osd(cluster, osd, {"prefix": "config get", "var": OPTION, "format": "json"}, 4096)
    if code != 0 or oversized is not None:
        raise RuntimeError("native config get failed (%d): %s" % (code, status))
    document = json.loads(raw)
    if not isinstance(document, dict) or set(document) != {OPTION} or document[OPTION] not in ("true", "false"):
        raise ValueError("native config get reply is not the option's value")
    return {"osd": osd, "command": command["prefix"], "effective": document[OPTION]}


def inject(rados, cluster, request):
    fields(request, {"osd", "command", "slot", "object", "shard"}, "inject")
    osd, command = osd_id(request), request.get("command")
    if command != "injectdataerr":
        raise ValueError("inject sends injectdataerr only")
    name = object_name(request)
    pool = pool_name(request["slot"])
    owned_pool(rados, cluster, request["slot"])
    native = {"prefix": command, "pool": pool, "objname": name}
    if "shard" in request:
        native["shardid"] = integer(request.get("shard"), 0, 255, "shard")
    code, raw, status, oversized = rados.osd(cluster, osd, native, 4096)
    if oversized is not None:
        raise ValueError("native inject reply exceeds its bound")
    text = (raw.decode(errors="replace") + status).strip()
    return {"osd": osd, "command": native, "code": code, "output": text[:512]}


def complete_events(events):
    """Event names of a matched op, only when the list is whole and ends in done."""
    if not isinstance(events, list) or not events or len(events) > MAX_EVENTS:
        raise ValueError("native op history of a matched op has no complete event list")
    names = []
    for event in events:
        name = event.get("event") if isinstance(event, dict) else None
        if not isinstance(name, str) or not name or len(name) > MAX_DESCRIPTION:
            raise ValueError("native op history of a matched op has a malformed event")
        names.append(name)
    if names[-1] != "done":
        raise ValueError("native op history of a matched op does not end with done")
    return names


def client_ops(document, name):
    """The client ops and the EC sub-reads of one dump_historic_ops document
    on the head of name. A sub-read prints its whole ECSubRead, the object
    among to_read (src/messages/MOSDECSubOpRead.h, src/osd/ECMsgTypes.cc)."""
    if not isinstance(document, dict) or not isinstance(document.get("ops"), list) or len(document["ops"]) > MAX_OPS:
        raise ValueError("native op history exceeds its schema or count bound")
    head = ":::%s:head" % name
    found, subreads = [], []
    for op in document["ops"]:
        description = op.get("description") if isinstance(op, dict) else None
        if not isinstance(description, str) or len(description) > MAX_DESCRIPTION or head not in description:
            continue
        if description.startswith("MOSDECSubOpRead(") and re.search(re.escape(head) + r"[=,} ]", description):
            subreads.append(description)
            continue
        match = REQID.match(description)
        if not match or head + " " not in description:
            continue
        data = op.get("type_data") if isinstance(op.get("type_data"), dict) else {}
        found.append({"reqid": match[1], "description": description, "events": complete_events(data.get("events"))})
    return found, subreads


def historic(rados, cluster, request):
    fields(request, {"osd", "object"}, "historic")
    osd, name = osd_id(request), object_name(request)
    code, raw, status, oversized = rados.osd(cluster, osd, {"prefix": "dump_historic_ops", "format": "json"}, MAX_HISTORY)
    if code != 0 or oversized is not None:
        raise RuntimeError("native dump_historic_ops failed (%d): %s" % (code, status))
    ops, subreads = client_ops(history.strict_document(raw, MAX_HISTORY), name)
    return {"osd": osd, "object": name, "ops": ops, "subreads": subreads}


def counter(stats, key):
    value = stats.get(key) if isinstance(stats, dict) else None
    if type(value) is not int or value < 0:
        raise ValueError("pg query stat_sum has no %s" % key)
    return value


def pgstats(rados, cluster, request):
    fields(request, {"osd", "pgid"}, "pgstats")
    osd, pgid = osd_id(request), request.get("pgid")
    if not isinstance(pgid, str) or not PGID.fullmatch(pgid):
        raise ValueError("pgid must be <pool>.<hex seed>")
    dump = rados.dump(cluster)
    owned = {p["pool"] for p in (find_pool(dump, pool_name(slot)) for slot in SLOTS) if p}
    if int(pgid.split(".")[0]) not in owned:
        raise ValueError("pgid is not a PG of an owned pool")
    code, raw, status, oversized = rados.osd(cluster, osd, {"prefix": "pg", "pgid": pgid, "cmd": "query", "format": "json"}, MAX_QUERY)
    if code != 0 or oversized is not None:
        raise RuntimeError("native pg query failed (%d): %s" % (code, status[:200]))
    document = json.loads(raw)
    info = document.get("info") if isinstance(document, dict) else None
    stats = info.get("stats") if isinstance(info, dict) else None
    total = stats.get("stat_sum") if isinstance(stats, dict) else None
    if not isinstance(document.get("state"), str) or not 0 < len(document["state"]) <= 200:
        raise ValueError("pg query has no usable state")
    return {"osd": osd, "pgid": pgid, "state": document["state"],
            "num_objects_recovered": counter(total, "num_objects_recovered"),
            "num_objects_repaired": counter(total, "num_objects_repaired")}


ACTIONS = {"config": config, "inject": inject, "historic": historic, "pgstats": pgstats}


@oracle_mode
def mode_readfault(rados, cluster, request, out):
    """One read-fault control or observation of an owned object or PG."""
    action = ACTIONS.get(request.get("action"))
    if action is None:
        raise ValueError("readfault action must be one of " + ", ".join(sorted(ACTIONS)))
    return {"read_fault": dict(action(rados, cluster, request), action=request["action"])}
