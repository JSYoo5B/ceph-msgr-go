"""Owned-pool oracle for opsinflight."""
import osd_mutation_oracle as mutation
import osd_ops_in_flight_oracle as ops_in_flight
from osd_pool_oracle import explicit_osd, find_pool, object_request, oracle_mode, pool_name


# opsinflight takes one bounded snapshot of the op tracker of an owned
# object's primary: placement before, `dump_ops_in_flight` to that primary OSD, placement after,
# then the fail-closed parse in osd_ops_in_flight_oracle.py. It reports the
# in-flight ops of one client entity and incarnation; it never establishes
# absence.
@oracle_mode
def mode_opsinflight(rados, cluster, request, out):
    """Bracketed snapshot of the primary's in-flight ops; presence only.

    The owned object's primary answers ``dump_ops_in_flight`` from its own op
    tracker (pinned OSD.cc:2854-2878). An explicit "osd" asks that OSD
    instead, for example a former primary after a map change. Both brackets
    must be identical or the receipt is incomplete.
    """
    if set(request) - {"slot", "object", "namespace", "entity", "osd"}:
        raise ValueError("unknown opsinflight fields")
    pool = pool_name(request["slot"])
    _, namespace = object_request(request)
    ops_in_flight.client_entity(request.get("entity"))
    target = explicit_osd(request)
    descriptor = find_pool(rados.dump(cluster), pool)
    if descriptor is None:
        raise RuntimeError("owned pool is missing")

    def command(*arguments, timeout):
        return mutation.native_mon_query(rados.lib, cluster, *arguments, timeout=timeout)

    def place():
        return mutation.collect_placement(command, pool, request["object"], descriptor["pool"], namespace=namespace)

    before = place()
    osd = before["primary_id"] if target is None else target
    code, raw, status, oversized = rados.osd(cluster, osd, {"prefix": "dump_ops_in_flight", "format": "json"},
                                             ops_in_flight.MAX_OPS_BYTES)
    after = place()
    receipt = ops_in_flight.snapshot(before, after, code, raw, status, request["entity"], oversized)
    receipt["osd"] = osd
    receipt["pgid"] = before["pgid"]
    return {"ops_in_flight": receipt}
