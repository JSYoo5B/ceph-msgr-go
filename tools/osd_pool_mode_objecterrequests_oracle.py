"""Owned-pool oracle for objecterrequests."""
import osd_mutation_oracle as mutation
import osd_objecter_requests_oracle as objecter_requests
from osd_pool_oracle import explicit_osd, find_pool, object_request, oracle_mode, pool_name


# objecterrequests takes one bounded snapshot of a primary's internal
# Objecter, which reads COPY_FROM sources: placement before,
# `objecter_requests` to that primary OSD, placement after, then the
# fail-closed parse in osd_objecter_requests_oracle.py. It reports the ops of one
# source object; it never establishes absence.
@oracle_mode
def mode_objecterrequests(rados, cluster, request, out):
    """Bracketed snapshot of the primary's internal Objecter; presence only.

    The owned object's primary answers ``objecter_requests`` from the
    Objecter it reads a COPY_FROM source with (pinned Objecter.cc:405-409,
    4808-4844). An explicit "osd" asks that OSD instead. Both brackets must
    be identical or the receipt is incomplete.
    """
    if set(request) - {"slot", "object", "namespace", "source", "osd"}:
        raise ValueError("unknown objecterrequests fields")
    pool = pool_name(request["slot"])
    _, namespace = object_request(request)
    objecter_requests.source_identity(request.get("source"))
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
    code, raw, status, oversized = rados.osd(cluster, osd, {"prefix": "objecter_requests", "format": "json"},
                                             objecter_requests.MAX_REQUESTS_BYTES)
    after = place()
    receipt = objecter_requests.snapshot(before, after, code, raw, status, request["source"], oversized)
    receipt["osd"] = osd
    receipt["pgid"] = before["pgid"]
    return {"objecter_requests": receipt}
