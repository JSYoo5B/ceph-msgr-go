"""Owned-pool oracle for pghistory."""
import osd_mutation_oracle as mutation
import osd_pg_history_oracle as history
from osd_pool_oracle import find_pool, object_request, oracle_mode, pool_name


# pghistory takes one bounded primary PG-history snapshot for an owned object:
# placement before, the PG `log` command to that primary OSD, placement after,
# then the fail-closed parse in osd_pg_history_oracle.py. It reports where
# exact request identities occur on that primary; it never establishes
# absence.
@oracle_mode
def mode_pghistory(rados, cluster, request, out):
    """Bracketed primary PG-history snapshot; presence calibration only.

    The PG `log` command (pinned OSD.cc:2775-2825) is answered only by the
    PG's primary, so the snapshot says nothing about replica or shard-local
    history. Both brackets must be identical or the receipt is incomplete.
    """
    if set(request) - {"slot", "object", "namespace", "targets"}:
        raise ValueError("unknown pghistory fields")
    pool = pool_name(request["slot"])
    _, namespace = object_request(request)
    targets = request.get("targets")
    if not isinstance(targets, list) or not 1 <= len(targets) <= history.MAX_TARGETS:
        raise ValueError("pghistory needs 1 to %d targets" % history.MAX_TARGETS)
    for target in targets:
        history.target_identity(target)
    descriptor = find_pool(rados.dump(cluster), pool)
    if descriptor is None:
        raise RuntimeError("owned pool is missing")

    def command(*arguments, timeout):
        return mutation.native_mon_query(rados.lib, cluster, *arguments, timeout=timeout)

    def place():
        return mutation.collect_placement(command, pool, request["object"], descriptor["pool"], namespace=namespace)

    before = place()
    # Pinned OSD.cc:4458-4463 registers the `pg <pgid> log` form with a pgid.
    code, raw, status, oversized = rados.osd(cluster, before["primary_id"],
                                             {"prefix": "pg", "pgid": before["pgid"], "cmd": "log", "format": "json"},
                                             history.MAX_LOG_BYTES)
    after = place()
    receipt = history.snapshot(before, after, code, raw, status, targets, oversized)
    receipt["osd"] = before["primary_id"]
    receipt["pgid"] = before["pgid"]
    return {"history": receipt}
