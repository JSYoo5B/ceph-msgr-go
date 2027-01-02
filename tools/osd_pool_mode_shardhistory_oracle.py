"""Owned-pool oracle for shardhistory."""
import json
import os
import osd_mutation_oracle as mutation
import osd_pg_history_oracle as history
import osd_shard_history_oracle as shard_history
from osd_pool_oracle import SHARD_BEFORE, SHARD_CAPTURE, SHARD_DUMP, find_pool, object_request, oracle_mode, pool_name, read_bounded


# shardhistory brackets the fixture's shard-local capture of an owned
# object's PG: phase before stores the placement the capture reads its PG and acting vector
# from; phase after reads the placement again and judges the capture record
# and each acting shard's offline dumps in osd_shard_history_oracle.py.
@oracle_mode
def mode_shardhistory(rados, cluster, request, out):
    """Placement brackets and judgement of one shard-local capture.

    Phase before stores the native placement of the object; the fixture's
    capture takes its PG and ordered acting vector from that stored record.
    Phase after reads the placement again after the last offline dump and
    requires the two complete records to be identical. With ``lost_osd`` the
    fixture also read that stopped OSD's store at the one empty position.
    Neither phase copies a store or contacts an OSD; presence in each shard's
    own log is reported, absence is never established.
    """
    phase = request.get("phase")
    if phase not in ("before", "after") or set(request) - {"phase", "slot", "object", "namespace", "targets", "lost_osd"}:
        raise ValueError("shardhistory needs phase before or after and no unknown field")
    lost_osd = request.get("lost_osd")
    if lost_osd is not None and (phase != "after" or type(lost_osd) is not int or lost_osd < 0):
        raise ValueError("shardhistory lost_osd is one OSD ID of phase after")
    pool = pool_name(request["slot"])
    _, namespace = object_request(request)
    targets = request.get("targets")
    if phase == "before":
        if targets is not None:
            raise ValueError("shardhistory targets belong to phase after")
    else:
        if not isinstance(targets, list) or not 1 <= len(targets) <= history.MAX_TARGETS:
            raise ValueError("shardhistory needs 1 to %d targets" % history.MAX_TARGETS)
        for target in targets:
            history.target_identity(target)
    descriptor = find_pool(rados.dump(cluster), pool)
    if descriptor is None:
        raise RuntimeError("owned pool is missing")

    def command(*arguments, timeout):
        return mutation.native_mon_query(rados.lib, cluster, *arguments, timeout=timeout)

    stored = out / SHARD_BEFORE
    if phase == "before":
        # A capture or bracket left by an earlier run must not be judged again.
        for stale in (stored, out / SHARD_CAPTURE):
            stale.unlink(missing_ok=True)
        placement = mutation.collect_placement(command, pool, request["object"], descriptor["pool"], namespace=namespace)
        temporary = out / (SHARD_BEFORE + ".tmp")
        temporary.write_bytes(json.dumps(placement).encode())
        os.replace(temporary, stored)
        return {"placement": placement}
    before = read_bounded(stored, shard_history.MAX_RECORD_BYTES)
    capture = read_bounded(out / SHARD_CAPTURE, shard_history.MAX_RECORD_BYTES)
    after = mutation.collect_placement(command, pool, request["object"], descriptor["pool"], namespace=namespace)

    def dumps(name, limit):
        if not isinstance(name, str) or not SHARD_DUMP.fullmatch(name):
            raise ValueError("invalid shard dump name")
        return read_bounded(out / name, limit)

    # Only the pool's own nonprimary shards may show a log head newer than
    # their last entry; an unreadable set admits none.
    try:
        nonprimary = shard_history.parse_written_shards(descriptor.get("nonprimary_shards"), 0)
    except shard_history.HistoryError:
        nonprimary = []
    receipt = shard_history.snapshot(before, after, capture, dumps, targets, nonprimary, lost_osd)
    # One bracket admits one judgement.
    stored.unlink()
    return {"shard_history": receipt}
