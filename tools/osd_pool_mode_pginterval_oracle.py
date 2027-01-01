"""Owned-pool oracle for pginterval."""
import time
import osd_pg_interval_oracle as pg_interval
import osd_shard_history_oracle as shard_history
from osd_pool_oracle import INTERVAL_PAUSE, INTERVAL_SECONDS, oracle_mode, pg_observer


# pginterval ends the current interval of the PG of one owned object with one
# `pg repeer` command, which only stores a temporary mapping of that PG that
# the primary asks to drop again, and reads the placement and the primary's
# `pg query` until osd_pg_interval_oracle.py judges the PG settled in a newer
# interval with its original placement. Action show sends no command and
# reports one observation of the same kind; action absent sends none either
# and judges one observation of the PG active without the member of one acting
# position, whose OSD the caller took out through the fixture's daemon
# control; action replaced sends none and judges one observation of the PG
# active under the member the map makes primary after the caller took the
# primary's own OSD out the same way.
@oracle_mode
def mode_pginterval(rados, cluster, request, out, clock=time.monotonic, sleep=time.sleep):
    """One owned interval change of the PG of an owned object, or one observation of it.

    Action repeer requires a clean erasure-coded PG without a pg_temp, sends
    one `pg repeer` command, which is never resent, and observes until the
    PG is settled in a newer interval or the time bound is used up. Action
    show observes once and judges a clean PG on the recorded placement.
    Action absent observes once and judges the PG active without the member
    of one acting position of the recorded placement. Action replaced
    observes once and judges the PG active under the primary that the map
    names without the recorded primary's member. Each reports the last
    observation and its judgement; a PG that did not settle is reported, not
    raised.
    """
    action = request.get("action")
    allowed = {"action", "slot", "object", "namespace"} | {"show": {"origin"}, "absent": {"origin", "shard", "since"},
                                                           "replaced": {"origin", "since"}}.get(action, set())
    if action not in ("repeer", "show", "absent", "replaced") or set(request) - allowed:
        raise ValueError("pginterval needs action repeer, show, absent or replaced and no unknown field")
    descriptor, place, observe = pg_observer(rados, cluster, request)
    started = clock()
    if action in ("show", "absent", "replaced"):
        origin = request.get("origin")
        if not isinstance(origin, dict) or not isinstance(origin.get("pgid"), str) or type(origin.get("primary_id")) is not int:
            raise ValueError("pginterval %s needs the placement recorded before the command" % action)
        if action == "absent" and (type(request.get("shard")) is not int or type(request.get("since")) is not int):
            raise ValueError("pginterval absent needs the absent acting position and the recorded interval start")
        if action == "replaced" and type(request.get("since")) is not int:
            raise ValueError("pginterval replaced needs the recorded interval start")
        seen = observe(origin["pgid"], origin["primary_id"])
        now = seen["before"]
        if action == "absent":
            failures = pg_interval.absent_failures(origin, request["shard"], request["since"], seen)
        elif action == "replaced":
            # The shards that cannot lead, as the pool's own map entry lists
            # them; an unreadable list admits no observation.
            try:
                nonprimary = shard_history.parse_written_shards(descriptor.get("nonprimary_shards"), 0)
            except shard_history.HistoryError:
                nonprimary = None
            failures = pg_interval.replaced_failures(origin, request["since"], nonprimary, seen)
        elif now is None:
            failures = ["no placement record: " + seen["placement_failure"]]
        else:
            failures = pg_interval.origin_failures(now, seen) + [
                "placement %s is %r; it was %r before the command" % (key, now.get(key), origin.get(key))
                for key in pg_interval.PLACEMENT_KEYS if now.get(key) != origin.get(key)]
        return {"pg_interval": {"action": action, "observation": seen, "failures": failures, "settled": not failures, "observations": 1,
                                "elapsed_ms": int((clock() - started) * 1000)}}
    origin = place()
    if not isinstance(origin, dict):
        raise RuntimeError("the PG has no placement before the command: " + origin)
    first = observe(origin["pgid"], origin["primary_id"])
    receipt = {"action": action, "origin": origin, "origin_observation": first, "observations": 0, "settled": False}
    failures = pg_interval.origin_failures(origin, first)
    if failures:
        # Nothing was sent.
        receipt.update(failures=failures, command_sent=False, elapsed_ms=int((clock() - started) * 1000))
        return {"pg_interval": receipt}
    sent = {"prefix": "pg repeer", "pgid": origin["pgid"]}
    code, _ = rados.mon(cluster, sent)
    receipt.update(command=sent, command_sent=True, command_code=code, command_status=rados.last_status)
    if code != 0:
        receipt.update(failures=["pg repeer returned %d: %s" % (code, rados.last_status[:200])], elapsed_ms=int((clock() - started) * 1000))
        return {"pg_interval": receipt}
    deadline = clock() + INTERVAL_SECONDS
    while True:
        seen = observe(origin["pgid"], origin["primary_id"])
        receipt["observations"] += 1
        failures = pg_interval.unsettled(origin, first["query"], seen)
        if not failures or clock() >= deadline:
            break
        sleep(INTERVAL_PAUSE)
    receipt.update(observation=seen, failures=failures, settled=not failures, elapsed_ms=int((clock() - started) * 1000))
    return {"pg_interval": receipt}
