"""Owned-pool oracle for pgstate."""
import time
from osd_pool_oracle import oracle_mode, pg_observer


# pgstate reads two placement records around one `pg query` of the
# primary, judges nothing and sends no command.
@oracle_mode
def mode_pgstate(rados, cluster, request, out, clock=time.monotonic):
    """One read-only observation of the PG of an owned object.

    Two placement records around one `pg query` of the primary the first
    record names, as pginterval observes it, without any judgement and
    without any command that changes the cluster. A PG whose placement
    cannot be read is reported with the reason and no query.
    """
    if set(request) - {"slot", "object", "namespace"}:
        raise ValueError("pgstate takes only slot, object and namespace")
    _, place, observe = pg_observer(rados, cluster, request)
    started = clock()
    first = place()
    if not isinstance(first, dict):
        seen = {"before": None, "after": None, "code": None, "placement_failure": first}
    else:
        seen = observe(first["pgid"], first["primary_id"])
    return {"pg_state": dict(seen, elapsed_ms=int((clock() - started) * 1000))}
