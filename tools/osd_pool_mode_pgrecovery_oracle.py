"""Owned-pool oracle mode pgrecovery: the recovery fields of one owned PG's `pg query`.

Test-only; never product code. It sends one `pg <pgid> query` to the OSD the
caller names as the PG's primary and reports what tells log-based recovery
from backfill (Ceph 20.2.4 commit 7f793731f1b39eb4f465e960113d2363c311b964):

- the state, the primary's map epoch, and the up and acting sets
  (src/osd/PeeringState.cc PeeringState::dump_peering_state);
- the answering OSD's own pgid (with s<shard> for an erasure-coded PG),
  which tells which shard's info the reply carries, and that OSD's
  last_update, last_complete and log_tail, and its
  stat_sum counts num_objects, num_objects_recovered and
  num_objects_degraded (src/osd/osd_types.cc pg_info_t::dump and
  object_stat_sum_t::dump);
- for every peer_info entry the peer, written osd or osd(shard), and its
  last_update, last_complete and last_backfill;
- the backfill_targets of the first recovery_state entry that carries a
  recovery_progress (src/osd/PrimaryLogPG.cc PrimaryLogPG::dump_recovery_info,
  reached from the primary's Started/Primary/Active state). An absent
  progress is reported as null, an empty array as an empty list: only the
  second says that the primary has no backfill target.

The pgid must name a PG of an owned pool, replicated or erasure-coded. For an
erasure-coded pool the primary resolves the pgid to its own shard. The mode
judges nothing and sends nothing that changes the cluster; the test decides
the recovery path from these fields.
"""
import json
import re

from osd_pool_oracle import SLOTS, find_pool, integer, oracle_mode, pool_name

MAX_QUERY_BYTES = 4 << 20
PGID = re.compile(r"[0-9]{1,10}\.[0-9a-f]{1,8}")
# spg_t as pg_info_t::dump prints it: the pgid, and s<shard> for a shard of
# an erasure-coded PG.
SPGID = re.compile(r"[0-9]{1,10}\.[0-9a-f]{1,8}(s[0-9]{1,3})?")
EVERSION = re.compile(r"[0-9]{1,10}'[0-9]{1,20}")
# One pg_shard_t: osd for a replicated PG, osd(shard) for an erasure-coded one.
PEER = re.compile(r"(0|[1-9][0-9]{0,9})(\((0|[1-9][0-9]{0,2})\))?")
# hobject_t's dump of last_backfill: MIN, MAX or an object position.
MAX_BACKFILL = 1024
STATS = ("num_objects", "num_objects_recovered", "num_objects_degraded")


def eversion(value, label):
    if not isinstance(value, str) or not EVERSION.fullmatch(value):
        raise ValueError("pg query %s is not an eversion" % label)
    return value


def spgid(value):
    if not isinstance(value, str) or not SPGID.fullmatch(value):
        raise ValueError("pg query info has no usable pgid")
    return value


def peer_name(value, label):
    if not isinstance(value, str) or not PEER.fullmatch(value):
        raise ValueError("pg query %s is not an osd or osd(shard)" % label)
    return value


def osd_set(value, label):
    if not isinstance(value, list) or len(value) > 64 or not all(type(i) is int and 0 <= i < 1 << 31 for i in value):
        raise ValueError("pg query has no usable %s set" % label)
    return value


def stat_sum(info):
    stats = info.get("stats") if isinstance(info, dict) else None
    counts = stats.get("stat_sum") if isinstance(stats, dict) else None
    if not isinstance(counts, dict):
        raise ValueError("pg query info has no stat_sum")
    result = {}
    for name in STATS:
        value = counts.get(name)
        if type(value) is not int or not 0 <= value < 1 << 63:
            raise ValueError("pg query stat_sum has no usable %s" % name)
        result[name] = value
    return result


def backfill_targets(states):
    """The first reported recovery_progress's backfill_targets, or None."""
    if not isinstance(states, list) or len(states) > 32:
        raise ValueError("pg query has no usable recovery_state array")
    for state in states:
        if not isinstance(state, dict):
            raise ValueError("pg query has an unexpected recovery_state entry")
        progress = state.get("recovery_progress")
        if progress is None:
            continue
        if not isinstance(progress, dict):
            raise ValueError("pg query recovery_progress is not an object")
        targets = progress.get("backfill_targets")
        if not isinstance(targets, list) or len(targets) > 64:
            raise ValueError("pg query recovery_progress has no usable backfill_targets array")
        return [peer_name(t, "backfill target") for t in targets]
    return None


def parse(raw):
    document = json.loads(raw)
    if not isinstance(document, dict) or not {"state", "epoch", "up", "acting", "info", "peer_info", "recovery_state"} <= set(document):
        raise ValueError("native output is not a pg query reply")
    if not isinstance(document["state"], str) or not 0 < len(document["state"]) <= 200:
        raise ValueError("pg query has no usable state")
    if type(document["epoch"]) is not int or not 0 < document["epoch"] < 1 << 32:
        raise ValueError("pg query has no usable epoch")
    info = document["info"]
    if not isinstance(info, dict):
        raise ValueError("pg query info is not a pg_info_t dump")
    peers = document["peer_info"]
    if not isinstance(peers, list) or len(peers) > 64:
        raise ValueError("pg query has no usable peer_info array")
    parsed = {"state": document["state"], "epoch": document["epoch"],
              "up": osd_set(document["up"], "up"), "acting": osd_set(document["acting"], "acting"),
              "info": {"pgid": spgid(info.get("pgid")),
                       "last_update": eversion(info.get("last_update"), "info last_update"),
                       "last_complete": eversion(info.get("last_complete"), "info last_complete"),
                       "log_tail": eversion(info.get("log_tail"), "info log_tail")},
              "stat_sum": stat_sum(info), "peers": [], "backfill_targets": backfill_targets(document["recovery_state"])}
    for peer in peers:
        if not isinstance(peer, dict):
            raise ValueError("pg query has an unexpected peer_info entry")
        last_backfill = peer.get("last_backfill")
        if not isinstance(last_backfill, str) or not 0 < len(last_backfill) <= MAX_BACKFILL:
            raise ValueError("pg query peer_info has no usable last_backfill")
        parsed["peers"].append({"peer": peer_name(peer.get("peer"), "peer_info peer"),
                                "last_update": eversion(peer.get("last_update"), "peer_info last_update"),
                                "last_complete": eversion(peer.get("last_complete"), "peer_info last_complete"),
                                "last_backfill": last_backfill})
    return parsed


@oracle_mode
def mode_pgrecovery(rados, cluster, request, out):
    """The recovery fields of one owned PG's `pg query`, replicated or erasure-coded."""
    if set(request) != {"pgid", "osd"}:
        raise ValueError("pgrecovery takes exactly pgid and osd")
    pgid, osd = request["pgid"], integer(request["osd"], 0, 1 << 20, "osd")
    if not isinstance(pgid, str) or not PGID.fullmatch(pgid):
        raise ValueError("pgid must be <pool>.<hex seed>")
    dump = rados.dump(cluster)
    owned = {p["pool"]: p for p in (find_pool(dump, pool_name(slot)) for slot in SLOTS) if p}
    pool = owned.get(int(pgid.split(".")[0]))
    if pool is None or pool.get("type") not in (1, 3):
        raise ValueError("pgid is not a PG of an owned pool")
    code, raw, status, oversized = rados.osd(cluster, osd, {"prefix": "pg", "pgid": pgid, "cmd": "query", "format": "json"}, MAX_QUERY_BYTES)
    if oversized is not None:
        raise ValueError("pg query reply of %d bytes exceeds the bound" % oversized)
    if code != 0:
        raise RuntimeError("native pg query failed: %d %s" % (code, status[:200]))
    return {"pg_recovery": dict(parse(raw), pgid=pgid, osd=osd, pool_type=pool["type"])}
