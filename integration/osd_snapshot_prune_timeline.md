# Snapshot prune observation

`TestCephOSDSnapshotLifecycleReadIntegration` writes its diagnostic timeline in
`osd-snapshot-lifecycle-read-results.json`, on success and failure.

## Holding the MGR digest

The MON drops a removed snapshot from the OSDMap `removed_snaps_queue` only once
its committed MgrStat digest reports the snapshot purged in every PG of the pool
(`OSDMonitor::try_prune_purged_snaps`, `PGMap::calc_purged_snaps`). To observe
the trimmed-but-queued state, the test keeps every MGR from producing a digest:
it stops both MGRs (daemon `stop` control, standbys first) before the removal and
starts them again (daemon `start` control) at the beginning of the prune phase.
`TestCephOSDCopyFromPurgedSnapContextIntegration` holds the digest the same way.

The MGRs are stopped rather than paused. Both tests used to pause them under
fixture leases, and a resumed MGR could stay unauthenticated for its whole life:
the fixture's ordinary AUTH ticket is valid for 12 s (`fixtureTicketTTLs`), so a
process paused for about ten seconds can resume holding a ticket whose rotating
AUTH secret the MON already dropped. The MON refuses that ticket at every
reconnection (`integration/fixture/osd_frozen_tickets.go` gives the pinned source
for this refusal). In the first failure reported in #267, both MGRs logged
`monclient(hunting): handle_auth_bad_method failed to auth with my available
methods: (13) Permission denied` once per MON at the resume, the active MGR then
refused OSD authorizers for a rotating service secret it could no longer fetch,
the snapshot stayed queued until the 180-second deadline, and the next test found
both MGR containers running with `MGR_DOWN`. A started MGR authenticates from its
keyring and presents no old ticket, so the prune no longer depends on the age of
a ticket when the hold begins.

## Timeline

The prune budget is 180 seconds including the two `start` controls, each limited
to 30 seconds. The `stop` and `start` controls are retained as observations with
the MGR they named, and an MGR left stopped by a failure is started by the test's
cleanup.

A separate sampler reads `mgr dump` through the MON command session, starting
before the MGRs start and continuing through prune or failure. Each read is
limited to two seconds, with one second between reads; a PG oracle that stalls
cannot stop this sampler. An additional read follows each started MGR. PG/OSDMap
observations have ten-second waits and 250 milliseconds between reads, all
bounded by the same prune deadline. A local timeout does not cancel fixture work;
the MGR start and pool cleanup still run with independent bounded contexts.

Each completed observation retains start, end, effective deadline, error and
timeout status. The timeline retains every observation, including first, last
and state changes, plus the first observed error without replacing it with a
later cleanup or retry error. The manager epoch, active name, GID and explicit
availability are separate from the PG epoch and OSDMap epoch. A failed read has
no manager state: it must not be interpreted as `available=false`. Records are
appended in completion order; use their intervals to identify overlap.

## Active-MGR PGMap samples

`pgmap_samples` holds the active MGR's own PGMap, read with the MGR command
`{"prefix":"pg dump","dumpcontents":["all"],"format":"json"}` every five seconds
during the prune phase by a third sampler, and once more as a `terminal` sample
after the prune succeeds or on each prune failure path, with its own 15-second
bound. Each sample is bracketed by two MON-side `mgr dump` reads. The `pg dump`
is sent only when the first bracket advertises an available MGR, so a stopped or
starting MGR is not recorded as a failed read. The client does not report which
MGR answered; a sample is `attributed` only when both brackets read the same
available map (epoch and active GID). A failed bracket or a map change leaves it
unattributed.

Each read keeps the reply status and code, `pg_ready`, the PGMap version, stamp
and `last_osdmap_epoch`, and the owned PG's state, `reported_epoch`,
`reported_seq`, acting primary and `purged_snaps` (expanded to snap IDs), or no
row when the PGMap has none. The unparsed reply is kept for the terminal sample
and for a reply that does not decode. Sample errors stay in their sample and do
not replace the timeline's first failure.

Pinned sources (Ceph v20.2.4): `src/mgr/DaemonServer.cc` (the `pg dump` reply
with `pg_ready`), `src/mon/PGMap.cc` (`dump`, `dump_basic`, `dump_pg_stats`) and
`src/osd/osd_types.cc` (`pg_stat_t::dump`). `dumpcontents` `["summary","pgs"]`
would return only the summary, and a brief PG dump omits the purge intervals.

## Limits

The prune verdict is separate from the owned-pool cleanup receipt and a fresh
MON observation after the MGRs are started. Fixture teardown and a following
test's readiness remain separate evidence. `available=true` is an advertised
MgrMap state, not proof that MgrStat committed a digest or that the digest
contained `purged_snaps`. The PGMap sample is the MGR's view, prepared from OSD
reports (`ClusterState::ingest_pgstats` stages them and `send_report` applies
them before encoding the digest); it is not the MON's committed digest, and
neither a PG row nor `pg_ready=true` proves that the newest report arrived.
Compare `reported_seq` and `reported_epoch` across samples instead. If pruning
stalls while the MGR's PGMap already holds the purged snapshot, the MON's digest
commit and its prune decision need the narrower MON debug observation described
in #267. Neither a pass nor temporal overlap establishes the cause of an earlier
timeout.

The pinned source is Ceph v20.2.4: `src/mon/MgrMonitor.cc` (`mgr dump` reads the
MgrMap), `src/mon/MgrStatMonitor.cc` (digest handling) and
`src/mon/OSDMonitor.cc` (`try_prune_purged_snaps`). This test does not change
those daemons or their pruning policy. Preserve every attempt's diagnostics and
result gate, including the first failure, when comparing a retry or control.
