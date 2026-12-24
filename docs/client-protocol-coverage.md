# Client protocol coverage at 43f78694

A consumer can obtain raw OSD maps, choose a new target and explicitly
resubmit an eligible object request through the public packages. The main
limits are release admission, the encoding selected on **each** connection,
and which operations can reuse an identity. In particular, a successful
administrative command says little about CephFS capability traffic.

This audit covers the client side of [SPEC.md](../SPEC.md) at
`43f78694b74ab78c50b173ffbf67f300ad225e4d`. It excludes unmerged
compatibility and patch changes. A codec means a wire layout can be read or
written. A session also needs negotiation, admission and a public way to
send or receive it. Stock observations below are historical measurements on
the cited revisions and profiles. Test names alone identify checks to run.

## Release decisions

Wire facts were determined from the LGPL-2.1 Ceph sources below. The Go
implementation was written independently. Tags, commits and image digests
are paired in [the fixture manifest](../integration/fixture/ceph_releases.json).
Versions use head/compat where both are given.

| Source | Codec comparison with Tentacle | Public client consequence | Stock evidence |
| --- | --- | --- | --- |
| Reef v18.2.7 `6b0e988052ec84cf2d4a54ff9bbbc5e720b621ad` | Modern MonMap 9/6 and MgrMap 13/6 have readers. MOSDOp stops at 8/3. FSMap is 7/6 and MDSMap 5/4 carries extension 18. No FILE_BLOCKDIFF or UNINLINE_DATA in the MDS enum. | A minimum MON release of 18 fails Dial. Even past that check the full FSMap reader requires 8/6, the MDSMap decoder requires extension 19 and the v9 OSD profile requires SERVER_SQUID. | No Reef client run established here. |
| Squid v19.2.8 `ebce2c3675aed40eb2fbcef1552c953a3c6430c0` | MonMap 10/6, MgrMap 14/6, MOSDOp 9/3 and MDSMap extension 19 match these reference versions. FILE_BLOCKDIFF exists, UNINLINE_DATA does not. Both older pins lack the LOG allocation hint. | A minimum of 19 prevents control and all dependent service opens even with matching headers. | [PR 859](https://github.com/JSYoo5B/ceph-msgr-go/pull/859) at `488250c0`, aes IPv4, TestCephReleaseRefusalIntegration returned a nil client and ceph.ErrRelease. |
| Tentacle v20.2.4 `7f793731f1b39eb4f465e960113d2363c311b964` | Reference layouts and vector checks below. | Selected MON, MGR, OSD and MDS paths reachable subject to profile, tickets, permissions and limits. | PR 859 at `488250c0` exercised TestCephIntegration on aes256k IPv4 host. See additional bounded observations below. |
| Umbrella v21.2.2 `8d786039e2c281d4fabce0ca5097a5873a169fc7` | MonMap 10/6 and MgrMap 14/6 remain readable in the tested case. MClientCaps 13/1 appends subvolume_id. The reference reader requires 12/1. | Admission can succeed. A v13 grant or revoke fails decoding. The Tentacle OSD operation set lacks GET_INTERNAL_VERSIONS and the EC_DIRECT_READ, FORCE_OSD and FAIL_ON_EAGAIN request controls used for newer direct reads. | PR 859 at `488250c0`, aes256k IPv4, TestCephIntegration completed MON status and MGR pg stat. Five allocation-hint native round trips in that report establish encoder provenance only. No storage support inferred. |

The gate tests the authenticated MonMap's `min_mon_release >= 20`, including
during upgrades. It cannot identify a peer patch. Compare
`src/mon/MonMap.cc`, `src/mon/MgrMap.h` (Umbrella also moves encoding to
`src/mon/MgrMap.cc`), `src/mds/MDSMap.cc`, `src/include/{ceph_fs,rados,ceph_features}.h`
and the named headers under `src/messages/` at each pin. The Go readers in
`internal/proto/maps/maps.go` require at least MonMap v7 and MgrMap v6,
and read through v10 and v14 respectively. Nested compatibility and bounds
still apply. The exact-version checks in `internal/proto/mds/{maps,caps}.go`
are stricter. Equal outer versions cannot establish nested parity.

## Control and administration

Compared `src/mon/MonClient.cc` and `src/mgr/MgrClient.cc` send and dispatch
paths with `internal/policy/features.go`, `internal/proto/{command,mon,mgr}`
and `client/{control,mgrservice}`.

- **Bootstrap and recovery.** `control.Dial` uses msgr2.1, CephX and a
  single selected mode (secure by default or explicit CRC). MON authentication
  and ticket renewal precede use of service authorizers. Renewal requests
  the existing GlobalID. Fresh MON, MGR and OSD sessions have no cookie
  resume. A peer requiring msgr1, msgr2.0 or an unsupported feature cannot
  use fallback. CRC Snappy/zstd negotiation exists. The selected stock
  CLIENT exchanges declined compression, so codec tests leave live compressed
  client traffic unverified.
- **Commands and responses.** MonCommand sends MMonCommand with its
  Paxos prefix and receives MMonCommandAck. MgrCommand uses MMgrCommand
  and MMgrCommandReply on the MGR connection. Tell uses MCommand and
  MCommandReply (current command pairs 1/1). The caller supplies command
  words and bulk data and gets raw status, code and bytes. MonTellTo binds
  a named MON. MgrTellTo binds the active name, GID, addresses and client
  identity. A standby has no command address in MgrMap. Active replacement
  cannot silently retarget a started command. Loss after send can leave
  `messenger.OutcomeUnknownError` even if the caller canceled.
- **Discovery and events.** MMonSubscribe 3/1 selects streams. A 1/1
  SubscribeAck cannot prove permission. WaitMonMap and WaitMgrMap expose
  epoch progress. WatchLogs retains batches and cursors, WatchConfig and
  WatchDigest may coalesce unread snapshots, and WatchServiceMap follows
  service state. A consumer needing every configuration transition cannot
  reconstruct it from snapshots. MapVersion, Statfs, PoolStats and PoolOp
  use dedicated MON exchanges (including MStatfs 2/1 → 1/1 and MPoolOp
  4/2 → 1/1). Command schema, policy and result interpretation stay outside.
- **Service registration.** With EnableMgrService, mgrservice.Open uses a
  separate CLIENT connection for MMgrOpen 3/1, inbound Configure 4/1,
  metadata updates, Report 9/1 and Close. The handle ends on active change
  or connection loss. Repeated configuration broadcasts, empty metadata
  updates and implicit re-registration are outside this path.
  [PR 836](https://github.com/JSYoo5B/ceph-msgr-go/pull/836) records
  TestMgrServiceNativeVectors separately from TestCephMgrServiceRegistrationIntegration
  on Tentacle aes IPv4 CRC host, including active change and uncertain open.

## RADOS and the OSD side of RBD and CephFS

Compared `src/osdc/Objecter.cc`, `src/osd/OSDMap.cc` and the MOSDMap,
MOSDOp, MOSDOpReply, MOSDBackoff and MWatchNotify headers with
`internal/proto/maps/osd_message.go`, `internal/proto/osd` and `client/osd`.

### From map delivery to a replacement primary

1. **Acquire bytes.** `osd.RequestMaps` uses a private MON connection
   because the response lacks a correlation ID. Zero asks once for a
   latest full map. Positive inclusive ranges use MMonGetOSDMap 1/1.
   Full entries consume the shared budget first. Empty or partial replies
   are possible. `osd.WatchMaps` uses the shared MON and resubscribes.
   `Connection.NextMap` drains a separate OSD FIFO. Overflow ends the
   watch or the OSD connection respectively, after accepted batches drain.
2. **Check the handoff.** All three expose MapBatch with FSID, envelope
   versions, RawFront and ordered epoch/blob slices into that owned front.
   The 4/3 envelope carries trim and newest epochs and requires an empty
   obsolete removed-snapshot map. The 1/1 branch lacks those epochs.
   The decoder caps full plus incremental entries at 4096 and rejects 2/2.
   In MOSDMap.h the sender can re-encode inner maps for peer features.
   RawFront preserves what arrived. It need not equal the stored encoding.
   MON pairs upmap/choose-args bit 21 with OSDMAP_ENC 39. The OSD role
   mask for a client differs. Do not assume identical map detail across
   sources. The caller checks FSID and continuity, handles duplicates,
   requests missing history or a fresh baseline, applies maps and chooses
   placement. NewestMap alone cannot advance a consumer cursor.

3. **Route explicitly.** MON map reads work without EnableOSD. For I/O,
   set EnableOSD and the profile before Dial. Open the chosen OSD with
   the same control client. A changed address for an ID still held by
   `internal/client/target.go` yields ErrTargetChanged. Retire the old
   connection before reopening that ID.
   For a normal request supply the object, locator, raw hash and new epoch.
   The v6 profile carries a hash in the PG field. The v8 profile adds an
   actual PG and shard separately, NEW_OSDOP_ENCODING and the incarnation-2
   bit 21 mask shared by split handling and backoff. Reply v8 needs bit 58.
   Untraced v9 additionally requires SERVER_SQUID. The supported request/reply
   pairs are 6/6, 8/6, 8/8 and 9/8. No automatic v7, traced v9 or downgrade.
   CRUSH_V2 is admission only. CRUSH_MSR is absent even on v9.
4. **Decide whether to resend.** A redirect, backoff, map, Messenger ACK
   or lost reply cannot establish mutation success. Retain Reply.Submission,
   original operations and incarnation. On a fresh connection supply the
   updated placement, MapEpoch, Request.Resubmit and an increasing positive
   RetryAttempt. `request_submit.go` checks GlobalID, incarnation, transaction
   bounds and attempt range. It reuses the TID and cannot verify identical
   operations or monotonic attempts. A pending TID cannot be reused on that
   connection. A late mismatched reply can fail the session. A PG log or
   retained duplicate may answer the write after a change of primary, split
   or merge. After eviction from both histories it can execute again.
5. **Check eligibility first.** `request_admission.go` refuses resubmission
   of cache and tier operations, IgnoreCache, SET_CHUNK and compound vectors
   containing CHECKSUM or SPARSE_READ. Watch operations require stream
   ownership and cannot use this retry path. A fresh ordinary Request gets
   a new identity. It cannot safely substitute for an unavailable retry.

**A source-derived gap in the raw handoff.** The Tentacle CLIENT masks
for MON and OSD in `internal/policy/features.go` omit PGPOOL3 (11).
When significant features differ, `src/messages/MOSDMap.h` selects 1/1
without that bit and intersects stored features with peer features before
re-encoding. See `src/osd/OSDMap.h` (SIGNIFICANT_FEATURES) and
`src/osd/OSDMap.cc` (pools in full maps and new_pools in incrementals).
In `src/osd/osd_types.cc`, pg_pool_t::encode then produces pool v2,
which retains pg_num and pgp_num but omits flags. The same file's
raw_pg_to_pps branches on FLAG_HASHPSPOOL. A consumer cannot distinguish
the two seed rules from that pool record alone. Advertising HASHPSPOOL
for admission does not recover the flag. This can affect ordinary RADOS,
RBD and file data placement even when envelope delivery succeeds.
A stock comparison of delivered pool flags with the same epoch's native
pool dump would test this specific prediction. A fixture-supplied target
or a successful FIFO test cannot establish it.

[PR 625](https://github.com/JSYoo5B/ceph-msgr-go/pull/625) reports retry
attempt 1 on four Tentacle optimized EC BlueStore cases with replicated-pg-v8,
including TestCephOSDErasureOptimizedK2M2AppliedResubmitIntegration.
TestCephOSDResubmitFailoverIntegration (legacy v6, three replicas) and
TestCephOSDSplitResubmitIntegration (one OSD, PG change) isolate different
faults. TestCephMonOSDMapsRecoveryIntegration and TestCephOSDMapDeliveryIntegration
exercise the two map sources. These separate checks do not demonstrate a
consumer computing replacement placement solely from the delivered bytes.

### Operations, replies and asynchronous events

- Compare `src/include/rados.h` with `internal/proto/osd/opcode_catalog_test.go`.
  The 38-byte operation records carry ordered payload lengths. Request
  accepts bounded vectors of 1–64 operations, including extent I/O,
  predicates, xattrs, OMAP, snapshots and class calls. The aggregate result,
  per-op results, bytes, flags and versions are distinct. A successful
  mutation needs ONDISK. A malformed completion can leave execution unknown.
  TestV8RequestsMatchFreshNativeTwoStageEncoder and
  TestReplyV8MatchesFreshNativeMessages compare opposite directions.
- ListPG supplies bounded namespace-aware pages. Legacy PGLS and TMAP
  formats are excluded. A consumer needing PG_HITSET_LS or PG_HITSET_GET
  cannot inspect tier-agent history through this API. COPY_GET serves
  daemon copy traffic. A daemon codec does not grant CLIENT access.
  Command and PGCommand carry raw targeted administration requests.
- WatchObject, NotifyObject, Acknowledge, Unwatch and ReconnectWatch
  separate cookie-bound MWatchNotify 3/1 events from operation replies.
  Local close cannot confirm remote removal. NextBackoff and AckBackoff
  handle MOSDBackoff 1/1 ranges and writer gating. Only MOSDOpReply
  completes an object request by TID.
- RBD uses these same OSD sessions for data, metadata class calls and
  lock notifications. The consumer supplies class payloads, image layout,
  parent traversal and lock policy. PR 859 at `fc97e3d3` reports
  TestCephRBDCloneIntegration on Tentacle aes IPv4 CRC host, BlueStore v6.
  That observation leaves other release and failover combinations open.

## CephFS control and metadata

Compared `src/client/Client.cc`, `src/mds/{FSMap,MDSMap}.cc`,
`src/mds/cephfs_features.h` and MClient message headers with
`internal/proto/mds` and `client/mds`.

- **Discover and bind.** EnableMDSMaps requires MDSENC on MON.
  WatchFSMapUser accepts 1/1 with a 1/1 body. WatchFSMap accepts 1/1 with
  FSMap 8/6 and filesystem entries 2/1. WatchMaps receives MMDSMap 2/1
  with MDSMap 5/4, daemon info 10/4 and extension 19. A filtered map can
  omit filesystems. Consumers choose the rank and address. A ranked
  Connection.Command and FSMapUpdate.StandbyCommand use raw command replies.
  The latter checks the mapped standby GID and exact v2 address, since an
  unranked SERVER_IDENT cannot prove the GID. Standby-replay is excluded.
  [PR 853](https://github.com/JSYoo5B/ceph-msgr-go/pull/853) separates
  two re-encoded map vectors from TestCephFullFSMapIntegration, a secure
  aes256k IPv4 Tentacle run with two filesystems and standby promotion.
- **Open and submit.** MClientSession accepts 1/1 and 7/1. The CephFS
  OPEN feature set is distinct from Messenger features. EnableCephFS and
  the metadata profile enable Session.Submit. MClientRequest 6/1 uses
  head v3 and needs 32BITS_RETRY_FWD and HAS_OWNER_UIDGID. Replies and
  forwards are 1/1. REPLY_ENCODING selects versioned nested records
  including InodeStat 8/1. A lookup, create, rename, lock or snapshot
  request needs caller-supplied arguments. GETVXATTR and FILE_BLOCKDIFF
  can use raw requests with caller checks of peer support and Extra.
  UNINLINE_DATA and Umbrella SNAP_METADATA lack named operations in
  `ceph/mds/request.go`. A numeric Op field alone gives no validated
  operation semantics. Umbrella Client.cc issues SNAP_METADATA and
  Server.cc handles it. I found no UNINLINE_DATA dispatch
  in the Tentacle Client.cc and Server.cc pair. Its enum entry alone
  does not establish a missing client workflow.
- **Handle pushes.** Merge Wait replies and Session.Next events by Arrival
  before acting on cap sequences. SendCaps, ReleaseCaps and SendLease
  return caller state. FLOCK and EXPORT_PEER select the current cap path.
  Lease, quota, snapshot, flush and revoke events require consumer action.
  CHARMAP requires an explicit name policy. Without it an entry creation
  in a charmap directory can fail with EPERM. Required withheld features
  can prevent OPEN entirely. Metrics are opt-in and sent to rank zero.
  [PR 848](https://github.com/JSYoo5B/ceph-msgr-go/pull/848) records
  request and metric vectors separately from TestCephMDSSessionExtensionsIntegration
  on Tentacle aes IPv4 CRC host. The live case observed FILE_EXCL and
  capability counters, leaving other grants and metrics unproven.
- **Recover.** Wait cancellation leaves the request pending. WaitSafe
  distinguishes journal safety from an unsafe reply. ResubmitForwarded
  retains the TID on the selected destination for eligible calls. It
  refuses ASYNC and a rank other than the forwarded destination. ReconnectSession accepts
  caller state for multi-part MClientReconnect 5/4 and replay.
  Messenger cookie resume retransmits unacknowledged frames within the
  same session. A new Submit allocates a new TID. Neither opening a new
  rank nor receiving a newer map resolves a lost mutation. Reclaim and
  FinishReclaim do not establish multi-rank reclaim. File bytes still
  need separate OSD operations and caller-managed layout and writeback.

For evidence review, start with the linked execution records and the
corresponding test declarations under `integration/`. Compare the tested
revision, image digest, selected tests and cleanup before extending any
claim. No new stock sessions or native vector generation are part of this audit.
