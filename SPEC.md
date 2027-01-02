# Specification and verification requirements

This document defines the communication-layer contract, implementation priorities
and acceptance requirements. [README.md](README.md) describes usage; contracts
beside the implementation define individual wire/API boundaries. A requirement
or test fixture is not a claim that the corresponding product feature is complete.

## Product policy

Only 64-bit architectures are supported.

- Implement Ceph Messenger directly in Go, without a product dependency on CGO,
  go-ceph, librados, Ceph CLI subprocesses or an OS-specific Ceph installation.
- Develop within the family scopes in [Reference and release admission](#reference-and-release-admission).
  Claim support only for implemented, natively verified configurations.
- Do not introduce wrappers for superseded Go APIs.
- Accept programmatic credentials and configuration. Identity selection, text
  keyrings, configuration files and environment policy belong to the consumer.
- Provide communication primitives: framing, authentication, sessions, raw commands,
  maps, subscriptions, targeted object operations and bounded MDS communication,
  and, for a daemon role, the protocols that role uses with other daemons (see
  "Protocol stages").
- Keep command schemas, typed management APIs, operational workflows, CRUSH,
  automatic placement/routing, filesystem state and storage policy in another layer.
- Preserve raw command output and wire metadata for that layer. Do not silently
  reinterpret server errors, drop unknown outcomes or replay uncertain mutations.
- Expand product and fixture coverage through explicit contracts and independent
  native validation, rather than treating an initial successful profile as the
  final boundary.

## Protocol stages

The product scope has three stages. They say which role a protocol serves;
they are not gates. Work on a later stage starts whenever its own
prerequisites exist, while an earlier stage is still open.

| Stage | Protocols | Purpose |
| --- | --- | --- |
| 1. Control | Messenger, CephX and the MON/MGR command, subscription and map protocols a command-line client uses | Control and management tools above the library |
| 2. Client I/O | CLIENT to OSD, and the CLIENT to MDS communication CephFS data needs | A client that performs real object and file I/O above the library |
| 3. Daemon roles | The protocols a MON, MGR, OSD or MDS role uses with other daemons: accepting sessions as that role, service authentication and the role's daemon messages | A daemon implementation above the library |

Every stage provides protocol and communication only. A daemon-role protocol
owns wire encoding, identity and session binding, authentication, bounded
delivery and transport outcomes. The consumer supplies the role's readiness,
capability decisions, beacon and report contents, command results and service
lifecycle. Aggregation (such as PGMap), placement, modules, elections, Paxos,
key serving and orchestration belong above the library; a stock daemon remains
the authority for what the library only carries. A fake daemon used to drive a
stage-3 path is a test fixture, not product code. Stage-3 protocols are
verified against stock daemons like every other path. The MGR role's contract
is in the doc comments of its code (`daemon/mgr/daemon.go`, `daemon/mgr/report.go`, `daemon/mgr/manager.go`,
`daemon/presence/peer_messages.go`,
`daemon/presence/listener.go`, the MGR message codecs in `internal/proto/mgr`
and the MMgrBeacon codec in `internal/proto/maps`). The MON role's sessions
and authentication (part 1) are described in the lossless sessions section
of the `messenger` package documentation and in `daemon/mon/role.go`,
`internal/cephx/mon_peer.go` and `internal/cephx/mon_server.go`. See the
MON-to-MON quorum and synchronization messages and client and daemon service
messages (parts 2 and 3) in the doc comments of `daemon/mon/messages.go`
and the MON-role codecs in `internal/proto/mon` (`mon_quorum.go`,
`mon_service.go`). The MDS
role's MON/MGR control and rank identity is in the doc comments of
`daemon/mds/daemon.go` and `daemon/mds/manager.go`, and its MDS-peer and
CLIENT sessions are in those of `daemon/mds/messenger.go`,
`daemon/mds/peer.go` and `daemon/mds/client_session.go`. Object traffic is in
`daemon/mds/objects.go`. The OSD role's
control and heartbeat part is likewise in the doc comments of
`daemon/osd/daemon.go`, `daemon/osd/manager.go` and
`daemon/osd/heartbeat.go`. Peering and replication are in `daemon/osd/cluster.go`,
`daemon/osd/cluster_messages.go` and `daemon/osd/peer_listener.go`. Client
traffic is in `daemon/osd/client_traffic.go` and `daemon/osd/listener.go`.
Outgoing object operations are in `daemon/osd/objects.go`.
The inter-OSD scrub contract is in part 5 of the `daemon/osd` package
documentation and on `ClusterPeer.Next`, `ClusterMessage`, `ClusterOutbound`
and `ClusterPeer.Send`. The wire values are in `ceph/osd`.
Part 3 of `daemon/osd` covers recovery and backfill on those cluster sessions.
MDS rank services use the lossless peer session described in part 5 of `daemon/mds`. The package documentation of
`daemon/mon` keeps the MON role's shared source facts and the scope each
of its parts satisfies.

## Implementation priorities

Security, data correctness, cancellation and shutdown regressions take priority
within every stage. Prerequisites apply even when a dependent feature has higher
priority. Lower-priority requirements remain part of the final goal.

| Priority | Work | Completion boundary |
| --- | --- | --- |
| Foundation | Messenger, CephX, MON/MGR, raw maps, contexts and targeted OSD I/O | Preserve existing role-specific contracts and verification |
| P0 | O0 operation inventory and O1 mutation/compound completion semantics | Independent native execution, readback, uncertainty, cancellation and failure recovery |
| P1 | Metadata, snapshots, class calls, enumeration, events, backoff and targeted commands | Opcode/version/feature coverage with explicit limitations |
| P2 | MDS authentication, maps, sessions, metadata, capabilities and recovery | Required events and state submission must accompany each usable path |
| P3 | Additional EC/platform/feature profiles, long runs and complete fixture coverage | Do not generalize selected-profile success to all configurations |

MDS metadata cannot be called supported without the capabilities, leases and
recovery required by that path. Fixture preparation for a P0–P2 feature happens
before its validation; P3 does not defer those prerequisites.

## Implementation and evidence

Track implementation and verification separately:

- Implementation: absent, partial, or present within a stated contract.
- Verification: unverified, synthetic/unit-tested, verified on selected native
  profiles, or accepted against every requirement of the specified stage.

Each frame tag, message type, OSD opcode, advertised feature bit and CephFS
client feature bit is classified, and a Go test fails when one is
unclassified. Frame tags (`internal/transport`) and message types (`ceph`)
are classified on their declarations. The numbers of OSD opcodes, feature
bits and CephFS client feature bits are Ceph's and are declared in `ceph`;
what this library does with each pinned item is library policy, classified
in a table of the package that implements it (`internal/proto/osd`,
`internal/policy`, `internal/proto/mds`), and the test binds that table to
the `ceph` declarations. An item's unit evidence is its tests. Its
native evidence is the CI result of the native tests that exercise it; an
item that no native test exercises has no native evidence. Run results live in PR bodies,
issue comments and CI results. The separate orphan branch `scenario-history`
keeps how often each native test ran on each Ceph patch, with its last result.
This history is diagnostic only. A classification
does not execute a test or establish every semantic promise of an advertised
feature bit.

Current code includes secure/CRC framing, CephX aes/aes256k, MON/MGR commands,
subscriptions and recovery; targeted OSD operations and control messages; and
opt-in MDS sessions, metadata and explicit recovery primitives. These do not
constitute complete RADOS, RBD or CephFS clients.

Look up representative tests by area from the repository root.
Omit the area to list all declarations, including those for other build targets.

```sh
go -C tools/quality run ./testdecls -evidence "MGR acceptor"
```

A test declares `//spec:<kind> <Area>` in its doc comment, before any `//ceph:` line.
Use the exact Area below and one line per kind and area.
Use `unit` for synthetic checks, `vector` for comparison with native encodings,
`live` for Go interoperability with stock programs and `reference` for stock behaviour alone.
A test can exercise both a reference and a Go path.
The lookup gives the area, kind, test name and declaration location.
See the test and its `//ceph:` lines for the observations and selected profiles.
The index records neither completeness nor a passing run.

| Area | Contract | Remaining boundary |
| --- | --- | --- |
| Messenger/CephX | `messenger`, `internal/transport`, `internal/proto`, `internal/cephx` and role masks in `internal/policy` | A wire feature does not establish a release family or every security and platform combination |
| MON/MGR commands | `client/control.Client` and its named commands | No typed management layer, standby command routing or automatic mutation replay |
| MGR service registration | Opt-in `client/mgrservice.Service` lifecycle | Selected recovery and bootstrap profiles only. Worker admission against client shutdown is synthetic. No repeated Configure broadcasts, empty metadata updates or implicit re-registration |
| Daemon logs and configuration | OSD, MDS and MGR MON sessions send bounded log batches and deliver acknowledgements and full configuration snapshots in order | Consumers own sequencing, resend decisions and option application. Loss before acknowledgement leaves commit uncertain |
| MGR daemon MON channel | `daemon/mgr.Daemon` and session-bound beacons, reports, subscriptions, ordered messages, commands and version queries via `daemon/mgr.MonitorSession` | Renew consumer subscriptions on each new handle. On CRC/aes IPv4 the stock MON committed active Go MGR reports, retained the prior digest during a standby report and accepted the same content from the active. Losing that MON invalidated the old handle. Live rotating-secret invalidation covers one service-key wipe. Stale replies racing invalidation are synthetic. Report progress, ServiceMaps, fields beyond the MON statfs projection and uncertain writes have only vector or synthetic coverage |
| MGR to OSD | `daemon/mgr.Daemon.OpenOSD` and OSDSession Command and PGCommand | Commands only. The stock OSD applies its separate MGR policy (UID, PGID64 and OSDENC). Live legacy-v6 coverage checks a local `status` tell, a wrong OSD number and EACCES. On secure/aes256k and CRC/aes IPv4, the Go MGR also issued PGCommand on that session. The active PG identity and acting set matched an independent librados query. This checks one stable primary, with no routing change. In-flight session loss is synthetic only. Consumers own routing and retries |
| MGR acceptor | `daemon/mgr.Daemon.Listen`, `daemon/presence`, `messenger.Accept` and `internal/cephx.ServiceVerifier` | MON, MDS, standby MGR, OSD and CLIENT peers. MON ranks and MDS numeric names are unbound claims. Reconnecting MONs receive independent generations even at the same address. On CRC/aes IPv6 a stock OSD received a full reset from the Go acceptor and identified again after forced stateful identification on a lossy session. VIP operation remains unverified. Wrong service or secret ID, replay, tampering, refused features and partial writes have synthetic or vector coverage |
| MON daemon role | `daemon/mon.Endpoint`, typed MGR sends and proxied commands on `daemon/mon.MgrSession`, lossless sessions in `messenger`, authorizers and AUTH_MODE_MON in `internal/cephx`, messages in `internal/proto/mon` | A starting stock MGR applied full and incremental key-value updates over secure and CRC IPv4. Stock MGR received MON health metrics and answered proxied commands over secure and CRC IPv4. Metadata update has vector and synthetic coverage. On a private two-member MonMap over IPv4 loopback, stock MON dialed first, raced in both address orders with WAIT and issued a partial reset after loss of SERVER_IDENT (secure/aes256k and CRC/aes). Secure/aes256k and CRC/aes IPv6 cover Go-initiated MON sessions and incoming client and daemon sessions. On CRC IPv6 the Go MON requested full and recent sync, resumed after a break following the sync cookie, forwarded statfs and joined the stock MonMap. Stock ranks sent election traffic after the join. The fixture does not apply synchronized transactions or establish a durable Go voter. Other quorum feature sets remain unverified. Consumers own quorum, Paxos, elections and key serving |
| MDS daemon MON/MGR control | `daemon/mds.Daemon`, session-bound MON reports, rank identity and MGR session | The standby queried the fsmap version over secure/aes256k IPv4 and IPv6. One owned filesystem, including standby-replay assignment and takeover through up:replay. Replay completion and feature claims beyond the stock MDS's are unverified. The MDS messenger handles tell and multi-rank sessions |
| MDS daemon object traffic | `daemon/mds.Daemon.OpenOSD`, bounded v6 operations in `internal/proto/osd` | Replicated metadata and journal reads across takeover. Backtrace and delete on replicated and k=2,m=2 EC data pools, stock rank trace on replicated data, unknown mutation outcome during a PG move. Consumers own placement, retries, map tracking and journal policy |
| MDS daemon peer and client sessions | `daemon/mds.Daemon.Serve`, lossless sessions in `messenger`, peer and server codecs in `internal/proto/mds` | Stock rank export, partial reset at the same address, recovery, heartbeat and metrics responses, and bounded ceph-fuse requests. On CRC/aes IPv4 stock rank 0 exported to Go rank 1 across two resumptions and sent resolve and weak rejoin after restart. Stock ceph-fuse resumed a single GETATTR after a break and sent MClientReconnect to the replacement Go rank after failover. Other rank services have codec and Go session evidence. The consumer owns CephFS content and decisions. Client forwarding beside a stock rank, standalone stock cap and lease exchanges, snapshot operations, successful writes and kernel clients remain unverified |
| MGR daemon messages | `daemon/mgr.Daemon.DialManager`, `daemon/presence` and `internal/proto/mgr` | Stock MON command proxy, MDS metric exchange and standby reports verified on secure IPv4. On CRC/aes IPv4 a Go active MGR configured a stock OSD and received its counters and PG statistics. Stock clients sent commands and tells to the Go listener. Native object writes supplied the workload. A Go standby opened sessions before and after stock failover. A standby registered without hostname lost its sessions. The consumer supplies opaque metric payloads, OSD target PGs, epochs and force options. Scrub and deep scrub advanced PG stamps. Force and cancellation reached the PG, with no evidence of recovery scheduling. MMgrUpdate, populated MDS queries, repair, forced backfill, query descriptors beyond CLIENT_ID/OPS/BYTES and unsent or uncertain replies have only vector or synthetic coverage |
| OSD daemon control and heartbeat | `daemon/osd.Daemon`, MGR session, heartbeat channels, public listener and cluster messenger | Preboot osdmap version and fsid command replies verified over secure and CRC IPv4. See the Compression row for CRC heartbeat and cluster coverage. A secure IPv4 Go primary cleared the creating flag, completed a pending two-to-one PG merge and installed a non-forced temporary acting set on a stock MON. Secure/aes256k IPv6 with separate networks verified boot and stock OSD pings on public front and cluster back endpoints |
| OSD daemon client operation traffic | `daemon/osd.PeerListener` and accepting codecs in `internal/proto/osd` and `internal/proto/maps` | A stock librados MCommand reached the public listener on split secure/aes256k IPv6. Live MOSDOp 9 on IPv4. Version 8 and refusals of 7 and 6 are vector-only. EC shards without SERVER_TENTACLE, tiered pools and IPv6 object operations are unverified. OSD_CACHEPOOL is not advertised |
| OSD daemon outgoing object operations | `daemon/osd.ObjectSession` and the shared daemon object session | Tentacle v6 on the legacy-v6 IPv4 profile. A stock primary answered chunked COPY_GET and DELETE from an OSD identity. Flush COPY_FROM, LIST_SNAPS and CALL are vector-only. Tier and manifest policy stay with the caller. |
| OSD daemon recovery and backfill | `daemon/osd.ClusterPeer` and `ceph/osd` | On secure/aes256k and CRC/aes IPv4, a Tentacle or Umbrella primary restarted partial recovery across a PG interval change and completed backfill after a reservation rejection, digest and removal. Both size-2 PGs reached active+clean with a Go replica holding bytes in memory. Pull, recovery deletion, legacy reservation and EC recovery have no live evidence. Selection, persistence and reconciliation belong to the consumer. |
| OSD daemon scrub messages | `daemon/osd.ClusterPeer` and `ceph/osd` | On secure/aes256k and CRC/aes IPv4, a Tentacle stock primary reserved, requested a map and released a Go replica on an empty size-2 PG. The primary reported a newer scrub stamp and active+clean. Deep scrub, preemption, rejection and a Go primary have no live coverage. The consumer owns scheduling, map contents and repair. |
| OSD daemon peering and replication messages | `daemon/osd.Daemon.Cluster`, lossless sessions in `messenger`, codecs in `internal/proto/osd` | Native CRC control frames and Go session transcripts. Stock and Go OSDs exchanged MOSDMap 4/3 on a cluster session. The stock peer caught up from an older epoch. On secure/aes256k and CRC/aes IPv4, a stock primary and Go replica resumed a stalled replication session and re-peered on a size-2 pool across Go replacement and stock restart. The stock primary discarded an injected old reply. Same-address restart with a changed cookie and reset continuations have only synthetic coverage. The Go parity replica acknowledged EC sub-operation writes on shard 2 (k=2, m=1) in both IPv4 modes. A Go primary activated Tentacle or Umbrella replicas on fresh size-2 and k=2, m=1 PGs over secure IPv4. Stock librados completed one 8 KiB write per PG after replica commits. An offline BlueStore copy supplied the replicated bytes. EC sub-operation reads from stock data and parity shards reconstructed the stripe. Loss of a replica before a further read reply left its send uncertain. This covers fixture-owned transactions and empty initial logs only. Recovery and backfill exercised peering with a nonempty log on the stock primary. On split secure/aes256k IPv6 a stock primary sent a PG query and acknowledged the notification on the cluster network. Queued traffic across daemon replacement, peering with a nonempty log on the Go side and IPv6 replication remain unverified. Nested ECSubRead 2/1 is refused |
| MON subscriptions | `client/control` streams and map reads, map watches in `client/osd` and `client/mds` | No authorization ACK, complete event history or autonomous map application |
| OSD operations | `internal/proto/osd` package doc and request and profile contracts in `client/osd` | Explicit target, profile, version and feature requirements. No automatic placement or universal durability claim |
| MDS/CephFS transport | `internal/proto/mds` and sessions in `client/mds` | Consumer-owned state, selected recovery profiles and incomplete high-level filesystem semantics |
| Compression | [compression contract](internal/transport/compression.go) | CRC front and back heartbeats verified Snappy and Zstd in both directions with either OSD dialing. Stock OSDs acknowledged compressed OSDMaps sent by Go on Go-initiated CRC cluster connections with each codec. Selected CLIENT offers to MON and OSD are declined. Secure compression and zlib remain deferred |
| Native development tools | `integration/fixture`, `tools`, native-vector provenance | Product interoperability, fixture capability and higher-level consumer behaviour are separate results |

A later passing retry does not explain an earlier failure. Long-duration failures
need an established cause and a matching regression before being called fixed.
Shorter successful runs do not establish hour-long operation. Report skipped,
canceled, missing and failed cases explicitly.

## Final test-environment scope

The environment must reproduce and independently observe every required
Messenger-based communication and I/O path within the selected family's scope,
including paths not yet implemented in Go.

| Path | Required native setup and oracle |
| --- | --- |
| Messenger/CephX | Role-specific authentication, capabilities, key rotation, ticket expiry/renewal, features, addresses/nonces, ACK/keepalive, reset/resume, cancellation and shutdown |
| CLIENT to MON/MGR | Commands, bulk/binary responses, Tell, discovery, subscriptions, map epochs, permissions and failover |
| CLIENT to OSD | Reads, writes, compound operations, conditions, metadata, class calls, enumeration, notifications, snapshots and completion semantics |
| CLIENT to MDS/CephFS | Sessions, namespace/inodes, capabilities/leases, snapshots, multi-rank/standby transitions and coupled object I/O |
| RBD underlying I/O | Native image/snapshot/clone preparation, object/class metadata, reads/writes, notifications and independent data comparison |
| Daemon-to-daemon | Quorum, map distribution, heartbeat, peering, replication, recovery/backfill and metadata movement on public/cluster networks |
| Service-induced paths | Messenger activity caused by native RGW or mirror services, with HTTP/S3 distinguished as input/observation transports |

RBD is not a separate Messenger server role. CephFS requires MDS metadata and
OSD data paths together. Native service success does not establish the matching
Go wire implementation. Daemon-to-daemon fixtures use actual Ceph daemons. A
Go stage-3 protocol is verified against those stock daemons, and a fake daemon
stays a fixture.

A native test names each path of this table that it gives native evidence for
in a `//scenario:covers <Path>` line beside it, with the Path column's text.
Each declaration covers only the operations and profiles the test exercises.
The remaining operations, fault and recovery cases, and unverified profiles
in the table stay in scope until they meet the acceptance criteria below.

### Environment acceptance

For every required path, record:

1. Reference release/source, messages/opcodes/features, implementation stage and
   prerequisites; daemon roles/counts, addresses, networks, pools, PGs, replicas,
   EC and data; credentials/capabilities, security mode and ticket settings.
2. Bounded setup, control input, independent native oracle, fault/recovery steps
   and cleanup conditions. Generic `Exec`, an installed executable, a connection
   or an adapter alone is not a completed fixture feature.
3. Bytes, metadata, versions, map epochs, request identities and server results.
   Distinguish transport receipt, execution and the native durability semantics.
4. Required daemon stop/restart/replacement, directional/peer-specific network
   faults, partial sends, late replies, permission failures, epoch/fullness/
   blocklist changes and cancellation/shutdown races.
5. Actual release/image digest, architecture, mode/key/address/runtime profile,
   controls and cleanup. Preflight does not replace operation/oracle success.
6. Ownership of containers, networks, volumes, processes and changed native state;
   bounded commands/output/diagnostics and confirmed restoration after failure.

The final environment is complete only when all mandatory paths have reproducible
setup/control/oracle/fault/cleanup recipes and successful native evidence.
Unimplemented Go features remain separate. Unsupported platforms and skipped
required cases cannot be omitted to declare completion.

### Fixture requirements

Distinguish capability available in a released dependency, present only on main,
proposed, expressible with an existing public primitive but lacking a recipe,
absent, and unverified. Reuse an existing primitive when it expresses the actual
native condition. A consumer-specific oracle or missing convenience wrapper is
not automatically a missing fixture capability.

Image requirements need a concrete native operation, reproducible image/runtime
failure and acceptance test. Compare official and role images on equivalent
release, architecture, configuration and input. Product, image, fixture and
higher-level consumer completion must be recorded independently.

## Layer responsibilities

The product is a session-level communication API. The transport provides raw
inputs/outputs and identities, and the entry points establish and keep sessions
the way a stock client does before a command is written: MON hunting and
admission, ticket renewal, and reconnection after a refusal that a stock
messenger retries. Consumers own: command construction/schema/result
interpretation; credentials and text config; map application, object hashes and
CRUSH; pool/namespace selection and routing; filesystem/inode/cache/layout
state; RBD image/lock/clone/journal policy; operational retries of written
commands, reconciliation and service workflows.

Test-only consumers may construct commands, interpret native output and configure
disposable clusters to test communication. They must not become exported product
APIs or runtime dependencies.

## Package structure

The product module is organized into the packages below, at the module root;
no package is named `common`, `util` or `base`.

```
ceph/                 Ceph vocabulary and Ceph-defined constants, UTime, shared protocol errors
ceph/command/         command message data (MgrCommandRequest)
ceph/maps/            MgrMap and MOSDMap data
ceph/osd/ ceph/mgr/ ceph/mon/ ceph/mds/  data types of each daemon protocol
wire/                 Ceph encoding primitives (Encoder, Decoder)
message/              message envelope
messenger/            msgr2 engine
client/control/       Dial, Client, MON/MGR control
client/mgrservice/    MGR service registration (imports control)
client/osd/           CLIENT -> OSD (imports control)
client/mds/           CLIENT -> MDS (imports control)
daemon/presence/      MGR identity and state, shared tickets, rotating keys, termination causes, listeners and messages
daemon/mon/ daemon/mgr/ daemon/osd/ daemon/mds/
internal/transport/   banner, frame, secure, compression
internal/framelink/   test access to messenger.Transport frames
internal/cephx/       CephX, an authentication plugin of messenger
internal/policy/      Ceph role feature masks, admission bits, session policies
internal/connect/     shared peer addresses and handshake inputs
internal/client/      client core
internal/clientconv/  client conversions the daemon roles share, installed by the client packages
internal/daemon/      bounded delivery queue, outcome helpers and test hooks shared by the daemon packages
internal/daemoncore/  daemon-role core: MON control channel, CephX tickets and rotating secrets, acceptor registry, role-neutral MON session
internal/objectsession/  shared daemon connections and calls to OSDs
internal/proto/codec/  entity addresses and vectors, shared structure and bound rules
internal/proto/command/  command messages and replies (MMonCommand, MMgrCommand, MCommand)
internal/proto/maps/ internal/proto/mon/ internal/proto/mgr/ internal/proto/osd/ internal/proto/mds/
internal/prototest/   helpers for protocol, client/osd and daemon/mds tests
internal/messengertest/  test doubles for messenger, policy, control and mgrservice tests
internal/clienttest/  test doubles shared by the client and daemon packages' tests
internal/clienttest/controltest/  control client test helpers
internal/testcluster/  disposable cluster controls
internal/alloctest/   allocation measurements for serial tests
internal/peertest/    scripted msgr2 exchanges for test peers
internal/cleanuptest/  test teardown
internal/apiinventory/  public contract tests
integration/ integration/relay/  interoperability tests and relay helpers
internal/daemontest/  test doubles shared by the daemon roles' tests
```

A message codec lives in the package of the daemon protocol that defines its
message type, except for shared map traffic such as `MOSDMap` and
`MMgrBeacon` in `internal/proto/maps`: `MOSD*` in `osd`, `MMgr*` and `MPGStats` in `mgr`, `MMon*`,
`MLog`, `MConfig`, `MStatfs`, `MGetPoolStats` and `MPoolOp` in `mon`; encode and decode of one
message stay together. The command messages every daemon answers are in
`command`, and the versioned-structure, bound and refusal rules every codec
shares are in `codec`. The protocol packages import each other in one
direction (`codec` and `command` first, then `osd`, `mgr`, `mon`) and never
the communication layer.

The data types those codecs decode into and encode from, when the public API
exposes them, are declared in the public `ceph/*` package of the same
protocol (`ceph/command`, `ceph/maps`, `ceph/osd`, `ceph/mgr`, `ceph/mon`,
`ceph/mds`), with their data accessors; `internal/proto/*` keeps only the
encode and decode logic and works on those types. Shared timestamps
(`ceph.UTime`), the placement-group vocabulary more than one protocol carries
(`ceph.PGID`, `ceph.PGShard`, `ceph.EVersion`, `ceph.SnapInterval`), the
statistics records MGR and MON messages share (`ceph.ObjectStatSum`,
`ceph.StoreStatfs`) and the errors several protocols return are in `ceph`. The `ceph/*` packages import
only `ceph`, `wire` and `message`, never each other.

The daemon roles reach the control API through `client/control` and the OSD
and MDS clients through `client/osd` and `client/mds`, and never import each
other. All four roles and the service client use `ceph/mgr.Configure`. The roles share tickets, rotating
keys, termination causes, the MGR-protocol listener and peer, the ManagerMap projection
(active identity renamed and secondary addresses omitted)
and cross-role messages through `daemon/presence`. Only MGR uses
`presence.Identity` and `presence.State`. OSD and MDS each declare their
own identity and state types. The shared `internal/daemoncore` manages one daemon
identity's MON control channel with its CephX tickets and rotating-secret
ring, the registry of the acceptors and sessions a role opens, and the
shared admission loop and MON and MGR session handles. Its constructor takes the
CephX principal directly, and the lock protocol between the core and the
roles stays internal; a role holds its core in an unexported field, and the
MGR-protocol listener engine lives in `internal/daemoncore`. The daemon roles share the
client packages' conversions between their public types and
the codec types through `internal/clientconv`, which `client/osd` and
`client/mds` fill at initialization, so those conversions stay unexported.
Only conversions that build a different shape remain: one that adds what the
message does not carry (a delivery generation, header versions), decodes a
raw field, or regroups fields. A public type that would copy a `ceph/*` type
field for field is not declared; the entry point uses the `ceph/*` type.

Entry points are split into `client` and `daemon`. `client/control` (MON and
MGR sessions, CephX, maps) is the base that the other `client` packages import;
the relation is an import, not a parent directory. Targeted OSD and MDS
commands live with their connection. MON manages its own endpoint and uses
`internal/daemoncore` for bounds, admission, link state and manager reports. No role imports another role.

### Public and internal

What changes with Ceph releases or enforces a guarantee is internal: typed
message codecs, the communication layer (transport, session, CephX) and the
Ceph role policies (advertised feature masks, admission bits, session
policies). Keeping them internal lets a Ceph upgrade change them without an
API break and keeps callers from bypassing a guarantee, such as advertising an
unimplemented feature bit.

What is stable or is an extension point is public: the Ceph vocabulary and
Ceph-defined constants (`ceph`), the encoding primitives (`wire`), the message
envelope (`message`), the protocol data types (`ceph/*`), the msgr2 engine
(`messenger`) and the entry points (`client/*`, `daemon/*`). Entry points
deliver the `ceph/*` data types, or their own types where the shape differs,
and keep the raw fields beside them, so a consumer can read what the typed
view does not decode.

A protocol data type the public API exposes is declared in a public package,
never re-exported from an internal one. No exported identifier outside
`internal/` is a type alias of an internal type, or a const or var whose
initializer refers to an internal object, including through local values,
conversions or generic instantiation. Typed codecs stay internal. Outside
`wire`, public signatures cannot expose `wire.Encoder` or `wire.Decoder`.
The type and initializer checks use the active Go build configuration.
Files excluded by platform or build tags need a matching build to be checked.

No exported function, method, field, variable, constant or type outside
`internal/` has a type from an internal package in its signature, its type or
its fields, including fields and methods promoted from unexported types
(`internal/apiinventory/public_types_test.go` refuses one). The frame reader and writer of a
`messenger.Transport` are unexported; tests reach them
through `internal/framelink`, which `messenger` installs at initialization,
and the negotiated compression is reported as `messenger.Compression`.

### Public error kinds

A sentinel of an internal package, exported or not, that can reach a caller
of a public package through an exported function, method or field is a
public sentinel or wraps one, and keeps its own message, so the caller can
match it with `errors.Is`. Errors built where they are returned, without a
sentinel, are outside this rule. Errors with a Ceph-defined meaning
(authentication, tickets and keys, release, request and content refusals,
missing features) are declared in `ceph` when more than one protocol returns
them and in `ceph/<protocol>` otherwise. Connection-layer errors (CRC, nonce,
aborted frames, compression, session faults) are declared in `messenger`;
`internal/transport` cannot import `messenger`, so `messenger` installs the
kinds its frame-layer sentinels wrap at initialization. Entry-point errors
specific to one API are declared with it (`client/*`, `daemon/*`).
`internal/apiinventory/public_errors_test.go` lists every exported sentinel of the internal
packages and refuses one without a public counterpart. The inventory does
not trace unexported errors to callers. Individual package tests cover
selected cases such as `internal/client` errAuthRefreshBarrier.

### Messenger scope

`messenger` is public and supported for Ceph communication only. Its shape is
protocol-neutral: authentication is a plugin (CephX is one), Ceph role
policies and feature masks are parameters, and handlers are selected by
message type. It has no independent oracle of its own, so publishing it
exposes the internal structure rather than a separately verified protocol
engine. Its evidence is its unit tests and the Ceph native tests that run
through it; use outside Ceph is unverified and is not a support claim.

### Dependency direction

Dependencies point one way: `daemon/*` -> `client/*` -> `messenger` ->
`ceph/*`, `ceph`, `message`, `wire`. The message codecs in `internal/proto/*`
are per daemon protocol and use only `wire`, `message`, `ceph` and the
`ceph/*` data packages; they never import the communication layer
(`internal/transport`, `messenger`, `internal/cephx`) or `internal/client`.
`ceph`, `ceph/*`, `wire` and `message` import no `internal` package.

## Communication requirements

Use the pinned Ceph source as the wire authority. go-ceph feature groups may help
find omissions, but C ABI, function names, and native handles are not product targets.
Each feature needs a trace from user-visible
behaviour to message/opcode/encoding/feature, public input/output, consumer-owned
state, independent oracle and failure test.

### Reading compatible extensions

For incoming client messages with an explicit compatibility version, require
a supported layout and a nonzero compat no higher than the received version
or the newest layout understood. Read every known field. Only a newer
version can append uninterpreted bytes inside its bounded front or a
length-delimited structure. Keep known lengths exact. A message without
a declared compat uses its version as compat and needs an exact header.
The MON's prefilled ping reply is 1/0. Unframed fields and separate data
segments do not inherit permission to grow.

The negotiated reply layout still matters. Without bit 58, MOSDOpReply
keeps 6/2 even when it appends a core hint. With bit 58, 8/2 ends after
the trace and compatible versions above 8 can append a hint. Neither
hint affects completion. The msgr2 banner has its own length. Read 16
through 4096 payload bytes into the signed transcript and interpret the
first two masks. Daemon peer codecs define their own admission rules
where discarded state would affect a response or retransmission.
Reading a prefix establishes no support for another release.

### OSD requests and completion

Preserve locator, namespace, raw hash, placement, map epoch, client incarnation,
TID/attempt, operation order, raw payloads, per-op results, versions and completion
flags. Bound all inputs, outputs, lengths and collections. Reject unsupported
opcodes, encodings and required features explicitly.

Required operation groups include read/stat, writes/partial writes/append/truncate/
delete, conditions and compound vectors, xattrs/OMAP, class calls, allocation hints,
sparse reads/checksums, snapshots/clones and relevant cache/control operations.
Every pinned Tentacle opcode has its status, and each unsupported one its
reason, in `tentacleOpcodes` in `internal/proto/osd/`.
Detailed supported subsets are the contracts in `internal/proto/osd/`.
A whole-object checksum is the exception to bounded lengths: the caller selects it
explicitly, its reply stays bounded, and the OSD's read is as large as the object.

A client has one address identity for its lifetime, as librados has one client
Messenger: every OSD and MDS connection, including reconnects and reopened
connections, presents the same address, so an exact-address blocklist entry fences
all of them. The nonce is sampled when the client is dialed. The IP comes from the
HELLO of the first new OSD or MDS connection that reaches CLIENT_IDENT. The address
is fixed before it is sent and stays until the client is closed, even if that
attempt fails and whatever source IP or address family later connections have. A
first HELLO without an IP address ends its attempt and fixes nothing. MON and MGR
connections keep an address each and do not supply this one. The client state
reports the address in its wire fields once it is fixed, and a zero address before
that, never an IP inferred from a socket. It reports no MON or MGR connection
address, because none of them identifies the client. A fenced client is
never revived by a new nonce or IP; only a new client has a new address. Every
fresh identification and stateful resume attempt of the client takes the next
value of one increasing global sequence, raised above a peer's retry-global value,
so a daemon still holding an earlier connection never drops a later one as stale.
A fenced client's refusals keep the raw result code, and a sent request without a
reply keeps an unknown outcome. IP-wide and range entries are the cluster's policy,
not client identity.

Do not equate Messenger ACK with execution, or an operation reply with a stronger
durability guarantee than the selected server flags. Sent failures preserve an
unknown outcome. Caller-directed resubmission must preserve identity and expose
map/redirect/control information without automatically replaying a mutation.

Enumeration returns bounded PG pages and cursors, not pool-wide iteration policy.
Watch/notify exposes registration, delivery, explicit ACK, errors and connection
control information; consumers decide handling and re-registration. Backoff needs
bounded ranges, original epochs, ACK identity and correct writer gating. Do not
infer object execution from ACK history.

### MDS and filesystem communication

Provide role-specific authentication/renewal, filesystem/rank/daemon map metadata,
explicit target binding, session OPEN/renewal/CLOSE and bounded metadata requests,
replies and push events. Required paths include capabilities/leases, revocation,
flush/ACK, unsafe/safe completion, forwarding, snapshots, reconnect and replay.
Keep path/inode/cache/handle state, permissions, routing and consistency policy
with the consumer.

Messenger cookie/sequence resume and new-incarnation MClientReconnect are different
operations. Consumers explicitly supply outstanding requests, capabilities, realms
and pending flushes. Preserve same-TID, retry, REPLAY, target-inode and uncertain
outcome semantics. Do not repeat completed object writes to recover metadata.
Eviction/blocklist fencing of the client's one address must remain visible to its
OSD I/O.

Multi-rank forwarding and standby/standby-replay takeover require identity, epoch,
request and native postcondition checks. A tested rank/profile does not prove
all-rank recovery, arbitrary dirty state or complete POSIX behaviour.

### RBD and coupled file data

Transport RBD's class payloads, object operations, snapshots, watches and
notifications without embedding image/striping/parent/lock/journal policy.
Compare test-only consumers with librbd for underlying reads/writes, metadata,
lock handoff, object-map changes, clone/copy-up and journal replay as applicable.

For CephFS, verify layout-based OSD I/O alongside MDS capabilities, truncation,
writeback, snapshots, flush/ACK and recovery. Native-prepared data read by Go is
only a foundation; full higher-level equivalence needs separate consumer
execution, concurrency, failure and recovery evidence.

### Targeted raw commands

OSD, PG and MDS commands require explicit target identity, service authentication,
bounded raw JSON/bulk/binary input and original result/error delivery. Do not
expand wildcards, silently substitute targets, build typed administrative APIs or
re-execute uncertain commands. Discovery, routing and operational policy stay
with the consumer.

### Milestones

| ID | Contract | Prerequisites and acceptance |
| --- | --- | --- |
| O0 | Source-backed opcode/message/feature inventory | Reference encoding, limits, completion and native-oracle mapping |
| O1 | Mutation and compound request public contract | Independent execution/readback, uncertainty, concurrent use and daemon failure |
| O2 | Metadata, class calls and snapshots | O0/O1, raw payloads/versions, native state and condition checks |
| O3 | Enumeration, watch/notify and control events | Identity, bounded queues/cursors, delivery/ACK and recovery semantics |
| O4 | Completion, backoff and explicit resubmission | Required OSD features and independent failure/postcondition observations |
| D1 | OSD/PG raw commands | Target binding, role authentication, native command and error comparison |
| D2 | MDS raw commands | MDS discovery/authentication and exact target identity |
| M0 | MDS authentication, maps and sessions | Native service identity, permissions, renewal and closure |
| M1 | Metadata, capabilities, leases and required pushes | M0, independent namespace/inode/state observations |
| M2 | State submission, flush/ACK, reconnect/replay, ranks and object I/O | M1 and required OSD paths; explicit pending state and native data/metadata recovery |
| V1 | EC, extra feature/platform profiles and long runs | Relevant wire contracts, native fixture/oracle and failure analysis |
| E1 | Complete native environment | Every required setup/control/oracle/fault/cleanup path, separately from Go completion |

These are requirement groups, not claims that every case is complete. Existing
implementations may satisfy subsets. No stage is complete from opcode presence,
a synthetic round trip, setup success or a skipped required case.

## Reference and release admission

| Ceph family | First supported patch | Target scope | Implementation | Native verification |
| --- | --- | --- | --- | --- |
| Tentacle (20.2) | v20.2.4 | All existing scope (reference) | Paths described above | Only the configurations with recorded evidence |
| Umbrella (21.2) | v21.2.2 | Clients and existing daemon roles | Caps 13 and inode 9 | Selected client and daemon control paths, OSD recovery, backfill and a Go primary |
| Squid (19.2) | v19.2.8 | Clients only | AES and AES256K | Selected AES client paths |
| Reef (18.2) | v18.2.7 | Clients only | AES only, no v9 requests | Selected AES client paths |
| Quincy (17.2) | v17.2.8 | Clients only | AES only, no v9 requests, no CephFS fscrypt fields | Selected AES client paths |
| Pacific (16.2) and earlier | None | None. Dial refuses them | None | None |

Support of a family starts at its first supported patch and includes the later
ones. It does not mean that every configuration or every later patch was tested:
the last column and the evidence below say what was. A patch before the first
supported one may work, and the library does not refuse it, but it is not
supported. [CI representatives](docs/contributing/ci.md#tested-releases)
include separate advisory client probes below these floors. Reef 18.2.7 and
Squid 19.2.8 retain support based on earlier runs and source comparison
with 18.2.8 and 19.2.9. Tentacle starts at 20.2.4 on the strength of the
original native runs and retained vectors, with 20.2.6 covering later
ticket checks. Other patches rely on comparison unless tested separately.

The reference is Ceph
`v20.2.6` at `93037348b1a1afd7601232d52dd4748e7f9c75f5`.

Stored vectors and captures apply to the patch that produced them.
Tentacle v20.2.6 requires explicit service ticket caps instead of the
`allow_all` flag and checks the reserved UID and ticket and key timestamps.

[Release pins](tools/ceph_releases.json) bind each source commit to its
image digest. The Go implementation was written independently. Wire facts
for v17.2.8, v18.2.7, v19.2.8, v20.2.4, v20.2.6 and v21.2.2 were determined from the
following Ceph sources (default license in `COPYING` is LGPL-2.1 or
LGPL-3, subject to file-specific notices).

- Message and admission rules follow `src/messages/`,
  `src/include/{ceph_features.h,rados.h,ceph_fs.h}`,
  `src/auth/cephx/`, `src/mon/{MonMap.cc,MgrMap.h}` and the out-of-line
  `src/mon/MgrMap.cc` in Umbrella. Umbrella retains MgrMap v14.
  MonMap v10 carries auth epoch and cipher metadata absent in v9.
  CephX on Quincy and Reef lacks the AES256K handler. No key substitution is attempted.
- OSD and CephFS feature limits follow
  `src/osd/{OSDMap.cc,osd_types.cc,ECMsgTypes.cc}` and
  `src/mds/{MDSMap.cc,cephfs_features.h}`. Squid lacks SERVER_TENTACLE
  and the NVMe-oF bits 44 and 45. The daemon read/scrub header changes
  and uninline-data do not extend the client's operation set. Reef lacks SERVER_SQUID
  and CRUSH_MSR. Dial requires a minimum MON release of Squid for
  the CHARMAP opt-in. Check each OPEN for CHARMAP and BLOCKDIFF separately.
  Raw FILE_BLOCKDIFF and READDIR_SNAPDIFF reach the selected MDS, which
  can return EOPNOTSUPP before Squid and Reef respectively.
- SnapRealmInfoNew v2 carries flags absent in v1
  (`src/messages/{MClientCaps.h,MClientReply.h}`, `src/common/snap_types.cc`).
  Native vectors for caps, inode replies, rank messages, maps and OSD
  structures are under `internal/proto/{mds,maps,osd}/testdata` and their
  release subdirectories.

The [wire layout table](tools/wire_layouts.json) maps client and daemon
message headers, nested versions and negotiated profiles to representative
vector suites. Its columns follow the family order in each scope. The
retained producer `20.2.4` and `tentacle` (20.2.6) have identical sources for
all 163 message headers in the table. The patch comparison also found
changes in `src/osd/OSDMap.cc` (primary distribution),
`src/auth/cephx/CephxProtocol.cc` (ticket checks) and
`src/msg/async/ProtocolV2.cc` (peer restarts). Shared versions alone do
not establish identical behavior. See the
[comparison procedure](docs/contributing/testing.md#native-vectors).

To declare support for a family, pin its source tag and commit and its image
digest. Review wire differences against the reference, implement the declared
paths and verify them against native Ceph for that family. Record the paths,
configurations and limits with the evidence for each family. Name its first
supported patch in the table above, and repeat it in `README.md` and
`docs/contributing/ci.md`.

On Linux amd64 with Docker 29.9.1, IPv4 cases verified against the
pinned v19.2.8 and v21.2.2 images covered the following configurations.
CI runs every area on both, on Squid without the tests that need Tentacle (see
[Tested releases](docs/contributing/ci.md#tested-releases)).

- Secure MON/MGR commands used AES on Squid and AES256K on Umbrella.
  Map waits across MON membership and active MGR changes and fractional
  ticket renewal used secure AES. MGR service registration used CRC/AES.
- CRC/AES object cases used one BlueStore replica for each request/reply
  version pair (6/6, 8/6, 8/8 and 9/8). CRC/AES CephFS cases covered
  session OPEN and renewal, metadata, striped I/O, capability flushes
  and multi-frame reconnect after an MDS restart.
- Umbrella secure AES256K container cases covered MON peer and client
  admission, MGR activation and map delivery, OSD boot and heartbeat,
  and MDS standby and rank transitions with stock daemons. The OSD-backed
  control cases used one MemStore replica.
- A stock Umbrella primary recovered and backfilled a Go OSD replica on a
  size-2 pool, with secure AES256K and with CRC/AES.
- A Go OSD primary activated stock Umbrella replicas on fresh size-2 and
  k=2, m=1 PGs over secure AES256K. It committed one client write per PG and
  reconstructed the EC stripe from sub-reads of the stock data and parity
  shards. An Umbrella primary that reads from a Go shard is not verified.

The daemon checks do not cover every peer message, a full daemon
implementation or persistent storage.

Reef v18.2.7 passed the same IPv4 AES command, map, renewal and service
paths and the 6/6, 8/6 and 8/8 object cases. Its CRC/AES CephFS cases
verified session admission and inode requests, data, flushes and multi-frame
reconnect. The MDS fixture binds session ownership by GID and address
against server-side auth_name filters because Reef omits the printed name.
The Reef listsnaps CLI omits the sequence. Tests compare the OSD sequence
to the MDS snapshot context and compare clone details against the CLI.
Reef does not expose the later MGR autotune and MDS async directory
operation switches. The tests make no claims about those settings.
Its MDS always sends the delegated form of a created inode.
The full FSMap of Reef has structure version 7, without the btime of version 8.
Over secure IPv4 with AES, WatchFSMap matched the stock fs dump through a
standby takeover, and StandbyCommand returned the same reply as libcephfs.
CI runs every area on Reef but RGW, whose tests start with Squid (see
[Tested releases](docs/contributing/ci.md#tested-releases)).

Quincy v17.2.8 passed the IPv4 AES command, map, renewal and service
registration cases and the 8/6 and 8/8 object cases. Dial refused the v9 profile
there without contacting an OSD. Quincy has the MonMap 9, MgrMap 13 and request
layouts of Reef, so these packages have no codec of their own for it.
The v17.2.8 image has no `ceph-dencoder`, so comparisons with
the stored `object_info_t` did not run. Its OSD has no command that prints the PG
log, so no test shows there that a resubmitted copy is in the log once. TIER_FLUSH
does nothing to an object without a manifest and answers 0, and TIER_EVICT leaves a
clean object dirty. CI runs every area on Quincy but RGW, as on Reef.

A Quincy MDS writes four older CephFS layouts. Native vectors of v17.2.8 cover
each of them:

| Structure | Version | Absent, and the decoded value |
| --- | --- | --- |
| MDSMap extension | 16 | `BalanceRankMask` empty, `MaxXattrSize` 0, no quiesce members |
| InodeStat | 6 | `FscryptAuth`, `FscryptFile` and `OptionalMetadata` nil. The `Fscrypt` flag is present |
| MClientSession | 5 | `CapAuths` nil, `OldestClientTID` 2^64-1 |
| MClientCaps | 11 | `FscryptAuth` and `FscryptFile` nil |

The client sends Quincy the same request and capability layouts as Reef. That MDS
reads their beginning and would skip fscrypt fields without an error, so Submit,
SendCaps and ReconnectSession refuse those with `ceph.ErrRelease` before
transmission. They check SERVER_REEF on the receiving MDS connection. A reconnect
checks all selected resends and pending flushes against the replacement's
SERVER_IDENT before sending any of them.
A SETATTR whose mask selects an fscrypt attribute is refused in the same way even if
the field is empty, because Reef would clear the attribute and Quincy ignores the bit.
SendCaps refuses the fields with `ErrSessionNotOpen` until the first OPEN has arrived,
including while the session is closing.

Quincy's CRC/AES CephFS cases on IPv4 verified session admission, inode requests,
striped data, capability flushes, reconnect after an MDS restart and multi-frame
reconnect. FSMapUser and MDSMap watches survived a ticket renewal and the loss of
their MON connection. The MDS tests of CI also cover session renewal and rejection,
several ranks and held file locks there, with CRC on IPv4 and secure mode on IPv6.
The test of a standby command and the one of the full FSMap need a second
filesystem. The fixture creates none on Quincy, whose MON cannot keep a standby from
the other filesystem.

A Quincy MDS answers a CREATE that it had already completed differently: a replayed
one with the bare inode instead of the delegated form, and a retried one without
the created inode, which only the trace names then. It has no
`refuse_client_session`. It also has no counters per client, so the values that
SendMetrics reports are not verified there.

The declared IPv6 and AES256K cases cover their selected paths. Other
patches and the full cross product of releases, profiles, modes and key
types remain unverified. See [Upgrades](#upgrades) for mixed clusters.

The authenticated MonMap must report `min_mon_release >= 17` for clients
and at least 20 for daemons. A lower minimum returns `ceph.ErrRelease`, even during an upgrade.
Passing this check establishes only the cluster's minimum MON release policy.
It cannot establish which daemon patches or protocol paths are compatible.
See [Client upgrades](README.md#client-upgrades) for profile selection,
MON recovery and replacing MGR registrations and MDS sessions.

The MDS role admits Quincy CephFS client messages on Tentacle and
Umbrella clusters. This does not lower the minimum release for daemon
peers. MClientSession 5/1 lacks cap authorizations and the oldest client
TID. MClientRequest 5/1 and MClientCaps 11/1 lack both fscrypt fields.
The accepting role exposes the header version on each ClientMessage and
selects reply formats per session generation. Consumers supply compatible
opaque reply bytes. Stored 17.2.8 vectors verify both directions.
A 17.2.8 ceph-fuse mount exercised session open, metadata requests,
transport resumption and rank failover with a Go MDS on a 20.2.6
cluster over IPv4 AES/CRC. Standalone caps traffic is vector-only.

Umbrella v21.2.2 appends a subvolume inode number to MClientCaps 13/1
and InodeStat 9/1. Presence distinguishes zero from the earlier layouts.
Sessions retain the capability layout observed in pushes for subsequent
updates and pending flushes. The reference layout remains 12/1 and 8/1.
Client MDS sessions omit SERVER_UMBRELLA (52, incarnation 2) and
subvolume metrics. GET_INTERNAL_VERSIONS, EC direct read, fail-on-EAGAIN,
forced OSD selection and the scrub operation flag are outside the client
profiles. They do not enable new operations in this library.
Umbrella also adds CEPH_MDS_OP_SNAP_METADATA (0x1406 in
src/include/ceph_fs.h, dispatched in src/mds/Server.cc). A raw
client/mds Submit request can carry that opcode. The library provides
no named constant, payload codec or interoperability evidence for it.

**OSD peers during an upgrade.** The Go OSD role and its cluster peers
support Tentacle from 20.2.4 and Umbrella from 21.2.2. Before booting a Go
OSD or opening cluster links, the consumer must check the current
`ceph osd dump -f json` for `require_osd_release` of `tentacle` or
`umbrella` and verify each peer's patch with `ceph osd metadata`.
If the floor or a peer is unknown, wait. A MON upgrade can leave Reef
OSDs on the way to Tentacle or Squid OSDs on the way to either release.
Wait for their upgrade and the raised OSD floor. The module delivers raw
OSDMaps and does not enforce that check. A Tentacle floor alone is no
evidence for a particular mixed deployment.

A 3/1 MOSDECSubOpRead (Reef or Squid 19.2.8) lacks cost, and a 1/1
MOSDScrubReserve (Reef) lacks nonce and wait-for-resources. Accepting
these requests would not make the reverse path interoperable. In
`src/osd/ECMsgTypes.cc` at v18.2.7 and v19.2.8, ECSubReadReply reads
version 1 and cannot consume the newer 2/2 or 3/2 payloads that the
consumer can supply. The role ends the cluster session with
`ceph/osd.ErrOSDPeerVersion` reporting the received and admitted header
versions. A newer header alone cannot prove a peer's release.

Umbrella MON peers offer SERVER_UMBRELLA for quorum admission. The MGR
role also offers it on its MON channel because v21.2.2 src/osd/OSDMap.h
and src/messages/MOSDMap.h use it when deciding whether to re-encode
the stored map. The MGR and clients with `EnableFullOSDMapEncoding` deliver those map bytes
unchanged. Other profiles omit this bit. For service tickets, use explicit caps text with AllowAll
false as required by src/auth/cephx/CephxProtocol.cc. The OSD boot check
in src/mon/OSDMonitor.cc now requires SERVER_SQUID instead of SERVER_REEF.
The OSD role carries ECSubRead 3/2 and 4/2 and ECSubReadReply 1/1, 2/2
and 3/2, and keeps the appended OMAP fields as original bytes. The evidence
for ECSubRead 4/2 and for OMAP content is native vectors only.
The role receives ObjectRecoveryInfo 3/1 and 4/1 in pushes and pulls, keeps
the original bytes and sends only 3/1, which v21.2.2 also reads.
Compatible opaque peering fields retain their original bytes. The MGR
accepts pg_stat_t 31/22 in MPGStats and reports the version and v30
fields. It skips last_degraded (src/osd/osd_types.cc).
Raw MPGStats sends preserve the entire compatible structure.

MDS peers accept MMDSScrub 1/1 and 2/2. Umbrella sends 2/2 for every
operation. Both layouts carry the same fields (v20.2.6 and v21.2.2
src/messages/MMDSScrub.h). The Go sender uses 1/1 for shared operations
and 2/2 only for a dirty remote dirfrag (flag bit 4). The consumer must
target an Umbrella rank for that flag. A 1/1 frame with the flag is
malformed. The lossless link validates before acknowledging delivery and
cannot skip an invalid sequence, so a malformed frame ends the session.
MMDSMetrics keeps header 1/1. Its metrics_message_t grows from 1/1 to
3/1 (src/mds/MDSPerfMetricTypes.h). The receiver reads the sequence,
rank and client map for versions 1 through 3 with compat 1 and skips
appended subvolume and rank metrics. The sender writes 1/1. Native rank
vectors cover both layouts with a populated client map. Synthetic peer
tests cover continued delivery after both statistics messages.
The PG test uses a native Umbrella statistic in a reference envelope.
These tests do not establish live delivery of the appended fields.

The first supported patches are evidence boundaries. MonMap contains no patch
number. Reef v18.2.7 has MonMap 9 without auth epoch, MgrMap 13 without
force-disabled modules, MDSMap extension 18 without quiesce membership and
inode 7 without optional metadata. Squid v19.2.8 has the reference layouts
for those fields and supports both key types. No older Squid key policy is
inferred.

### OSD request profiles

Use request v8 (OSDProfileReplicatedPG or OSDProfileReplicatedPGReplyV8)
while Quincy or Reef OSDs can still be targets. Both work from Quincy through
Umbrella. Request v9 adds the empty trace context and requires Squid or
later at every target OSD. Dial checks the MON minimum only and returns
ceph.ErrRelease below 19 for v9. Each osd.Open independently requires
SERVER_SQUID for v9 and returns ceph.ErrFeatures if the peer lacks it.
The profile stays fixed across map changes. To switch, dial a new client.
There is no automatic downgrade or replay.

No profile gains CRUSH_MSR or SERVER_TENTACLE
as a condition for client object I/O. SetAllocHint sends AllocHintLog
(1024) unchanged. Tentacle defines CEPH_OSD_ALLOC_HINT_FLAG_LOG in
src/include/rados.h. Squid, Reef and Quincy do not define that advisory bit,
so callers cannot rely on it affecting placement or allocation there.

Never advertise unimplemented features or downgrade security. MON requires a narrow
set of CRUSH bits, HASHPSPOOL (30) and upmap (21) according to map content,
even for command-only clients. Client, MDS and OSD MON sessions pair bit 21 with
OSDMAP_ENC (39) to preserve CRUSH choose arguments in full maps.
They also offer SERVER_REEF (31 with 28 and 57). Reef and later can require
it for primary overrides. A MON can then send client sections 10 (full)
and 9 (incremental), including primary changes and removals. Quincy keeps
9 and 8. Targeted OSD sessions offer the bit for admission. The caller must
honor the effective primary, including overrides, when choosing a target.
Cluster peers also offer OSDMAP_ENC for opaque map shares.
The MGR
role offers all significant OSDMap bits to receive the stored map encoding.
These sessions deliver opaque map bytes without computing placement. Client
OSD sessions negotiate I/O features independently. A cluster with default
tunables and straw2 buckets requires CRUSH_TUNABLES (18), CRUSH_TUNABLES2 (25),
CRUSH_TUNABLES3 (41), CRUSH_V4 (48) and CRUSH_TUNABLES5 (58) from every client
of an OSD (`OSDMap::get_features` in src/osd/OSDMap.cc). The first four only
admit the session and select no encoding. Client OSD sessions offer them only
with `EnableOSDDefaultCrush`, by which the caller states that it evaluates
these CRUSH features. The option needs a profile with v8 replies, which carries
bit 58. Bit 41 is also OSD_PRIMARY_AFFINITY. Negotiation cannot tell the two
apart, so the caller's statement includes primary affinity. Without the option
such OSDs refuse the session before any object request. Stock OSDs of v17.2.8, v18.2.7,
v19.2.8, v20.2.4, v20.2.6 and v21.2.2 identified a client with the option.
Placement and object I/O on default maps are left to the consumer to verify.
The MDS and OSD roles each have their own `EnableOSDDefaultCrush` for
the same consumer commitment. It adds all five bits to daemon objecters
and both directions of OSD cluster and heartbeat sessions. Object requests
stay v6 and negotiated bit 58 selects v8 replies. It changes no boot claims.
CRUSH_V2 (bit 36), required by MON and OSD when an EC rule exists, is a narrow
admission-only exception for both roles. Daemon-role sessions follow the stock
daemon's messenger policy for the same session type. A bit a stock peer requires
of the role that changes no encoding or behaviour inside the role's declared
message scope is a narrow admission-only exception for that session type only;
a bit that changes such an encoding or behaviour is advertised only once the part
implementing it lands. Each role's contract records every such bit with its
pinned source and outcome. Payload feature claims of a daemon role (boot, beacon
and election features) are supplied by the consumer and never defaulted, as a
stock daemon claims its own. Reject other unsupported requirements.
Selected optimized EC profiles may require explicit primary-first shard numbering;
MSR and unverified EC profiles do not follow from those results.

### Upgrades

`min_mon_release` is the floor for MONs. It can rise before the last older
OSD, MGR or MDS has restarted. Check the actual peers and
`require_osd_release` separately. For replicated I/O across the supported
client releases, select `control.OSDProfileReplicatedPGReplyV8`. Request v9
requires Squid or later at the MONs and at every target OSD (#1060).
A new profile needs a new `control.Dial`. The client keeps its chosen profile
through map updates. A blocklisted client needs a fresh identity and address.

If a connection loss or MGR failover ends a registration, wait for the
active manager and explicitly reopen the service registration. After MDS failover, open the replacement rank and
call `ReconnectSession` with the old session and retained state. An older
rank can still reject features such as fscrypt after the MONs advance.
Check uncertain writes against independent state before resubmitting.

| MONs | Other daemons | Live client checks |
| --- | --- | --- |
| 21.2.2 | 19.2.8 | Map waits, MON and MGR tell, replicated v8 writes and reads, fresh MDS authentication and journal primary change |
| 19.2.8 | 17.2.8 | The same paths with AES keys and service tickets |

The manual rolling test retained one client from 17.2.8 to 19.2.8
and from 19.2.8 to 21.2.2. After each MON, MGR and OSD replacement and
after reconnecting the sole MDS rank, the client kept its global ID,
waited for the MonMap, sent a MON tell, received log and config changes,
reported service status and renewed the rank session. Native reads
checked every acknowledged object write before and after each transition.
This used one retained BlueStore OSD. The client still refused fscrypt
updates to the Quincy rank after the MON minimum rose to 19.

The journal primary change is between OSDs of the same older build. It does
not verify an on-disk handoff between two different OSD releases.

The Go daemon roles target Tentacle and Umbrella peers. With MONs on
21.2.2 and the remaining stock daemons on 20.2.6, the Go OSD primary
completed replicated and EC writes. Separate cases exercised recovery
and scrub reservation. The Go MGR received stock daemon reports and the
Go MDS used MON and MGR control sessions and issued object requests.
The Go MON joined the 21.2.2 MonMap and accepted peers from the 20.2.6
image. It did not become a durable voter. A replacement Go replica
rejoined a stock 20.2.6 OSD under 21.2.2 MONs. Squid OSD peers remain outside the
verified role combinations (#1066). The Go MDS accepts Quincy CephFS
clients on Tentacle and Umbrella clusters. The live mount test used a
17.2.8 client and a 20.2.6 cluster.

The mirror checkpoint verified snapshot and journal recovery from
19.2.8 to 20.2.6 with the mirror daemon at the destination. The reverse
direction is manual. The RGW checkpoint verified a 19.2.8 gateway on
20.2.6 OSDs across a gateway restart.

## Messenger and CephX

Implement msgr2.1 without msgr1/msgr2.0 fallback. Secure is the default; CRC is
explicit. Each connection offers only its selected mode, including reconnect,
renewal and independent Tell connections. Both modes use CRC framing before
authentication and verify CephX/AUTH_SIGNATURE. CRC after authentication is
unencrypted corruption detection, not confidentiality.

Support aes and, on the selected Squid and later pins, aes256k. In CRC mode, handle the
native encrypted empty connection secret and nonce-only authorizer response while
still checking structure, encryption and nonce. Secure requires its versioned
response and at least a 40-byte connection secret. Publish no authenticated
session, partial credential state or tickets before AUTH_DONE and transcript checks.

CRC connections can negotiate implemented snappy/zstd compression. Secure-mode
compression and zlib are deferred. Bound decompression and each logical segment;
small uncompressed frames can coexist with compressed frames. Native codec/frame
round trips are not live compression interoperability. On the selected CRC
CLIENT profile, MON and OSD decline the zstd and Snappy offer and serve commands.
The reference daemon selects compression only for an OSD peer
(`src/msg/compressor_registry.cc`).

Daemon roles default to no offer. The OSD role can offer and accept methods
for OSD peers on CRC connections. Each transport negotiates afresh, including
on lossless resume. With Tentacle's default settings, front and back
heartbeats stayed uncompressed. With `ms_osd_compress_mode=force` and
`ms_osd_compression_algorithm` set separately to `snappy` and `zstd`,
both initiators negotiated the configured method and exchanged compressed
pings and replies above 1 KiB on both channels. On Go-initiated cluster
connections the stock OSD acknowledged a compressed full map for each
method. This verifies transport receipt only. Public sessions between OSDs
lack live compression evidence.

The pinned `src/msg/compressor_registry.cc` gates secure compression on
`ms_compress_secure`. Keep it disabled here because compressed lengths can
reveal information about encrypted content. A zlib method ID alone does
not specify the configured window and wrapper (`compressor_zlib_winsize`
in `src/common/options/global.yaml.in`). Neither method selection nor a
fallback to CRC is implicit. See `internal/transport/compression.go` for
formats and sources.

Preserve feature negotiation, addresses, nonces, request/session identity,
sequence/ACK, keepalive, reconnect/reset and loss semantics. Apply bounded parser
and cryptographic tests, independent native vectors, fuzzing, race checks and
actual authentication/renewal/failover tests. CLIENT sessions to MON, MGR and OSD
are lossy and do not resume by cookie, as librados does not; the opt-in resume
contract of the CLIENT session to an MDS is separate. Daemon-role sessions whose
stock policy is lossless (MON peers, OSD cluster peers, MDS peers and an
accepting MDS's client sessions) resume by cookie as the stock daemon does.

### MON refusal and recovery

A hunt tries seeds and learned MonMap targets sequentially. Each target
gets its own setup timeout within the caller's context. The first admitted
session wins. Dial returns the collected errors if setup fails. A refusal
from one target does not veto another. As determined from Tentacle
v20.2.6 `src/mon/MonClient.cc`, the native client can hunt in parallel
and removes a refused connection while other attempts are pending.

For an established client or an MGR, MDS or OSD role, only explicit
authentication refusal by **every** target in a hunt establishes a final
refusal. A timeout or other transport failure mixed with refusals leads
to another hunt after backoff. A client tries its healthy MON first for
renewal and keeps existing sessions and watches on a mixed failure.
A final refusal ends those sessions and watches. The client keeps trying
to authenticate and can serve new calls after recovery.

A daemon role treats a refused in-session ticket or rotating-key request
as loss of that MON session. It tries the failed endpoint last on reconnect,
reclaims the same global ID and ends on final refusal. Identity change,
FSID mismatch, a disallowed MON release and terminal delivery failures
still end the role immediately. Reconnection never replays uncertain work.

## Raw maps and subscriptions

Client sessions to MON and OSD advertise PGPOOL3 and OSDENC with PGID64.
By default MOSDMap 4/3 full maps and incremental pool updates contain
pg_pool_t 14/5. These records retain HASHPSPOOL but omit pending and
target PG counts, resend epochs, application metadata, pool options,
stretch peering and optimized EC primary data. OSD shares use classic v6
without upmap. Use MON maps for placement inputs.

`EnableFullOSDMapEncoding` offers all significant OSDMap features on
client MON sessions. A matching mask preserves stored maps. Check each
epoch because the map's OSD release floor can still limit the encoding.
The raw MON command `osd getmap` also returns a stored full map. It has no
incremental equivalent. The consumer must decode, apply and route.

| Feature | MON delivery and other effects | Client OSD sessions |
| --- | --- | --- |
| OSD_POOLRESEND | Allows pool records past 14, including resend epochs | Omitted. No automatic resend |
| NEW_OSDOP_ENCODING | Allows records past 21. Ordinary Quincy through Squid pools use 29, stretch pools 30 | Only explicit PG profiles select MOSDOp 8 or 9. Replies depend on bit 58 |
| SERVER_OCTOPUS | Allows osd_xinfo 4. Stops legacy tell forwarding. Use MonTellTo for daemon commands. MRemoveSnaps acknowledgements apply to the MDS role | Omitted. No replication messages |
| SERVER_REEF | From Reef, client sections 10 and 9 carry primary overrides even without the option | Admission only. The caller chooses the effective primary |
| SERVER_TENTACLE | From Tentacle, pool 32 carries nonprimary shards | Omitted. Changes stock handling of EC shard numbers |
| SERVER_UMBRELLA | From Umbrella, pool 33 carries shard mappings and counts | Omitted. No direct EC read profile |

These selectors follow the pinned Quincy through Umbrella sources in
src/messages/MOSDMap.h, src/osd/OSDMap.cc, src/osd/osd_types.cc,
src/mon/Monitor.cc, src/mon/OSDMonitor.cc and src/osd/OSD.cc.
A peer without a selector negotiates the intersection. No option changes
the OSD request profile after Dial.

OSD-supplied MOSDMap envelopes preserve FSID, trim/latest epochs, ordered full/
incremental opaque blobs and original front bytes. Consumers apply maps and choose
targets. OSD FIFO overflow fails that session to avoid silently breaking a chain;
accepted maps precede the first terminal cause. Map reception is not request
completion or permission to replay an operation.

MON range requests and watches are separate from OSD delivery. Zero requests the
latest full map, positive epoch ranges are inclusive, and native limits may give
partial/empty batches. No automatic continuation, placement or replay occurs.
Continuous watches preserve explicit queue/byte bounds and continuity failures.

With EnableMDSMaps, client/mds.WatchFSMap requests the full fsmap once or
continuously. The MON checks read access to the mds service and may filter
filesystems. Consumers receive the original encoding, filesystem MDSMaps and
standby identities and addresses. They choose targets. A standby without a
rank cannot be used as an mds.Target. FSMapUpdate.StandbyCommand checks
the caller's GID and exact v2 address against an up:standby entry. As
determined from Tentacle src/client/Client.cc and src/mds/MDSDaemon.cc,
the map associates the GID with the address. SERVER_IDENT carries the
unranked name (-1). It cannot confirm the GID or map freshness. Each
command uses a fresh transport without metadata OPEN or replay.
Standby-replay and name or wildcard selection are outside this path.
A stock Tentacle 20.2.4 standby on the secure IPv4 aes256k container
profile returned the same version code, status and bytes as libcephfs.
Identity mismatch, cancellation and lost replies have synthetic coverage.
Full map recovery follows the highest accepted epoch without promising
every intervening map.

Log streams retain owned batches/cursors. Configuration streams retain raw maps;
digest streams retain raw health/MON-status pairs. New unread configuration/digest
snapshots may replace older ones. Local registration and SubscribeAck do not
establish permission or a lossless event history.

## Go API requirements

- `ParseKey` validates a selected base64 credential; consumers select identities
  and load text keyrings/configuration.
- `Dial` permits bootstrap cancellation without tying a successful client's entire
  lifetime to that context. `Options.Hostname` is immutable caller input, not an
  execution-host lookup.
- Raw commands preserve JSON/bulk input and original binary output/status/codes.
  Separate server errors, local context/network/protocol errors and unknown outcomes.
- Exact-name Tell preserves target binding and main-session ownership. Reject an
  absent/changed target before sending when possible, and retain post-send uncertainty.
- Ready/map waits use existing state/notifications without command slots or extra
  sessions. Map waits require a strictly newer authenticated epoch; zero accepts an
  existing nonzero map. They do not promise intermediate epochs or future readiness.
- `Snapshot` performs no network I/O and returns independent copies, including
  nested module option metadata, activation policies and raw service URIs. These
  fields do not establish permissions, a running module or service readiness.
- Permit concurrent operations without putting a request's deadline on the shared
  TCP connection. Bound `MaxFrameSize` (default 16 MiB) and `MaxInFlight` (default 64).
  Copy bulk inputs only after admission.
- `control.Options.MaxInFlightBytes` (uint64 bytes, zero disables) limits
  logical input shared across one client and its connections. Count JSON
  plus Input for raw commands and tells, the validated encoded data segment
  for OSD object operations (including compound inputs), and Data for MDS
  Submit and ResubmitForwarded. Charge once before copying and before taking
  a call slot. An individually impossible input returns
  `messenger.ErrLimitExceeded`. Otherwise wait under the operation context,
  checking against remaining capacity by subtraction. Zero-byte requests,
  replies, renewal and shutdown need no byte admission.
  Hold through command or OSD return or metadata resolution (safe reply,
  forward or session termination), and longer if queued, still writing or
  retained for Messenger retransmission until ACK or failure. Canceling a
  metadata wait leaves its call live. A late reply never frees capacity twice.
  Exclude frame overhead, other metadata, application reconnect traffic
  (including explicit replay), map and watch queues, control messages,
  temporary encodings and transport buffers, unknown reply sizes and
  caller-held results and replay snapshots. Recovery can therefore proceed
  at full request occupancy. This is independent of per-frame and watch
  limits and provides no RSS guarantee.
- A watch context owns its lifetime/recovery; `Next` owns only that local wait.
  Canceled waits must not consume data. A live wait receives accepted items before
  the first terminal cause. Close must not overwrite an already recorded failure.
- Log/raw-map FIFOs are bounded to 64 batches and a conservative byte estimate.
  `MaxBufferedBytes` defaults to `MaxFrameSize` and ranges from 1 KiB to 1 GiB;
  it is not an exact heap bound. Preserve each stream/session's overflow contract.
- `messenger.ErrLimitExceeded` covers frame/codec/transcript bounds, including fixed limits;
  keep it separate from admission waits and watch overflow. A complete structural
  error may retain both malformed-message and limit causes.
- Clean pending requests safely, consume late replies and never leave partly written
  framing usable. Local cancellation does not roll back the remote operation.
- `Close` terminates owned connections/workers, releases waiters and is tested
  against cancellation, reconnect and concurrent shutdown.

## Verification and completion

For each accepted feature, require source-backed encoding/features, public inputs/
outputs, consumer responsibilities, unsupported cases, independent native oracle
and failure/recovery tests. Compare bytes, metadata, versions and server results,
including role/mode/key/address/runtime/image identity.

Exercise ticket renewal, permissions, session/target changes, concurrent calls,
late replies, output bounds, cancellation and Close. Mutations need independent
readback and the appropriate native execution/durability semantics after uncertain
responses, daemon restarts and required faults. Preserve the original failure;
a successful retry alone is not a fix.

Use unit/synthetic, race and bounded fuzz tests, native codec parity, real-daemon
profiles and target-OS builds/execution as distinct checks. Native encoding does
not establish live sessions; live service success does not establish the matching
Go path. A required skip or preflight-only result leaves acceptance incomplete.

Check product and fixture modules separately. The product remains CGO-free and
independent of native Ceph. Fixture-only libraries, containers, native clients,
source builders and command interpreters do not become product dependencies.
Use the actual module versions in `go.mod` and `integration/fixture/go.mod`.

The Windows interoperability check covers IPv4 host clients on the
reference release (20.2.6) only. It runs no daemon-role suite.

CI claims must identify the exact commit and attempt. Earlier-source, canceled,
skipped or missing jobs are not passes of the current source. Maintain feature
scope and verified profile tables alongside the contracts rather than inferring
unverified upper-layer progress.

## Maintenance and sources

Review upstream changes by wire/features, CephX/crypto, MonClient/MgrClient and
used message/map encodings. A command-schema or C++ refactor change matters only
when it affects the communication contract or test oracle. Keep transport changes
separate from application policy.

For each target family or patch upgrade, compare pinned source, regenerate
independent vectors where required and repeat affected native profiles. Distinguish a protocol change
from an implementation defect. Connection success alone is not compatibility.

Preserve upstream source attribution and licenses without importing native code
or dependencies into the product. Native oracles may normalize known formatter
representations in comparison copies only; original product data stays intact.
See [third-party notices](THIRD_PARTY_NOTICES.md) and native-vector provenance.

References: [Messenger](https://docs.ceph.com/en/tentacle/dev/msgr2/),
[architecture](https://docs.ceph.com/en/tentacle/architecture/),
[librados](https://docs.ceph.com/en/tentacle/rados/api/librados/),
[CephFS I/O](https://docs.ceph.com/en/tentacle/cephfs/cephfs-io-path/),
[capabilities](https://docs.ceph.com/en/tentacle/cephfs/capabilities/), and
[the pinned source](https://github.com/ceph/ceph/tree/93037348b1a1afd7601232d52dd4748e7f9c75f5).
