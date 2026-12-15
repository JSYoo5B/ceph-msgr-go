# Specification and verification requirements

This document defines the communication-layer contract, implementation priorities
and acceptance requirements. [README.md](README.md) describes usage; contracts
beside the implementation define individual wire/API boundaries. A requirement
or test fixture is not a claim that the corresponding product feature is complete.

## Product policy

- Implement Ceph Messenger directly in Go, without a product dependency on CGO,
  go-ceph, librados, Ceph CLI subprocesses or an OS-specific Ceph installation.
- Support Tentacle (20.2) and later verified configurations. Do not introduce
  compatibility code for earlier Ceph families or wrappers for superseded APIs.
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
is in the doc comments of its code (`daemon/mgr/daemon.go`,
`daemon/presence/listener.go` and the MGR message codecs in `internal/proto/mgr`). The
MON role's sessions and authentication (its part 1) are in the doc comments of
their code (`daemon/mon/role.go`, `messenger/lossless.go`,
`internal/cephx/mon_peer.go` and `internal/cephx/mon_server.go`), and its
MON-to-MON quorum and synchronization messages and client and daemon service
messages (parts 2 and 3) in the doc comments of `daemon/mon/messages.go`
and the MON-role codecs in `internal/proto/mon` (`mon_quorum.go`,
`mon_service.go`). The MDS
role's MON/MGR control and rank identity is in the doc comments of
`daemon/mds/daemon.go` and `daemon/mds/manager.go`, and its MDS-peer and
CLIENT sessions are in those of `daemon/mds/messenger.go`,
`daemon/mds/peer.go` and `daemon/mds/client_session.go`. The OSD role's
control and heartbeat part is likewise in the doc comments of
`daemon/osd/daemon.go`, `daemon/osd/manager.go` and
`daemon/osd/heartbeat.go`. The other MDS and OSD role parts are not
implemented yet; their contracts are the package documentation of
`daemon/osd` and `daemon/mds`. The package documentation of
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
native evidence is the CI result of the catalog rows (the `//scenario:row`
declarations beside the native tests) whose tests exercise it; an item that
no row exercises has no native evidence. Run results live in PR bodies,
issue comments and CI results, not in the repository. A classification does
not execute a test or establish every semantic promise of an advertised
feature bit.

Current code includes secure/CRC framing, CephX aes/aes256k, MON/MGR commands,
subscriptions and recovery; targeted OSD operations and control messages; and
opt-in MDS sessions, metadata and explicit recovery primitives. These do not
constitute complete RADOS, RBD or CephFS clients.

| Area | Contract and evidence | Remaining boundary |
| --- | --- | --- |
| Messenger/CephX | `internal/transport/`, `internal/proto/`, `internal/cephx/`, `messenger/`, `internal/policy/`; native role/key/mode profiles | A wire feature does not prove a release family or every security/platform combination; declared masks are pinned by `TestFeatureMasksByRole` in `internal/policy/`, nested auth exchanges in the `internal/cephx` package doc |
| MON/MGR commands | `client/control/api.go`, `client/control/named_mon.go`, `client/control/named_mgr.go` | No typed management layer, standby command routing or automatic mutation replay |
| MGR service registration | Opt-in lifecycle (`Service` in `client/mgrservice/service.go`), native codec vectors (`TestMgrServiceNativeVectors`) and selected live open/report/close profiles | Selected recovery, unconfirmed close, an unknown open outcome the MGR applied, a handle that outlives its ended open context, applied metadata, native field comparison, initial unavailable-MGR setup and CLIENT configuration boundaries (`TestCephMgrServiceRegistrationIntegration`) on CRC/aes IPv4 host and secure/aes256k IPv6 container profiles with one OSD; zero-initial-MGR bootstrap (`TestCephMgrServiceColdBootstrapIntegration`) on one secure/aes256k IPv4 container profile without OSDs; other profiles remain unverified and the service worker admission handoff against `Client.Close` is synthetic only; repeated Configure broadcasts and empty metadata updates stay outside the contract as the pinned MGR defines them; no implicit re-registration |
| MGR daemon MON channel | Opt-in `mgr.Daemon` (`daemon/mgr/daemon.go`) and its caller-supplied MON reports through session-bound handles (`mgr.MonitorSession` in `daemon/mgr/report.go`); native codec vectors (`TestMgrBeaconMatchesNativeEncoder`, `TestMgrMapDecodesNativeEncodings`, `TestMgrDigestAndAuthMessagesMatchNativeEncodings`, `TestMonMgrReportMatchesNativeEncoding`, `TestPGMapDigestDecodesNativeEncodings`) and live profiles (`TestCephMgrDaemonControlIntegration`, `TestCephMgrDaemonReportIntegration`, `TestCephMgrDaemonRotatingWipeIntegration`) | One secure/aes256k IPv4 container profile; auth-epoch invalidation of rotating secrets is live for one service-key wipe, and stale rotating replies racing an invalidation are synthetic only; report progress events and ServiceMaps, digest fields beyond the MON statfs projection and an uncertain report write are native-vector or synthetic only |
| MGR acceptor | Opt-in `mgr.Daemon.Listen` (`daemon/presence/listener.go`) over `messenger` `Accept` and `internal/cephx` `ServiceVerifier`; native verifier and frame vectors (`TestServiceVerifierMatchesTheNativeVerifier`, `TestServiceVerifierRefusesWhatTheNativeVerifierRefuses`, `TestAcceptFramesMatchNativeAssembly`) and stock OSD sessions (`TestCephMgrAcceptorIntegration`); a stock OSD decoding the acceptor's SESSION_RESET after a test-forced stateful identification, in CRC (`TestCephMgrPeerResetIntegration`) and secure frames (`TestCephMgrSecureResetSpecimenIntegration`); acceptance by residence of the ticket's secret ID in the acceptor's own rotating set while two acceptors' sets differ, and refusal of the all-ones secret ID beside the stock MGR (`TestCephMgrTicketRefreshSplitIntegration`) | OSD and CLIENT peers only; secure/aes256k and CRC/aes IPv4 container profiles, and secure/aes256k IPv6 for CLIENT tickets and the secure reset specimen, CRC/aes IPv6 for the CRC specimen; a stock OSD never resumes a session with this lossy acceptor (`TestCephMgrAcceptorIntegration`, IPv4). The stock reference, which is not evidence for this acceptor: a stock OSD and a stock MON's MGR client never resume a session with a stock MGR (`TestCephMgrPeerResetIntegration`, CRC/aes IPv4 and IPv6, secure/aes256k IPv4), nor does a stock MDS's (`TestCephMgrMDSPeerResetIntegration`, CRC/aes and secure/aes256k IPv4); wrong service or secret ID, replay, tampering, refused features and partial writes are synthetic, the authorizer cases also against native refusals; MON/MDS peers of this acceptor and a VIP on the Go acceptor unverified (a stock MGR bound to a VIP, and stock OSD reports following it to a replacement stock MGR, are live in `TestCephMgrVIPIntegration`, secure/aes256k IPv4 container) |
| MON daemon role | Opt-in `mon.Endpoint` (`daemon/mon/role.go`, `daemon/mon/messages.go`): lossless MON-peer sessions dialed and accepted (`messenger/lossless.go`), the MON-peer and MON-to-MGR authorizers and the AUTH_MODE_MON server over the consumer's key server (`internal/cephx`), the mon-mgrc session, and decoded delivery and explicit sends of the quorum, synchronization and service messages (`internal/proto/mon`); native transcript, refusal and frame vectors (`TestMonRoleNativeTranscript`, `TestMonRoleNativeRefusals`, `TestLosslessFramesMatchNativeAssembly`), native message vectors in both directions (`TestMonMessagesDecodeNative`, `TestMonMessagesEncodeNative`, `TestMonMessagesRefuseNative`) and a three-MON fixture (`TestCephMonRoleIntegration`) | Secure/aes256k and CRC/aes IPv4 container profiles: the stock MONs admit the Go endpoint as a MON peer and answer its MPing, a forced break ends in a resumption or a reset as the stock MON chooses, another mon. secret is refused; the native `ceph` CLI completes AUTH_MODE_MON at the Go listener; stock OSD, MDS and MGR programs reach the listener with the service-session masks and are served by the test's consumer; the mon-mgrc session is accepted by the stock active MGR. Not observed: a stock MON that dials the Go listener first, the WAIT, race and partial-reset continuations on a stock MON-peer session (frame vectors and synthetic sessions only), another compat set or MonMap, and IPv6; quorum, Paxos, elections and key serving stay with the consumer |
| MDS daemon MON/MGR control | Opt-in `mds.Daemon` (`daemon/mds/daemon.go`): an `mds.<name>` CephX principal presenting entity type MDS and its messenger name, caller-supplied beacons, load targets, remove-snaps and MON commands through session-bound handles, and ordered bounded delivery of MDSMaps with the daemon's own entry (GID, rank, state, incarnation), beacon replies and command replies; its MGR session (`daemon/mds/manager.go`), with `ceph tell` served by the MDS messenger (next row but one); native codec vectors (`TestMDSRoleControlMatchesNativeEncoder`) and a live profile against the stock MON, MGR and libcephfs (`TestCephMDSRoleControlIntegration`) | One secure/aes256k IPv4 container profile with one owned filesystem: boot to standby, beacon replies by seq, rank 0 assigned after the stock active fails and its up:replay state, the null map after the Go GID fails, MGR metadata and session, tell through libcephfs (`session ls` from client.admin arrives on the MDS messenger's lossless CLIENT session, generation 1, and the consumer's reply returns to libcephfs), ticket renewal and MON connection loss; a wrong key, a key without mds caps and a foreign FSID refused or ignored; rank states past up:replay and a second rank are observed by the next row but one; standby-replay and MDS-role feature claims other than the stock MDS's own are unverified |
| MDS daemon object traffic | Opt-in `mds.Daemon.OpenOSD` (`daemon/mds/objects.go`): an OSD session presenting entity type MDS, the rank as messenger name and an OSD authorizer from the `mds.<name>` principal; a bounded operation subset (extents, create/remove, OMAP, xattr, raw class calls) over the v6 OSD codecs with caller-supplied placement, the incarnation as client incarnation and TIDs from one daemon counter, at most `MaxInFlight` outstanding requests per daemon, the CLIENT OSD session's reply checks and unknown outcomes after a written request; native request vectors (`TestMDSObjectRequestsMatchNativeEncoder`) and a live profile against the stock OSD and librados (`TestCephMDSRoleObjectTrafficIntegration`) | One secure/aes256k IPv4 container profile, replicated metadata pool, one OSD: writes read back natively, the OSD's request identity `mds.<rank>.<incarnation>:<TID>`, a class call, `-EPERM` for a read-only key, `-EBLOCKLISTED` while blocklisted and an unknown outcome after a break; no placement, retry, map tracking or journal policy; data pools, erasure-coded pools, map changes during a request and a stock MDS's own object traffic are unverified |
| MDS daemon peer and client sessions | Opt-in MDS messenger `mds.Daemon.Serve` (`daemon/mds/messenger.go`, `daemon/mds/peer.go`, `daemon/mds/client_session.go`) on the shared lossless session (`messenger/lossless.go`): lossless_peer MDS-peer sessions, dialed and accepted, stateful_server CLIENT sessions and lossy MGR command sessions behind one listener; decoded delivery of the cache and migrator messages, MMDSMap, client traffic and `ceph tell` (`internal/proto/mds` peer and server codecs), session-bound replies and send outcomes per session generation; native codec vectors (`TestMDSPeerMessagesMatchNativeEncoder`, `TestMDSPeerMapMatchesNativeEncoder`, `TestDecodeClientInboundMatchesFreshNative`, `TestEncodeClientOutboundMatchesFreshNative`) and unit tests of the session decisions, of two Go MDSs and of the Go CephFS client against a Go MDS (`messenger/lossless_server_test.go`, `daemon/mds/messenger_test.go`); live profiles against a stock MDS (`TestCephMDSRolePeerIntegration`) and stock ceph-fuse (`TestCephMDSRoleStockClientIntegration`) | One secure/aes256k IPv4 container profile each, on the owned filesystem of mgr-peer-mds. Peer: the stock rank 0 opened an MDS-peer session to a Go rank 1; a pin export and an admin-socket `export dir` each delivered exactly MExportDirDiscover, MExportDirPrep, MExportDir and MExportDirFinish; two transport breaks during the second export resumed the session with no duplicate delivery and no MExportDirCancel; a stock rank 0 failover delivered MMDSMap, MMDSResolve and a weak MMDSCacheRejoin, which the consumer answered; a Go rank restarted with a fresh nonce was reached on a new connection and nothing written to the previous instance was delivered. Client: stock ceph-fuse mounted a Go rank 0 and observed the consumer's root stat, an empty listing, ENOENT for a lookup and EROFS for mkdir, with client.admin and the client's global ID delivered beside every message; a transport break at the mount's GETATTR resumed the session (same generation) and the request was delivered once; a killed client's session stayed in standby until marked down while a new instance opened a new session; after `ceph mds fail` moved rank 0 to a second Go daemon, the mounted client sent it MClientReconnect 5 on a new session and the same calls gave the same outcome. Not observed: a same-address restart of a Go rank; a Go rank serving or forwarding client requests beside a stock rank; capabilities, leases, snap realms and writes of a stock client; the kernel client; frame vectors and transcripts. Peer-restart outcomes between Go peers are unit-tested only, both branches, because global sequences are random; the CephFS content bits are advertised only as the consumer's claim; part-5 coordination messages are delivered raw |
| MGR daemon messages | `daemon/presence/peer_messages.go` over `internal/proto/mgr` `mgr_daemon_messages.go` and `pgstats.go`; native codec vectors in both directions (`TestMgrDaemonMessagesDecodeNativeEncodings`, `TestMgrDaemonMessagesEncodeNativeBytes`, `TestPGStatsDecodeNativeEncodings`) and a stock OSD and native clients (`TestCephMgrDaemonMessagesIntegration`) | Open, report, PG statistics, configure, service close, both command families, and stock OSD CLIENT_ID/OPS/BYTES query/report live on one secure/aes256k IPv4 container profile; MMgrUpdate, MDS metric payloads, other query descriptors and unsent or uncertain reply outcomes are native-vector or synthetic only |
| OSD daemon control and heartbeat | Opt-in `osd.Daemon` (`daemon/osd/daemon.go`) with its MGR session (`daemon/osd/manager.go`), back and front heartbeat channels (`daemon/osd/heartbeat.go`), the public acceptor (`daemon/osd/peer_listener.go`) and the cluster messenger (`daemon/osd/cluster.go`, next row but one); native codec and OSD service authorizer vectors (`TestOSDControlEncodersMatchNative`, `TestOSDControlDecodersMatchNative`, `TestOSDPingMatchesNative`, `TestOSDServiceVerifierMatchesTheNativeVerifier`, `TestOSDServiceVerifierRefusalsAndAdmissionsFollowNative`) and a stock MON, MGR and OSD (`TestCephOSDRoleControlIntegration`) | Boot and the MON's boot refusals, alive, beacon, full, failure and its cancellation, mark-me-down and mark-me-dead, MGR open, report and PG statistics, heartbeat in both directions with a stock OSD (its network dump, its failure report from withheld replies, YOU_DIED, refusal without an authorizer) service ticket expiry on live heartbeat sessions, and the public acceptor and the cluster messenger admitting or refusing a stock-issued OSD service ticket from a Go connector live on secure/aes256k and CRC/aes IPv4 container profiles with one network; the PG-dependent PG temp, PG created and ready-to-merge messages are native-vector only; a stock peer's cluster session is part 2 (two rows below) and stock client traffic on the public acceptor part 4 (the next row); a separate cluster network and IPv6 are unverified |
| OSD daemon client operation traffic | Public session of `osd.PeerListener` (`daemon/osd/client_traffic.go`) with the accepting-side codecs (`internal/proto/osd/server.go`, `internal/proto/maps/osd_message_encode.go`); native vectors in both directions (`TestServerRequestDecodesNative`, `TestServerEncodersMatchNative`) and stock librados and a stock OSD's Objecter against a Go OSD that is the only OSD of a pool (`TestCephOSDRoleClientTrafficIntegration`) | MOSDOp 9 decoded with its request ID and raw operations and answered by consumer-built MOSDOpReply (write, read, stat, delete, a missing object), MOSDBackoff block, the client's ACK_BLOCK and unblock with the Objecter's resend, watch, notify, MWatchNotify notify and completion with the watcher's reply, MCommand and MCommandReply, an MOSDMap share to a client with an older epoch, and COPY_GET from the stock primary's Objecter during a copy-from, live on secure/aes256k and CRC/aes IPv4 container profiles; MOSDOp 8 and the refusals of 7 and 6 are native-vector only; an erasure-coded shard from a peer without SERVER_TENTACLE, tiered pools (OSD_CACHEPOOL is not advertised) and IPv6 are unverified |
| OSD daemon peering and replication messages | Codecs in `internal/proto/osd` (`osd_peering.go`, `osd_replication.go`, `osd_ec_subop.go`) and the opt-in lossless cluster messenger `osd.Daemon.Cluster` (`daemon/osd/cluster.go`, `daemon/osd/cluster_messages.go`) on the shared lossless session with the lossless_peer decisions (`messenger/lossless.go`): decoded delivery in arrival order, session-bound replies answered once and send outcomes per session generation; native vectors in both directions and refusal vectors (`TestOSDPeeringMatchesNative`, `TestOSDPeeringNativeRefusals`), unit tests of the session decisions and of two Go OSDs (`messenger/lossless_peer_test.go`, `daemon/osd/cluster_test.go`) and a stock primary with the Go OSD as its replica (`TestCephOSDRolePeeringIntegration`) | One size-2 replicated pool placed by pg_upmap on a stock primary and the Go OSD, on secure/aes256k and CRC/aes IPv4 container profiles: the stock primary's query answered with an empty PG's notify, activation and read lease acknowledged, active+clean, two stock librados writes that complete only after the Go MOSDRepOpReply, one of them withheld across a transport break the session continues through without a duplicate MOSDRepOp, and a read of the last write; frame vectors and transcripts, an interval change (mark down and up), a restart of either OSD, a PG with a log, the Go OSD as a connector or primary, erasure-coded shards and IPv6 are unverified (EC sub-operations are native-vector only); peer-restart outcomes are unit-tested only, both branches, because global sequences are random; a nested ECSubRead 2/1 is refused because no pinned decoder reads it |
| MON subscriptions | Log, config, digest and service map streams and the MON/MGR map reads in `client/control/`; the OSD map watch in `client/osd/`; the MDS map watches in `client/mds/` | No authorization ACK, complete event history or autonomous map application |
| OSD operations | `internal/proto/osd` package doc, `client/osd/request.go`, `client/osd/profile.go` | Explicit target/profile/version/feature requirements; no automatic placement or universal durability claim |
| MDS/CephFS transport | `internal/proto/mds`, `client/mds/session.go` | Consumer-owned state, selected recovery profiles and incomplete high-level filesystem semantics |
| Compression | [compression contract](internal/transport/compression.go) | Snappy/zstd codec/frame unit coverage; selected live CRC MON/OSD sessions report no negotiated compression and working commands, with the enabled request and the daemon's disabled response decoded on the serving connections of one profile; live compressed frames, zlib and secure compression remain unverified or deferred |
| Native development tools | `integration/fixture/`, `tools/`, native-vector provenance | Product interoperability, fixture capability and higher-level consumer behaviour are separate results |

A later passing retry does not explain an earlier failure. Long-duration failures
need an established cause and a matching regression before being called fixed.
Shorter successful runs do not establish hour-long operation. Report skipped,
canceled, missing and failed cases explicitly.

## Final test-environment scope

The environment must reproduce and independently observe every required
Messenger-based communication and I/O path of the selected Ceph release,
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
daemon/presence/      what the daemon roles expose and share: identity, state, MGR-protocol listener, shared messages
daemon/mon/ daemon/mgr/ daemon/osd/ daemon/mds/
internal/transport/   banner, frame, secure, compression
internal/framelink/   frame reader and writer of a messenger.Transport, installed by messenger
internal/cephx/       CephX, an authentication plugin of messenger
internal/policy/      Ceph role feature masks, admission bits, session policies
internal/client/      client core
internal/clientconv/  client conversions the daemon roles share, installed by the client packages
internal/daemon/      bounded delivery queue, outcome helpers and test hooks shared by the daemon packages
internal/daemoncore/  daemon-role core: MON control channel, CephX tickets and rotating secrets, acceptor registry, role-neutral MON session
internal/proto/codec/  structure and bound rules shared by the protocol codecs
internal/proto/command/  command messages and replies (MMonCommand, MMgrCommand, MCommand)
internal/proto/maps/ internal/proto/mon/ internal/proto/mgr/ internal/proto/osd/ internal/proto/mds/
internal/prototest/   helpers shared by the protocol packages' tests
internal/messengertest/  test doubles shared by the messenger and policy tests
internal/clienttest/  test doubles shared by the client and daemon packages' tests
internal/daemontest/  test doubles shared by the daemon roles' tests
```

A message codec lives in the package of the daemon protocol that defines its
message type: `MOSD*` in `osd`, `MMgr*` and `MPGStats` in `mgr`, `MMon*`,
`MLog`, `MConfig`, `MStatfs` and `MPoolOp` in `mon`; encode and decode of one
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
(`ceph.PGID`, `ceph.PGShard`, `ceph.EVersion`, `ceph.SnapInterval`) and the
errors several protocols return are in `ceph`. The `ceph/*` packages import
only `ceph`, `wire` and `message`, never each other.

The daemon roles reach the control API through `client/control` and the OSD
and MDS clients through `client/osd` and `client/mds`, and never import each
other; what more than one role exposes (the admitted identity, the local
state with its tickets and rotating keys, the causes that end a daemon, the
MGR-protocol listener and peer, the MgrMap types and the messages one role
sends and another receives) is declared in `daemon/presence`. The
role-neutral core they stand on is `internal/daemoncore`: one daemon
identity's MON control channel with its CephX tickets and rotating-secret
ring, the registry of the acceptors and sessions a role opens, and the
role-neutral part of a role's MON session handle. Its constructor takes the
CephX principal directly, and the lock protocol between the core and the
roles stays internal; a role holds its core in an unexported field, and the
MGR-protocol listener reaches the core only through the
`presence.ListenerHost` the role fills from it. The daemon roles share the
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
commands live with their connection. Daemon roles stand side by side on one
role-neutral core; no role is another role's core.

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
value is an internal identifier (`internal/apiinventory/public_api_test.go` refuses one). A
public constant of a public type converted from an internal value is its own
declaration. Encode and decode logic is never public.

No exported function, method, field, variable, constant or type outside
`internal/` has a type from an internal package in its signature, its type or
its fields, including fields and methods promoted from unexported types
(`internal/apiinventory/public_types_test.go` refuses one). The frame reader and writer of a
`messenger.Transport` are unexported; the packages of this module reach them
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
packages and refuses one without a public counterpart; an unexported
sentinel that reaches a caller is pinned by a test in its own package
(`internal/client` `errAuthRefreshBarrier`).

### Messenger scope

`messenger` is public and supported for Ceph communication only. Its shape is
protocol-neutral: authentication is a plugin (CephX is one), Ceph role
policies and feature masks are parameters, and handlers are selected by
message type. It has no independent oracle of its own, so publishing it
exposes the internal structure rather than a separately verified protocol
engine. Its evidence is its unit tests and the Ceph native rows that run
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
find omissions, but C ABI, function names, native handles and older-release
compatibility are not product targets. Each feature needs a trace from user-visible
behaviour to message/opcode/encoding/feature, public input/output, consumer-owned
state, independent oracle and failure test.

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

A client has one address identity for its lifetime, as librados has one client
Messenger: every OSD and MDS connection, including reconnects and reopened
connections, presents the same address nonce, so an exact-address blocklist entry
fences all of them. A fenced client is never revived by re-sampling the nonce;
only a new client has a new address. Every fresh identification and stateful
resume attempt of the client takes the next value of one increasing global
sequence, raised above a peer's retry-global value, so a daemon still holding an
earlier connection never drops a later one as stale. A fenced client's refusals
keep the raw result code, and a sent request without a reply keeps an unknown
outcome. IP-wide and range entries are the cluster's policy, not client identity.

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

Reference Ceph `v20.2.4` at `7f793731f1b39eb4f465e960113d2363c311b964`.
Use later source changes for explicit review; do not describe that pinned version
as the newest release. Admit only authenticated MonMaps with `min_mon_release >= 20`.
This checks cluster minimum-family policy, not every daemon patch. Upgrade clusters
retaining an older minimum are rejected.

Never advertise unimplemented features or downgrade security. MON requires a narrow
set of CRUSH-generation bits even for command-only clients; those are admission
exceptions, not CRUSH support. Do not apply the entire exception to OSD sessions.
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

## Messenger and CephX

Implement msgr2.1 without msgr1/msgr2.0 fallback. Secure is the default; CRC is
explicit. Each connection offers only its selected mode, including reconnect,
renewal and independent Tell connections. Both modes use CRC framing before
authentication and verify CephX/AUTH_SIGNATURE. CRC after authentication is
unencrypted corruption detection, not confidentiality.

Support the selected aes and Tentacle aes256k key paths. In CRC mode, handle the
native encrypted empty connection secret and nonce-only authorizer response while
still checking structure, encryption and nonce. Secure requires its versioned
response and at least a 40-byte connection secret. Publish no authenticated
session, partial credential state or tickets before AUTH_DONE and transcript checks.

CRC connections can negotiate implemented snappy/zstd compression. Secure-mode
compression and zlib are deferred. Bound decompression and each logical segment;
small uncompressed frames can coexist with compressed frames. Native codec/frame
round trips are not live compression interoperability. The live CRC test
observes no negotiated compression and working MON/OSD commands, and on one
CRC profile decodes the enabled request and the daemon's disabled response
from the connections that served them. It retains no frame bytes. The
codec formats and their source are documented in `internal/transport/compression.go`.

Preserve feature negotiation, addresses, nonces, request/session identity,
sequence/ACK, keepalive, reconnect/reset and loss semantics. Apply bounded parser
and cryptographic tests, independent native vectors, fuzzing, race checks and
actual authentication/renewal/failover tests. CLIENT sessions to MON, MGR and OSD
are lossy and do not resume by cookie, as librados does not; the opt-in resume
contract of the CLIENT session to an MDS is separate. Daemon-role sessions whose
stock policy is lossless (MON peers, OSD cluster peers, MDS peers and an
accepting MDS's client sessions) resume by cookie as the stock daemon does.

## Raw maps and subscriptions

OSD-supplied MOSDMap envelopes preserve FSID, trim/latest epochs, ordered full/
incremental opaque blobs and original front bytes. Consumers apply maps and choose
targets. OSD FIFO overflow fails that session to avoid silently breaking a chain;
accepted maps precede the first terminal cause. Map reception is not request
completion or permission to replay an operation.

MON range requests and watches are separate from OSD delivery. Zero requests the
latest full map, positive epoch ranges are inclusive, and native limits may give
partial/empty batches. No automatic continuation, placement or replay occurs.
Continuous watches preserve explicit queue/byte bounds and continuity failures.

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

CI claims must identify the exact commit and attempt. Earlier-source, canceled,
skipped or missing jobs are not passes of the current source. Maintain feature
scope and verified profile tables alongside the contracts rather than inferring
unverified upper-layer progress.

## Maintenance and sources

Review upstream changes by wire/features, CephX/crypto, MonClient/MgrClient and
used message/map encodings. A command-schema or C++ refactor change matters only
when it affects the communication contract or test oracle. Keep transport changes
separate from application policy.

For a supported upgrade, compare pinned source, regenerate independent vectors
where required and repeat affected native profiles. Distinguish a protocol change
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
[the pinned source](https://github.com/ceph/ceph/tree/7f793731f1b39eb4f465e960113d2363c311b964).
