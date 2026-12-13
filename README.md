# ceph-msgr-go

A native Go communication layer for Ceph Tentacle: msgr2.1, CephX, raw
MON/MGR commands and subscriptions, explicitly targeted OSD requests, and
bounded MDS/CephFS wire primitives.

The product requires Go 1.25 or later and no CGO, go-ceph, librados, Ceph CLI,
or operating-system Ceph installation. Snappy and zstd codecs use the pure Go
`github.com/klauspost/compress` dependency. Native development tools belong to
the separate `integration/fixture` module.

The protocol reference is Ceph `v20.2.4`, commit
`7f793731f1b39eb4f465e960113d2363c311b964`. Tentacle (20.2) is the minimum
release family. A successful connection does not certify every patch,
configuration, platform or higher-level storage operation.

## Which side of the connection Go implements

`control.Dial` makes the product the connecting CLIENT entity (`client.<id>`,
CephX entity type CLIENT). It opens outbound msgr2.1 connections to MON, MGR,
OSD and MDS daemons that already exist and never accepts a connection.
Stages 1 and 2 of [SPEC.md](SPEC.md) "Protocol stages" (control and client
I/O) are on this side.

The daemon roles (stage 3) are separate, opt-in packages for a consumer that
implements a daemon. Each authenticates a principal of its role and carries
the sessions that role has with other daemons and clients:

- `daemon/mon`: `mon.NewEndpoint`, then `Endpoint.DialMon` and
  `Endpoint.Listen` for MON-peer sessions with their quorum and store
  synchronization messages and for the client and daemon service sessions
  of an accepting MON, and `Endpoint.DialMgr` for the MON's session to a MGR.
- `daemon/mgr`: `mgr.Dial` carries a MGR daemon's MON control channel
  (beacons, MgrMap role, ticket renewal, rotating MGR secrets and the
  consumer's reports to MON); `Daemon.Listen` accepts OSD and CLIENT
  sessions as that MGR, decodes their open, report, PG statistics, close and
  command messages and sends only the consumer's configure, close
  acknowledgements and command replies.
- `daemon/osd`: `osd.Dial` carries an OSD's MON control (`Monitor`) and MGR
  session (`DialManager`); `ListenHeartbeat` and `DialHeartbeat` the
  heartbeat channels; `ListenPeers` the public acceptor that delivers client
  operation traffic for the consumer to answer; `Cluster` the lossless
  cluster messenger with the peering and replication messages.
- `daemon/mds`: `mds.Dial` carries an MDS's MON and MGR control and rank
  identity; `OpenOSD` its object traffic under the MDS principal; `Serve`
  the MDS messenger with MDS-peer, CLIENT and command sessions.

Each role carries the protocol only. The consumer supplies the daemon:
readiness, beacon and report contents, which authenticated peer it admits,
what it does with each delivered message, every reply and the daemon's
state. The library joins no quorum and runs no election or Paxos, serves no
keys or maps of its own, stores no objects, computes no placement, peers,
replicates or recovers nothing by itself, holds no journal, migrates no
metadata and runs no modules. OSD recovery and backfill, inter-OSD scrub and
MDS inter-rank coordination are not implemented. Each package's
documentation (`go doc` of `daemon/mon`, `daemon/mgr`, `daemon/osd`,
`daemon/mds`) holds the role's contract and states which of its paths were
observed against stock daemons and which were not.

| Peer | CLIENT (`control.Dial` and the `client/*` packages) | Daemon roles (`daemon/*`, opt-in) | Never done by the library |
| --- | --- | --- | --- |
| MON | Authenticates, runs raw commands and Tell, receives maps and subscriptions | `daemon/mon` is a MON endpoint for MON peers, clients and daemons; the MGR, OSD and MDS roles each carry their MON control channel | Join a quorum, elect, run Paxos or serve keys and maps of its own |
| MGR | Runs raw commands and Tell on the active MGR; optionally registers a service daemon as a CLIENT | `daemon/mgr` accepts OSD and CLIENT sessions as a MGR; the OSD and MDS roles each open their MGR session | Run modules, aggregate reports or decide configuration |
| OSD | Sends object requests and raw commands to a target the caller names | `daemon/osd` exchanges heartbeats, accepts client operation traffic and carries cluster sessions with peering and replication messages; the MDS role sends its object traffic | Store objects, choose placement, or peer, replicate or recover by itself |
| MDS | Runs raw commands and the opt-in CephFS session, metadata and capability messages | `daemon/mds` carries MDS-peer migration and recovery messages and accepts CLIENT sessions | Hold rank state, journal or migrate metadata by itself |

MGR service registration is the one place where a CLIENT presents a service
name to a daemon. It is still a CLIENT session: the registration announces
caller-supplied metadata and status to the active MGR and makes nothing a
Ceph daemon.

The native test environment supplies every stock daemon. Tests start
disposable clusters from the pinned official Ceph image: MON, MGR, OSD and
MDS daemons, and in selected recipes an RGW gateway or an `rbd-mirror`
daemon, together with native clients (librados, librbd, libcephfs) that act
as independent oracles. Daemon-to-daemon paths that Go does not implement run
between those stock daemons, and a Go daemon-role path is verified against
them; a fake daemon that drives such a path is a test fixture.
The fixture and its dependencies live in the separate `integration/fixture`
module and are not product dependencies.

## Repository scope

| Communication layer | Application responsibility |
| --- | --- |
| Framing, CephX, ticket renewal, sessions and recovery | Credential selection, keyring/configuration loading and operational retry policy |
| Raw command JSON, bulk input, original output and server codes | Command construction, schemas, response interpretation and typed management APIs |
| Wire maps, logs, config, digest and raw OSDMap delivery | Applying configuration, interpreting maps and using advertised service URIs |
| Explicit OSD connections, operation vectors and control events | CRUSH, placement, target selection, object APIs and explicit resubmission |
| MDS sessions, metadata, capabilities and recovery messages | Filesystem routing, inode/path/cache state, layout, writeback and consistency |

This is not a complete RADOS, RBD or CephFS client. Test-only consumers exercise
those underlying paths to verify communication. Requirements and completion
criteria are in [SPEC.md](SPEC.md). APIs follow the current specification
without compatibility wrappers for superseded APIs.

## Installation

```sh
go get github.com/JSYoo5B/ceph-msgr-go/client/control
```

The control API (`Dial`, `Client`, `Options`, MON and MGR commands and
subscriptions) is package `control` at
`github.com/JSYoo5B/ceph-msgr-go/client/control`. Targeted OSD connections
and the MON OSD map watch are package `osd` at
`github.com/JSYoo5B/ceph-msgr-go/client/osd`, targeted MDS connections,
CephFS sessions and the MON MDS map watches are package `mds` at
`github.com/JSYoo5B/ceph-msgr-go/client/mds`, the daemon roles are packages
`mon`, `mgr`, `osd` and `mds` under `github.com/JSYoo5B/ceph-msgr-go/daemon/`
with the types they share in package `presence` at
`github.com/JSYoo5B/ceph-msgr-go/daemon/presence`, and MGR service
registration is
package `mgrservice` at `github.com/JSYoo5B/ceph-msgr-go/client/mgrservice`;
they open their connections on a `control.Client`. The Ceph vocabulary
(`Key`, `Command`, `Result`) is package `ceph`, and the data types of each
daemon protocol that these packages deliver and accept (for example
`osd.PGCursor`, `mds.CompatSet`, `maps.OSDBlob`) are packages `command`,
`maps`, `osd`, `mgr`, `mon` and `mds` under
`github.com/JSYoo5B/ceph-msgr-go/ceph/`. Pin a module version: a release
tag where one exists, otherwise the pseudo-version of the commit you
verified. The module needs Go 1.25 or later and builds with
`CGO_ENABLED=0`.

## Quick start

The first connection needs MON addresses, an exact CephX identity and its
key. `control.Dial` authenticates to a MON and returns a client that can
already run MON and MGR commands.

```go
key, err := ceph.ParseKey(encodedKey)
if err != nil {
    return err
}
bootstrap, stop := context.WithTimeout(context.Background(), 10*time.Second)
client, err := control.Dial(bootstrap, control.Options{
    Monitors: []string{"v2:192.0.2.10:3300/0", "v2:192.0.2.11:3300/0"},
    Identity: "client.management",
    Key: key,
    ExpectedFSID: clusterFSID,
})
stop()
if err != nil {
    return err
}
defer client.Close()
ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
defer cancel()
result, err := client.MonCommand(ctx, ceph.Command{
    JSON: []byte(`{"prefix":"status","format":"json"}`),
})
if err != nil {
    return err
}
fmt.Printf("%s\n", result.Data)
```

`ParseKey` accepts the selected base64 CephX key, not a whole keyring.
The caller supplies the exact identity. A successful client's lifetime is
independent of the bootstrap context passed to `Dial`.

`control.Options.ConnectionMode` defaults to `messenger.SecureMode`. Select `messenger.CRCMode` explicitly
for CRC framing after authentication. Both modes use CephX and verify the
authentication transcript. CRC does not encrypt subsequent traffic; CRC32C
detects corruption. Connections offer only the selected mode, without fallback.

## Representative operations

Every operation below is a communication primitive with raw input and output.
The Opt-in column names the `control.Options` fields each row needs. A row
marked `none` works on any client returned by `control.Dial`; the OSD, MDS, MDS map and MGR
service rows are refused unless their option was set at `Dial`.

| Task | Entry point | Opt-in |
| --- | --- | --- |
| Run a MON or MGR command | `MonCommand`, `MgrCommand`, `MonTell`, `MgrTell`, `MonTellTo`, `MgrTellTo` | none |
| Follow cluster state | `Snapshot`, `WaitMonMap`, `WaitMgrMap`, `WatchLogs`, `WatchConfig`, `WatchDigest` | none |
| Receive raw OSDMaps from MON | `osd.RequestMaps`, `osd.WatchMaps` (package `client/osd`) | none |
| Send an object request to one OSD | `osd.Open`, then `Connection.Request` | `EnableOSD`, optionally `OSDProfile` and `EnableOSDCachePools` |
| Send a raw OSD or PG command | `osd.Open`, then `Connection.Command` or `Connection.PGCommand` | `EnableOSD` |
| Receive MDS maps | `mds.WatchFSMapUser`, `mds.WatchMaps` (package `client/mds`) | `EnableMDSMaps` |
| Send a raw MDS command | `mds.Open`, then `Connection.Command` | `EnableMDS` |
| Open a CephFS session and send metadata requests | `mds.Connection.OpenSession`, `mds.Session.Submit` | `EnableMDS`, `EnableCephFS` for metadata and capabilities |
| Register a service daemon with the active MGR | `mgrservice.Open` (package `client/mgrservice`) | `EnableMgrService` |
| Act as a MGR daemon toward MON | `mgr.Dial`, then `SendBeacon`, `NextMgrMap`, `WaitRotatingKeys`, `Monitor` and `mgr.MonitorSession.SendReport` | its own `mgr.Options` |
| Accept OSD and client sessions as that MGR | `mgr.Daemon.Listen`, then `presence.Listener.Accept`, `presence.Peer.Next`, `presence.Peer.Configure`, `presence.PeerCommand.Reply`, `presence.PeerClose.Acknowledge` | its own `presence.ListenerOptions` with an `Authorize` hook |
| Act as a MON endpoint | `mon.NewEndpoint`, then `Endpoint.DialMon`, `Endpoint.Listen` and `Endpoint.DialMgr` | its own `mon.EndpointOptions` |
| Act as an OSD daemon | `osd.Dial`, then `Monitor`, `DialManager`, `ListenHeartbeat`, `DialHeartbeat`, `ListenPeers` and `Cluster` | its own `osd.Options` |
| Act as an MDS daemon | `mds.Dial`, then `Monitor`, `DialManager`, `OpenOSD` and `Serve` | its own `mds.Options` |

The Go documentation of each name states its exact inputs, bounds, outcomes
and wire subset (`go doc github.com/JSYoo5B/ceph-msgr-go/client/control`,
`go doc github.com/JSYoo5B/ceph-msgr-go/client/osd`,
`go doc github.com/JSYoo5B/ceph-msgr-go/client/mds`,
`go doc github.com/JSYoo5B/ceph-msgr-go/daemon/presence` and likewise
`daemon/mon`, `daemon/mgr`, `daemon/osd` and `daemon/mds`).

## Limitations

- A client from `control.Dial` is a CLIENT entity: it never becomes a daemon
  and never accepts connections. Accepting and daemon-to-daemon sessions
  exist only in the opt-in `daemon/*` packages, and each of them carries its
  role's protocol, not a daemon (see "Which side of the connection Go
  implements").
- It is not a RADOS, RBD or CephFS client. Callers supply OSD targets,
  placement and map epochs; there is no CRUSH computation, automatic routing,
  redirect following or automatic resend of an object request.
- Commands are raw. The product builds no command JSON, parses no command
  output and loads no keyring or configuration file.
- Outcome rules differ by API; the package documentation owns them.
  - A daemon command or an OSD request that fails after its transmission
    started returns a `messenger.OutcomeUnknownError`: the daemon may have executed it,
    and the client never sends it again on its own.
  - A CephFS request is different. `mds.Session.Submit` returns once the
    request is queued. A `Wait` or `WaitSafe` context that expires returns the
    bare context error while the call stays pending, so the caller can wait on
    the same call again instead of discarding it. On a resumable MDS
    connection, Messenger resume retransmits unacknowledged frames with their
    original sequence and transaction ID; that is delivery of the same
    request, not a new one. Only a session that ends before the reply resolves
    the call with a `messenger.OutcomeUnknownError`. Sending a request again
    (`mds.Session.ResubmitForwarded`) is always an explicit caller action.
  - Methods with other outcome rules, such as `mds.Session.SendCaps` and
    `mgrservice.Open`, document them.
  - Canceling a local wait never establishes remote rollback.
- Admission requires an authenticated MonMap with `min_mon_release >= 20`
  (Tentacle, 20.2). A cluster that retains an older minimum, including one
  that is being upgraded, is rejected, and earlier release families have no
  compatibility path.
- Only implemented features are advertised. OSD opcodes outside the supported
  set are refused, and CephFS client feature bits that are not implemented
  are withheld. CHARMAP is declared only with `EnableCephFSCharmap`, by which
  the caller states that it sends names into a charmap directory normalized
  and case-folded as the stock client does; the library transforms no name.
- CRC connections offer snappy or zstd compression when the peer's banner
  advertises compression, and use the method the peer selects; the pinned
  daemons decline it toward clients, so live compressed frames are
  unverified. Decompressed segments are bounded by the frame limit before
  allocation. Secure-mode compression and zlib are not implemented.
- Native verification covers selected profiles only; a result on one profile
  is not a claim about another (see "Verified platforms and profiles").
  Completion criteria are in [SPEC.md](SPEC.md#verification-and-completion).

## Verified platforms and profiles

Native results are against the pinned official image
(`quay.io/ceph/ceph:v20.2.4`, digest fixed in the native workflow) with the
daemons in Linux containers. Each result belongs to the source it was run
on and to its declared profile: key types (`aes`, `aes256k`), connection mode
(secure, CRC), address family (IPv4, IPv6), product runtime (in a container
or on the host behind a relay), OSD store and request profile. A profile
that passed is not a claim about another, and the axes are not supported in
every combination. The
[final platform and profile matrix](https://github.com/JSYoo5B/ceph-msgr-go/issues/363#issuecomment-7425642216)
names the tested sources, profiles and runs behind this table; a later
release candidate is compared with it separately.

| Product platform | Evidence | Boundary |
| --- | --- | --- |
| Linux amd64 | Every row of the frozen native acceptance set, in container and host product runtimes as each row declares; a row added after that set has only its own results | Acceptance is per test and oracle; native-only daemon observations are not Go messages |
| Linux arm64 | Three representative rows: MON/MGR (secure, `aes256k`, IPv4, container), one BlueStore OSD (secure, `aes256k`, IPv4, container) and CephFS (CRC, `aes`, IPv4, host) | No full-catalog, RBD, erasure-code or native-vector-build claim |
| Windows amd64 | `windows/amd64` product executables built with `CGO_ENABLED=0`, reaching Linux daemon containers in WSL2 through an IPv4 loopback relay: fixed MON/MGR, OSD and MDS-session tests | Ceph daemons do not run on Windows; broader CephFS, RBD, RGW, an IPv6 relay and Windows arm64 are deferred |
| macOS arm64 | Build, vet, unit tests and the pure-Go dependency policy | Live interoperability is deferred; containers in a Linux VM are Linux evidence |
| Others | None | macOS amd64, other Linux architectures and other operating systems are deferred |

## Behaviour by area

- **Raw commands and Tell.** `MonCommand` and `MgrCommand` transport
  caller-built JSON and optional binary input and return the original output,
  status string and server code; negative codes return `*CommandError` with
  the result kept. `MonTell` and `MgrTell` address the current MON or active
  MGR; `MonTellTo` and `MgrTellTo` bind one exact daemon and never substitute
  another.
- **Maps and streams.** `Snapshot` copies MonMap, MgrMap and service state
  without network I/O, and `WaitMonMap`/`WaitMgrMap` wait for a strictly newer
  authenticated map. `osd.RequestMaps` and `osd.WatchMaps` deliver raw OSDMap
  batches from MON. `WatchLogs`, `mds.WatchFSMapUser`, `mds.WatchMaps` and
  `WatchServiceMap` are bounded watches whose overflow ends only that watch;
  `WatchConfig` and `WatchDigest` keep only the newest unread value. Map
  reception is not placement, routing or mount success.
- **OSD.** Callers supply the address and ID, pool, locator, raw hash, map
  epoch and PG/shard placement. The product preserves request identity,
  epochs, per-op results, versions and raw data; it computes no CRUSH and
  never moves or resends a request on its own. Raw OSD and PG commands bind
  an explicit target.
- **MDS and CephFS.** Raw MDS commands go to an explicitly selected daemon.
  The opt-in CephFS profile provides sessions, Messenger resume, reconnect and
  bounded metadata, capability and push messages; it is not a mount, and the
  consumer owns path, inode, cache and writeback state. Replies (`Wait`) and
  pushes (`Next`) reach the consumer separately, ordered by `Arrival`. A
  capability message's `IssueSeq` is the cap sequence of the last reply that
  issued that cap, so a consumer applies that reply before it handles the
  message, as the native client does on its single connection. Otherwise a
  revoke of the caps that reply issued can go unacknowledged, and the MDS then
  holds the lock transition, and every request that needs the lock, without
  a timeout. Every fresh identification and every Messenger resume attempt
  of a `Client` takes the next value of one global sequence, raised above a
  peer's SESSION_RETRY_GLOBAL value, so a fresh connection after an MDS
  resume is never dropped as stale (unit-tested across resumes and
  reopens). SESSION_RETRY and SESSION_RETRY_GLOBAL from a stock MDS are
  observed live; a WAIT answer is refused, which native WAIT frame vectors
  and synthetic handshakes cover; a racing RETRY_GLOBAL, a live session-event
  overflow and a canceled OPEN are not observed live.
- **RBD.** RBD has no wire role of its own: its class calls, watches,
  notifications and object I/O are OSD requests, and image layout, locking
  and journal policy belong to the consumer. As with librados, a `Client`
  presents one address nonce (`State.AddressNonce`) on every OSD and MDS
  connection for its whole lifetime, reconnects and reopened handles
  included, so a blocklist entry made from a lock record's address, as
  librbd's lock break makes, fences every connection of that client. A
  fenced client gets `OSDBlocklisted` (-108) and never re-samples its nonce;
  only a new `Client` has a new address.
- **MGR service registration.** `mgrservice.Open` registers caller-supplied
  service metadata and status with the active MGR on a dedicated CLIENT
  connection; the handle fails on connection loss or an active-MGR change and
  never re-registers by itself. The handoff between the service's workers
  and `Client.Close` is covered by synthetic tests only; no live daemon
  produces that interleaving.
- **MGR daemon role.** `mgr.Dial` covers the MON control channel and
  `mgr.Daemon.Listen` the OSD and client side. MON decides which daemon is
  active; the consumer decides availability, the advertised addresses, which
  authenticated peer it admits (no `Authorize` hook admits none) and what an
  active daemon does, and sends every beacon itself. A peer's messages are
  decoded but never interpreted; its report counters are read against that
  connection's own declarations, which are retained within a fixed bound
  (exceeding it ends the session). A close or command is answered at most
  once, through a handle bound to the connection that received it; an
  answer after that connection ended is refused, and nothing is resent on a
  replacement connection. MON and MDS peers are refused. A report to MON
  carries the consumer's health checks, ServiceMap, progress events and
  pre-encoded PGMapDigest; the library computes none of them. It goes
  through a handle bound to one MON session, which expires with that
  session, so a report is never moved to a replacement session. MON
  acknowledges nothing and drops a report from a daemon that is not active.
- **MON, OSD and MDS daemon roles.** Inbound messages are decoded and
  delivered in arrival order within fixed bounds, each with the generation
  of the session it arrived in; nothing is answered automatically. What
  else a message identifies differs by role. An MDS peer or client message
  carries that session's identity as it stood at receipt. A MON message
  and an OSD cluster message carry only the generation; the peer's
  `Identity` is a current snapshot that may already describe a later
  session, and a MON peer's `PresentedID` (its rank) is not covered by
  authentication. Reply rules differ as well: an OSD cluster request, and
  an operation or command at the OSD public acceptor, take at most one
  reply (`ErrClusterReplyDuplicate`, `ErrReplyDone`); an MDS peer or client
  message may be answered any number of times; a MON send names its
  generation and transaction itself. A send for a session generation that
  is no longer current is refused before it is queued. A message already
  queued is handled separately: sessions whose stock policy is lossless
  (MON peers, OSD cluster peers, MDS peers and an accepting MDS's CLIENT
  sessions) resume by cookie as the stock daemon does, and a resumption or
  partial reset carries queued and written messages into the session that
  follows. On OSD cluster and MDS peer sessions, which have no reset check,
  a peer that restarts on the same address vector also receives what was
  carried for its previous instance; a MON peer or MDS CLIENT session
  discards it instead. On the MDS and OSD cluster send handles an
  acknowledgement resolves only the generation whose peer gave it
  (`AcknowledgedIn`), and a write in another generation (`WrittenIn`)
  stays uncertain; a MON send handle reports only its overall state. A
  full session reset or `Close` finishes unwritten messages as not sent and
  written ones with an unknown outcome. Payload
  feature claims (boot, beacon and election features) come from the
  consumer and are never defaulted. The native observations and unobserved
  cases of each role are in its package documentation and in
  [SPEC.md](SPEC.md#implementation-and-evidence).

## Lifetime and recovery

- `MaxFrameSize` defaults to 16 MiB and `MaxInFlight` to 64.
  `messenger.ErrLimitExceeded` covers byte and collection bounds, and
  `ErrMalformedMessage` a complete invalid message.
- A context ends a local wait, not remote execution. A watch context owns the
  watch; a `Next` context owns only that wait.
- `Close` stops owned sessions and workers and releases pending callers; it
  does not turn an uncertain execution into a failure or a rollback.
- Ticket renewal re-authenticates to the MON that currently admits the
  client, keeping its GlobalID; other seeds and learned MonMap addresses are
  fallbacks. A client's MON, MGR and OSD sessions have no cookie resume.
- Seeds accept `host:port` or `v2:host:port/nonce`, with bracketed IPv6;
  local IPv6 zones are refused. `Options.Hostname` is caller-supplied.
  `ExpectedFSID` pins the cluster; otherwise the first authenticated MonMap
  does.

## Changes from pre-release pseudo-versions

Code that used a pseudo-version of the default branch needs these changes.
No alias, forwarder or wrapper is left at an old name.

- **Packages.** Package `cephmsgr` is removed.
  - `Dial`, `Client`, `Options`, MON and MGR commands, Tell, map waits and
    the log, config, digest and service map watches are package
    `client/control`.
  - `Client.OpenOSD`, `Client.RequestOSDMaps` and `Client.WatchOSDMaps` are
    `osd.Open`, `osd.RequestMaps` and `osd.WatchMaps` in `client/osd`, and
    `Client.OpenMDS`, `Client.WatchMDSMaps`, `Client.WatchFSMapUser` and
    `Client.MDSClientFeatures` are `mds.Open`, `mds.WatchMaps`,
    `mds.WatchFSMapUser` and `mds.ClientFeatures` in `client/mds`. Each
    takes the `*control.Client` as its owner argument.
  - `Client.OpenMgrService(ctx, MgrServiceOptions)` is
    `mgrservice.Open(ctx, owner, mgrservice.Options)` in
    `client/mgrservice`, and its `*MgrService` handle is
    `*mgrservice.Service`.
  - `DialMgrDaemon`, `NewMonEndpoint`, `DialOSDDaemon` and `DialMDSDaemon`
    are `mgr.Dial`, `mon.NewEndpoint`, `osd.Dial` and `mds.Dial` in
    `daemon/mgr`, `daemon/mon`, `daemon/osd` and `daemon/mds`; what the
    roles share (identity, state, the MGR-protocol listener and peer) is
    `daemon/presence`.
  - The Ceph vocabulary (`ParseKey`, `Key`, `Command`, `Result`, addresses,
    shared errors) is package `ceph`, and the protocol data types are
    `ceph/command`, `ceph/maps`, `ceph/osd`, `ceph/mgr`, `ceph/mon` and
    `ceph/mds`. Connection modes and connection-layer outcomes are package
    `messenger` (`messenger.SecureMode`, `messenger.CRCMode`,
    `messenger.OutcomeUnknownError`, `messenger.ErrLimitExceeded`).
- **Names.** A role or area prefix that the package name now carries is
  dropped: `OSDConnection` is `osd.Connection`, `ErrOSDBackoff` is
  `osd.ErrBackoff`, `ErrMDSSessionExists` is `mds.ErrSessionExists`,
  `MDSDaemon` is `mds.Daemon`, `MDSMapCompatSet` is `ceph/mds.CompatSet`.
  Some names changed further, for example `ErrUnsupportedFeatures` is
  `ceph.ErrFeatures`, `ErrUnsupportedOSDOperation` is
  `ceph/osd.ErrOperation` and `ErrMDSAddressInUse` is
  `mds.ErrAddressInUse`. `InodeStat.DecodeOptionalMetadata` is
  `mds.DecodeOptionalMetadata(stat.OptionalMetadata)`, and `OSDPGLog.SPG`
  is `osd.PGLogSPG` in `daemon/osd`. `go doc` of each package lists its
  names.
- **Errors.** Every sentinel error that reaches a caller of a public
  package is a public sentinel or wraps one; match it with `errors.Is`.
- **One address per client.** Every OSD and MDS connection of a `Client`
  presents the one address nonce `State.AddressNonce` (formerly
  `State.CephFSNonce`, shared only by a CephFS client) for the client's
  lifetime. Before, every other OSD connection sampled its own nonce. An
  exact-address blocklist entry now fences every OSD and MDS connection of
  the client, including ones opened later, and `mds.ErrAddressInUse` (one
  connection per MDS address) now applies to every client.
- **Erasure-coded placements.** A read with `BalanceReads` or
  `LocalizeReads` on an erasure-coded placement is refused before
  transmission with `ceph/osd.ErrOperation`; it used to be sent. An
  erasure-coded placement on `control.OSDProfileReplicatedPGRequestV9ReplyV8`
  is refused with `ceph/osd.ErrOperation` in placement preflight, before a
  call slot, a MON lookup or a transaction ID; it used to fail later with an
  internal invalid-request error. That request was never transmitted,
  before or after the change.

## Development

```sh
CGO_ENABLED=0 go build ./...
CGO_ENABLED=0 go test ./...
CGO_ENABLED=0 go vet ./...
CGO_ENABLED=1 go test -race ./...
go -C integration/fixture test -mod=readonly ./...
python3 -m unittest discover -s tools -p 'test_*.py'
CGO_ENABLED=0 python3 tools/product_dependencies.py
```

`tools/product_dependencies.py` rejects any product dependency beyond the
compression module, native sources, module replacements and subprocess
dependencies. Native tests against disposable Ceph clusters live in
`integration/`, `client/control/` and `daemon/mgr/` and run on an authorized
Linux runner; how
rows are declared and requested is in
[.github/scenarios/README.md](.github/scenarios/README.md), and the
repository rules for contributors and agents are in [AGENTS.md](AGENTS.md).
Unit, native codec parity, live interoperability and CI results are separate
evidence.

## Sources and licensing

Wire semantics are independently implemented in Go from the pinned Ceph source
and [Tentacle Messenger documentation](https://docs.ceph.com/en/tentacle/dev/msgr2/).
Ceph native sources/libraries are development-oracle inputs, not product dependencies.
See [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md), [NOTICE](NOTICE) and
[LICENSE](LICENSE).
