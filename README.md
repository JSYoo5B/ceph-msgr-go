# ceph-msgr-go

A native Go communication layer for Ceph with msgr2.1, CephX, raw
MON/MGR commands and subscriptions, explicitly targeted OSD requests, and
bounded MDS/CephFS wire primitives.

Only 64-bit architectures are supported. The product requires Go 1.25 or later and no CGO, go-ceph, librados, Ceph CLI,
or operating-system Ceph installation. Snappy and zstd codecs use the pure Go
`github.com/klauspost/compress` dependency. Native development tools belong to
the separate `integration/fixture` module.

The protocol reference is Ceph `v20.2.6`, commit
`93037348b1a1afd7601232d52dd4748e7f9c75f5`. Squid v19.2.8
supports AES and AES256K, with live AES evidence. Umbrella v21.2.2
adds subvolume IDs to CephFS capability and inode records.
On both patches, IPv4 clients verified secure MON/MGR commands, map subscriptions
and ticket renewal, plus CRC/AES MGR registration, all four replicated OSD
profiles and CephFS sessions, data, capabilities and multi-frame reconnect.
Umbrella also verified secure AES256K commands and MON, MGR, OSD and MDS
daemon control paths. These IPv4 results do not establish mixed-release behavior.

Reef v18.2.7 clients verified IPv4 secure AES commands, map waits and ticket
renewal, CRC/AES service registration, v6 and both v8 OSD profiles, CephFS
inode requests, data, capability flushes and multi-frame reconnect. Dial
rejects the v9 profile before object I/O when the MON minimum is below Squid.

Quincy v17.2.8 clients verified IPv4 AES connections: secure MON/MGR commands,
map waits and ticket renewal, and CRC service registration and replicated object
I/O with v8 requests. CRC CephFS cases covered map watches, inode requests, data, capability
flushes and multi-frame reconnect. Quincy has no other key type, and its MDS has no
fscrypt fields, so `client/mds` refuses them there.

A successful connection does not certify every patch, configuration, platform or
higher-level storage operation.

| Supported family | Roles | First supported patch | Full CI patch | Earlier client probe |
| --- | --- | --- | --- | --- |
| Quincy | Client | 17.2.8 | 17.2.8 | 17.2.6 |
| Reef | Client | 18.2.7 | 18.2.8 | 18.2.2 |
| Squid | Client | 19.2.8 | 19.2.9 | 19.2.2 |
| Tentacle | Client and daemon | 20.2.4 | 20.2.6 | 20.2.3 |
| Umbrella | Client and daemon | 21.2.2 | 21.2.2 | None |

Earlier runs and source comparisons preserve the Reef and Squid minimums.
Tentacle keeps 20.2.4 for its earlier native evidence and retained vectors.
[CI](docs/contributing/ci.md#tested-releases) selects representatives at wire
and authentication changes. Other supported patches rely on comparison
unless tested separately. Advisory probes confer no support.
[Release targets](SPEC.md#reference-and-release-admission) state what support
means and the evidence limits of each release. The clients refuse Pacific (16.2)
and earlier releases.

## Choose a role

Most applications start with `client/control`. It connects as a CLIENT to
existing daemons. Service registration also uses a CLIENT identity.
The opt-in `daemon/*` packages carry the protocols of a daemon you implement.
You supply its state, admission decisions and replies.

| Peer | CLIENT (`control.Dial` and the `client/*` packages) | Daemon roles (`daemon/*`, opt-in) | Never done by the library |
| --- | --- | --- | --- |
| MON | Authenticates, runs raw commands and Tell, receives maps and subscriptions | `daemon/mon` is a MON endpoint for MON peers, clients and daemons; the MGR, OSD and MDS roles each carry their MON control channel | Join a quorum, elect, run Paxos or serve keys and maps of its own |
| MGR | Runs raw commands and Tell on the active MGR; optionally registers a service daemon as a CLIENT | `daemon/mgr` accepts MON, MDS, standby MGR, OSD and CLIENT sessions as a MGR; the MON, standby MGR, OSD and MDS roles open sessions to the active MGR | Run modules, aggregate reports or decide configuration |
| OSD | Sends object requests and raw commands to a target the caller names | `daemon/osd` exchanges heartbeats, accepts client operations, issues OSD object requests and carries cluster maps, peering, replication and scrub messages; the MDS role sends its object traffic | Store objects, choose placement, or peer, replicate or recover by itself |
| MDS | Runs raw commands and the opt-in CephFS session, metadata and capability messages | `daemon/mds` carries MDS-peer migration, recovery and rank service messages and accepts CLIENT sessions | Hold rank state, journal or migrate metadata by itself |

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

Pin a release tag or the pseudo-version of the commit you verified.
Use `ceph` for credentials, commands and results, `ceph/*` for protocol
types and `messenger` for transport modes and outcomes.

## Quick start

In a function returning `error`, supply a base64 CephX key as `encodedKey`,
the cluster UUID as a ceph.FSID named `clusterFSID` and your MON addresses and identity.
Import `context`, `fmt`, `time`, `github.com/JSYoo5B/ceph-msgr-go/ceph`
and `github.com/JSYoo5B/ceph-msgr-go/client/control`.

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
return nil
```

## Representative operations

Set client opt-ins in `control.Options` before calling `control.Dial`.
Use that client as the owner when opening OSD, MDS or service handles.
Daemon roles have their own entry points.

| Task | Entry point | Opt-in |
| --- | --- | --- |
| Run a MON or MGR command | `MonCommand`, `MgrCommand`, `MonTell`, `MgrTell`, `MonTellTo`, `MgrTellTo` | none |
| Follow cluster state | `Snapshot`, `WaitMonMap`, `WaitMgrMap`, `WatchLogs`, `WatchConfig`, `WatchDigest` | none |
| Receive raw OSDMaps from MON | `osd.RequestMaps`, `osd.WatchMaps` (package `client/osd`) | For pending PG counts, resend epochs and EC shard metadata, select `EnableFullOSDMapEncoding` |
| Send an object request to one OSD | `osd.Open`, then `Connection.Request` | `EnableOSD`, optionally `OSDProfile` and `EnableOSDCachePools`. Default CRUSH maps also need `EnableOSDDefaultCrush` |
| Send a raw OSD or PG command | `osd.Open`, then `Connection.Command` or `Connection.PGCommand` | `EnableOSD` |
| Receive MDS maps | `mds.WatchFSMap`, `mds.WatchFSMapUser`, `mds.WatchMaps` (package `client/mds`) | `EnableMDSMaps` |
| Send a raw command to a ranked MDS | `mds.Open`, then `Connection.Command` | `EnableMDS` |
| Send a raw command to an unranked standby | `mds.WatchFSMap`, then `FSMapUpdate.StandbyCommand` with a GID and address | `EnableMDSMaps`, `EnableMDS` |
| Open a CephFS session and send metadata requests | `mds.Connection.OpenSession`, `mds.Session.Submit` | `EnableMDS`, `EnableCephFS` for metadata and capabilities |
| Register a service daemon with the active MGR | `mgrservice.Open` (package `client/mgrservice`), then `Service.Report` with `mgrservice.Report` | `EnableMgrService` |
| Act as a MGR daemon toward MON | `mgr.Dial`, then `WaitRotatingKeys` and `Monitor`, then `SendBeacon`, `Subscribe`, `Next`, `SendCommand`, `QueryMapVersion` and `SendReport` on `mgr.MonitorSession` | its own `mgr.Options`, renew subscriptions on each new handle |
| Report to the active MGR as a standby | `mgr.Daemon.DialManager`, then `SendOpen` with `presence.ManagerOpen`, `Next` and `SendReport` on `mgr.ManagerSession` | `presence.ManagerDial` with the active MGR global ID and addresses |
| Send an OSD or PG tell as a MGR | `mgr.Daemon.OpenOSD`, then `mgr.OSDSession.Command` or `PGCommand` | An explicit `osd.Target`, command JSON and matching `osd.CommandPG` for PG commands |
| Accept daemon and client sessions as that MGR | `mgr.Daemon.Listen`, then `presence.Listener.Accept`, `presence.Peer.Next`, `presence.Peer.Configure`, `presence.Peer.Scrub`, `presence.Peer.ForceRecovery`, `presence.PeerCommand.Reply`, `presence.PeerClose.Acknowledge` | its own `presence.ListenerOptions` with an `Authorize` hook |
| Act as a MON endpoint | `mon.NewEndpoint`, then `Endpoint.DialMon`, `Endpoint.Listen` and `Endpoint.DialManager` | its own `mon.EndpointOptions` |
| Act as an OSD daemon | `osd.Dial`, then `Monitor`, `DialManager`, `ListenHeartbeat`, `DialHeartbeat`, `ListenPeers`, `OpenOSD` and `Cluster` | its own `osd.Options` |
| Act as an MDS daemon | `mds.Dial`, then `Monitor`, `DialManager`, `OpenOSD` and `Serve` | its own `mds.Options` |

On Reef and later, MON and targeted OSD sessions offer SERVER_REEF for
`pg-upmap-primary` admission. Use the effective primary from the current
map, including overrides. The classic maps shared by OSDs omit overrides.
Obtain the versioned maps from the MON before calculating placement.
For default tunables and straw2, set `EnableOSDDefaultCrush` on the
client, MDS or OSD role only if your placement layer evaluates those
features and primary affinity. Daemon objecters keep v6 requests and
can receive v8 replies. Client sessions need a v8 reply profile.

## Limits and contracts

The current client requires an authenticated MonMap with
`min_mon_release >= 17`. Daemon roles require at least 20. A lower minimum returns `ceph.ErrRelease` even
during upgrades. A higher minimum alone does not establish support.
Before joining as an OSD, check the [OSD peer requirements](SPEC.md#reference-and-release-admission)
separately. The consumer must verify the OSD release floor and peer
patches even after every MON has been upgraded.
OSD cluster sessions carry recovery and backfill messages. Consumers track
partial transfers, decide reservations and persist data. Inter-OSD scrub carries
reservations, chunk requests and opaque maps. Consumers schedule scrubs,
compute checksums and decide repairs.
MDS consumers own lock, table, balancing, scrub and quiesce decisions.
OSD roles can opt into CRC compression with OSD peers. Live tests verified
Snappy and Zstd on front and back heartbeats in both directions with either
side dialing. Stock OSDs acknowledged compressed OSDMaps sent by Go over
Go-initiated cluster connections. Stock daemons decline compression with clients.

For mixed clusters, see [Upgrades](SPEC.md#upgrades) for the verified
release pairs, the OSD profile and the actions to take at failover.

Before retrying an operation, check its outcome rules. Start with the
package overview, then look up the method and its result type.

```sh
go doc github.com/JSYoo5B/ceph-msgr-go/client/control
go doc github.com/JSYoo5B/ceph-msgr-go/client/osd.Connection.Request
go doc github.com/JSYoo5B/ceph-msgr-go/client/mds.RequestCall.Wait
go doc github.com/JSYoo5B/ceph-msgr-go/daemon/presence
```

For role-specific limits and native observations, read the package docs
for `daemon/mon`, `daemon/mgr`, `daemon/osd` and `daemon/mds`.

### Client upgrades

`min_mon_release` describes the MONs. While older OSDs can still serve a
pool, choose request v8 as described in [OSD request profiles](SPEC.md#osd-request-profiles).
To change that choice or opt in to CephFS CHARMAP, call `control.Dial`
again. A map update leaves those options unchanged.

During MON replacement the client updates `Snapshot().Monitor.MinimumRelease`
from authenticated maps. A single refusal with other targets unreachable
leaves live sessions intact. See [MON recovery](SPEC.md#mon-refusal-and-recovery)
for the final refusal rule and its consequences for daemon roles.
The Go daemon roles target Tentacle and Umbrella peers. Check the release
of each peer separately during an upgrade.

After MGR failover, use `WaitMgrReady` and reopen any service registration
that ended. If the active MGR advertises only v1 addresses, MON calls and
watches continue. MGR setup returns `ceph/mgr.ErrNoMsgr2Address`.
Use `WaitMgrMap` to wait for a newer map with an msgr2 endpoint before
retrying setup. For an MDS rank replacement, open the new connection and pass
the lost session and retained state to `ReconnectSession`. Check
`PeerSupported()` on that connection and the new OPEN's CephFS features.
If the replacement lacks SERVER_REEF, an fscrypt resend or pending flush
fails the whole batch with `ceph.ErrRelease` before transmission. Resolve
any uncertain outcome before retrying.

## Verified platforms and profiles

The current fixture selects the official image
(`quay.io/ceph/ceph:v20.2.6`, digest in `tools/ceph_releases.json`) with the
daemons in Linux containers. Earlier results retain their original image.
Each result belongs to the tested source and its declared profile of
key types (`aes`, `aes256k`), connection mode
(secure, CRC), address family (IPv4, IPv6), product runtime (in a container
or on the host behind a relay), OSD store and request profile. A profile
that passed is not a claim about another, and the axes are not supported in
every combination. See the [release notes](https://github.com/JSYoo5B/ceph-msgr-go/releases)
for the checks that passed on a particular version. Each release
candidate runs [the native tests on every tested release](docs/contributing/ci.md#release-pull-requests)
on its exact commit. Earlier results do not qualify that commit.

| Product platform | Evidence | Boundary |
| --- | --- | --- |
| Linux amd64 | Release candidate suites use the container or host runtime declared by each case | Acceptance is per test and oracle; native-only daemon observations are not Go messages |
| Linux arm64 | Weekly and release checks select the smoke tests on the reference release | No full-catalog, RBD, erasure-code or native-vector-build claim |
| Windows amd64 | Reference 20.2.6 clients only. `windows/amd64` product executables built with `CGO_ENABLED=0`, reaching Linux daemon containers in WSL2 through an IPv4 loopback relay: fixed MON/MGR, OSD and MDS-session tests | Ceph daemons do not run on Windows; broader CephFS, RBD, RGW, an IPv6 relay and Windows arm64 are deferred |
| macOS arm64 | Build, vet, unit tests and the pure-Go dependency policy | Live interoperability is deferred; containers in a Linux VM are Linux evidence |
| Others | None | macOS amd64, other Linux architectures and other operating systems are deferred |

## Development

See [CONTRIBUTING.md](CONTRIBUTING.md) for the check procedure, the [project rules](AGENTS.md), [tests](docs/contributing/testing.md), [CI](docs/contributing/ci.md)
and [release procedure](docs/contributing/releasing.md).
The [verification requirements](SPEC.md#verification-and-completion) distinguish
unit checks, native codec parity, live interoperability and CI.

## Sources and licensing

Wire semantics are independently implemented in Go from the pinned Ceph source
and [Tentacle Messenger documentation](https://docs.ceph.com/en/tentacle/dev/msgr2/).
Ceph native sources/libraries are development-oracle inputs, not product dependencies.
See [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md), [NOTICE](NOTICE) and
[LICENSE](LICENSE).
