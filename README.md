# ceph-msgr-go

A native Go communication layer for Ceph with msgr2.1, CephX, raw
MON/MGR commands and subscriptions, explicitly targeted OSD requests, and
bounded MDS/CephFS wire primitives.

Only 64-bit architectures are supported. The product requires Go 1.25 or later and no CGO, go-ceph, librados, Ceph CLI,
or operating-system Ceph installation. Snappy and zstd codecs use the pure Go
`github.com/klauspost/compress` dependency. Native development tools belong to
the separate `integration/fixture` module.

Clients support Quincy (17) through Umbrella (21). Daemon roles start
at Tentacle (20). See [Upgrades](SPEC.md#upgrades) for mixed clusters.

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
See [Messenger and CephX](SPEC.md#messenger-and-cephx) for compression
and connection modes.

Before retrying an operation, check its outcome rules. Start with the
package overview, then look up the method and its result type.

```sh
go doc github.com/JSYoo5B/ceph-msgr-go/client/control
go doc github.com/JSYoo5B/ceph-msgr-go/client/osd.Connection.Request
go doc github.com/JSYoo5B/ceph-msgr-go/client/mds.RequestCall.Wait
go doc github.com/JSYoo5B/ceph-msgr-go/daemon/presence
```

### Client upgrades

Use the [upgrade guide](SPEC.md#upgrades) to choose a profile, replace
a registration or reconnect a rank.

## Verified platforms and profiles

See [CI](docs/contributing/ci.md) for the selected Linux, Windows and
macOS checks and the [release notes](https://github.com/JSYoo5B/ceph-msgr-go/releases)
for results on a particular version. A passing profile covers its own
architecture, key type, connection mode, address family and daemon builds.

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
