// Package osd provides the messengers, sessions, authentication and messages
// an OSD endpoint uses with MONs, MGRs, other OSDs and clients.
//
// The role targets Tentacle (20) and Umbrella (21). The client packages
// start at Quincy (17). A MON minimum of 20 alone cannot establish the
// release of each peer during an upgrade.
//
// # Connect and advertise the OSD
//
// Dial opens the MON channel. WaitRotatingKeys supplies the readiness
// barrier for accepting service authorizers. Use Monitor for a
// session-bound handle and DialManager for a separate MGR connection. The
// consumer chooses boot metadata, report contents and subscriptions. A
// negotiated feature mask does not make the corresponding boot claim.
//
// # Exchange heartbeats and serve requests
//
// Use DialHeartbeat and ListenHeartbeat for the front and back channels.
// The consumer selects peers, pads and answers pings, checks timestamps and
// reports failures. OSD peers may negotiate Snappy or Zstd on CRC
// connections. Compression is negotiated again on each transport.
//
// ListenPeers accepts public sessions. Check the authenticated identity,
// capabilities and current placement before executing a request from
// PeerSession.Next. Supply replies, map updates, watch events and backoff
// decisions explicitly. Use OpenOSD for outgoing object operations under
// the OSD identity.
//
// # Drive a placement group
//
// Cluster provides lossless OSD links. Drain ClusterPeer.Next in order and
// use ClusterPeer.Send for peering, replication, recovery, backfill and
// scrub. A link can resume after a transport fault. Check the session
// generation and PG interval before acting on a message. Reject stale work
// in the consumer.
//
// Correlate replication replies by transaction and shard. Keep partial
// recovery progress and reservation state across requests. Supply scrub
// maps and decide repairs. A transport acknowledgement establishes neither
// durable application nor a clean PG. Resolve uncertain writes against
// durable state before resubmitting.
//
// # Release differences
//
// The OSD keeps the Tentacle feature masks and sub-operation headers.
// EC sub-reads and their replies also carry ECSubRead 4/2 and ECSubReadReply
// 3/2, whose appended OMAP fields stay in the raw bytes. A consumer that
// answers an ECSubRead 4 as a shard must answer its OMAP part, as
// ceph/osd.ECSubReadReply describes. Pushes and pulls are received with
// ObjectRecoveryInfo 4/1, whose appended OMAP key count stays in the raw
// bytes, and are sent with 3/1, which v21.2.2 also reads.
// Peering and replication preserve compatible pg_history_t 11/4 and
// pg_stat_t 31/22 as opaque bytes, including the rebuild timing fields.
// On the MGR channel, ManagerSession.SendPGStats sends compatible raw
// pg_stat_t 31/22 structures unchanged, including last_degraded.
// The boot payload is a consumer claim separate from session features.
// v21.2.2 src/mon/OSDMonitor.cc preprocess_boot requires SERVER_SQUID
// (49 and 57) in place of the Tentacle SERVER_REEF check.
//
// # OSD peers during an upgrade
//
// The role and its OSD peers support Tentacle from 20.2.4 and Umbrella
// from 21.2.2. Dial checks min_mon_release >= 20 for MONs only. Before
// boot or cluster sessions, check require_osd_release in ceph osd dump
// -f json for tentacle or umbrella and verify peer patches with ceph osd
// metadata. The consumer owns this check because OSDMaps are raw.
// Wait if either check is inconclusive or Reef or Squid OSDs remain.
// MOSDECSubOpRead 3/1 and MOSDScrubReserve 1/1 end a cluster session
// with ceph/osd.ErrOSDPeerVersion. The error names the wire version.
// A header cannot identify the exact peer patch.
//
// # Listener authentication
//
// The heartbeat and public listeners share an accept loop. The cluster
// messenger runs its own admission loop. Each listener verifies a
// peer's CephX OSD service authorizer against the daemon's rotating OSD
// service secrets by exact secret ID, as a stock OSD's MonClient does for
// ms_public, ms_cluster and both hb servers
// (src/mon/MonClient.cc handle_auth_request), and
// publishes a session only after CLIENT_IDENT and SERVER_IDENT were
// exchanged and the consumer's Authorize admitted the identified peer.
// Every connection that is not published leaves a refusal or failure
// record without key or ticket material.
package osd
