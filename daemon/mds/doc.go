// Package mds provides the sessions, authentication and messages a metadata
// server uses with MONs, MGRs, other MDS ranks, OSDs and clients.
//
// The role supports Quincy (17) CephFS clients on Tentacle (20) and
// Umbrella (21) clusters. Daemon peers must run Tentacle or newer.
// During an upgrade the MON minimum alone cannot establish the release
// of each peer.
//
// # Establish rank identity
//
// Dial authenticates the MDS principal. Use Monitor for beacons and map
// subscriptions and DialManager for reports. The consumer follows the
// MDSMap and sets the messenger name for the assigned rank. It decides when
// the rank is ready and when to relinquish ownership.
//
// # Serve ranks and clients
//
// Serve creates the Messenger. Use DialPeer or AcceptPeer for rank links,
// AcceptCommand for commands and AcceptClient for CephFS traffic. Drain
// Peer.Next and ClientSession.Next in order. Check the authenticated
// identity, generation and source rank against current state before
// responding with Send. A resumed transport alone cannot recover a rank's
// cache or a client's leases.
//
// For Quincy clients, use the header version on ClientMessage to interpret
// missing fields. Supply opaque reply bodies compatible with that session.
// A new generation can select a different layout. A transport
// acknowledgement does not establish a journal commit.
//
// # Access journal and data objects
//
// OpenOSD issues targeted operations with the MDS identity. The consumer
// selects the OSD and supplies placement, journal bytes and replay policy.
// Check uncertain writes independently before retrying. Close sessions when
// retiring the rank and close the daemon to release its connections.
//
// # Release differences
//
// The MDS continues to require Tentacle or newer on its MON channel. The
// client port admits MClientCaps 11/1 through 13/1. Every Umbrella MMDSScrub
// uses 2/2. The role accepts both 1/1 and 2/2 and preserves the flags.
// MMDSMetrics keeps header 1/1. For nested
// metrics_message_t versions 1 through 3 with compat 1, the receiver reads
// the sequence, rank and client map and skips appended subvolume and rank
// metrics. The sender writes the 1/1 body.
//
// # Library and consumer ownership
//
// The library owns: the MDS-role messenger with its per-peer policies and the
// continuations of the MDS-peer and CLIENT sessions; the mds.<name> CephX
// principal, its tickets and rotating MDS secrets, and authorizer
// verification; identity facts per peer; codecs, bounds and ordered delivery
// of messages with bounded raw bodies; send primitives; transport outcomes.
//
// The consumer owns: rank ownership, state and every transition decision;
// beacon schedule, health and claims; metadata locking, cache and replica
// state; journal format, writes, replay and trimming; subtree, export and
// balancing policy; snapshot and table state; scrub and quiesce; client
// sessions, capabilities and leases; filesystem consistency; the stale-source
// and epoch checks; every reply's content.
//
// No stock dispatch guard runs in the library and it sends no
// message on its own behalf: no automatic beacon, beacon-seq bookkeeping,
// MDSMap sharing, heartbeat or ping reply, export acknowledgement or cap
// grant.
package mds
