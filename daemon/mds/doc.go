// Package mds provides the sessions, authentication and messages a metadata
// server uses with MONs, MGRs, other MDS ranks, OSDs and clients.
//
// The role supports Quincy (17) CephFS clients on Tentacle (20) and
// Umbrella (21) clusters. Daemon peers must run Tentacle or newer.
// During an upgrade the MON minimum alone cannot establish the release
// of each peer.
//
// # Umbrella v21.2.2
//
// The MDS continues to require Tentacle or newer on its MON channel. The
// client port admits MClientCaps 11/1 through 13/1. Every Umbrella MMDSScrub
// uses 2/2. The role accepts both 1/1 and 2/2 and preserves the flags.
// MMDSMetrics keeps header 1/1. For nested
// metrics_message_t versions 1 through 3 with compat 1, the receiver reads
// the sequence, rank and client map and skips appended subvolume and rank
// metrics. The sender writes the 1/1 body.
//
// The consumer implements the metadata server. Daemon and ManagerSession
// provide part 1, ObjectSession provides part 3, and Messenger, Peer and
// ClientSession provide the sessions of parts 2, 4 and 5 over the codecs in
// internal/proto/mds. Packages internal/proto/mds
// and client/mds implement the CLIENT side of CephFS. A CLIENT session,
// its requests and its capabilities do not establish any part of this role.
//
// The contract has five implementation parts: MON/MGR control and rank
// identity; inter-rank migration and recovery; role-authenticated journal and
// metadata object traffic; client traffic at an accepting MDS; and inter-rank
// coordination and rank services. Statements that are choices rather than
// source facts are marked Decision. Every other statement is derived from the
// pinned sources below; except where parts 1 and 3, and the codec vectors
// and native evidence of parts 2, 4 and 5, say otherwise, no native run was made
// for it (see "Unverified").
//
// # Sources
//
// Protocol authority is Ceph v20.2.4
// (7f793731f1b39eb4f465e960113d2363c311b964). Files, each cited below by its
// path and the function a fact comes from:
//
//   - ceph/ceph/blob/v20.2.4/src/ceph_mds.cc,
//     ceph/ceph/blob/v20.2.4/src/ceph_mon.cc,
//     ceph/ceph/blob/v20.2.4/src/ceph_osd.cc,
//     ceph/ceph/blob/v20.2.4/src/ceph_fuse.cc
//   - ceph/ceph/blob/v20.2.4/src/client/Client.cc,
//     ceph/ceph/blob/v20.2.4/src/mds/cephfs_features.h
//   - ceph/ceph/blob/v20.2.4/src/msg/Policy.h,
//     ceph/ceph/blob/v20.2.4/src/msg/Message.h,
//     ceph/ceph/blob/v20.2.4/src/msg/async/ProtocolV2.cc
//   - ceph/ceph/blob/v20.2.4/src/mds/MDSDaemon.cc,
//     ceph/ceph/blob/v20.2.4/src/mds/MDSRank.cc,
//     ceph/ceph/blob/v20.2.4/src/mds/Beacon.cc,
//     ceph/ceph/blob/v20.2.4/src/mds/MDSMap.cc,
//     ceph/ceph/blob/v20.2.4/src/mds/FSMap.cc,
//     ceph/ceph/blob/v20.2.4/src/mds/MDCache.cc,
//     ceph/ceph/blob/v20.2.4/src/mds/Migrator.cc,
//     ceph/ceph/blob/v20.2.4/src/mds/Server.cc,
//     ceph/ceph/blob/v20.2.4/src/mds/Locker.cc,
//     ceph/ceph/blob/v20.2.4/src/mds/MDBalancer.cc,
//     ceph/ceph/blob/v20.2.4/src/mds/MetricAggregator.cc,
//     ceph/ceph/blob/v20.2.4/src/mds/MetricsHandler.cc,
//     ceph/ceph/blob/v20.2.4/src/mds/MDSPinger.cc,
//     ceph/ceph/blob/v20.2.4/src/mds/MDSRankQuiesce.cc,
//     ceph/ceph/blob/v20.2.4/src/mds/MDSTableClient.cc,
//     ceph/ceph/blob/v20.2.4/src/mds/SnapServer.cc,
//     ceph/ceph/blob/v20.2.4/src/mds/StrayManager.cc,
//     ceph/ceph/blob/v20.2.4/src/mds/mdstypes.h
//   - ceph/ceph/blob/v20.2.4/src/osdc/Objecter.cc,
//     ceph/ceph/blob/v20.2.4/src/osdc/Journaler.cc,
//     ceph/ceph/blob/v20.2.4/src/osdc/Filer.cc
//   - ceph/ceph/blob/v20.2.4/src/mon/MDSMonitor.cc,
//     ceph/ceph/blob/v20.2.4/src/mon/OSDMonitor.cc,
//     ceph/ceph/blob/v20.2.4/src/mon/MonClient.cc
//   - ceph/ceph/blob/v20.2.4/src/mgr/DaemonServer.cc,
//     ceph/ceph/blob/v20.2.4/src/mgr/MgrClient.cc
//   - ceph/ceph/blob/v20.2.4/src/include/ceph_features.h,
//     ceph/ceph/blob/v20.2.4/src/include/ceph_fs.h
//   - ceph/ceph/tree/v20.2.4/src/messages (message
//     headers, each named by its class; MOSDOp.h for the OSD request
//     identity)
//
// Paths below are relative to src/ of that tag.
//
// # Messenger, directions and session policies
//
// Source: main in ceph_mds.cc; Messenger::Policy in msg/Policy.h (constructor
// order: lossy, server, standby, resetcheck, register_lossy_clients).
//
// A stock MDS runs one messenger, entity MDS with a random nonce, bound at its
// public address. Its MonClient, its MgrClient (MDSDaemon::handle_mds_map adds
// it once the daemon has a map) and its Objecter (MDSRank::MDSRank) all use
// that messenger. Policies on the MDS side:
//
//   - default (OSD and MGR peers): lossy_client(OSDREPLYMUX); the MDS requires
//     OSDREPLYMUX (bit 12) of the peer;
//   - MON: lossy_client(UID | PGID64); the MDS requires UID (0) and PGID64
//     (9);
//   - MDS: lossless_peer(UID): not lossy, not server, standby, no reset check;
//     the MDS requires UID of an MDS peer;
//   - CLIENT: stateful_server(0): not lossy, server, standby, reset check.
//
// What the other side requires of an MDS: a MON uses stateless_server(0) for
// MDS peers, throttled by mon_daemon_bytes, and requires nothing (main in
// ceph_mon.cc); a MGR uses stateless_server(SERVER_LUMINOUS) for MDS peers and
// requires SERVER_LUMINOUS (21) (DaemonServer::init in mgr/DaemonServer.cc);
// an OSD's public messenger admits an MDS under its default
// stateless_registered_server(0) and requires nothing (main in ceph_osd.cc);
// another MDS requires UID. msgr2 adds MSG_ADDR2 (59) everywhere.
//
// Directions:
//
//   - MDS to MON: control, beacon and maps (part 1).
//   - MDS to MGR: daemon open, reports and configuration (part 1).
//   - MDS to MDS: either rank dials the other's MDSMap address
//     (MDSRank::send_message_mds through messenger->connect_to); inter-rank
//     migration and recovery and coordination (part 5).
//   - MDS to OSD: the Objecter's journal and metadata object operations (part
//     3).
//   - CLIENT to MDS: sessions, requests and capabilities.
//
// # Session continuations
//
// The MDS-peer session has the OSD cluster session's policy (lossless, no
// reset check) and the CLIENT session the MON-peer policy's reset check.
// Source: ProtocolV2::handle_reconnect, handle_session_reset, reset_session,
// handle_existing_connection, reuse_connection and requeue_sent in
// msg/async/ProtocolV2.cc.
//
//   - Resumption after a fault keeps sequences; unacknowledged messages are
//     written again and the receiver discards a sequence it already has.
//   - A full SESSION_RESET (no existing connection at the acceptor, or a
//     closed one, or a client-cookie mismatch under a reset-check policy)
//     makes the connector discard its queued and sent messages and zero its
//     sequences and cookies.
//   - A partial SESSION_RESET (a client-cookie mismatch on an MDS-peer
//     session, which has no reset check; or an existing connection whose
//     server cookie is zero) makes the connector keep its client cookie,
//     out_seq and every queued and sent message and write them in the session
//     its CLIENT_IDENT establishes.
//   - A peer restart (an admitted CLIENT_IDENT with a different client cookie)
//     reuses the connection. On an MDS-peer session reset_session is not
//     called, so what the stock MDS queued or wrote for the previous instance
//     is written to the new one. On a CLIENT session reset_session discards it
//     first.
//
// Messages for a previous instance of an MDS peer can therefore reach a
// successor that presents the same address vector, and the envelope carries no
// peer cookie or instance. Stock code keeps this rare outside the messenger,
// not by inspecting messages. Each stock MDS process takes a random nonce
// (main in ceph_mds.cc, lines 171-173), so a restarted daemon presents a new
// address vector and is reached on a new connection. When a rank's MDSMap
// incarnation changes or the rank goes down, MDSRankDispatcher::handle_mds_map
// marks the old address vector down while the receiving rank is at least in
// resolve (mds/MDSRank.cc, lines 2336-2360), and MDSDaemon::handle_mds_map
// marks down every peer GID removed from the map (mds/MDSDaemon.cc, lines
// 849-855); marking down discards that connection's queues.
// MDSRank::is_stale_message reads neither an epoch nor an incarnation (next
// section and part 2).
//
// # Authentication and identity binding
//
// Source: MDSDaemon::init, MDSDaemon::ms_handle_fast_authentication,
// MDSDaemon::ms_handle_accept and MDSDaemon::parse_caps in mds/MDSDaemon.cc;
// MDSRankDispatcher::handle_mds_map and MDSRank::is_stale_message in
// mds/MDSRank.cc; MonClient::handle_auth_request in mon/MonClient.cc.
//
//   - The daemon authenticates to the MON as mds.<name>, where name is the
//     daemon ID, not a rank, and asks for service keys MON | OSD | MDS | MGR
//     (monc->set_want_keys). The MonClient is the messenger's auth client and
//     auth server: an MDS dialing an MDS, OSD or MGR presents a CephX
//     authorizer for that service built from its own ticket, and an accepted
//     peer's authorizer is verified against the MDS rotating secrets, as on an
//     OSD (accepting side: AUTH_MODE_AUTHORIZER only, auth_cluster_required
//     for daemon peers).
//   - MDSDaemon::ms_handle_fast_authentication admits a peer only if its
//     ticket caps are allow_all or exactly one encoded string that parses as
//     MDSAuthCaps (parse_caps); ms_handle_accept attaches a Session to every
//     accepted connection, keyed by entity_name_t(peer type, global ID).
//   - The messenger name is MDS(MDS_RANK_NONE) until the daemon holds a rank
//     (MDSDaemon::init), then MDS(rank), or MDS(gid) in standby-replay
//     (MDSRankDispatcher::handle_mds_map). It is the CLIENT_IDENT gid and
//     therefore the message source num a peer sees. No pinned check ties that
//     gid to the authenticated mds.<name>.
//   - Stock MDS code takes a peer's rank from that unauthenticated source.
//     MDSRank::is_stale_message drops a message from an MDS source whose rank
//     is down in the receiver's MDSMap, or that did not arrive on the
//     connection messenger->connect_to returns for that rank's MDSMap address
//     vector; an MMDSMap from such a source is still read, and an MCacheExpire
//     is read when the source address vector equals the rank's. A Go MDS
//     rank's messages therefore reach a stock rank only when it is up in the
//     stock rank's map and presents, in CLIENT_IDENT, the address vector that
//     map holds for it.
//   - MDSRank::handle_message accepts the cache (0x2xx) and migrator (0x4xx)
//     ports, peer requests, heartbeats, table requests, locks, file caps,
//     scrub and quiesce messages only from a connection of peer type MDS, and
//     client session, reconnect, reclaim, caps, cap-release and lease messages
//     only from peer type CLIENT (ALLOW_MESSAGES_FROM); client requests and
//     replies are accepted from either. The metrics dispatchers accept
//     MMDSPing and MMDSMetrics only from MDS peers and client metrics only
//     from CLIENT peers (MetricsHandler::ms_dispatch2, MetricAggregator).
//     MDSDaemon::handle_core_message accepts an MDSMap from MON or MDS, an
//     OSDMap from MON or OSD, and MRemoveSnaps from MON.
//   - The MON identifies an MDS by the beacon's global_id payload field, not
//     by the session's authenticated global ID
//     (MDSMonitor::preprocess_beacon), records the session's address vector as
//     the daemon's MDSMap address (MDSMonitor::prepare_beacon), and maps an
//     MDS's mdsmap subscription to its MDSMap entry by that address vector
//     (MDSMonitor::check_sub). On a boot beacon with mds_enforce_unique_name
//     set, it fails every existing daemon of the same name (fail_mds_gid),
//     which blocklists that daemon's address vector in the OSDMap for
//     mon_mds_blocklist_interval.
//
// Decision (identity). A Go MDS-role endpoint authenticates as mds.<name> with
// the consumer's key, presents HELLO type MDS, CLIENT_IDENT gid equal to the
// rank the consumer holds (MDS_RANK_NONE without one, the daemon GID in
// standby-replay) and the consumer's listener address vector, and refuses to
// send a beacon whose global_id differs from the global ID the MON session
// authenticated. The library does not decide the rank: the consumer sets it
// from the MDSMap it received. Changing the messenger name closes MDS-peer
// sessions with ErrMessengerRenamed. Existing OSD sessions keep the name
// they presented. An accepting endpoint publishes a peer with
// the authenticated entity, global ID and caps, and the presented gid marked
// unauthenticated; the stale-source rule above is the consumer's.
//
// # Feature contracts and advertisement
//
// Bit numbers and incarnation masks are from include/ceph_features.h; see
// package daemon/osd for how HAVE_FEATURE tests a mask with its
// incarnation marker bits.
//
//   - MMDSMap re-encodes the nested MDSMap with the session's features when
//     the session lacks PGID64, MDSENC, MSG_ADDR2 or the full SERVER_NAUTILUS
//     mask (MMDSMap::encode_payload); the header stays 2/1. The repository's
//     MON-session option that admits MDS maps already negotiates the bits a
//     CLIENT decoder needs for that form (internal/policy,
//     TestMDSMapFeaturePolicyAddsOnlyMDSENCOnOptInMON).
//   - OSDMonitor::preprocess_remove_snaps replies MRemoveSnaps to an MDS only
//     on a session with the full SERVER_OCTOPUS mask.
//
// Payload feature claims:
//
//   - MMDSBeacon.mds_features: a stock MDS sends
//     CEPH_FEATURES_SUPPORTED_DEFAULT (Beacon::_send).
//     MDSMonitor::prepare_beacon stores it as the daemon's
//     mds_info_t.mds_features, and MDSMap::get_up_features ANDs it over the up
//     ranks; stock MDSes encode replicated inodes, exported client maps,
//     session records and stored inodes with that value (Migrator.cc,
//     SessionMap.cc, CInode.cc). A Go rank's claim therefore selects the
//     nested encodings stock ranks write, for each other too.
//   - MMDSBeacon.compat (the MDS CompatSet): FSMap::get_available_standby
//     skips a standby whose compat cannot write the filesystem's compat, or
//     whose promotion would change it on a filesystem that is not upgradeable.
//
// Decision (messenger features), following the stock MDS's messenger policy
// for each session type (see "Reference and release admission" in the
// module root's SPEC.md). The
// repository's base mask already advertises NOSRCADDR (1), SERVER_NAUTILUS
// (2), SUBSCRIBE2 (4), MONNAMES (5), MONENC (15), MSG_AUTH (23), SERVER_MIMIC
// (28), MSGR_KEEPALIVE2 (42), bit 57, MSG_ADDR2 (59) and CEPHX_V2 (61)
// (internal/policy.TestFeatureMasksByRole). A bit a
// stock peer requires of an MDS is classified below. Admission-only means the
// bit changes no encoding or behaviour of a message this contract assigns to
// the library on that session type; it is advertised on that session type
// only, with the marker bits of its incarnation. Deferred means it is
// advertised once the named part implements what the bit selects. Each Go
// session requires of its peer what the stock MDS policy requires of that peer
// type (first section).
//
//   - UID (0). Required by a stock MDS of an MDS peer (lossless_peer(UID),
//     ceph_mds.cc lines 187-188). No pinned code reads it outside messenger
//     policies (the only other occurrence is a FeatureMap test instance,
//     mon/mon_types.h line 124), and MDS code reads no connection feature of
//     an MDS peer. Admission-only on MDS-peer sessions.
//   - SERVER_LUMINOUS (21) and its aliases RESEND_ON_SPLIT, RADOS_BACKOFF,
//     OSDMAP_PG_UPMAP and CRUSH_CHOOSE_ARGS (include/ceph_features.h lines
//     114-118). Required by a stock MGR of an MDS
//     (stateless_server(SERVER_LUMINOUS), mgr/DaemonServer.cc lines 184-186).
//     No message of the MGR session reads bit 21 (MMgrOpen, MMgrReport,
//     MMgrConfigure and MMgrClose; the metric payloads are consumer bytes);
//     the aliases are read only by OSD and client code (messages/MOSDOp.h line
//     343, osd/OSD.cc lines 7618 and 7731, osd/PrimaryLogPG.cc lines 1871 and
//     2029). Admission-only on the MGR session.
//   - A stock MON starts with stateless_server(0) for MDS peers and
//     a stock OSD with stateless_registered_server(0). Both can raise
//     their requirements with the OSDMap. SERVER_REEF admits primary
//     overrides. On MON sessions PGPOOL3 and OSDENC select MOSDMap 4/3
//     and OSDMAP_ENC preserves choose arguments. The consumer uses those
//     raw maps to select OSD targets. See EnableOSDDefaultCrush for the
//     optional placement capabilities on object sessions.
//
// Bits that select an encoding the role decodes are deferred to the part that
// decodes it: PGID64 (9) and MDSENC (29) select the nested MDSMap form of
// MMDSMap (messages/MMDSMap.h lines 72-75; part 1 on the MON session, part 2
// between ranks); the bits of the reused internal/proto/osd codecs are stated by
// part 3; and on CLIENT sessions FLOCK (3) and EXPORT_PEER (37) select
// MClientCaps' header and MDSENC the MClientReconnect fallback (below), while
// stock MDS code chooses reply and capability encodings by the client
// connection's DIRLAYOUTHASH, MDS_INLINE_DATA, MDS_QUOTA and FS_FILE_LAYOUT_V2
// (mds/CInode.cc lines 4309-4325, mds/Capability.cc lines 167-171,
// mds/Server.cc lines 1757-1768), all deferred to part 4. Part 4's CLIENT
// sessions advertise FLOCK, MDSENC and EXPORT_PEER, and the four content
// bits with CREATEPOOLID and REPLY_CREATE_INODE only as the consumer's claim
// (MessengerOptions.ClientContentFeatures). Until a bit is
// advertised, a stock refusal is a reported outcome, never interoperability.
//
// Decision (payload claims). mds_features and the CompatSet are claims about
// the consumer's daemon, supplied by the consumer and never defaulted, as a
// stock MDS supplies its own (Beacon::_send sends
// CEPH_FEATURES_SUPPORTED_DEFAULT and the daemon's CompatSet). The library
// carries the claim unchanged and adds no check of its own; what it makes the
// MON and stock ranks do (the nested encodings above, standby selection)
// follows from the claim as it does for a stock daemon's.
//
// Decision (nested bytes). The library does not re-encode bytes it does not
// decode: MDSMap and FSMap bodies, inodes, dirfrags, dentries, locks,
// capabilities, client maps, snap realms, journal entries and metric payloads
// are consumer-supplied or consumer-interpreted raw bytes bounded by the
// session's message limit, with each structure's version, compat and length
// checked where the envelope delimits it.
//
// # Admitted header versions
//
// Decision (versions), as for the OSD role: for each message and session the
// library admits, and its encoders write, the header versions a pinned
// Tentacle encoder writes for that session's negotiated features and content,
// plus the client and rank variants below. Earlier CephFS client layouts
// were determined from v17.2.8 src/messages/MClientSession.h,
// MClientRequest.h and MClientCaps.h. Other versions inside the compat
// range are refused with a dedicated cause.
// Most entries below state one version as "version/compat". The following
// versions depend on features or content.
//
//   - MClientCaps requires FLOCK (3) and EXPORT_PEER (37). Quincy writes
//     11/1, Tentacle writes 12/1 and Umbrella writes 13/1. Version 11
//     ends after the subdirectory count. Version 12 adds the fscrypt
//     fields and 13 adds the subvolume ID, including zero.
//   - MClientSession uses 1/1 when metadata and supported_features are
//     both empty, for example on a renewal. Otherwise Quincy writes
//     5/1 through the flags. Tentacle and Umbrella write 7/1 with cap
//     authorizations and the oldest client TID as well.
//   - MClientReconnect, 5/4: a stock client sends 5 when the MDS
//     session's CephFS features include MULTI_RECONNECT (12,
//     mds/cephfs_features.h); otherwise it calls set_encoding_version(0)
//     (client/Client.cc lines 3317 and 3378) and the wire header is 3/3
//     with MDSENC, 2/2 with FLOCK and 1/1 otherwise
//     (messages/MClientReconnect.h lines 68-72 and 100-107). The selector is
//     the CephFS feature set the accepting MDS sends in MClientSession, so
//     part 4 admits 5 when it advertises MULTI_RECONNECT and 3 when it does
//     not.
//   - MClientRequest uses 6/1 between ranks. Clients may also send 5/1,
//     which ends after the alternate name, before the fscrypt fields.
//     The embedded
//     ceph_mds_request_head is version 1 to an MDS whose CephFS features lack
//     32BITS_RETRY_FWD (18), 2 to one lacking HAS_OWNER_UIDGID (20) and 3
//     otherwise, and the legacy head is written to a session without FS_BTIME,
//     which shares bit 59 with MSG_ADDR2 and is therefore always negotiated on
//     msgr2 (messages/MClientRequest.h lines 300-323). The receiver decodes
//     the head by its own version field.
//   - MMonSubscribe (part 1), 3/1: 0 to a session without SUBSCRIBE2
//     (messages/MMonSubscribe.h lines 80-81), which the base mask always
//     negotiates.
//   - MMDSMap (parts 1 and 2), header 2/1 always: the nested MDSMap is
//     re-encoded for a session without PGID64, MDSENC, MSG_ADDR2 or the full
//     SERVER_NAUTILUS mask (messages/MMDSMap.h lines 68-78).
//
// Every other conditional header version in the pinned message headers belongs
// to a message outside this inventory. Messages built on MMDSOp or Message
// without explicit versions carry 1/1 on the wire. Message::encode replaces
// zero compat with the header version, including for the reconnect fallbacks
// (Ceph v20.2.4 src/msg/Message.cc).
//
// # Part 1: MON/MGR control and rank identity
//
// MDS to MON (types in msg/Message.h and include/ceph_fs.h):
//
//   - MMDSBeacon, 100, 8/6 (PaxosServiceMessage, whose version field is the
//     last MDSMap epoch seen): fsid, global_id, state, seq, name,
//     standby_for_rank (MDS_RANK_NONE), standby_for_name (empty), compat,
//     health, sys_info (boot only), mds_features, standby_for_fscid,
//     standby_replay (false), fs (mds_join_fs). Sent by Beacon::_send every
//     mds_beacon_interval while the internal heartbeat is healthy. The MON
//     (MDSMonitor::preprocess_beacon, prepare_beacon) ignores it without mds
//     caps X, with a different fsid or with a source address without a port;
//     answers a non-boot beacon from an unknown GID with a null MMDSMap (the
//     respawn signal); ignores an older seq; and otherwise replies MMDSBeacon
//     with the same seq and the effective epoch or proposes a map change.
//     Beacon::handle_mds_beacon matches the reply's seq to compute laggy
//     state.
//   - MMDSLoadTargets, 0x20a, 1/1 (Paxos): global_id, targets. Caps mds X
//     (MDSMonitor::preprocess_offload_targets).
//   - MMonSubscribe, 15, 3/1: mdsmap (MDSDaemon::init), mgrmap
//     (MDSDaemon::handle_mds_map) and osdmap (the Objecter).
//   - MRemoveSnaps, 90, 1/1 (Paxos): snaps, from the rank that holds the snap
//     table server (SnapServer::check_osd_map).
//   - MMonGetVersion with its TID as handle, and MMonCommand: the MDS blocklists
//     clients with osd blocklist (MDSRank::evict_client).
//
// MON to MDS: the MMDSBeacon reply; MMDSMap 21, 2/1 (fsid, epoch, the encoded
// MDSMap, map_fs_name) for the filesystem the daemon belongs to, or a null map
// carrying only the daemon's own standby entry (MDSMonitor::check_sub);
// MMonCommandAck, MMonGetVersionReply, MLogAck, MRemoveSnaps (the reply above); MOSDMap, MMonMap, MMgrMap, MConfig and
// MMonSubscribeAck as for a client. A MSG_MON_COMMAND from a MON is dropped
// with a cluster-log warning (MDSDaemon::handle_core_message).
//
// MDS and MGR: MMgrOpen 0x700 (3/1, daemon name, not a service daemon) and
// MMgrReport 0x702 (9/1, with the MDS metric report payload) from the MDS's
// MgrClient, which sends MMgrClose 0x708 only for a service daemon
// (MgrClient::shutdown), so an MDS sends none; MMgrConfigure 0x701 (4/1, with
// the MDS metric query payload) and MMgrClose from the MGR. A client or MGR
// MCommand 97 (ceph tell mds.<name>) is answered MCommandReply 98 (1/1) with
// -EACCES unless the session caps are allow * (MDSDaemon::handle_command).
//
// Part 1 reuses the MMDSMap decoder in internal/proto/maps, the MON
// session and subscription machinery, the shared daemon MON requests, DecodeMgrClose,
// DecodeMgrConfigure, EncodeMgrDaemonOpen and EncodeMgrDaemonReport in
// internal/proto/mgr, and SubscribeItems in internal/proto/mon. The encoders
// shared with the OSD role carry no CLIENT identity in their payloads.
// The surrounding identity is an mds.<name> CephX
// principal (internal/cephx.NewMDSDaemon), HELLO type MDS,
// and a CLIENT_IDENT numeric name of MDS_RANK_NONE, the owned rank, or
// the daemon GID when following a rank in standby-replay.
//
// Daemon and MonitorSession handle MON control, beacons, load targets,
// remove-snaps, commands and inbound delivery. ManagerSession handles
// the MGR session. The Messenger of parts 2, 4 and 5 serves ceph tell.
// Native evidence includes the vectors of
// tools/mds_role_native_encoder.cc (MMDSBeacon at boot and as a standby, the
// MON's beacon reply, MMDSLoadTargets, MRemoveSnaps in both directions, the
// null MDSMap and one carrying only the daemon's standby entry), checked by
// internal/proto/mds.TestMDSRoleControlMatchesNativeEncoder.
// MGR messages and MCommand reuse encoders already checked against the native MGR vectors (internal/proto/mgr
// testdata), and MMonSubscribe and MMonCommand reuse the client's encoders.
// TestCephMDSRoleControlIntegration observes stock MON, MGR and libcephfs
// over secure IPv4 and IPv6 with aes256k on a disposable filesystem.
// It uses a daemon name no stock MDS has, because a
// boot under an existing name fails that daemon (mds_enforce_unique_name). The
// stock MDS observations of the existing multi-rank and standby-replay fixture
// rows (mds-cephfs-ranks-replay) are the reference for stock behaviour, not
// evidence for the Go role.
//
// TestCephMDSRoleReplayIntegration checks the Go follower on a fresh
// filesystem. The MON assigns up:standby-replay beside the stock active
// and promotes the same GID to up:replay when the active fails. The
// consumer echoes each map state in beacons, retires the follower's OSD
// session and opens a later generation as rank zero. The generation is
// local. The stock OSD sees the GID and then the rank, each with the
// incarnation from that map and the request TID. Closing the old session
// fences later sends on it with ErrPeerExpired and messenger.ErrNotSent.
// A rename alone does not fence an open object session. Reads cover the
// journal header and first data object. Journal interpretation, replay
// completion and advancing to active remain consumer decisions.
//
// # Part 2: inter-rank migration and recovery
//
// Required scope: the MDS-peer session (lossless, no reset check, the
// continuations above, the connection race) and every message of the cache and
// migrator ports, which MDSRank::handle_message hands to MDCache::dispatch and
// Migrator::dispatch, plus the MMDSMap a rank sends a peer whose last known
// epoch is older before its first message (MDSRank::send_message_mds). Each
// entry gives type, admitted version and decoded fields; the bodies named raw
// stay consumer bytes.
//
// Cache port (MDCache, mds/MDCache.cc):
//
//   - MMDSResolve, 0x200, 1/1: subtrees, ambiguous_imports, peer_requests,
//     table_clients (raw: the peer-request and table-client records).
//   - MMDSResolveAck, 0x201, 1/1: commit, abort.
//   - MMDSCacheRejoin, 0x202, 2/1: op and the strong, weak, authpin, lock,
//     cap-export and client-map sets (raw: each set's encoding; the client map
//     uses the up features).
//   - MDiscover, 0x203, 1/1: base_ino, base_dir_frag, snapid, want,
//     want_base_dir, path_locked.
//   - MDiscoverReply, 0x204, 2/2: base_ino, base_dir_frag, wanted_base_dir,
//     path_locked, wanted_snapid, error flags and dentry, dir_auth_hint,
//     unsolicited, starts_with; raw trace.
//   - MDirUpdate, 0x206, 1/1: from_mds, dirfrag, dir_rep, discover,
//     dir_rep_by, path.
//   - MCacheExpire, 0x207, 1/1: from and per-realm expiry maps.
//   - MDentryUnlink, 0x208, 1/1: dirfrag, dentry name; raw stray bytes.
//   - MDentryLink, 0x20c, 1/1: subtree, dirfrag, dentry name, is_primary; raw
//     replica bytes.
//   - MMDSFragmentNotify, 0x209, 2/1, and MMDSFragmentNotifyAck, 0x212, 1/1:
//     base_dirfrag, bits, raw base bytes, ack_wanted.
//   - MMDSFindIno, 0x20d, 1/1, and MMDSFindInoReply, 0x20e, 1/1: tid, ino,
//     path.
//   - MMDSOpenIno, 0x20f, 1/1, and MMDSOpenInoReply, 0x210, 1/1: ino,
//     ancestors, hint, error.
//   - MMDSSnapUpdate, 0x211, 1/1: ino, snap_op, raw snap blob.
//
// Excluded with a source reason: MSG_MDS_INODEUPDATE (0x205) has no message
// class at the pinned tag.
//
// Migrator port (mds/Migrator.cc):
//
//   - MExportDirDiscover, 0x449, and MExportDirDiscoverAck, 0x450, 1/1: from,
//     dirfrag, path, success.
//   - MExportDirCancel, 0x451, 1/1: dirfrag.
//   - MExportDirPrep, 0x452, 1/1, and MExportDirPrepAck, 0x453, 1/1: dirfrag,
//     raw base dir, bounds, raw traces, bystanders, success.
//   - MExportDir, 0x456, 1/1, and MExportDirAck, 0x457, 1/1: dirfrag, bounds,
//     raw export data and client map, raw imported caps.
//   - MExportDirNotify, 0x458, 1/1, and MExportDirNotifyAck, 0x459, 1/1: base,
//     ack, old and new authority, bounds.
//   - MExportDirFinish, 0x460, 1/1: dirfrag, last.
//   - MExportCaps, 0x470, 2/1, MExportCapsAck, 0x471, 1/1, and MGatherCaps,
//     0x472, 1/1: ino, raw cap bytes, client map and client metadata.
//
// MSG_MDS_EXPORTDIRWARNING (0x454) and MSG_MDS_EXPORTDIRWARNINGACK (0x455)
// have numbers but no message class at the pinned tag and are excluded.
//
// Decisions: the library delivers each message with the sender's session
// identity, presented rank, generation and decoded fields in arrival order,
// and applies no stale-source, epoch, authority or subtree check; every reply
// (resolve ack, rejoin ack, discover reply, export acks, notify acks, cap
// acks) is an explicit consumer call bound to the receiving session. Send
// outcomes and generations follow the OSD role's cluster-session decisions
// (package daemon/osd), because the policy is the same: messages carried
// across a partial reset or a peer restart keep their send handles and stay
// uncertain for the generation they were first written in.
//
// Decision (instances). As a stock MDS does, the MDS-role messenger takes a
// fresh random nonce for every endpoint instance, so a restarted Go rank
// presents a new address vector. The library offers a primitive that ends
// every session to an address vector and discards its queues, which the
// consumer calls on the MDSMap transitions where
// MDSRankDispatcher::handle_mds_map and MDSDaemon::handle_mds_map mark an
// address vector down (section "Session continuations"); the library does not
// read the MDSMap to call it itself.
//
// The stock guard against stale messages is MDSRank::is_stale_message
// (mds/MDSRank.cc lines 1349-1386), applied to every message whose source is
// an MDS. The source rank is the message source's number. A message is stale
// when that rank is down in the receiver's current MDSMap, or when the
// connection it arrived on is not the one messenger->connect_to returns for
// that rank's current MDSMap address vector. A stale MMDSMap is still read,
// and a stale MCacheExpire is read when its source address vector equals the
// rank's current one; every other stale message is dropped. The rule reads no
// MDSMap epoch and no incarnation. In the library this is consumer work: the
// consumer compares the delivered source rank and session against the session
// the library holds for that rank's current address vector.
//
// Finite fixtures: native vectors for every message above at its admitted
// version; frame vectors for the MDS-peer continuations; and stock exchanges
// on a disposable filesystem with max_mds 2 where the Go endpoint holds rank 1
// (part 1) and has journal objects (part 3): a stock rank 0 exporting a
// directory pinned to rank 1 (ceph.dir.pin) drives the migrator sequence,
// observed through the stock rank's subtree map and a native client's metadata
// operations on that directory; restarting the stock rank 0 drives resolve and
// rejoin with the Go rank. Faults: a transport break during an export resumes
// without duplicates. Restart oracle: a Go rank restarted with a fresh nonce
// is reached by the stock rank 0 on a new connection, and once rank 0
// processes the MDSMap with the new incarnation it marks the old address
// vector down; the fixture observes that nothing rank 0 wrote to the previous
// instance is delivered to the new one, and its consumer applies the
// stale-source rule above, dropping messages from a rank that is down and from
// a session that is not the one for the rank's current address vector, with
// the MMDSMap and MCacheExpire exceptions. Same-address restart: when a Go
// rank restarts with the same nonce and address vector before rank 0 has
// processed the new incarnation, rank 0's lossless session, which has no reset
// check, reuses the connection and writes what it carried for the previous
// instance. Rank 0 is up and the session is the one for its address vector, so
// such a message passes the stale-source rule; the library reports only the
// new generation and the changed client cookie. The fixture records this case
// as an observed delivery, not a discard. Many cache and migrator envelopes
// carry no destination incarnation, so any further rejection is
// message-specific consumer validation (for example tid, attempt or epoch
// fields of individual messages) outside this contract.
//
// Native evidence (TestCephMDSRolePeerIntegration, the stock MDS of the
// pinned image beside a Go rank 1 of the same filesystem): the stock rank 0
// opened an MDS-peer session to the Go messenger; a directory pinned to rank 1
// and a second one exported through the stock admin socket (`export dir`)
// each delivered exactly MExportDirDiscover, MExportDirPrep, MExportDir and
// MExportDirFinish, and rank 0's subtree map gave both to mds.1; two
// transport breaks during the second export resumed the session, each
// message delivered once in the same generation, and rank 0 completed the
// export without MExportDirCancel. A failover of the stock rank 0 reached the
// Go messenger on a new connection with its MMDSMap, MMDSResolve and weak
// MMDSCacheRejoin, which the consumer answered, and rank 0 returned to
// up:active. A Go rank restarted with a fresh nonce and a new GID was
// reached by rank 0 on new sessions only, and nothing written to the
// previous instance was delivered to it. At a fixed endpoint and nonce,
// the fixture replaced the Go messenger while retaining its MON session.
// Rank 0 logged a partial reset and the queued discovery reached the new
// session. This exercises transport replacement without a new MON incarnation.
// The Go peer in that profile serves no client requests.
//
// # Part 3: role-authenticated journal and metadata object traffic
//
// The MDS's Objecter shares the MDS messenger (MDSRank::MDSRank), so its OSD
// sessions present HELLO type MDS, the current messenger name and an
// authorizer for service OSD from the mds.<name> ticket, under
// lossy_client(OSDREPLYMUX). The OSD derives an operation's osd_reqid_t from
// the message source and the client incarnation when the request carries no
// explicit name (MOSDOp::get_reqid), so the request identity is mds.<messenger name>
// with the MDS incarnation, which MDSRankDispatcher::handle_mds_map passes to
// the Objecter (set_client_incarnation). When the MON fails an MDS it
// blocklists the daemon's address vector (MDSMonitor::fail_mds_gid), and OSDs
// then refuse its operations with -EBLOCKLISTED (PrimaryLogPG::do_op).
//
// Operations the pinned MDS issues (src/mds and osdc/Journaler.cc and
// osdc/Filer.cc): read, write, write_full, zero, truncate, stat, create and
// remove for journal, table, session and open-file objects in the metadata
// pool; omap_get_vals, omap_get_vals_by_keys, omap_get_header, omap_set,
// omap_set_header, omap_rm_keys and omap_clear for dirfrag objects; getxattr
// and setxattr for backtraces (the parent attribute) in data and metadata
// pools; and removal of purged file objects in data pools. No class call
// (exec) is issued by src/mds at the pinned tag.
//
// Reuse: the targeted OSD codecs of package internal/proto/osd (MOSDOp v6, v8 and v9
// request encoders, the MOSDOpReply decoders) carry no CLIENT identity in the
// payload: the v6 default reqid lets the OSD derive it from the session, and
// ClientInc is a caller field. They are reused unchanged with the incarnation
// as ClientInc; the MDS identity comes from the part-1 principal and the
// CLIENT_IDENT gid, never from a client.* key. The OSD feature profiles of
// package client/osd are CLIENT connector rows; an MDS-role OSD session
// advertises its own mask (policy.MDSOSDFeatures): the base,
// OBJECTLOCATOR (8) and PGID64 (9), which select the v6 request and reply
// codecs, PGPOOL3 (11) and OSDENC (13) for MOSDMap 4/3, and
// OSDREPLYMUX (12), admission only. It also offers
// OSDHASHPSPOOL (30), SERVER_REEF (31) and CRUSH_V2 (36) for hashed
// pools, primary overrides and EC rules. The retained vectors predate
// those offers. Default tunables and straw2 require EnableOSDDefaultCrush.
// With it the caller evaluates these rules and primary affinity, and the
// role can negotiate v8 replies. The v6 front carries the negotiated mask. The OSD's public messenger admits it under its
// default policy, and drops a session whose CLIENT_IDENT target address (with the
// nonce) is not one of its own (ProtocolV2::handle_client_ident). It
// registers the lossy session by the peer's address vector, so a second
// session from the same vector replaces the first, which it closes, when
// its CLIENT_IDENT global sequence is not below the first's; otherwise it
// drops the new one as stale (ProtocolV2::handle_existing_connection).
//
// Decision (object classes). The subset also admits a class call (exec) with its raw input
// and output, so that a consumer can use object classes on its own journal
// or metadata objects; the pinned MDS issues none.
//
// Required scope: the MDS-principal OSD authentication and session path; the
// bounded operation subset above, carrying caller-supplied object, locator,
// map epoch and payload, with request identity, completion and uncertainty
// semantics of internal/proto/osd; no automatic placement, retry or journal replay.
// Finite fixtures: native vectors comparing Go and native MOSDOp for an MDS
// source (name, incarnation, TID); on a disposable filesystem the Go role
// writes and reads journal-like and omap objects in a scratch namespace of the
// metadata pool and a native client reads back the same bytes and omap;
// refusals: a key without osd caps on the pool, a blocklisted address
// (-EBLOCKLISTED after ceph osd blocklist add), connection loss with an
// uncertain mutation.
//
// Daemon.OpenOSD and ObjectSession provide this part. Native
// evidence: the vectors of tools/mds_role_osd_native_encoder.cc (MOSDOp for a
// journal append, a dirfrag commit, a backtrace store and a dirfrag fetch at
// the retained MDS role mask, each decoded natively with source mds.1 into the
// request identity mds.1.<incarnation>:<TID>), checked against the requests
// the session writes by TestMDSObjectRequestsMatchNativeEncoder; the reply
// decoders' existing native vectors (internal/proto/osd testdata); and the stock
// OSD and librados observation of TestCephMDSRoleObjectTrafficIntegration on a
// disposable filesystem: the operation subset written and read back through
// the python rados binding in a scratch namespace of the metadata pool, the
// OSD's own record of the request identity (dump_historic_ops), a class
// call, -EPERM for a key without osd write caps, -EBLOCKLISTED while the
// daemon's address is blocklisted, the OSD closing a daemon's earlier
// session when the daemon opens another to it, and an unknown outcome when
// the connection breaks after a mutation was written.
//
// TestCephOSDErasureK2M2MDSRoleDataIntegration compares OSD history for
// a stock rank and a distinct Go MDS on a replicated CephFS data pool.
// The latter also sends create with setxattr parent and delete to a
// k=2,m=2 EC data pool with overwrites enabled. Native librados checks
// the opaque parent bytes and subsequent absence in a scratch namespace.
// The stock file supplies the bytes. The Go consumer omits the layout
// update (CInodeCommitOperation::update) and uses its own synthetic rank
// and incarnation. Both request ondisk and write. The Go encoder requests
// returnvec for per-operation results. Objecter::_prepare_osd_op adds
// known_if_redirected and supports_pool_eio, and full_force when the
// Objecter ignores pool fullness. The bounded session does not follow
// redirects or apply pool state. The fixture leaves FullForce unset and
// uses an empty snapshot context instead of the purge queue's context.
//
// During a separate exclusive create the consumer holds inbound bytes,
// observes the object independently, moves its PG and cancels the local
// wait. The request still returns messenger.OutcomeUnknownError. The
// consumer chooses the new primary for a stat without repeating create.
//
// # Part 4: client traffic at an accepting MDS
//
// A Go rank that is active serves CephFS clients, so it cannot hold a rank
// without this family. Clients connect under stateful_server(0) (reset check,
// server side of a resumable session). Inbound from CLIENT peers
// (MDSRank::handle_message, Server::dispatch, Locker::dispatch):
// CEPH_MSG_CLIENT_SESSION, CEPH_MSG_CLIENT_RECONNECT, CEPH_MSG_CLIENT_RECLAIM,
// CEPH_MSG_CLIENT_REQUEST, CEPH_MSG_CLIENT_CAPS, CEPH_MSG_CLIENT_CAPRELEASE
// and CEPH_MSG_CLIENT_LEASE (include/ceph_fs.h), and CEPH_MSG_CLIENT_METRICS
// (MetricsHandler::ms_dispatch2). Outbound to clients: MClientSession,
// MClientReply, MClientRequestForward, MClientCaps, MClientLease, MClientSnap,
// MClientQuota and MClientReclaimReply. The repository holds the CLIENT side
// of each envelope in package internal/proto/mds; the accepting MDS needs the
// opposite direction of each, the server side of the stateful session with its
// resumption, and the session's client identity delivered beside every
// message. Session state, capabilities, leases, locking and every reply's
// content stay with the consumer.
//
// ClientMessage.Version reports which fields are present. Next records the
// extended session format for the current generation. After 5/1 it selects
// 5/1 for extended replies and 11/1 for caps. Request 5 or caps 11 selects
// caps 11 independently. Request 6 or caps 12 or 13 restores the current
// caps choice (13 with a subvolume ID, 12 otherwise). This distinction
// allows a client with session 5 to use fscrypt. A transport resume keeps
// the choice. A new generation starts with the current formats. A reconnect
// alone does not identify a client's session or caps layout.
// Send and Reply refuse fields that would be lost. MClientReply remains
// 1/1 and the consumer must supply trace, extra and snap bytes compatible
// with the client's CephFS features.
//
// Native evidence (TestCephMDSRoleStockClientIntegration, stock ceph-fuse of
// the pinned image against a Go rank 0 whose consumer answers a bounded
// request subset): ceph-fuse mounted the Go rank and observed the
// consumer's root inode (stat), an empty listing, ENOENT for a lookup and
// EROFS for mkdir, and closed its session on unmount; client.admin and the
// client's global ID were delivered beside every message. A transport break
// when the mount's GETATTR arrived resumed the stateful_server session in the
// same generation and the request was delivered once. A killed client's
// session stayed in standby until the consumer marked its address vector
// down, while a new instance (new address vector and global ID) opened a new
// session of generation 1. After `ceph mds fail` moved rank 0 to a second Go
// daemon, the still mounted client sent it MClientReconnect 5 on a new
// session, the consumer answered OPEN, and the same calls gave the same
// outcome. The test did not exercise separate cap, lease or snapshot
// messages, client forwarding, successful writes, MClientReclaim or the
// kernel client.
//
// With a v17.2.8 ceph-fuse helper on a v20.2.6 cluster, the same bounded
// mount, file system calls, GETATTR resumption and rank failover were
// verified over IPv4 AES/CRC. Separate v11 caps messages have native
// codec evidence only. The daemon peers still require Tentacle or newer.
//
// # Part 5: inter-rank coordination and rank services
//
// Messages a rank exchanges with every other active rank outside the cache and
// migrator ports. Except for the client requests and replies, all are accepted
// only from MDS peers (MDSRank::handle_message and the metrics dispatchers):
//
//   - MMDSPeerRequest, 101, 1/1: reqid, attempt, op, flags, lock type, object
//     info, authpins, paths, witnesses, op stamp and raw inode, stray and snap
//     bytes; cross-rank authpins, xlocks, rename, link and unlink (Server.cc,
//     Locker.cc).
//   - MLock, 0x300, 1/1: asker, action, reqid, lock type, object info, raw
//     lock data; MInodeFileCaps, 0x301, 1/1: ino, caps (Locker.cc).
//   - MMDSTableRequest, 102, 1/1: table, op, reqid, raw body; clients of the
//     snap table send it to the table server rank (MDSTableClient.cc).
//   - MHeartbeat, 0x500, 1/1: load, beat, import map; rank 0 sends it every
//     mds_bal_interval to the up ranks and they answer (MDBalancer::tick,
//     send_heartbeat).
//   - MMDSPing, 0x502, 1/1: seq; rank 0's MetricAggregator pings every active
//     rank every mds_ping_interval (MDSPinger.cc). MMDSMetrics, 0x501, 1/1:
//     sequence, rank and a bounded client metrics map from each rank to rank 0 (MetricsHandler.cc).
//   - MMDSScrub, 135, 1/1 or 2/2, and MMDSScrubStats, 0x503, 2/1 carry
//     scrub operations across ranks. Send uses 1/1 except when flag bit 4
//     requests a dirty remote dirfrag. That flag selects 2/2 and requires
//     an Umbrella destination. Receiving it under 1/1 ends the session.
//     A lossless peer must validate each sequence before acknowledging it
//     and has no per-message rejection response.
//   - MMDSQuiesceDbListing, 0x505, and MMDSQuiesceDbAck, 0x506, 1/1: quiesce
//     database replication between ranks (MDSRankQuiesce.cc).
//   - MClientRequest and MClientReply between ranks: a rank sends a client
//     request as itself to the authority of a dentry (StrayManager.cc
//     migrate_stray and reintegrate_stray), and the authority answers with
//     MClientReply, which Server::dispatch accepts from an MDS source. The
//     rank uses request head 1 under header 6/1 because StrayManager passes
//     no CephFS features. The reply uses 1/1. Both travel with the MDS
//     identity on Peer without opening a CLIENT session.
//
// Header versions above include canonical compat normalization. Rank messages
// use ceph/mds.PeerMessage. The consumer supplies table operations, metrics,
// scrub and quiesce collections and all responses. Table ReqID and header
// TID are independent. The peer bounds counts and nested lengths before
// delivery. The consumer interprets the encoded collections.
//
// TestCephMDSRolePeerIntegration uses max_mds 2 and enables balance_automate.
// Rank 0 sent MHeartbeat and MMDSPing. Its handler logs matched the Go
// consumer's heartbeat beat and the sequence in its empty MMDSMetrics.
// Further service exchanges have native codec and Go peer evidence only.
//
// # Library and consumer ownership
//
// The library owns: the MDS-role messenger with its per-peer policies and the
// continuations of the MDS-peer and CLIENT sessions; the mds.<name> CephX
// principal, its tickets and rotating MDS secrets, and authorizer
// verification; identity facts per peer; codecs, bounds and ordered delivery
// of every message of the parts with the decoded fields named above and raw
// bodies bounded; send primitives; transport outcomes.
//
// The consumer owns: rank ownership, state and every transition decision;
// beacon schedule, health and claims; metadata locking, cache and replica
// state; journal format, writes, replay and trimming; subtree, export and
// balancing policy; snapshot and table state; scrub and quiesce; client
// sessions, capabilities and leases; filesystem consistency; the stale-source
// and epoch checks; every reply's content.
//
// Decision (dispatch). No stock dispatch guard runs in the library and it sends no
// message on its own behalf: no automatic beacon, beacon-seq bookkeeping,
// MDSMap sharing, heartbeat or ping reply, export acknowledgement or cap
// grant.
//
// # Unverified
//
// Only the stock exchanges named in each part were observed.
// Parts 2, 4 and 5 have native codec vectors. Their sessions are
// unit-tested between Go peers (including TestMDSPeerSessionResumesWithoutDuplicates,
// TestMDSClientSessionServesTheGoCephFSClient and
// messenger.TestLosslessServerOnlyDecisions). The MDS continuation and
// client reset tests use the role-independent native FrameAssembler
// vectors. They do not capture an entire live connection.
// Part 3 does not compare a stock MDS writing
// directly to EC or establish replay correctness. Not observed: the stock
// reaction to partial mds_features claims, which header versions and feature
// requirements the Linux kernel client uses (its source is not part of the
// pinned tree); and whether a stock MGR, MON or MDS refuses an MDS-role
// session that advertises exactly the admission-only bits above.
package mds
