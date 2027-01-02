// Package osd provides the messengers, sessions, authentication and messages
// an OSD endpoint uses with MONs, MGRs, other OSDs and clients.
//
// The role targets Tentacle (20) and Umbrella (21). The client packages
// start at Quincy (17). A MON minimum of 20 alone cannot establish the
// release of each peer during an upgrade.
//
// # Umbrella v21.2.2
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
// (49 and 57) in place of the reference SERVER_REEF check below.
//
// The consumer implements the OSD. Cluster sessions carry peering,
// replication, recovery, backfill and scrub messages. The client-side OSD codecs live in
// internal/proto/osd.
//
// The contract has five implementation parts: identity, MON/MGR control and
// heartbeat; peering and replication; recovery and backfill; client operation
// traffic at an accepting OSD; and inter-OSD scrub. Statements that are
// choices rather than source facts are marked Decision. Every other statement
// is derived from the pinned sources below. Each part describes the native
// evidence and its limits.
//
// # Sources
//
// Protocol authority is Ceph v20.2.4
// (7f793731f1b39eb4f465e960113d2363c311b964). Files, each cited below by its
// path and the function a fact comes from:
//
//   - ceph/ceph/blob/v20.2.4/src/ceph_osd.cc,
//     ceph/ceph/blob/v20.2.4/src/ceph_mon.cc,
//     ceph/ceph/blob/v20.2.4/src/ceph_mds.cc
//   - ceph/ceph/blob/v20.2.4/src/osd/ECMsgTypes.cc,
//     ceph/ceph/blob/v20.2.4/src/osd/osd_types.h,
//     ceph/ceph/blob/v20.2.4/src/mon/mon_types.h
//   - ceph/ceph/blob/v20.2.4/src/msg/Policy.h,
//     ceph/ceph/blob/v20.2.4/src/msg/Message.h,
//     ceph/ceph/blob/v20.2.4/src/msg/async/ProtocolV2.cc
//   - ceph/ceph/blob/v20.2.4/src/osd/OSD.cc,
//     ceph/ceph/blob/v20.2.4/src/osd/OSD.h,
//     ceph/ceph/blob/v20.2.4/src/osd/PG.cc,
//     ceph/ceph/blob/v20.2.4/src/osd/PeeringState.cc,
//     ceph/ceph/blob/v20.2.4/src/osd/PrimaryLogPG.cc,
//     ceph/ceph/blob/v20.2.4/src/osd/ReplicatedBackend.cc,
//     ceph/ceph/blob/v20.2.4/src/osd/osd_types.cc,
//     ceph/ceph/blob/v20.2.4/src/osd/OSDMap.cc,
//     ceph/ceph/blob/v20.2.4/src/osd/Watch.cc
//   - ceph/ceph/blob/v20.2.4/src/osd/scrubber/scrub_machine.cc,
//     ceph/ceph/blob/v20.2.4/src/osd/scrubber/scrub_reservations.cc,
//     ceph/ceph/blob/v20.2.4/src/osd/scrubber/pg_scrubber.cc
//   - ceph/ceph/blob/v20.2.4/src/mon/OSDMonitor.cc,
//     ceph/ceph/blob/v20.2.4/src/mon/Monitor.cc,
//     ceph/ceph/blob/v20.2.4/src/mon/MonCap.cc,
//     ceph/ceph/blob/v20.2.4/src/mon/MonClient.cc
//   - ceph/ceph/blob/v20.2.4/src/mgr/DaemonServer.cc,
//     ceph/ceph/blob/v20.2.4/src/mgr/MgrClient.cc,
//     ceph/ceph/blob/v20.2.4/src/mgr/ClusterState.cc
//   - ceph/ceph/blob/v20.2.4/src/auth/AuthRegistry.cc
//   - ceph/ceph/blob/v20.2.4/src/librados/RadosClient.cc
//   - ceph/ceph/blob/v20.2.4/src/include/ceph_features.h,
//     ceph/ceph/blob/v20.2.4/src/include/ceph_fs.h,
//     ceph/ceph/blob/v20.2.4/src/include/encoding.h
//   - ceph/ceph/tree/v20.2.4/src/messages (message
//     headers, each named by its class)
//   - ceph/ceph/blob/v20.2.4/src/common/options/global.yaml.in
//
// Paths below are relative to src/ of that tag.
//
// # Compression
//
// Options.Compression defaults to off. On CRC cluster, heartbeat and public
// sessions it applies only to OSD peers. The first offered method permitted
// by the acceptor wins (msg/compressor_registry.cc). HeartbeatIdentity,
// PeerIdentity and ClusterPeer.State report the selected method. A resumed
// cluster link negotiates again. Secure connections stay uncompressed.
//
// TestCephOSDRoleCompressionIntegration verified CRC front and back heartbeats
// against Tentacle with each side dialing. Stock defaults selected no method.
// With ms_osd_compress_mode=force, the stock messenger reported Snappy or Zstd for
// receive and transmit and both ping and reply frames carried the compressed
// flag. On the cluster connection the stock OSD acknowledged a
// compressed OSDMap for each method. Map application and compression on
// public sessions are outside this evidence.
//
// # Messengers, directions and session policies
//
// Source: main in ceph_osd.cc; policy flags from Messenger::Policy in
// msg/Policy.h (constructor order: lossy, server, standby, resetcheck,
// register_lossy_clients).
//
// A stock OSD runs seven messengers, all with entity osd.<id> and one shared
// random nonce. osd_required below is UID (bit 0) | PGID64 (bit 9) | OSDENC
// (bit 13).
//
//   - ms_public ("client"), at the public address: default
//     stateless_registered_server(0) for clients and OSD objecter peers (part
//     4), throttled by osd_client_message_size_cap (500 MiB) and
//     osd_client_message_cap (256 messages); MON and MGR
//     lossy_client(osd_required). The OSD's MonClient and MgrClient use this
//     messenger (OSD::OSD: monc->set_messenger(client_messenger), mgrc(cct_,
//     client_messenger, ...)).
//   - ms_cluster ("cluster"), at the cluster address: OSD
//     lossless_peer(osd_required) (not lossy, not server, standby, no reset
//     check); MON lossy_client(0); CLIENT and default stateless_server(0).
//   - ms_hb_back_server and ms_hb_front_server, at the cluster and public
//     addresses with port 0 (a new port each): OSD stateless_server(0).
//   - ms_hb_back_client and ms_hb_front_client, bound to the same IPs as the
//     servers (client_bind): OSD lossy_client(0).
//   - ms_objecter, not bound (outgoing only): default
//     lossy_client(OSDREPLYMUX), the OSD as a client of other OSDs.
//
// Directions (the stock policy on the stock side; the feature bits the stock
// side requires, plus MSG_ADDR2, bit 59, from msgr2):
//
//   - OSD to MON: the OSD's ms_public dials the MON. The MON uses
//     stateless_server(SERVER_LUMINOUS) for OSD peers, throttled by
//     mon_daemon_bytes (main in ceph_mon.cc); it requires SERVER_LUMINOUS
//     (21). On the same session a stock OSD requires osd_required of the MON.
//   - OSD to MGR: the OSD's ms_public dials the MGR. The MGR uses
//     stateless_server(SERVER_LUMINOUS) for OSD peers (DaemonServer::init in
//     mgr/DaemonServer.cc) and requires SERVER_LUMINOUS.
//   - OSD to OSD cluster: either side dials the peer's cluster address
//     (OSDService::get_con_osd_cluster); lossless_peer(osd_required) on both
//     sides.
//   - OSD to OSD heartbeat: each OSD's hb clients dial the peer's hb back and
//     hb front servers (OSDService::get_con_osd_hb), two independent
//     connections per peer and direction; servers stateless_server(0), clients
//     lossy_client(0); nothing required.
//   - Client or OSD objecter to OSD: the peer dials ms_public under its
//     default policy. librados connects with
//     lossy_client(OSDREPLYMUX) (librados::RadosClient::connect), so a stock
//     client requires OSDREPLYMUX (bit 12) of the OSD; an OSD's own client
//     traffic leaves through ms_objecter as osd.<id> under the same policy.
//
// Other policy consequences: the heartbeat sessions are lossy, and
// OSD::heartbeat_reset reopens a peer's hb connections after a reset and
// clears its ping history. CEPH_OSD_PROTOCOL (10, osd/OSD.h) is set as the
// cluster protocol of the cluster and hb messengers; only ProtocolV1 reads it,
// so it has no msgr2.1 wire meaning. osd_heartbeat_use_min_delay_socket only
// sets a socket priority; it has no wire form.
//
// # Cluster-session reset, restart and resumption
//
// The cluster session is lossless without a reset check. Source: ProtocolV2 in
// msg/async/ProtocolV2.cc.
//
//   - Resumption. After a fault each side requeues its sent messages
//     (ProtocolV2::_fault, requeue_sent); the connector sends
//     SESSION_RECONNECT and, on RECONNECT_OK, drops what the peer acknowledged
//     and writes the rest again; the receiver discards a sequence it has
//     already received. A connection race between two OSDs is resolved by
//     comparing msgr2 addresses (ProtocolV2::handle_existing_connection).
//   - Full SESSION_RESET. ProtocolV2::handle_reconnect sends it when the
//     acceptor has no existing connection for the peer or that connection is
//     closed, which includes an acceptor that restarted. The connector's
//     handle_session_reset then calls reset_session, which discards the queued
//     and sent messages and zeroes the sequences and cookies, and establishes
//     a new session with CLIENT_IDENT.
//   - Partial SESSION_RESET. handle_reconnect answers a reconnect whose client
//     cookie differs from the existing connection's with
//     ResetFrame::Encode(policy.resetcheck), which is partial on the cluster
//     session, and answers any policy partially when the existing connection's
//     server cookie is zero (an interrupted establishment). The connector's
//     handle_session_reset clears only server_cookie, connect_seq and in_seq
//     and sends CLIENT_IDENT, keeping its client cookie, out_seq and every
//     queued and sent message, which are written in the new session.
//   - Peer restart without a reset. When an admitted CLIENT_IDENT has
//     a different client cookie from an established session's,
//     handle_existing_connection calls reset_session on the existing
//     connection only if policy.resetcheck is set. On the cluster session it
//     is not, so reuse_connection keeps the existing connection's queues and
//     requeues its sent messages (requeue_sent), and they are written to the
//     new peer instance.
//
// Consequently messages a stock OSD queued or wrote for a previous instance of
// its peer can reach a restarted peer, and messages written to the old
// instance (and possibly processed there) are written again to the new one.
// The message envelope carries no peer cookie or instance, so neither
// messenger can tell the receiver which instance a message was addressed to.
// Stock code rejects such messages at the PG layer by epoch
// (PG::can_discard_replica_op, PG::old_peering_msg in osd/PG.cc), not in the
// messenger.
//
// # Authentication and identity binding
//
// Source: OSD::init, OSD::ms_handle_fast_authentication,
// OSD::ms_handle_fast_connect and OSD::ms_handle_fast_accept in osd/OSD.cc;
// MonClient::handle_auth_request in mon/MonClient.cc.
//
//   - The MonClient is the auth client of every OSD messenger and the auth
//     server of ms_public, ms_cluster and both hb servers. The OSD asks the
//     MON for service keys MON | OSD | MGR (monc->set_want_keys). An OSD
//     dialing an OSD (cluster or heartbeat) therefore presents a CephX
//     authorizer for service OSD built from its own OSD ticket; the accepting
//     OSD verifies it against its rotating secrets for service OSD.
//   - Accepting side (MonClient::handle_auth_request): the auth payload's
//     first byte must be an AUTH_MODE_AUTHORIZER mode (1 to 9); the method
//     must have a handler for the peer type (auth_cluster_required for daemon
//     peers, AuthRegistry in auth/AuthRegistry.cc); a bad authorizer is
//     refused, with one authorizer challenge round. An empty payload is
//     admitted only on a messenger with require_authorizer false.
//     OSD::check_osdmap_features sets the hb servers' require_authorizer to
//     false only while require_osd_release is below nautilus; the MON boots a
//     Tentacle OSD only when it is at least reef, so every heartbeat
//     connection needs an authorizer.
//   - After verification the MonClient calls
//     OSD::ms_handle_fast_authentication for every messenger it serves, the hb
//     servers included. It creates the session and admits the peer only if its
//     ticket caps are allow_all or exactly one encoded string that parses as
//     OSDCap; empty or unparseable caps refuse the connection.
//   - OSD::ms_handle_fast_connect and ms_handle_fast_accept create a session
//     for any non-MON, non-MGR connection and ceph_assert that the peer type
//     is OSD on these paths.
//
// Identity binding facts:
//
//   - The connection's peer type comes from the msgr2 HELLO frame and the
//     message source is entity_name_t(peer type, CLIENT_IDENT gid)
//     (ProtocolV2::handle_hello, handle_client_ident, handle_message). The
//     authenticated EntityName and global ID are kept separately
//     (Connection::get_peer_entity_name). No pinned check ties the HELLO type
//     or the CLIENT_IDENT gid to the ticket's entity.
//   - Stock OSD code takes a peer's OSD ID from the unauthenticated source:
//     OSD::handle_osd_ping (m->get_source().num()),
//     PG::can_discard_replica_op, and payload from shards in peering and
//     recovery messages. OSD::require_osd_peer, require_mon_peer and
//     require_mon_or_mgr_peer test only the connection's peer type.
//   - The MON identifies an OSD by the source gid and checks the connection's
//     peer addresses (the CLIENT_IDENT address vector,
//     ProtocolV2::handle_client_ident) against the OSDMap (OSD-to-MON messages
//     below). The MGR takes the OSD ID from the authenticated name:
//     DaemonServer::ms_handle_accept parses entity_name.get_id().
//   - OSDService::get_hb_stamps resizes its stamp vector to the sender's ID
//     plus one, so a stock OSD allocates per presented gid. A peer presenting
//     an arbitrary gid costs the stock side memory.
//
// Decision (identity). A Go OSD-role connector presents HELLO type OSD,
// CLIENT_IDENT gid equal to the consumer's OSD ID and the consumer's address
// vector for that messenger, and refuses to start when the authenticated
// entity is not osd.<that ID>. A Go OSD-role acceptor publishes a peer with
// the authenticated entity, global ID and caps, the presented gid marked
// unauthenticated, and a flag stating whether gid and authenticated ID agree;
// the consumer decides what a mismatch means.
//
// # Feature contracts and advertisement
//
// Messenger features (the handshake masks above) and payload feature claims
// are separate. Bit numbers are from include/ceph_features.h, where
// DEFINE_CEPH_FEATURE gives each feature a mask CEPH_FEATUREMASK_<name>: its
// bit together with the marker bits of its incarnation (incarnation 1: none;
// incarnation 2: bit 57; incarnation 3: bits 57 and 28). HAVE_FEATURE(x, name)
// is true only when every bit of that mask is set. Bit 57 is also
// MON_STATEFUL_SUB and bit 28 SERVER_MIMIC. The masks used below are
// SERVER_NAUTILUS {2, 28, 57}, SERVER_OCTOPUS {16, 28, 57}, SERVER_REEF {31,
// 28, 57}, STRETCH_MODE {32, 28, 57}, SERVER_LUMINOUS {21, 57}, SERVER_SQUID
// {49, 57} and SERVER_TENTACLE {50, 57}.
//
// What stock peers require of a Go OSD role at the handshake: SERVER_LUMINOUS
// (21) at the MON and the MGR; UID (0), PGID64 (9) and OSDENC (13) on the
// cluster session; nothing beyond MSG_ADDR2 on heartbeat sessions. The
// repository's base mask has none of 0, 13 and 21, and only the OSD client
// profiles add 9 and 21 (internal/policy.TestFeatureMasksByRole).
// The MGR acceptor already advertises
// 0, 9, 13 and 21 to OSD peers, each with a recorded meaning
// (internal/policy.MgrOSDPeerFeatures).
//
// Features that change what a stock peer sends or does on a session, beyond
// admission:
//
//   - On the MON session, OSDMAP_ENC (39) pairs with CRUSH_CHOOSE_ARGS
//     (21) so the MON can preserve per-pool weight-sets in full OSDMaps.
//     MON and cluster sessions offer SERVER_REEF (31) with OSDMAP_ENC
//     for primary overrides. The role decodes the MOSDMap envelope and
//     leaves maps opaque. The caller applies overrides to select targets.
//   - Encoders that assert a feature of the session they encode for (plain
//     assert; whether it is active in the release image depends on its NDEBUG
//     setting, not verified): MOSDBoot, MOSDFailure, MOSDMarkMeDown, MOSDPGLog
//     and MOSDPGScan assert SERVER_NAUTILUS; MOSDRepOp asserts SERVER_OCTOPUS.
//     Without the assert these encoders still write their head version. A Go
//     cluster session that lacks SERVER_OCTOPUS is admitted by a stock OSD
//     (its policy requires only osd_required) and then receives head-version
//     MOSDRepOp regardless.
//   - Encoders that select an older header version by the session's features
//     are listed under "Admitted header versions".
//   - OSD::ms_fast_dispatch: for a connection without SERVER_TENTACLE and an
//     erasure-coded shard other than 0, the stock OSD rewrites the message's
//     shard through OSD::dispatch_session_waiting
//     (OSDMap::pgtemp_undo_primaryfirst). The shard identity of EC
//     sub-operations and client operations therefore depends on bit 50.
//   - Nested encodings take the session features: pg_query_t, pg_missing_t in
//     MOSDPGLog, PushOp, PullOp and ObjectRecoveryInfo in osd/osd_types.cc,
//     ECSubRead and ECSubWrite.
//
// Payload feature claims:
//
//   - MOSDBoot.osd_features (a stock OSD sends CEPH_FEATURES_ALL,
//     OSD::_send_boot). OSDMonitor::preprocess_boot in mon/OSDMonitor.cc
//     on Tentacle ignores a boot unless HAVE_FEATURE(osd_features, SERVER_REEF) holds,
//     that is unless bits 31, 28 and 57 are all set; ignores one with the full
//     SERVER_SQUID mask while require_osd_release is below quincy and one with
//     the full SERVER_TENTACLE mask while it is below reef; and in stretch
//     mode ignores one with none of the STRETCH_MODE mask bits (that test is
//     osd_features & CEPH_FEATUREMASK_STRETCH_MODE, so the bit 57 the reef
//     gate already demands satisfies it). Each refusal is logged to the
//     cluster log. OSDMonitor::prepare_boot stores the value as the OSD's
//     osd_xinfo_t.features (the connection's features only when the value is
//     0, which the reef gate never admits).
//   - Those stored features drive cluster behaviour:
//     OSDMap::_calc_up_osd_features ANDs them over up OSDs (skipping 0);
//     OSDMonitor::check_pg_creates_subs, called from update_from_paxos, does
//     ceph_assert(osdmap.get_up_osd_features() &
//     CEPH_FEATURE_MON_STATEFUL_SUB); OSDMonitor::check_cluster_features
//     refuses settings an up OSD lacks; PeeringState::on_new_interval in
//     osd/PeeringState.cc ANDs them over the acting and up sets into the PG's
//     acting and up-acting features, and PeeringState::proc_lease,
//     proc_lease_ack and proc_renew_lease assert SERVER_OCTOPUS in the
//     up-acting features.
//   - Because every claim the reef gate admits contains bits 57 and 28, a
//     booted OSD's stored features always contain MON_STATEFUL_SUB: the
//     check_pg_creates_subs assert cannot be reached through a boot that
//     passed preprocess_boot, and a claim with bit 31 but without 57 or 28 is
//     ignored before prepare_boot. The same sharing means that claiming
//     SERVER_REEF also claims MON_STATEFUL_SUB and SERVER_MIMIC for every
//     stock reader of the stored value.
//   - pg_notify_t.pg_features (pg_feature_vec_t): PeeringState ANDs a peer's
//     value into the PG's acting PG features.
//
// Decision (messenger features), following the stock OSD's messenger policy
// for each session type (see "Reference and release admission" in the
// module root's SPEC.md). The
// repository's base mask already advertises NOSRCADDR (1), SERVER_NAUTILUS
// (2), SUBSCRIBE2 (4), MONNAMES (5), MONENC (15), MSG_AUTH (23), SERVER_MIMIC
// (28), MSGR_KEEPALIVE2 (42), bit 57, MSG_ADDR2 (59) and CEPHX_V2 (61). Each
// bit a stock peer requires of an OSD, and each bit that changes what a stock
// peer sends or does on an OSD session, is classified below. Admission-only
// means the bit changes no encoding or behaviour of a message this contract
// assigns to the library on that session type; it is advertised on that
// session type only, with the marker bits of its incarnation. Deferred means
// it is advertised once the named part implements what the bit selects. Each
// Go session requires of its peer what the stock OSD policy requires of that
// peer type (first section).
//
//   - UID (0). Required by a stock OSD of a cluster peer (osd_required,
//     ceph_osd.cc lines 593-596 and 609-610). No pinned code reads it outside
//     messenger policies (the only other occurrence is a FeatureMap test
//     instance, mon/mon_types.h line 124). Admission-only on cluster sessions.
//   - PGID64 (9) and OSDENC (13). Required on cluster sessions by the same
//     policy. They select MOSDMap's header (1/1 without PGID64 or PGPOOL3
//     (11), 2/2 without OSDENC; messages/MOSDMap.h lines 106-115), which stock
//     OSDs push to cluster peers (OSDService::maybe_share_map, osd/OSD.cc
//     lines 5900 and 6124, and send_incremental_map), and nested pool
//     encodings (osd/osd_types.cc line 3415). ClusterPeer sends and receives
//     MOSDMap 4/3 in order with peering traffic. Older envelopes stay raw.
//     Send requires all three bits and refuses more than 4096 blobs or a
//     frame above MaxFrameSize. The consumer supplies the trim lower bound
//     and maps encoded for this generation's negotiated features, sends
//     the share before dependent traffic and tracks the peer's epochs.
//     No maps are split, recoded or applied by the library.
//   - SERVER_LUMINOUS (21) and its aliases RESEND_ON_SPLIT, RADOS_BACKOFF,
//     OSDMAP_PG_UPMAP and CRUSH_CHOOSE_ARGS (include/ceph_features.h lines
//     114-118). Required by a stock MON (ceph_mon.cc lines 805-807) and MGR
//     (mgr/DaemonServer.cc lines 178-180) of an OSD. No envelope of the MON or
//     MGR session reads bit 21; it selects OSDMap encodings (osd/OSDMap.cc
//     lines 589 and 3417), which are consumer bytes. Admission-only on the MON
//     and MGR sessions. On client sessions the alias RESEND_ON_SPLIT selects
//     MOSDOp's header (messages/MOSDOp.h line 343) and the stock OSD's mapping
//     of a client operation (osd/OSD.cc lines 7618 and 7731), so there it is
//     deferred to part 4.
//   - OSDREPLYMUX (12). Required of an OSD by librados
//     (lossy_client(OSDREPLYMUX), librados/RadosClient.cc line 256), by a
//     stock OSD's ms_objecter (ceph_osd.cc line 623) and by a stock MDS
//     (ceph_mds.cc lines 179-183). No pinned code reads it outside these
//     policies. Admission-only on the client sessions of ms_public.
//   - SERVER_OCTOPUS {16, 28, 57}, sharing bit 16 with OSD_REPOP_MLCOD. Not
//     required at the handshake, but a stock OSD's MOSDRepOp encoder asserts
//     it of the session (messages/MOSDRepOp.h line 151) and the
//     pg_missing_item encoding selects by it (osd/osd_types.h line 4894).
//     Deferred to part 2, whose MOSDRepOp decoder admits only version 3.
//   - SERVER_TENTACLE {50, 57}. Not required at the handshake, but a stock OSD
//     rewrites the shard of a fast-dispatch message from a connection without
//     it (osd/OSD.cc lines 7624-7633 and 7714-7724), and ECSubWrite and
//     ECSubReadReply select their nested versions by it (osd/ECMsgTypes.cc
//     lines 36 and 382; ECSubRead selects by OSD_FADVISE_FLAGS, line 200).
//     Deferred to part 2, which carries the erasure-coded sub-operations and
//     their shard identity, and to part 4 for client operations.
//   - Heartbeat sessions require nothing (lossy_client(0) and
//     stateless_server(0), ceph_osd.cc lines 614-621).
//
// The other header-version selectors under "Admitted header versions" are
// advertised by the part that decodes the selected form: part 1 for MOSDMap
// and MMonSubscribe on the MON session and for MOSDForceRecovery, part 3 for
// MBackfillReserve, part 4 for MOSDOp and MOSDOpReply. Until a bit is
// advertised, a stock refusal (IDENT_MISSING_FEATURES, an ignored boot) is a
// reported outcome, never interoperability.
//
// Decision (payload claims). MOSDBoot.osd_features and pg_notify_t.pg_features
// are claims about the consumer's daemon, supplied by the consumer and never
// defaulted, as a stock OSD supplies its own (OSD::_send_boot claims
// CEPH_FEATURES_ALL, osd/OSD.cc lines 7082-7085). The library carries the
// claim unchanged and adds no boot claim check of its own. What the claim
// makes the MON and stock peers do (the boot gate, the up-features AND, the PG
// feature checks above) follows from it as it does for a stock daemon's claim,
// and the MON's gate is reported as an outcome (no OSDMap marks the OSD up,
// and the cluster log names the reason).
//
// Decision (feature-dependent nested bytes). The library does not re-encode
// bytes it does not decode. Nested state structures are consumer-supplied raw
// bytes (ownership section); the library exposes each session's negotiated
// features so the consumer encodes them for that peer.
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
// with ErrOSDPeerVersion. The error names the wire version. A header
// cannot identify the exact peer patch.
//
// # Admitted header versions
//
// A message's compat version says which older encodings a pinned decoder may
// be handed, not which versions a Tentacle peer sends, and some pinned
// decoders refuse part of that range: MOSDRepOp has head 3 and compat 1, but
// MOSDRepOp::finish_decode asserts a version of at least 3 and encode_payload
// always writes 3.
//
// Decision (versions). For each message and session the library admits, and
// its encoders write, the header version that the pinned Tentacle encoder of
// that message writes for the session's negotiated features. Each entry below
// states that version as "version/compat". For most messages it is the head
// version whatever the features. The feature-selected messages are:
//
//   - MOSDMap: 4/3; 2/2 to a session without OSDENC; 1/1 to a session without
//     PGID64 or PGPOOL3 (MOSDMap::encode_payload).
//   - MOSDForceRecovery: 2/2; 1/1 to a session without SERVER_MIMIC.
//   - MBackfillReserve: 5/4; 3/3 to a session without RECOVERY_RESERVATION_2
//     (24), with RELEASE, REVOKE and REVOKE_TOOFULL collapsed to
//     REJECT_TOOFULL.
//   - MOSDOp: 9/3; 8 to a session without the full SERVER_SQUID mask;
//     7 without RESEND_ON_SPLIT; 6 without NEW_OSDOP_ENCODING; 1 without
//     OBJECTLOCATOR (MOSDOp::encode_payload).
//   - MOSDOpReply: 8/2; 6 to a session without
//     NEW_OSDOPREPLY_ENCODING; 1 without PGID64.
//   - MMonSubscribe (part 1): 3/1; 0 to a session without SUBSCRIBE2
//     (messages/MMonSubscribe.h lines 80-81), which the base mask always
//     negotiates.
//
// No message of this inventory selects its header version by content. Every
// conditional header version in the pinned message headers tests the session's
// features, except MClientSession and MClientReconnect, which are CephFS
// messages outside this role (package daemon/mds). Message bodies may
// still vary with content, for example MOSDOp's v6 request ID; that changes no
// header version.
//
// A version that no pinned Tentacle encoder writes for the session, even
// inside the compat range, is refused with a dedicated cause, and no positive
// vector is required for it. A feature-selected older form is admitted only on
// a session that lacks the selecting bit; where a part does not implement that
// form, it negotiates the selecting bit instead, or records the stock peer's
// older form as a refusal.
//
// # OSD-to-MON and OSD-to-MGR messages (part 1)
//
// Types from msg/Message.h and include/ceph_fs.h; versions and fields from the
// message headers. PaxosServiceMessage prefixes version,
// deprecated_session_mon and deprecated_session_mon_tid; its default header is
// 1/0, which Message::encode (msg/Message.cc) writes as 1/1 because it
// replaces a zero compat version with the head version, so the entries below
// give such messages as 1/1. Stock dispatch: OSDMonitor::preprocess_query
// and prepare_update; from is get_orig_source().num() and the sender's
// addresses are get_orig_source_addrs(). Each entry gives the stock MON
// guard, which is a consumer-owned decision on the Go side.
//
// OSD to MON:
//
//   - MOSDBoot, 71, 7/7 (Paxos): OSDSuperblock (structure 11/5),
//     hb_back_addrs, cluster_addrs, boot_epoch, hb_front_addrs, metadata map,
//     osd_features. preprocess_boot: session caps osd X (MON_CAP_X; profile
//     osd grants osd all, MonCapGrant expansion in mon/MonCap.cc);
//     sb.cluster_fsid equals the MonMap fsid; source address not a blank IP;
//     the osd_features gates above; a known osd.<id> with a nonzero UUID must
//     match sb.osd_fsid; prepare_boot ignores an ID at or above max_osd. The
//     public address recorded is the session's CLIENT_IDENT address vector
//     (new_up_client); the others come from the payload. No reply message: the
//     result is a new OSDMap marking the OSD up (_booted, send_latest). The
//     metadata map is what the MGR later fetches as osd metadata.
//   - MOSDAlive, 73, 1/1 (Paxos): want (up_thru). Caps osd X; sender up with
//     matching addresses; when up_thru is already at least want the MON
//     answers with maps (_reply_map), otherwise the new up_thru arrives in a
//     later map.
//   - MOSDFailure, 72, 4/4 (Paxos): fsid, target_osd, target_addrs, epoch,
//     flags (FLAG_ALIVE 0, FLAG_FAILED 1, FLAG_IMMEDIATE 2), failed_for.
//     check_source (caps osd X, fsid); a reporting OSD must exist with
//     matching addresses and not be down when reporting a failure; target up
//     with matching addresses and up_from not after the report epoch. Marking
//     down needs mon_osd_min_down_reporters (default 2) reporters in distinct
//     mon_osd_reporter_subtree_level subtrees (OSDMonitor::check_failure).
//   - MOSDMarkMeDown, 74, 4/3 (Paxos): fsid, target_osd, target_addrs, epoch,
//     request_ack, down_and_dead. check_source; source must be an OSD; the
//     target exists, is up and has the addresses in target_addrs, and
//     can_mark_down allows it; the MON echoes the message when request_ack
//     (OSD::ms_dispatch takes the echo as the stop acknowledgement without
//     checking its source).
//   - MOSDMarkMeDead, 123, 1/1 (Paxos): fsid, target_osd, epoch. check_source;
//     sender exists and is down.
//   - MOSDFull, 75, 1/1 (Paxos): map_epoch, state. Caps osd X; sender exists,
//     is not a stale instance, and the requested full-state bits differ from
//     the map's.
//   - MOSDBeacon, 79, 3/1 (Paxos): pgs, min_last_epoch_clean,
//     last_purged_snaps_scrub, osd_beacon_report_interval. Caps osd X;
//     prepare_beacon ignores a non-up sender or mismatched addresses.
//   - MOSDPGTemp, 78, 2/1 (Paxos): map_epoch, pg_temp map, forced. Caps osd X;
//     sender up with matching addresses; unless forced, each PG's acting
//     primary must be the sender.
//   - MOSDPGCreated, 116, 1/1 (Paxos): pgid. Caps osd X; ignored from a non-up
//     sender.
//   - MOSDPGReadyToMerge, 122, 1/1 (Paxos): pgid, source_version,
//     target_version, last_epoch_started, last_epoch_clean, ready. Caps osd X;
//     pool and pg_num conditions.
//   - MMonGetPurgedSnaps, 76, 1/1 (Paxos): start, last. Answered by
//     MMonGetPurgedSnapsReply.
//   - MMonGetOSDMap, 6, 1/1 (Paxos): full and incremental ranges. Answered by
//     MOSDMap. The client also sends 1/1.
//   - MMonSubscribe, 15, 3/1: keys osdmap, osd_pg_creates, mgrmap (OSD::init,
//     OSD::osdmap_subscribe). Monitor::handle_subscribe in mon/Monitor.cc:
//     osdmap needs caps osd R, osd_pg_creates caps osd W.
//
// MonitorSession.SendLog writes MLog 52. Next delivers LogAck and full
// Config snapshots in order. Commit remains unknown for unacknowledged
// entries when the session ends.
//
// MON to OSD: MOSDMap 41 (versions above), MOSDPGCreate2 120 (2/1: epoch, pgs
// map, pg_extra map; OSD::handle_fast_pg_create requires a MON peer),
// MMonGetPurgedSnapsReply 77 (1/1), the MOSDMarkMeDown echo, MMgrMap 0x704,
// MConfig 62, MMonSubscribeAck 16 and MLogAck 53. OSD::handle_osd_map drops a
// map whose fsid differs and a map from a session whose authenticated entity
// is neither MON nor OSD.
//
// MON or MGR to OSD: MOSDScrub2 121 (1/1: fsid, epoch, scrub_pgs, repair,
// deep; OSD::handle_fast_scrub requires a MON or MGR peer and the fsid) and
// MOSDForceRecovery 151 (versions above: fsid, forced_pgs, options;
// OSD::handle_fast_force_recovery requires a MON or MGR peer). A client or MGR
// MCommand 97 to the OSD is answered -EACCES unless the session caps are
// allow * (OSD::handle_command). This exchange belongs to part 4.
//
// OSD to MGR (MgrClient in mgr/MgrClient.cc):
//
//   - MMgrOpen, 0x700, 3/1: daemon_name = the OSD ID, no service name,
//     config_bl and config_defaults_bl (MgrClient::_send_open).
//     DaemonServer::handle_open sends MMgrConfigure, then closes the
//     connection and fetches osd metadata from the MON if it has no daemon
//     state for the OSD (the metadata comes from MOSDBoot).
//   - MMgrReport, 0x702, 9/1: perf counter declarations and packed values,
//     daemon_health_metrics, osd_perf_metric_reports, config_bl.
//     DaemonServer::handle_report; health metrics are kept only from OSD and
//     MON peers.
//   - MPGStats, 87, 2/1 (Paxos): fsid, osd_stat_t, pg_stat_t map, epoch, pool
//     statfs (OSD::collect_pg_stats, sent after each report by
//     MgrClient::_send_pgstats). ClusterState::ingest_pgstats in
//     mgr/ClusterState.cc keeps the reporter's osd_stat only when it is in; PG
//     statistics of unknown pools or out-of-range seeds, or older than the
//     stored version pair (reported_epoch, reported_seq), are skipped; no
//     reply.
//
// MGR to OSD: MMgrConfigure 0x701 (4/1, carrying osd_perf_metric_queries),
// MMgrClose 0x708 (1/1) and the command replies. Package internal/proto/mgr
// encodes MMgrOpen, MMgrReport and MMgrClose for a service daemon, decodes
// MMgrConfigure, and decodes MPGStats, MMgrOpen and MMgrReport at the MGR
// acceptor.
//
// Report periods (osd_mon_report_interval 5 s, osd_beacon_report_interval 5
// min, from common/options/global.yaml.in) and the resend-everything rule on a
// new MON session (OSD::ms_handle_connect) are consumer schedules.
//
// # Heartbeat (part 1)
//
// MOSDPing 70, 5/4 (messages/MOSDPing.h): fsid, map_epoch, op (HEARTBEAT 0,
// START_HEARTBEAT 1, YOU_DIED 2, STOP_HEARTBEAT 3, PING 4, PING_REPLY 5),
// ping_stamp (utime_t), a u32 padding length, then (v5) up_from,
// mono_ping_stamp and mono_send_stamp (signedspan, encoded as two int32:
// seconds and nanoseconds, encode for std::chrono::duration in
// include/encoding.h), an optional delta_ub, then that many zero bytes. The
// encoder pads to min_message_size (osd_heartbeat_min_size, 2000) counting
// only the bytes before the length field; the decoder skips the padding after
// the v5 fields.
//
// Stock behaviour (OSD::heartbeat, OSD::handle_osd_ping,
// OSD::heartbeat_dispatch, OSD::maybe_update_heartbeat_peers):
//
//   - An OSD pings each heartbeat peer on its back connection and, when
//     present, its front connection, every 0.5 + rand × osd_heartbeat_interval
//     seconds (6), with identical stamps on both, and records the ping under
//     its ping_stamp with a deadline of now plus osd_heartbeat_grace (20 s).
//   - Heartbeat peers are its PGs' peers that are up, the next and previous up
//     OSDs by ID, and random up OSDs from distinct subtrees up to
//     max(mon_osd_min_down_reporters, osd_heartbeat_min_peers). A Go OSD that
//     is up in the OSDMap is therefore pinged by stock OSDs even when no PG
//     maps to it.
//   - A received PING is dropped on an fsid mismatch, without a session, or
//     while the internal heartbeat map is unhealthy; otherwise the OSD answers
//     PING_REPLY on the same connection echoing ping_stamp and
//     mono_ping_stamp, with its own mono send stamp, map epoch, up epoch and
//     delta_ub. When the sender is up in its map it shares newer maps over the
//     cluster session; when the sender is not up and either does not exist or
//     was marked down after the ping's map epoch, it also sends YOU_DIED. No
//     OSDMap membership of the sender is needed for the PING_REPLY.
//   - A PING_REPLY is matched by ping_stamp and by which of the back or front
//     connections it came from; replies to forgotten pings are ignored. Once
//     all replies of a ping arrive, the round-trip times feed the per-interval
//     averages in osd_stat_t.hb_pingtime (reported in MPGStats and shown by
//     dump_osd_network), and an in-flight failure report about that peer is
//     cancelled with an MOSDFailure carrying FLAG_ALIVE
//     (OSD::send_still_alive).
//   - YOU_DIED makes the receiver subscribe to the next map. HEARTBEAT,
//     START_HEARTBEAT and STOP_HEARTBEAT have no case in handle_osd_ping; no
//     pinned sender constructs them.
//   - The hb dispatcher drops anything other than CEPH_MSG_PING and
//     MSG_OSD_PING.
//
// # Peering and replication messages
//
// All on the cluster session. Each entry gives the type, the admitted version,
// the identity fields the library decodes, the nested state it carries raw,
// where pinned classic OSD code constructs it, and the stock receive path.
//
//   - MOSDPGNotify2, 130, 1/1: spg_t; pg_notify_t (structure 4/2) query_epoch,
//     epoch_sent, to and from shards, pg_features. Raw: pg_info_t,
//     PastIntervals. Sent by PeeringState and OSD::handle_pg_query_nopg.
//     Received by the OSD::ms_fast_dispatch peering case: require_osd_peer,
//     then a peering event.
//   - MOSDPGQuery2, 131, 1/1: spg_t; pg_query_t (3/3) type, since version,
//     epoch_sent, to and from shards. Raw: pg_history_t. PeeringState; same
//     receive path.
//   - MOSDPGInfo2, 132, 1/1: spg_t, epoch_sent, min_epoch, optional lease and
//     lease ack. Raw: pg_info_t. PeeringState; same.
//   - MOSDPGLog, 83, 6/6: epoch, query_epoch, to and from shards, optional
//     lease. Raw: pg_info_t, pg_log_t, pg_missing_t (session features),
//     PastIntervals. PeeringState, PrimaryLogPG, OSD::handle_pg_query_nopg;
//     same.
//   - MOSDPGTrim, 86, 2/2: epoch, pg_t, trim_to version, shard. PeeringState;
//     same.
//   - MOSDPGLease, 133, 1/1: epoch, spg_t, pg_lease_t (readable_until,
//     readable_until_ub, interval). PeeringState; same.
//   - MOSDPGLeaseAck, 134, 1/1: epoch, spg_t, pg_lease_ack_t. PeeringState;
//     same.
//   - MOSDPGRemove, 84, 3/3: epoch, list of spg_t. PeeringState;
//     OSD::handle_fast_pg_remove after require_osd_peer.
//   - MOSDRepOp, 112, 3/1 (only 3 admitted): map_epoch, min_epoch, trace,
//     osd_reqid_t, spg_t, hobject_t, acks_wanted, version, pg_trim_to, from
//     shard, pg_committed_to. Raw: log entries, pg_stat_t, temp object names,
//     hit-set history; the ObjectStore::Transaction, whose encoding is in the
//     middle segment with its aligned data in the data segment, or in the
//     data segment only when the encoding yields no separate data buffer
//     (ReplicatedBackend::generate_subop). The header TID (the replication
//     TID), the osd_reqid_t and the from shard are separate correlation
//     fields, and MOSDRepOpReply copies all three. ReplicatedBackend;
//     PrimaryLogPG::do_request after PG::can_discard_replica_op, then
//     ReplicatedBackend::_handle_message.
//   - MOSDRepOpReply, 113, 2/1: map_epoch, min_epoch, trace, reqid, spg_t,
//     ack_type, result, last_complete_ondisk, from shard. ReplicatedBackend;
//     same.
//   - MOSDPGPCT, 136, 1/1: map_epoch, min_epoch, spg_t, pg_committed_to.
//     ReplicatedBackend; same.
//   - MOSDPGUpdateLogMissing, 114, 3/1: map_epoch, spg_t, from shard, rep_tid,
//     min_epoch, pg_trim_to, pg_committed_to. Raw: log entries. PrimaryLogPG;
//     PrimaryLogPG::do_request.
//   - MOSDPGUpdateLogMissingReply, 115, 3/1: map_epoch, spg_t, from shard,
//     rep_tid, min_epoch, last_complete_ondisk. PrimaryLogPG; same.
//   - MOSDECSubOpWrite, 108, 2/1: spg_t, map_epoch, min_epoch, trace;
//     ECSubWrite tid and reqid. Raw: the rest of ECSubWrite (transaction, log
//     entries, stats; the transaction data in the data segment). ECCommon,
//     legacy ECCommonL; ECBackend::_handle_message.
//   - MOSDECSubOpWriteReply, 109, 2/1: spg_t, map_epoch, min_epoch, trace;
//     ECSubWriteReply. ECBackend, legacy ECBackendL; same.
//   - MOSDECSubOpRead, 110, 4/1: spg_t, map_epoch, min_epoch, trace, cost
//     (v4); ECSubRead tid and from shard. Raw: extents and attribute requests
//     (session features). ECCommon, legacy ECCommonL; same.
//   - MOSDECSubOpReadReply, 111, 2/1: spg_t, map_epoch, min_epoch, trace;
//     ECSubReadReply tid and from shard. Raw: buffers (data segment),
//     attributes, errors. ECBackend, ECBackendL; same.
//
// Stock receive rules the consumer, not the library, applies:
// PG::old_peering_msg drops peering messages older than the PG's last peering
// reset; PG::can_discard_replica_op drops a sub-operation whose sender is down
// in the next map, was marked down at or after the message's map epoch, or
// predates the last peering reset; a primary resends nothing itself after a
// new interval except through new peering.
//
// Excluded with a source reason: MOSDPGNotify 80, MOSDPGInfo 85 and
// MOSDPGQuery 81 (the first generation) are decoded by a stock OSD
// (OSD::handle_fast_pg_notify, handle_fast_pg_info) but no pinned classic OSD
// code constructs them, so a Tentacle peer never sends them; MOSDPGCreate 89
// has no dispatch case. The legacy and optimized EC backends (ECSwitch) share
// the sub-operation messages.
//
// # Recovery and backfill messages (part 3)
//
//   - MRecoveryReserve, 150, 3/2: pg_t, query_epoch, op (REQUEST 0, GRANT 1,
//     RELEASE 2, REVOKE 3), shard, priority. PeeringState; a peering event
//     after require_osd_peer.
//   - MBackfillReserve, 99, versions above: pg_t, query_epoch, op (REQUEST 0,
//     GRANT 1, REJECT_TOOFULL 2, RELEASE 3, REVOKE_TOOFULL 4, REVOKE 5),
//     priority, shard, primary_num_bytes, shard_num_bytes. PeeringState; same.
//   - MOSDPGPush, 105, 4/2: pg_t, map_epoch, cost, shard, from shard,
//     min_epoch, is_repair; per PushOp (structure 1/1) the object, version and
//     progress. Raw: object data, data_included, omap header and entries,
//     attributes, ObjectRecoveryInfo (3/1, session features; 4/1 is also
//     received).
//     ReplicatedBackend, ECCommon, legacy ECBackendL; PrimaryLogPG::do_request
//     after PG::can_discard_replica_op.
//   - MOSDPGPull, 106, 3/2: pg_t, map_epoch, cost, shard, from shard,
//     min_epoch; per PullOp the object and progress. Raw: ObjectRecoveryInfo.
//     ReplicatedBackend; same.
//   - MOSDPGPushReply, 107, 3/2: pg_t, map_epoch, cost, shard, from shard,
//     min_epoch; per PushReplyOp the object. ReplicatedBackend, ECCommon,
//     legacy ECBackendL; same.
//   - MOSDPGRecoveryDelete, 118, 2/1: from shard, spg_t, map_epoch, min_epoch,
//     cost, objects with versions. PGBackend; same.
//   - MOSDPGRecoveryDeleteReply, 119, 2/1: pg_t, map_epoch, min_epoch,
//     objects, shard, from shard. PGBackend; same.
//   - MOSDPGScan, 94, 2/2: op (OP_SCAN_GET_DIGEST 1, OP_SCAN_DIGEST 2),
//     map_epoch, query_epoch, pg_t, begin and end objects, from shard, shard.
//     Raw: the digest (object to version) in the data segment. PrimaryLogPG
//     (requests while backfilling, replies from do_scan);
//     PrimaryLogPG::do_scan, where PG::can_discard_scan applies
//     old_peering_msg.
//   - MOSDPGBackfill, 95, 3/3: op (OP_BACKFILL_PROGRESS 2, OP_BACKFILL_FINISH
//     3, OP_BACKFILL_FINISH_ACK 4), map_epoch, query_epoch, pg_t,
//     last_backfill, shard. Raw: object_stat_collection_t followed by pg_stat_t. PrimaryLogPG;
//     PrimaryLogPG::do_backfill, where PG::can_discard_backfill applies
//     old_peering_msg.
//   - MOSDPGBackfillRemove, 96, 1/1: spg_t, map_epoch, list of objects with
//     versions. PrimaryLogPG; PrimaryLogPG::do_backfill_remove.
//
// Native transfer sizes are budgets, not wire maxima
// (ReplicatedBackend::build_push_op, ReplicatedBackend::send_pushes in
// osd/ReplicatedBackend.cc): osd_recovery_max_chunk (8 MiB) limits object
// data, but the first omap entry of a chunk is taken whatever its size,
// attributes are not counted, and osd_recovery_max_omap_entries_per_chunk
// (8096) caps entries after the first; send_pushes appends whole PushOps while
// the accumulated cost is below osd_max_push_cost (8 MiB) and fewer than
// osd_max_push_objects (10) are batched, checking before each append. A native
// MOSDPGPush can therefore exceed all of these. osd_backfill_scan_min and
// osd_backfill_scan_max (64 and 512) bound a primary's scan intervals, not the
// digest a peer returns. Every PushOp travels in the front segment.
//
// # Client operation traffic at an accepting OSD
//
// A Go OSD role that is up and in becomes the target of client operations for
// its PGs, so it cannot serve any placement without this family. Clients and
// OSD objecter peers reach ms_public under the default
// stateless_registered_server(0) policy (first section); an OSD peer's
// objecter operations (copy-from, tiering, class calls) arrive there as
// osd.<id>.
//
//   - Inbound, OSD::ms_fast_dispatch answers nothing to CEPH_MSG_PING 2 and
//     queues CEPH_MSG_OSD_OP 42 (versions above) and CEPH_MSG_OSD_BACKOFF 61
//     (1/1) per spg_t. For a connection without SERVER_TENTACLE and an
//     erasure-coded shard other than 0, it first rewrites the shard through
//     OSD::dispatch_session_waiting. OSD::_dispatch sends MSG_COMMAND 97 to
//     OSD::handle_command, which answers MCommandReply 98 with -EACCES unless
//     the session caps are allow *.
//   - Outbound to these peers: MOSDOpReply 43 (versions above), MOSDBackoff 61
//     (1/1), MWatchNotify 44 (3/1, osd/Watch.cc), MCommandReply 98 (1/1) and
//     MOSDMap 41, which OSDService::maybe_share_map and
//     OSDService::send_incremental_map push to a session whose operation
//     carried an older epoch. OSDService::build_incremental_map_msg treats
//     osd_map_message_max and osd_map_message_max_bytes as budgets: it
//     subtracts a map's size after appending it.
//   - PrimaryLogPG::do_request answers -EOPNOTSUPP to an operation on a tiered
//     pool from a peer lacking OSD_CACHEPOOL (bit 35); PG::can_discard_request
//     never discards a backoff.
//   - The repository already holds the client side of each envelope
//     (internal/proto/osd: MOSDOp v6, v8 and v9 encoders, MOSDOpReply and
//     MOSDBackoff decoders, watch and notify). The accepting OSD needs the
//     opposite direction of each.
//
// Part 4 implements this family ("Part 4" below). Required scope: an
// OSD-role public listener path that admits clients and OSD
// objecter peers under that policy, with the session's authenticated identity,
// caps and negotiated features delivered beside every message; bounded MOSDOp
// decoders for the admitted versions, with the shard semantics of
// SERVER_TENTACLE stated, and MOSDBackoff acknowledgements; explicit send or
// reply primitives for MOSDOpReply, MOSDBackoff, MWatchNotify, MCommandReply
// and MOSDMap, with every reply's content, result code, version and map
// selection supplied by the consumer; each advertised bit classified beside
// its Go declaration as the feature section records it (OSDREPLYMUX
// admission-only; RESEND_ON_SPLIT, SERVER_TENTACLE and the MOSDOp and
// MOSDOpReply selectors advertised by this part). No automatic replies and no
// operation execution in the library. Evidence: native encoder vectors in both
// directions per type, and stock librados and stock OSD objecter peers
// reaching a Go OSD-role endpoint driven by a test-fixture consumer beside the
// integration test.
//
// # Inter-OSD scrub (part 5)
//
// A stock primary schedules scrubs for every PG and sends the scrub
// reservation and scrub-map requests to each acting replica, so a Go OSD role
// in an acting set with a stock primary receives them on that schedule.
//
//   - MOSDScrubReserve, 92, 3/1: spg_t, map epoch, op (REQUEST 0, GRANT 1,
//     RELEASE 2, REJECT 3), from shard, reservation nonce and a
//     flag permitting queued reservations. Sent from osd/scrubber/scrub_machine.cc and
//     osd/scrubber/scrub_reservations.cc.
//   - MOSDRepScrub, 93, 9/6: PG and shard, scrub_from and scrub_to versions,
//     map epoch, chunky flag, start and end objects, deep flag, a fixed seed,
//     min epoch, allow-preemption flag, priority and high-priority flag. Sent
//     from osd/scrubber/pg_scrubber.cc.
//   - MOSDRepScrubMap, 117, 2/1: spg_t, map epoch, from shard, preempted flag
//     and the replica's scrub map.
//
// OSD::ms_can_fast_dispatch (osd/OSD.h) fast-dispatches all three, and
// PrimaryLogPG::do_request hands them to the scrubber after
// PG::can_discard_replica_op, which discards a message whose sender (the
// message header source) is down in the next map, was marked down at or after
// the message's map epoch, or whose map epoch precedes the PG's last peering
// reset. The scrub command from MON or MGR, MOSDScrub2, is part 1.
//
// ClusterPeer.Next delivers ScrubReserve, RepScrub and RepScrubMap with
// the exact header pairs above. RepScrubMap.Map aliases the owned data
// segment, including for a preempted response. Supply one of the same
// fields in ClusterOutbound to ClusterPeer.Send. The consumer checks the
// interval and nonce, decides reservations and builds the map. The stock
// replica uses the request's MinEpoch as the map reply epoch. The session
// neither answers requests nor interprets the map.
//
// TestOSDScrubMatchesNative compares both wire directions with Tentacle
// vectors for all four reservation operations, a chunk request and normal
// and preempted map replies. TestCephOSDRoleScrubIntegration observes a
// stock primary reserve a Go replica, request a map and release the
// reservation on an empty size-2 PG. The primary reports a newer clean
// scrub stamp and active+clean with the same acting set.
//
// # Outgoing object operations
//
// Daemon.OpenOSD uses the separate unbound ms_objecter identity osd.<id>,
// the OSD service authorizer from the daemon ticket and lossy_client with
// OSDREPLYMUX (Tentacle ceph_osd.cc). Sessions share an instance nonce,
// increasing global sequence, transaction counter and MaxInFlight budget.
// EnableOSDDefaultCrush offers the default tunables and straw2 on both
// sides of cluster and heartbeat links and on outbound object sessions.
// Without it, a stock OSD enforcing these requirements refuses identification.
// The caller handles placement including primary affinity and overrides.
// Object sessions with bit 58 negotiated receive v8 replies.
// The v6 request carries the caller's client incarnation and the negotiated
// MDS object mask plus OSD_CACHEPOOL for tier admission. The base flags
// are ONDISK, KNOWN_REDIR and SUPPORTSPOOLEIO (osdc/Objecter.cc).
// No RESEND_ON_SPLIT is offered because the PG is raw. A stock OSD holds
// blocked operations. Unexpected backoffs go to Next without an ACK.
//
// PrimaryLogPG in osd/PrimaryLogPG.cc uses LIST_SNAPS for promotion,
// COPY_GET after an optional ASSERT_VER for copy chunks, READ followed
// by an optional ASSERT_VER for manifest data, CALL for class gathers and
// manifest references, and DELETE or COPY_FROM for flush writeback.
// Proxy reads, chunked proxy reads and proxy writes forward arbitrary
// client operations under tier or manifest policy. They are excluded,
// and v6 cannot carry a proxied write's explicit client request ID.
// The consumer chooses placement, object versions, cache and manifest
// policy, chunk continuation, storage and any retry. A lost reply can
// leave execution unknown. No operation is replayed automatically.
//
// # Outside the parts
//
//   - MGetConfig. Consumers apply configuration and own log resend policy.
//   - crimson-osd: the classic OSD (ceph_osd.cc, osd/) is the authority;
//     crimson differences (for example its osd_type boot metadata, checked by
//     preprocess_boot) are unsupported.
//
// # Library and consumer ownership
//
// The library owns: the OSD-role listeners and connectors of the first section
// (public, cluster, hb back and hb front, each with its policy) and the
// lossless cluster session with resumption, both reset forms, peer restart and
// the connection race; OSD-service authorizers built from the OSD's ticket,
// and verification of peer authorizers against OSD rotating secrets (fetched
// through the existing CephX client exchange or supplied); the identity facts
// per peer (authenticated entity, global ID, caps, presented gid marked
// unauthenticated, peer addresses, negotiated features, generation); codecs,
// bounds and ordered delivery of every message of the parts, with identity
// fields decoded and nested state structures delivered as bounded raw bytes
// whose structure header (version, compat, length) is checked; heartbeat
// envelope codecs, padding, stamps as received and send primitives; send
// primitives for every control message; correlation keys as decoded (TIDs,
// osd_reqid_t, rep_tid, reservation op, scan and backfill op, ping_stamp).
//
// The consumer owns: which peers to dial and when, heartbeat peer selection,
// which addresses to bind, and the Authorize decision for each accepted peer;
// the OSD's key, caps policy, and the OSDCap parsing of a peer's caps (the
// library delivers caps, allow_all kept apart from the text); binding a peer
// to an OSD ID in the consumer's OSDMap, and acting on a gid mismatch;
// decoding and producing nested state (OSDSuperblock, pg_info_t, pg_log_t,
// pg_missing_t, PastIntervals, pg_history_t, pg_stat_t, osd_stat_t,
// transactions, scrub, push and EC payloads); clocks, ping scheduling,
// deadlines, HeartbeatStamps, failure detection, failure reports and the
// decision that a peer is down; boot, alive, beacon, failure, full, PG temp,
// PG created and merge decisions; the OSDMap, its epochs and placement;
// subscriptions; PG state machines, peering, acting-set choice, replica
// selection, log and missing reconciliation, durable application,
// reservations, recovery and backfill scheduling; operation execution, object
// storage, watch state, backoff policy and scrub content.
//
// Decision (dispatch). No stock dispatch guard runs in the library: no epoch discard, PG
// reset check, caps check, up-set or acting-set check, fsid check or automatic
// reply. Each message is delivered with what such a guard needs (session
// identity and generation, header versions, decoded epochs and shards), and
// the consumer applies it. The library also never sends a message on its own
// behalf: no automatic PING_REPLY, YOU_DIED, map share, ack or grant.
//
// # Part 1: identity, MON/MGR control and heartbeat
//
// Daemon provides the osd.<id> identity and MON control channel.
// ManagerSession provides the MGR session. HeartbeatSession and
// HeartbeatListener serve the back and front heartbeat channels.
// PeerListener, the public acceptor, shares the heartbeat listener's
// accept loop. Cluster provides the cluster messenger in part 2.
// Package internal/policy defines the session masks and internal/proto/osd
// provides the codecs. The API comments specify identity binding, send outcomes, inbound
// ordering and bounds, session ends and Close. The sections above remain
// the source facts that contract rests on.
//
// The public acceptor of part 1 verifies OSD service authorizers and
// publishes a peer only after CLIENT_IDENT, SERVER_IDENT and the consumer's
// Authorize, with the ticket's identity, the caps and the negotiated
// features beside the session, under the repository's stateless server
// policy; part 4 decodes its client traffic. The cluster messenger is
// lossless_peer and part 2's (Cluster); ListenPeers refuses it.
//
// The tests describe their evidence and limits. Native codec vectors are in
// internal/proto/osd and authorizer vectors in internal/cephx.
// TestCephOSDRoleControlIntegration covers the MON control
// messages that need no PG (boot and its refusals, alive, beacon, full,
// failure and its cancellation, mark-me-down, mark-me-dead), the MGR
// session with MPGStats, heartbeat in both directions with a stock OSD
// (its dump_osd_network, its failure report from withheld replies,
// YOU_DIED to a down OSD and to an ID outside the OSDMap, refusal of a
// connection without an authorizer), service ticket expiry and
// reconnection on live heartbeat sessions, and the Go public acceptor and
// cluster messenger verifying a stock-issued OSD service ticket. A ping with a
// wrong fsid is shown to be dropped both by the order of replies and by the
// stock OSD's debug_osd 20 log line. The finite fixtures above need no
// stock peer to open a public or cluster session (a stock peer does so for
// client operations and peering), so the Go-built OSD connector is the
// peer there. The profiles are secure/aes256k and CRC/aes on one IPv4
// network: back and front, public and cluster are told apart by endpoint,
// as ceph osd dump shows them.
//
// TestCephOSDRoleNetworkIntegration exercises two non-overlapping IPv6
// networks with secure/aes256k. The consumer binds and advertises four
// endpoints. Stock librados sends an OSD command on the public network.
// A stock primary exchanges PG query and notify messages on the cluster
// network. Its front and back pings reach the public and cluster listeners
// respectively. These observations cover the command and peering exchange
// only, without object operations or replication on IPv6.
//
// TestCephOSDRolePrimaryIntegration checks three changes in the stock
// MON's OSDMap. The creating flag clears after MOSDPGCreated for both
// PGs. MOSDPGReadyToMerge commits a pending reduction to one PG.
// MOSDPGTemp without forced adds a replica to the acting set while
// preserving the Go primary. Nothing here runs on a shared cluster,
// because a boot with partial feature claims changes the cluster's up-OSD
// features for every stock reader (feature section).
//
// # Part 4: client operation traffic
//
// The public session of PeerListener carries client traffic, with the public
// mask in internal/policy and the accepting-side codecs in internal/proto/osd
// and internal/proto/maps. The API comments specify which messages are
// decoded and delivered, the explicit reply and send calls, the admitted
// MOSDOp versions per session, the shard delivered as sent, the
// classification of every advertised bit (OSDREPLYMUX admission-only;
// RESEND_ON_SPLIT, RADOS_BACKOFF, SERVER_SQUID, SERVER_TENTACLE and the
// MOSDOp, MOSDOpReply and MOSDMap selectors advertised here; OSD_CACHEPOOL
// not advertised) and the send outcomes. The section "Client operation
// traffic at an accepting OSD" remains the source facts it rests on.
//
// Evidence and its limits are stated beside each test: native vectors in
// both directions in internal/proto/osd (MOSDOp 9, 8 and
// a shard decoded, 7 and 6 refused; MOSDOpReply, MOSDBackoff, MWatchNotify,
// MCommandReply and MOSDMap encoded byte for byte; the client's ACK_BLOCK
// and MCommand decoded), and the stock-cluster run in
// TestCephOSDRoleClientTrafficIntegration, where stock librados and
// the stock osd.0's Objecter (COPY_GET of a copy-from) reach a Go OSD that
// is the only OSD of a pool, driven by the test's consumer. The consumer
// lives beside the test, as the part-1 daemon does, not in the fixture
// module, which does not import the library. Not observed there: an
// erasure-coded shard from a peer without SERVER_TENTACLE, tiered pools and
// MOSDOp 8 from a live peer.
//
// # Part 2: peering and replication
//
// Required scope: every peering and replication message on a lossless OSD
// cluster session.
//
// Package internal/proto/osd implements the codecs of every message below.
// The codec comments state the admitted versions, decoded identity and raw
// remainder. TestOSDPeeringMatchesNative and TestOSDPeeringNativeRefusals
// check native vectors in both directions and refusals. The nested ECSubRead
// is admitted as 3/2 and 4/2, but not as 2/1, because no pinned decoder reads
// that form, which its encoder writes without OSD_FADVISE_FLAGS. Cluster, ClusterMessage and
// presence.Send implement the session, events, replies and send outcomes
// below using messenger.Lossless with messenger.PeerNoReset and the cluster masks
// in internal/policy. Evidence includes messenger.TestLosslessNoResetCheckDecisions
// and TestOSDClusterSessionsIdentifyAuthorizeAndExchange between Go peers.
// TestOSDClusterFrameTranscripts compares nine CRC control frames with
// native assembly. It checks the follow-up sequences between Go peers.
// TestCephOSDRolePeeringIntegration exercises a stock primary, a Go replica,
// a transport break during replication and, on BlueStore, a new Go daemon
// instance and a stock primary restart. The consumer holds a synthetic old
// reply across the interval change and checks the primary's discard log.
// It also acknowledges EC writes on shard 2 while the two stock data
// shards serve a read. The consumer filters stale requests by epoch. Delivery
// of queued messages from a previous instance remains unverified.
//
// TestCephOSDRolePrimaryIntegration uses Cluster.Dial to reach stock
// replicas on secure IPv4. Each replica acknowledges activation and a
// lease on a fresh PG. A stock librados WRITEFULL completes after the
// fixture matches the replicated ONDISK reply or both EC commit replies.
// The fixture compares a private BlueStore copy for the size-2 PG and
// reconstructs one k=2, m=1 stripe from ECSubReadReply data on shards
// 1 and 2. Removing a paused replica after writing another read leaves
// that send uncertain on link close. The consumer owns reply matching,
// interval checks, transactions and storage. This exercise covers neither
// durable primary state nor re-peering a populated primary.
//
// Decision (session). Part 2 implements the OSD cluster policy
// (not lossy, standby, no reset check, the connection race of
// handle_existing_connection) with every continuation of "Cluster-session
// reset, restart and resumption" on the shared session code, as the stock
// OSD's lossless_peer policy does. "Messenger and CephX" in the
// module root's SPEC.md scopes the
// absence of cookie resume to CLIENT sessions. The MON role's MON-peer
// sessions use the same shared session code with a reset check, and the
// MDS role's peer and client sessions use it as well.
//
// Decision (generation). A new generation starts with every session
// established by CLIENT_IDENT and SERVER_IDENT, including the establishment
// after a full reset, after a partial reset and after a peer restart; a
// resumption keeps the generation. As acceptor the library also records
// whether the peer presented a client cookie different from the previous
// establishment from that peer address, which marks a restarted peer instance.
// Nothing else is attributed: a message delivered in a generation carries no
// proof of which instance of this endpoint its sender addressed, because the
// envelope has no peer cookie.
//
// Decision (send outcomes). An error wrapping ErrNotSent is returned only for
// a message never written; nil once written; acknowledged when a peer's msgr2
// ACK covers its sequence, meaning that the messenger of the peer instance
// holding the session received it, not that its PG processed or persisted it.
// Across the continuations:
//
//   - Resumption: an unacknowledged message is written again and deduplicated
//     by sequence; it is acknowledged once an ACK covers it.
//   - Full reset: the library, like native reset_session, discards its queue;
//     a queued message never written is ErrNotSent, a written one stays
//     uncertain (OutcomeUnknownError). A reset proves nothing about delivery.
//   - Partial reset, and a peer restart seen by the acceptor: following the
//     native no-resetcheck policy, queued and written unacknowledged messages
//     are carried into the new generation under their original send handles
//     and written there. A carried message that had been written stays
//     uncertain for the generation it was first written in: the previous peer
//     instance may have received and processed it. An ACK in the new
//     generation reports it acknowledged by that generation only, and the
//     outcome lists every generation it was written in.
//
// This is consistent with daemon/presence. Inbound, the consumer
// applies the PG-layer epoch checks of the peering section to every message,
// including one a stock peer carried across a restart of the Go endpoint.
//
// Decision (bounds). Every message and nested raw structure is bounded by the
// session's message limit before allocation. A larger message ends the session
// with a dedicated cause; it is never truncated. The MOSDRepOp transaction and
// EC write data have no native size limit beyond the client's write size and
// are bounded the same way.
//
// Public contract (Decision): events carry the sender's session identity and
// generation, the decoded identity fields, and arrival order per session;
// replies are explicit consumer calls bound to the receiving session
// (MOSDRepOpReply to a received MOSDRepOp, notify or log to a query, lease ack
// to a lease, EC sub-op replies), with the correlation fields fixed at receipt
// as presence.PeerCommand.Reply does.
//
// Finite fixtures:
//
//   - Native vectors in both directions for every peering and replication
//     message at its admitted version, each op and each optional field present
//     and absent (leases, lease acks, trace), and refusal vectors for versions
//     inside the compat range that are not admitted (MOSDRepOp 1 and 2 among
//     them); malformed inputs as in part 1.
//   - Frame vectors: accepting and connecting cluster-session transcripts with
//     reconnect, retry, retry-global, the WAIT frame, full reset, partial
//     reset, a peer restart with a new client cookie, and the connection race,
//     compared with native frame assembly as
//     TestAcceptFramesMatchNativeAssembly does.
//   - Stock exchanges need the Go OSD in a PG's up and acting sets, so they
//     need a fake OSD beside the integration test that answers peering
//     as PeeringState expects for an empty or known PG. Bounded subset: a
//     size-2 replicated pool whose CRUSH rule places one stock OSD and the Go
//     OSD (the stock OSD primary); the stock primary's MOSDPGQuery2, the Go
//     MOSDPGNotify2, activation MOSDPGLog, MOSDPGInfo2 and leases bring the PG
//     to active+clean in the stock primary's ceph pg <pgid> query; a native
//     rados put completes only after the Go MOSDRepOpReply, and rados get
//     through the stock primary reads it back.
//   - Faults on that fixture: a withheld reply keeps the write pending; a
//     forced transport break resumes the lossless session without a duplicate
//     delivery; marking the Go OSD down and up starts a new interval in which
//     the stock primary discards the old reply (PG::can_discard_replica_op). A
//     restarted Go OSD (new client cookie) may receive messages the stock OSD
//     queued or wrote for its previous instance; the fixture records every
//     such message in the new generation and checks that the consumer's epoch
//     checks, not the library, discard the stale ones. A restarted stock OSD
//     likewise receives what the Go side carried, and its PG-layer discards
//     are observed in its log.
//   - EC sub-operations use a k=2, m=1 pool with two stock OSDs and the Go OSD
//     as a non-zero shard.
//
// # Part 3: recovery and backfill
//
// Send and Next carry recovery operations on the lossless cluster session.
// Use the received generation for a reply and verify the PG, object, peer,
// map and minimum epochs against consumer state. A PushReply names objects
// only. Keep one outstanding chunk per object and peer, with its version
// and both progress cursors. Data offsets may cross holes and an omap
// cursor names the first key still to send. The library never grants a
// reservation or advances an object automatically.
//
// MaxFrameSize includes all segments. Additional local refusal boundaries
// per push are 65536 operations, 1048576 omap entries and 16 MiB of encoded
// attribute entries. A malformed input terminates the link before its ACK.
// A send outcome makes no claim about peer storage. In particular, the
// stock backfill finish acknowledgement can precede the metadata commit.
// Consumers own object selection, retries, persistence and reconciliation.
//
// # Unverified
//
// Everything above is source-derived from the pinned files. Native runs were
// made for all five parts. Recovery and backfill were exercised with a
// stock primary and an in-memory Go replica. In TestCephOSDRoleRecoveryIntegration
// and TestCephOSDRoleBackfillIntegration the primary peered with a nonempty
// PG log after native writes. Both passed with v20.2.6 and v21.2.2. Pulls
// from a Go replica, recovery deletes, legacy backfill reservations and EC
// recovery lack live coverage.
// TestCephOSDRolePeeringIntegration exercised peering and replication
// with an initially empty PG. Part 5 has live coverage only for
// a shallow scrub of an empty replicated PG with a stock primary.
// Not observed: the stock daemons' refusals of the deferred bits; whether
// assert is active in the release image; peering with a Go replica that
// itself holds a nonempty log; the MON's handling of a Go boot with
// partial feature claims; the partial-reset and peer-restart continuations on
// a stock cluster session.
//
// # Listener authentication
//
// The heartbeat and public listeners share an accept loop. The cluster
// messenger runs its own admission loop. Each listener verifies a
// peer's CephX OSD service authorizer against the daemon's rotating OSD
// service secrets by exact secret ID, as a stock OSD's MonClient does for
// ms_public, ms_cluster and both hb servers
// (ceph/ceph/blob/v20.2.4/src/mon/MonClient.cc handle_auth_request), and
// publishes a session only after CLIENT_IDENT and SERVER_IDENT were
// exchanged and the consumer's Authorize admitted the identified peer.
// Every connection that is not published leaves a refusal or failure
// record without key or ticket material.
package osd
