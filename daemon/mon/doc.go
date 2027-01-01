// Package mon provides the sessions, authentication and messages a MON
// endpoint uses with other daemons and clients.
//
// The role targets Tentacle (20) and Umbrella (21). The client packages
// start at Quincy (17). A MON minimum of 20 alone cannot establish the
// release of each peer during an upgrade.
//
// For Tentacle v20.2.6 and Umbrella v21.2.2, outbound CephX service
// tickets must carry the entity's configured caps text with AllowAll false
// (src/auth/cephx/CephxProtocol.cc).
//
// # Umbrella v21.2.2
//
// MON-to-MON sessions offer SERVER_UMBRELLA (52 with 57). The quorum
// incompatibility set requires it for admission. The peer message headers
// remain unchanged.
//
// Endpoint, Listener and Peer expose the protocol to a consumer that
// implements a monitor. All three
// parts of the role's contract are implemented, and the contract of each
// item lives in the doc comments of its code (listed under each part). This
// package documentation keeps the shared source facts and the scope each
// part satisfies.
//
// The contract has three implementation parts: sessions and authentication,
// MON-to-MON quorum and store synchronization, and client and daemon service
// traffic at an accepting MON. Statements that are choices rather than source
// facts are marked Decision. Every other statement is derived from the pinned
// sources below; the part-1 native observations are listed under "Part 1" and
// "Native profiles and limits".
//
// # Sources
//
// Protocol authority is Ceph v20.2.4
// (7f793731f1b39eb4f465e960113d2363c311b964). Files, each cited below by its
// path and the function a fact comes from:
//
//   - ceph/ceph/blob/v20.2.4/src/ceph_mon.cc,
//     ceph/ceph/blob/v20.2.4/src/ceph_osd.cc and
//     ceph/ceph/blob/v20.2.4/src/ceph_mds.cc (messenger
//     policies)
//   - ceph/ceph/blob/v20.2.4/src/msg/Policy.h,
//     ceph/ceph/blob/v20.2.4/src/msg/Message.h and
//     ceph/ceph/blob/v20.2.4/src/msg/async/ProtocolV2.cc
//   - ceph/ceph/blob/v20.2.4/src/mon/Monitor.cc,
//     ceph/ceph/blob/v20.2.4/src/mon/Monitor.h,
//     ceph/ceph/blob/v20.2.4/src/mon/Elector.cc,
//     ceph/ceph/blob/v20.2.4/src/mon/MonmapMonitor.cc,
//     ceph/ceph/blob/v20.2.4/src/mon/AuthMonitor.cc,
//     ceph/ceph/blob/v20.2.4/src/mon/MonitorDBStore.h
//   - ceph/ceph/blob/v20.2.4/src/mgr/DaemonServer.cc
//   - ceph/ceph/blob/v20.2.4/src/auth/Auth.h,
//     ceph/ceph/blob/v20.2.4/src/auth/cephx/CephxProtocol.h,
//     ceph/ceph/blob/v20.2.4/src/auth/cephx/CephxProtocol.cc,
//     ceph/ceph/blob/v20.2.4/src/auth/cephx/CephxServiceHandler.cc,
//     ceph/ceph/blob/v20.2.4/src/auth/cephx/CephxKeyServer.cc,
//     ceph/ceph/blob/v20.2.4/src/auth/cephx/CephxSessionHandler.cc
//   - ceph/ceph/blob/v20.2.4/src/librados/RadosClient.cc,
//     ceph/ceph/blob/v20.2.4/src/mon/mon_types.h,
//     ceph/ceph/blob/v20.2.4/src/osd/OSDMap.cc,
//     ceph/ceph/blob/v20.2.4/src/osd/osd_types.cc,
//     ceph/ceph/blob/v20.2.4/src/msg/msg_types.h
//   - ceph/ceph/blob/v20.2.4/src/include/ceph_features.h,
//     ceph/ceph/blob/v20.2.4/src/include/ceph_fs.h
//   - ceph/ceph/tree/v20.2.4/src/messages (message
//     headers, each named by its class)
//   - ceph/ceph/blob/v20.2.4/src/common/options/mon.yaml.in,
//     ceph/ceph/blob/v20.2.4/src/common/options/global.yaml.in,
//     ceph/ceph/blob/v20.2.4/src/common/LogClient.cc
//
// Paths below are relative to src/ of that tag.
//
// # Peer directions, identities and session policies
//
// Source: main in ceph_mon.cc; Messenger::Policy in msg/Policy.h;
// Monitor::get_auth_request, Monitor::get_authorizer,
// Monitor::handle_auth_request and Monitor::ms_handle_fast_authentication in
// mon/Monitor.cc.
//
// The public messenger is entity MON(rank) with nonce 0. The MON also owns a
// second messenger, mon-mgrc, with a random nonce, used only by its MgrClient.
// Unlisted peer types (MGR included) get the default policy
// stateless_server(0). Per direction (who connects; the MON-side policy; the
// feature mask the MON side requires; authentication):
//
//   - MON to MON: either side connects (Monitor::send_mon_message uses
//     send_to_mon). Policy lossless_peer_reuse(SERVER_LUMINOUS): not lossy,
//     not server, standby, reset check. Requires SERVER_LUMINOUS (bit 21).
//     AUTH_MODE_AUTHORIZER both ways: the connector builds its own CephX
//     service ticket for entity mon. (type MON, empty ID), global ID 0, secret
//     ID all ones ((uint64_t)-1), sealed with the shared mon. secret from the
//     KeyServer or the MON keyring (Monitor::get_authorizer picks one by the
//     parity of cycle_mon_secret, which Monitor::handle_auth_bad_method sets
//     after a MON peer refuses). The acceptor resolves the all-ones ID through
//     KeyStore::get_secret(mon.) (cephx_verify_authorizer in
//     auth/cephx/CephxProtocol.cc), from the KeyServer, or from the keyring
//     when use_mon_keyring is set.
//   - OSD to MON: stateless_server(SERVER_LUMINOUS), bytes throttled by
//     mon_daemon_bytes (400 MiB, shared with MDS). Requires SERVER_LUMINOUS.
//     AUTH_MODE_MON CephX ticket exchange against the MON's KeyServer.
//   - MDS to MON: stateless_server(0), mon_daemon_bytes. Requires nothing.
//     AUTH_MODE_MON.
//   - MGR to MON: the default stateless_server(0). AUTH_MODE_MON.
//   - CLIENT to MON: stateless_server(0), bytes throttled by mon_client_bytes
//     (100 MiB). AUTH_MODE_MON.
//   - MON to MGR, from mon-mgrc: the default Policy() (not lossy, not server,
//     reset check). AUTH_MODE_AUTHORIZER: the MON builds the MGR service
//     ticket itself from its KeyServer's current MGR rotating secret
//     (Monitor::get_authorizer, KeyServer::build_session_auth_info in
//     auth/cephx/CephxKeyServer.cc), named mon. with global ID 0.
//
// What stock peers require of a MON at the handshake, from their own policies:
// an OSD requires UID (bit 0), PGID64 (bit 9) and OSDENC (bit 13)
// (osd_required in ceph_osd.cc); an MDS requires UID and PGID64 (ceph_mds.cc);
// a MGR's DaemonServer requires UID and PGID64 of the MON's MgrClient
// (DaemonServer::init in mgr/DaemonServer.cc). The MON role advertises
// PGID64, PGPOOL3 and OSDENC to clients and to OSD, MDS and MGR peers on
// service connections. It also advertises UID to OSD and MDS peers, and
// UID and PGID64 when dialing a MGR (internal/policy.TestFeatureMasksByRole).
//
// Accepting side (Monitor::handle_auth_request):
//
//   - An empty auth payload on msgr2 is refused with -EACCES.
//   - Auth mode 1 to 9 (AUTH_MODE_AUTHORIZER, auth/Auth.h) verifies an
//     authorizer; this is the MON-peer path.
//   - Auth mode 10 to 19 (AUTH_MODE_MON) carries u8 mode, ceph.EntityName and u64
//     global_id. The method must be in auth_cluster_required for MON, OSD, MDS
//     and MGR entity names and in auth_service_required otherwise
//     (-EOPNOTSUPP). Global ID 0 gets a newly assigned one
//     (AuthMonitor::_assign_global_id, -EBUSY when none is available), and
//     before the first quorum commit of the auth service the MON answers
//     -EBUSY. The exchange then runs CephxServiceHandler::start_session and
//     handle_request with request types CEPHX_GET_AUTH_SESSION_KEY 0x0100,
//     CEPHX_GET_PRINCIPAL_SESSION_KEY 0x0200 and CEPHX_GET_ROTATING_KEY 0x0400
//     (auth/cephx/CephxProtocol.h) and the global-ID reclaim states
//     NEW_PENDING, NEW_OK, NEW_NOT_EXPOSED, RECLAIM_PENDING, RECLAIM_OK and
//     RECLAIM_INSECURE.
//   - After authentication, ms_handle_fast_authentication creates no session
//     for a MON peer. Any other peer gets a session whose caps come from the
//     ticket: allow_all, or exactly one encoded string parsed as MonCap;
//     unparseable caps refuse the connection.
//
// After the handshake (Monitor::_ms_dispatch):
//
//   - A message from a MON peer gets the MON's own caps (mon_caps) and counts
//     as authenticated. A feature change on a MON peer's connection replaces
//     its session.
//   - A non-MON peer without a session may only start with CEPH_MSG_AUTH,
//     CEPH_MSG_MON_GET_MAP or CEPH_MSG_PING; anything else is dropped as
//     stray.
//   - Every session's timeout is pushed out by mon_session_timeout (5 minutes,
//     common/options/mon.yaml.in) per message.
//   - A message from a non-MON peer other than CEPH_MSG_PING is waitlisted or
//     its client zapped (waitlist_or_zap_client) when is_synchronizing() ||
//     (!s->authenticated && !exited_quorum.is_zero()): always while the MON
//     synchronizes, and after it has left quorum only for a session that is
//     not yet authenticated. An authenticated session is not diverted by the
//     quorum exit alone; its messages still reach Monitor::dispatch_op, whose
//     individual handlers apply their own guards.
//
// Identity binding facts: a MON peer's ticket names only the type (mon.,
// global ID 0), while its CLIENT_IDENT carries gid = rank and a nonzero client
// cookie because the policy is not lossy (ProtocolV2::send_client_ident in
// msg/async/ProtocolV2.cc). The rank is therefore not covered by
// authentication; stock code maps a MON peer to a rank by its address in the
// MonMap (for example Elector::handle_ping in mon/Elector.cc). The msgr1
// cluster protocol number (CEPH_MON_PROTOCOL 13) is read only by ProtocolV1
// (AsyncMessenger::get_proto_version), so it has no msgr2.1 wire meaning.
//
// # Session reset and resumption
//
// A MON-peer session is lossless with a reset check. Source: ProtocolV2 in
// msg/async/ProtocolV2.cc. Native distinguishes three ways a broken or
// replaced session continues:
//
//   - Resumption. A connector whose session faulted requeues its sent messages
//     (ProtocolV2::_fault, requeue_sent) and sends SESSION_RECONNECT with its
//     cookies and sequence. The acceptor answers RECONNECT_OK, SESSION_RETRY,
//     SESSION_RETRY_GLOBAL or WAIT (ProtocolV2::handle_reconnect,
//     handle_existing_connection, reuse_connection). On RECONNECT_OK both
//     sides keep their sequence numbers, so messages the peer acknowledged are
//     dropped and the rest are written again; the receiver discards a sequence
//     it has already received.
//   - Full SESSION_RESET (the frame's full flag set). The acceptor sends it
//     when it has no existing connection for the peer, when that connection is
//     closed, or when the peer's client cookie differs from the existing one
//     and its policy has resetcheck, as a MON-peer policy has
//     (ProtocolV2::handle_reconnect: ResetFrame::Encode(true) and
//     ResetFrame::Encode(connection->policy.resetcheck)). On receipt,
//     ProtocolV2::handle_session_reset calls reset_session, which discards the
//     dispatch queue, the out queue (sent and unsent messages) and
//     outgoing_bl, and zeroes out_seq, in_seq, both cookies and connect_seq.
//     The connector then sends CLIENT_IDENT for a new session.
//   - Partial SESSION_RESET (full flag clear). The acceptor sends it, under
//     any policy, when its existing connection has a server cookie of zero:
//     the side that had connected never received the SERVER_IDENT of an
//     interrupted establishment (the comment in handle_reconnect describes
//     that race). On receipt, handle_session_reset clears only server_cookie,
//     connect_seq and in_seq and sends CLIENT_IDENT. The client cookie,
//     out_seq and the outgoing messages, including the sent messages the fault
//     requeued, are kept and are written in the session that the CLIENT_IDENT
//     establishes. The acceptor recognises the unchanged client cookie and
//     continues that establishment on its existing connection
//     (handle_existing_connection, reuse_connection).
//
// A fresh CLIENT_IDENT whose client cookie differs from an established
// session's (the peer restarted) makes the acceptor call reset_session on the
// existing connection when resetcheck is set, so a stock MON discards what it
// had queued for the previous peer instance before it reuses the connection.
//
// None of these steps tells the sender whether the peer received a message
// that was written: a full reset discards local state only, and the peer may
// have received and dispatched the message before it lost the session.
//
// # Feature contracts beyond the handshake
//
//   - Monitor::calc_quorum_requirements builds required_features from the MON
//     compat set and the MonMap's required MON features: OSDMAP_ENC (39),
//     SERVER_KRAKEN (14), SERVER_LUMINOUS (21), SERVER_MIMIC (28),
//     SERVER_NAUTILUS (2) with CEPHX_V2 (61), SERVER_OCTOPUS (16),
//     SERVER_PACIFIC (20), SERVER_QUINCY (33), SERVER_REEF (31), SERVER_SQUID
//     (49) and SERVER_TENTACLE (50; compat feature 17 "tentacle ondisk layout"
//     in mon/Monitor.h). Bit numbers are from include/ceph_features.h.
//   - These are enforced per connection, not at the handshake:
//     Monitor::handle_probe_probe answers OP_MISSING_FEATURES for missing bits
//     or a release below min_mon_release; Elector::handle_propose and
//     handle_ack NAK or ignore such peers, and also check mon_feature_t (the
//     separate ceph::features::mon namespace) and ceph_release_t;
//     Monitor::handle_sync_get_cookie silently ignores a sync request from a
//     peer lacking them.
//   - Payload encodings that depend on the session's features: MMonProbe
//     re-encodes monmap_bl when the peer lacks MONENC (15) or MSG_ADDR2 (59);
//     MMonElection re-encodes monmap_bl whenever the target features differ
//     from CEPH_FEATURES_ALL; MMonJoin asserts SERVER_NAUTILUS; MForward falls
//     back to header 3/3 without SERVER_NAUTILUS and re-encodes its nested
//     message at features & con_features; MMonSync reply_to and the
//     MTimeCheck2 maps are encoded with the session features.
//
// Decision (feature advertisement), following the stock MON's messenger policy
// for each session type (see "Reference and release admission" in the
// module root's SPEC.md). The
// repository's base mask already advertises NOSRCADDR (1), SERVER_NAUTILUS
// (2), SUBSCRIBE2 (4), MONNAMES (5), MONENC (15), MSG_AUTH (23), SERVER_MIMIC
// (28), MSGR_KEEPALIVE2 (42), bit 57, MSG_ADDR2 (59) and CEPHX_V2 (61)
// (internal/policy.TestFeatureMasksByRole). Of
// these, SERVER_NAUTILUS selects MForward's header (messages/MForward.h line
// 73), is asserted by MMonJoin (messages/MMonJoin.h line 62) and selects the
// entity_addr_t encoding (msg/msg_types.h line 487), and CEPHX_V2 selects the
// message signature (auth/cephx/CephxSessionHandler.cc line 43); the
// repository implements those forms. Each other bit a stock peer requires of a
// MON is classified below. Admission-only means the bit changes no encoding or
// behaviour of a message this contract assigns to the library on that session
// type; it is advertised on that session type only, with the marker bits of
// its incarnation, and the consumer encodes the nested bytes it supplies for
// the negotiated features (next decision). Deferred means it is advertised
// once the named part implements what the bit selects. Each Go session
// requires of its peer what the stock MON policy requires of that peer type
// (first section).
//
//   - UID (0). Required at the handshake by a stock OSD (osd_required,
//     ceph_osd.cc lines 593-596 and 602-603), a stock MDS (ceph_mds.cc lines
//     184-186) and a stock MGR's DaemonServer of the MON's mon-mgrc session
//     (mgr/DaemonServer.cc lines 181-183). No pinned code reads it outside
//     messenger policies (the only other occurrence is a FeatureMap test
//     instance, mon/mon_types.h line 124). Admission-only on OSD, MDS and
//     mon-mgrc sessions.
//   - PGID64 (9). Required by the same three peers. It selects MOSDMap's
//     header (messages/MOSDMap.h lines 106-115) and MMDSMap's nested map form
//     (messages/MMDSMap.h lines 72-75), which the MON sends in part 3:
//     advertised to clients, OSDs and MDSs for those encoders, and to a MGR
//     peer for MOSDMap (policy.MonClientPeerFeatures and the OSD, MDS and
//     MGR masks beside it). On the mon-mgrc session no
//     message reads it (MMgrOpen, MMgrReport, MMonMgrReport, MMgrConfigure,
//     MMgrClose): admission-only there.
//   - OSDENC (13). Required by a stock OSD. It selects MOSDMap's 2/2 header
//     and nested pool encodings (osd/osd_types.cc line 3415): advertised with
//     PGID64 and PGPOOL3 (11) wherever part 3 sends MOSDMap.
//   - OSDREPLYMUX (12). Required by librados of every server it talks to
//     (lossy_client(OSDREPLYMUX), librados/RadosClient.cc line 256). No pinned
//     code reads it outside messenger policies: admission-only on CLIENT
//     sessions.
//   - SERVER_LUMINOUS (21) with its marker 57, and its aliases
//     RESEND_ON_SPLIT, RADOS_BACKOFF, OSDMAP_PG_UPMAP and CRUSH_CHOOSE_ARGS
//     (include/ceph_features.h lines 114-118). Bit 21 is required at the
//     handshake by a stock MON of a MON peer
//     (lossless_peer_reuse(SERVER_LUMINOUS), ceph_mon.cc lines 802-804) and
//     the full mask by its quorum checks (below). No MON-to-MON message reads
//     it; it selects OSDMap encodings (osd/OSDMap.cc lines 589 and 3417),
//     which are consumer bytes here, and the aliases are read only by OSD and
//     client code. Admission-only on MON-peer sessions.
//   - The other quorum bits: OSDMAP_ENC (39), SERVER_KRAKEN (14),
//     SERVER_OCTOPUS (16, shared with OSD_REPOP_MLCOD), SERVER_PACIFIC (20),
//     SERVER_QUINCY (33), SERVER_REEF (31), SERVER_SQUID (49) and
//     SERVER_TENTACLE (50), each with its markers 28 and 57.
//     Monitor::calc_quorum_requirements derives them from the compat set and
//     the MonMap (mon/Monitor.cc lines 2612-2672);
//     Monitor::handle_sync_get_cookie (line 1672), Monitor::handle_probe_probe
//     (line 1975), Elector::handle_propose (mon/Elector.cc lines 285-295) and
//     Elector::handle_ack (lines 331-333) check them against a MON peer's
//     connection. No MON-to-MON message header or decoded field reads them:
//     their pinned uses are the MON's own compat-set and quorum logic
//     (Monitor::apply_quorum_to_compatset_features line 2499,
//     apply_monmap_to_compatset_features lines 2527-2590), OSDMap encodings,
//     the legacy-command check of Monitor::handle_command (line 3602) and OSD
//     and MDS service decisions on other session types. Admission-only on
//     MON-peer sessions.
//   - The map admission bits OSDHASHPSPOOL (30), OSDMAP_PG_UPMAP (21),
//     CRUSH_TUNABLES (18), CRUSH_TUNABLES2 (25),
//     CRUSH_V2 (36), CRUSH_TUNABLES3 (41), CRUSH_V4 (48) and CRUSH_TUNABLES5
//     (58). OSDMonitor::update_msgr_features (mon/OSDMonitor.cc lines
//     1094-1112) raises the MON, OSD, CLIENT and MDS policies' required masks
//     to what the OSDMap needs (OSDMap::get_features), so a stock
//     MON's handshake requirement of a MON peer is more than SERVER_LUMINOUS
//     once its OSDMap is active. A stock Tentacle fixture required
//     0x0401020002040000 (bits 18, 25, 41, 48 and 58) of the Go MON-peer
//     connector (observed, TestCephMonRoleIntegration); CRUSH_V2 follows once
//     a rule needs it. They select CRUSH encodings inside OSDMap, which are
//     consumer bytes here. These bits serve admission on both MON-peer
//     and OSD sessions (policy.MonPeerFeatures and policy.MonOSDPeerFeatures).
//
// Until a bit is advertised, a stock peer's OP_MISSING_FEATURES, NAK, ignored
// sync request or IDENT_MISSING_FEATURES is a reported refusal outcome, never
// interoperability. MMonElection's mon_features and mon_release and
// MMonProbe's mon_release and required_features are payload claims about the
// consumer's monitor, supplied by the consumer and never defaulted, as a stock
// MON supplies its own.
//
// Decision (feature-dependent nested bytes). The library does not re-encode
// bytes it does not decode. monmap_bl, Paxos values, the scoring and
// connection-tracker blobs, and the nested message of MForward and MRoute are
// consumer-supplied raw bytes. The library exposes each session's negotiated
// features so the consumer can encode them for that peer.
//
// # MON-to-MON messages
//
// Type numbers are from msg/Message.h; versions and fields from the message
// headers; dispatch from Monitor::dispatch_op. Each entry gives the type, the
// header version and compat a pinned Tentacle encoder writes (the admitted
// version, see the versions decision below), the fields, and the stock
// dispatch guard, which is a consumer-owned decision on the Go side.
// PaxosServiceMessage (messages/PaxosServiceMessage.h) prefixes its payload
// with version, deprecated_session_mon and deprecated_session_mon_tid.
//
//   - MMonProbe, 67 (MSG_MON_PROBE), 8/5. Ops probe 1, reply 2, slurp 3,
//     slurp_latest 4, data 5, missing_features 6; fsid, op, name, quorum,
//     monmap_bl, has_ever_joined, paxos first and last versions,
//     required_features (v6), mon_release (v7), leader (v8). Guard:
//     handle_probe.
//   - MMonSync, 69, 2/2. Ops get_cookie_full 1, get_cookie_recent 2, cookie 3,
//     get_chunk 4, chunk 5, last_chunk 6, no_cookie 8; op, cookie,
//     last_committed, last_key pair, chunk_bl, reply_to address vector. Guard:
//     handle_sync. The provider fills a chunk against the budgets
//     mon_sync_max_payload_size (1 MiB) and mon_sync_max_payload_keys (2000)
//     (common/options/global.yaml.in), which are not wire maxima:
//     Monitor::handle_sync_get_chunk checks the remaining budget before
//     appending a whole Paxos value and subtracts its size afterwards, and
//     WholeStoreIteratorImpl::get_chunk_tx (mon/MonitorDBStore.h) admits an
//     entry of any size into an empty transaction, so a valid chunk_bl can
//     exceed 1 MiB even before the transaction and envelope encoding overhead.
//   - MMonElection, 65, 9/5. Ops propose 1, ack 2, nak 3, victory 4; fsid, op,
//     epoch, monmap_bl, quorum, quorum_features, two defunct u64s, sharing_bl,
//     mon_features (v6), metadata (v7), mon_release (v8), scoring_bl and
//     strategy (v9). Guard: MON_CAP_X; ignored while probing or synchronizing.
//   - MMonPing, 140, 1/1. Ops ping 1, ping_reply 2; op, stamp, tracker_bl,
//     then a u32 pad length and that many zero bytes reaching
//     min_message_size. Guard: Elector::handle_ping.
//   - MMonPaxos, 66, 4/3. Ops collect 1, last 2, begin 3, accept 4, commit 5,
//     lease 6, lease_ack 7; epoch, op, first and last committed, pn_from, pn,
//     uncommitted_pn, lease and sent timestamps, latest_version, latest_value,
//     values map, feature_map (v4). Guard: MON_CAP_X; dropped while
//     synchronizing; an epoch above the receiver's triggers bootstrap, a
//     different one is dropped.
//   - MMonJoin, 68, 3/2 (PaxosServiceMessage). fsid, name, addrs, crush_loc
//     and force_loc (v3). The decoder asserts a version above 1. Guard: the
//     Paxos MonMap service.
//   - MForward, 46, 4/4. tid, client_type, client_addrs, client_socket_addr,
//     client_caps (MonCap), the nested message (encode_message: header, old
//     footer, front, middle, data), con_features, entity_name. A stock encoder
//     writes 3/3 only to a peer without SERVER_NAUTILUS. Guard: MON_CAP_X on
//     the forwarding session; the receiver trusts the forwarded caps and
//     entity name (Monitor::handle_forward).
//   - MRoute, 47, 3/3. session_mon_tid, an unused entity_inst, an optional
//     nested message, send_osdmap_first. Guard: Monitor::handle_route.
//   - MTimeCheck2, 0x609, 1/1. Ops ping 1, pong 2, report 3; op, epoch, round,
//     timestamp, skews, latencies. Guard: handle_timecheck.
//   - MMonScrub, 64, 2/2. Ops scrub 1, result 2; op, version, result,
//     num_keys, key. Guard: handle_scrub.
//   - MMonGlobalID, 60, 1/1 (PaxosServiceMessage). old_max_id; peon to leader
//     (AuthMonitor). Guard: the auth service.
//   - MMonUsedPendingKeys, 141, 1/1 (PaxosServiceMessage). used_pending_keys
//     map; peon to leader (AuthMonitor). Guard: the auth service.
//   - MMonHealthChecks, 0x608, 1/1. health_check_map; peon to leader
//     (HealthMonitor). Its constructor passes HEAD_VERSION as the
//     PaxosServiceMessage version argument, so the Paxos version field is 1.
//     Message::encode replaces zero compat with the header version
//     (Ceph v20.2.4 src/msg/Message.cc), yielding 1/1. Guard: the health
//     service.
//   - MLogAck, 53, 1/1. fsid, last; accepted only from MON peers
//     (log_client.handle_log_ack). Guard: the log client.
//
// Excluded with a source reason: MTimeCheck (0x600) is ignored and MMonHealth
// (0x601) is dropped as deprecated by dispatch_op; MSG_PAXOS (40) has no
// dispatch case. A MON peer can also send CEPH_MSG_PING, which dispatch_op
// answers before any caps check; the repository already codes it.
//
// # Client and daemon service messages at an accepting MON
//
// Monitor::dispatch_op routes these non-MON inbound types before or after its
// authentication and mon caps checks: CEPH_MSG_AUTH 17, MSG_MON_GLOBAL_ID 60,
// CEPH_MSG_PING 2, MSG_COMMAND 97, CEPH_MSG_MON_GET_MAP 5, MSG_GET_CONFIG 63,
// CEPH_MSG_MON_SUBSCRIBE 15, CEPH_MSG_MON_GET_OSDMAP 6, CEPH_MSG_POOLOP 49,
// OSD control (MSG_OSD_BEACON 79, MSG_OSD_MARK_ME_DOWN 74,
// MSG_OSD_MARK_ME_DEAD 123, MSG_OSD_FULL 75, MSG_OSD_FAILURE 72, MSG_OSD_BOOT
// 71, MSG_OSD_ALIVE 73, MSG_OSD_PGTEMP 78, MSG_OSD_PG_CREATED 116,
// MSG_REMOVE_SNAPS 90, MSG_MON_GET_PURGED_SNAPS 76, MSG_OSD_PG_READY_TO_MERGE
// 122), MSG_MDS_BEACON 100, MSG_MDS_OFFLOAD_TARGETS 0x20a, MSG_MGR_BEACON
// 0x703, MSG_MNVMEOF_GW_BEACON 0x801, MSG_MON_MGR_REPORT 0x706,
// CEPH_MSG_STATFS 13, MSG_GETPOOLSTATS 58, MSG_LOG 52, MSG_MON_COMMAND 50 and
// CEPH_MSG_MON_GET_VERSION 19 (types in msg/Message.h and include/ceph_fs.h).
//
// The MON services in src/mon/ construct these outbound replies and pushes for
// those peers: MAuthReply 18, MMonCommandAck 51, MCommandReply 98,
// MMonSubscribeAck 16, MMonMap 4, MOSDMap 41, MMDSMap 21, MFSMap 45,
// MFSMapUser 103, MMgrMap 0x704, MMgrDigest 0x705, MServiceMap 0x707, MConfig
// 62, MLog 52, MLogAck 53, MKVData 54, MMonGetVersionReply 20, MStatfsReply 14,
// MGetPoolStatsReply 59, MPoolOpReply 48, MMonGetPurgedSnapsReply 77,
// MRemoveSnaps 90, MOSDPGCreate2 120, MOSDMarkMeDown 74 (the acknowledgement),
// MMDSBeacon 100 (the reply), MNVMeofGwMap 0x800 and the MPing reply 2.
//
// Monitor::_ms_dispatch drops a non-MON peer's first message unless it is
// CEPH_MSG_AUTH, CEPH_MSG_MON_GET_MAP or CEPH_MSG_PING, and diverts the others
// as stated in the first section. The repository already handles the client
// side of several of these (MMonMap, MOSDMap, MMonCommandAck and MConfig in
// internal/proto/mon), and the MGR role already carries MMgrBeacon and
// MMonMgrReport towards a MON. The accepting MON needs the opposite direction
// of each: decoding the requests and encoding the replies, with every reply,
// map selection, subscription continuation and command result supplied by the
// consumer and no automatic reply. A type whose decoder is not implemented is
// delivered as a raw envelope with a stated reason or excluded with a source
// reason; a stock daemon that requires a feature the MON-role profile does not
// advertise is recorded as a refusal, not as interoperability.
//
// # Library and consumer ownership
//
// The library owns:
//
//   - the listener and the msgr2.1 accepting and connecting handshakes per the
//     first section, including the lossless, reconnecting MON-peer session;
//   - MON-peer authorizers: building one from a consumer-supplied mon. secret
//     with the all-ones secret ID, and verifying one against it;
//   - the MON-to-MGR authorizer built from a consumer-supplied MGR rotating
//     secret (ID, key, TTL);
//   - the AUTH_MODE_MON CephX server exchange codecs and cryptography, with
//     the request decoded and the reply sealed under consumer-supplied entity
//     secret, caps, service secrets and global ID;
//   - codecs, bounds and ordered delivery of the MON-to-MON messages and the
//     service messages with session identity, generation and negotiated
//     features.
//
// The consumer owns which MONs to dial and when, and whom to admit (the
// Authorize decision, as in the MGR acceptor); the mon. secret, its rotation
// and the choice between keyring and KeyServer copies; the rotating secrets
// and their schedule; KeyServer state (entity secrets, caps, rotating secrets,
// global ID allocation and reclaim policy); elections, Paxos proposals,
// leases, commits, store synchronization progress, scrub, time checks, health
// aggregation and every consensus decision; map construction and selection,
// subscriptions, command execution, caps enforcement and every reply's
// content.
//
// Decision (dispatch). No MON-side dispatch guard (caps, epoch sanitizing, synchronizing
// state, stray-message dropping, waitlisting) runs inside the library. Each
// message is delivered with what the guard needs (authenticated identity and
// caps, header versions, session generation), and the consumer applies the
// guard.
//
// # Part 1: sessions and authentication
//
// The following APIs document the implemented contracts:
// the lossless MON-peer registry, connector and acceptor (messenger.Lossless,
// messenger.Link and messenger.Accept), the MON-peer and
// MON-to-MGR authorizers and the MON-peer verifier
// (cephx.NewMonPeerAuthorizer, cephx.NewMonMgrAuthorizer,
// cephx.NewMonPeerVerifier), the AUTH_MODE_MON server (cephx.MonAuthServer
// with the consumer's cephx.MonKeyServer), the mon-mgrc connector
// (policy.HandshakeMonMgrc), and the public endpoint (mon.Endpoint,
// its Listener, Peer and MgrSession). The evidence is
// TestMonRoleNativeTranscript and TestMonRoleNativeRefusals (internal/cephx),
// TestLosslessFramesMatchNativeAssembly (messenger) and
// TestCephMonRoleIntegration (integration). The scope below is the
// requirement those satisfy.
//
// Required scope:
//
//  1. A MON-role listener over the messenger Accept, with the
//     per-peer-type policy of the first section. MON peers are not lossy: the
//     resumption, full reset and partial reset of "Session reset and
//     resumption", WAIT and the connection race of
//     ProtocolV2::handle_existing_connection and reuse_connection. Every other
//     peer type keeps the stateless server, which answers every reconnect
//     with SESSION_RESET. A stock MON resumes MON-peer sessions by cookie under
//     lossless_peer_reuse, so this part implements that resumption for
//     MON-peer sessions. "Messenger and CephX" in the module root's SPEC.md
//     scopes the absence of cookie resume to CLIENT sessions, which stay
//     stateless here.
//  2. A MON-peer connector with the same lossless policy, presenting gid =
//     rank and a nonzero client cookie, and handling both reset forms as
//     native does.
//  3. A CephX profile for the all-ones secret ID, admitted only for service
//     MON and only against the consumer's mon. secret. The internal/cephx
//     ServiceVerifier keeps refusing it (RefusedGeneralSecret) for every
//     other service. Global ID 0 is expected in a MON-peer ticket.
//  4. The MON-to-MGR authorizer builder (mon. name, global ID 0,
//     consumer-supplied MGR rotating secret and its ID), and the mon-mgrc
//     connector policy. MgrSession sends typed opens, reports and metadata
//     updates and proxies raw commands with session-local TIDs from zero.
//     Configure and close go to Next. Replies go only to their command.
//     The consumer supplies health metrics, scheduling, authorization and
//     proxy byte limits. Neither commands nor reports are replayed.
//  5. The AUTH_MODE_MON server exchange: decode u8 mode, ceph.EntityName and global
//     ID, then the three CephX request types, and seal replies with
//     consumer-supplied material through a consumer callback. Mode, method or
//     global-ID refusals use the native return codes -EACCES, -EOPNOTSUPP and
//     -EBUSY.
//
// Public handoff contract (Decision, modelled on mgr.Daemon.Listen, presence.Peer and
// presence.PeerIdentity in daemon/presence):
//
//   - An accepted or dialed peer is published only after
//     SERVER_IDENT/CLIENT_IDENT and the consumer's Authorize decision. Its
//     identity holds the entity type, the authenticated entity name and global
//     ID, caps (AllowAll kept apart from the text), the presented rank or
//     numeric ID marked as unauthenticated where the first section says so,
//     peer addresses, negotiated features, connection mode and a generation.
//     The generation changes with every session established by CLIENT_IDENT
//     and SERVER_IDENT, including the establishment that follows a full or a
//     partial reset, and stays the same across a resumption.
//   - Inbound messages are delivered in order with owned raw segments and
//     decoded forms; a resumption does not deliver a message twice.
//     Undelivered bytes are bounded per peer, and overflow ends that peer with
//     a dedicated cause, never by dropping messages silently.
//   - Sends report not sent (messenger.ErrNotSent, as in daemon/presence:
//     known not to have started on the wire), written but unacknowledged
//     (uncertain), or acknowledged (the peer's msgr2 ACK covers it: its
//     messenger received it, not that its handler ran). A handle from an older
//     generation is refused before any write.
//   - Refusals and failures before publication are kept as records (refused
//     versus failed, cause, peer address) without key, ticket or proof
//     material, as presence.ListenerRefusal does.
//   - Cancellation of a local wait never cancels a remote action. Close is
//     idempotent and ends every handshake, session and consumer callback in
//     progress.
//
// Send outcomes across the continuations of "Session reset and resumption"
// (Decision):
//
//   - On a resumption an unacknowledged message is written again and is
//     reported acknowledged once an ACK covers it; it is not delivered twice.
//   - On a full reset a message that was queued but never written is reported
//     as not sent. A message that was written but not acknowledged stays
//     uncertain, because the peer may have received and dispatched it before
//     the reset; the library never reports it as not sent or safe to retry.
//   - On a partial reset nothing is discarded: queued and written messages are
//     carried into the session that the following CLIENT_IDENT establishes and
//     are written there under their original send handles. A carried message
//     that had been written stays uncertain until an ACK in the new generation
//     covers it; one that had never been written can still be reported not
//     sent if a later full reset discards it.
//   - When a restarted peer establishes a new session (a different client
//     cookie), the library, like the stock MON's resetcheck policy, discards
//     what it had queued for the previous instance: never-written messages are
//     not sent and written ones stay uncertain.
//
// Finite fixtures:
//
//   - Native vectors (pinned native encoder, in the provenance format of
//     internal/cephx/testdata/mgr-acceptor-native-provenance.json): a native
//     MON-peer authorizer, built as Monitor::get_authorizer does, for mon.
//     keys of type aes and aes256k, verified by Go; a Go-built one verified by
//     native cephx_verify_authorizer; the MON-to-MGR authorizer verified by
//     native code; and for the AUTH_MODE_MON exchange, native client-handler
//     requests answered by Go and Go replies opened by the native client
//     handler, covering new and reclaimed global IDs, principal session keys
//     and rotating keys. Each refusal is compared with a native refusal: wrong
//     mon. key, all-ones ID for a non-MON service, unknown entity, wrong caps
//     encoding and truncated input.
//   - Frame vectors: accepting and connecting MON-peer transcripts, including
//     reconnect, retry, retry-global, the WAIT frame, full reset and partial
//     reset, compared with native frame assembly as
//     TestAcceptFramesMatchNativeAssembly does.
//   - Stock peers on a disposable fixture: a Go MON-role connector
//     authenticates to each stock MON as mon. in secure/aes256k and CRC/aes
//     and receives the stock answer to CEPH_MSG_PING; a wrong mon. key is
//     refused; a stock MON's reconnect after a forced transport break resumes
//     or resets as native would; a native client pointed at a Go listener
//     (with a test consumer's key state under integration/fixture) completes
//     the CephX ticket exchange and delivers its first message. A stock MGR
//     accepts the mon-mgrc session with the admission-only bits of the
//     feature-advertisement decision. Stock OSD and MDS peers require PGID64,
//     and an OSD OSDENC, which part 3 advertises; their sessions are part-3
//     fixtures.
//
// # Part 2: MON-to-MON quorum and store synchronization
//
// The implementation covers the codecs in internal/proto/codec and
// internal/proto/mon, the public types, decoding of InboundMessage and
// Peer.SendMessage in this package. The evidence is TestMonCodecsRoundTripAndRefuse
// and TestMonNestedMessageBounds (internal/proto/mon), TestMonMessagesDecodeNative
// and TestMonMessagesRefuseNative (this package, native vectors of
// internal/proto/mon/testdata/mon-service-native-provenance.json) and
// TestCephMonRoleIntegration (integration). The scope below is the
// requirement those satisfy.
//
// Required scope: every message of "MON-to-MON messages".
//
// Decision (versions). For each message and session the library admits, and
// its encoders write, the header version a pinned Tentacle encoder of that
// message writes for the session's negotiated features; each entry states it
// as "version/compat". An older version inside the compat range is not
// admitted merely because the compat field allows it, and some pinned decoders
// refuse part of that range (MMonJoin asserts a version above 1). Such a
// header is refused with a dedicated cause. The messages of this role whose
// header version depends on the session's features are:
//
//   - MForward (MON peers), 4/4: a pinned encoder writes 3/3 only to a peer
//     without SERVER_NAUTILUS (messages/MForward.h lines 73-75), which a
//     Tentacle quorum requires and the base mask negotiates, so only 4 is
//     admitted.
//   - MOSDMap (part 3, outbound): 4/3; 2/2 to a session without OSDENC; 1/1 to
//     one without PGID64 or PGPOOL3 (messages/MOSDMap.h lines 106-115). Part 3
//     writes 4/3 only, on sessions where it advertises those bits.
//   - MMonSubscribe (part 3, inbound): 3/1; 0 to a session without SUBSCRIBE2
//     (messages/MMonSubscribe.h lines 80-81), which the base mask always
//     negotiates.
//   - MMDSMap (part 3, outbound): header 2/1 always; the nested map form
//     depends on PGID64, MDSENC, MSG_ADDR2 and SERVER_NAUTILUS
//     (messages/MMDSMap.h lines 72-75) and is consumer bytes.
//
// No message of this role selects its header version by content: every
// conditional header version in the pinned message headers tests session
// features, except MClientSession and MClientReconnect, which are CephFS
// messages outside this role (package daemon/mds). The MMonHealthChecks
// header is 1/1. Nested messages in MForward and MRoute are bounded separately
// (header, old footer, each segment) and delivered as raw envelopes. MMonPing
// padding is bounded by the session's message limit.
//
// Decision (bounds). Every message and every nested segment is bounded by the
// listener's message limit before allocation. That limit is a local refusal
// boundary, not a native one: native has no general bound on Paxos values or
// forwarded messages, and the sync settings are budgets rather than maxima, so
// no decoder rejects an MMonSync chunk for exceeding
// mon_sync_max_payload_size. A peer message over the listener's limit ends
// that session with a dedicated cause rather than being truncated, and the
// outcome is reported as a local refusal.
//
// Public contract (Decision): events carry the sender's session identity and
// generation, the epochs and versions as decoded, and arrival order per
// session. There are explicit send primitives per op and no automatic reply:
// probe replies, election acks, Paxos accepts, lease acks, sync chunks and
// MRoute replies are all consumer calls. Send outcomes follow part 1.
//
// Finite fixtures:
//
//   - Native vectors in both directions for every op of every MON-to-MON
//     message at its admitted version, and refusal vectors for an older
//     version inside the compat range of each message whose compat is below
//     its head. Edge cases: empty and nonempty monmap_bl, values, quorum,
//     metadata, skews and latencies; MForward and MRoute with a nested
//     MMonCommand and MStatfs (MForward carries only a PaxosServiceMessage,
//     MForward::claim_message); MRoute without a nested message; MMonPing with
//     and without padding. Malformed inputs: truncation, trailing bytes,
//     compat above head, and nested lengths over the bound.
//
// Stock exchanges are grouped by what the stock MON checks of the sender, from
// the pinned dispatch path (Monitor::_ms_dispatch, Monitor::dispatch_op and
// the handlers named). Every group uses the MON-peer mask of the
// feature-advertisement decision: SERVER_LUMINOUS at the handshake and the
// quorum bits the handlers gate on, all admission-only on MON-peer sessions.
// Where a stock MON still refuses a peer that advertises them, part 2 claims
// native-vector and refusal evidence there, not stock interoperability.
//
// Exchanges with no sender-membership check (bootstrap and stateless paths).
// The Go peer needs only an authenticated MON-peer session to the stock MON,
// not a MonMap entry or quorum:
//
//   - MMonProbe OP_PROBE with the cluster fsid, answered by OP_REPLY or
//     OP_MISSING_FEATURES (Monitor::handle_probe_probe; either is recorded).
//   - MForward of a read-only MStatfs, which a stock MON executes under the
//     forwarded caps because a MON-peer session holds allow * (mon_caps),
//     answered through MRoute (Monitor::handle_forward, Monitor::send_reply).
//   - Store synchronization: MMonSync OP_GET_COOKIE_FULL or
//     OP_GET_COOKIE_RECENT, then OP_GET_CHUNK until OP_LAST_CHUNK.
//     Monitor::handle_sync_get_cookie answers OP_NO_COOKIE while the provider
//     itself synchronizes, silently ignores a requester lacking
//     required_features, and otherwise creates a cookie;
//     Monitor::handle_sync_get_chunk checks only that cookie and that the
//     requested versions are still retained (otherwise OP_NO_COOKIE). Chunk
//     sizes follow the budgets, not a wire maximum.
//   - MMonJoin for a name and address absent from the MonMap.
//     MonmapMonitor::preprocess_join checks the session's MON_CAP_W |
//     MON_CAP_X (held by a MON peer) and whether the name or address is
//     already present, and MonmapMonitor::prepare_join adds the absent entry.
//     The prerequisite is a stock quorum to commit the change
//     (PaxosService::dispatch forwards to the leader and defers until the
//     service is writeable), not membership of the sender. The commit changes
//     the fixture's MonMap, so the fixture is disposable, and the stock quorum
//     then expects a MON at the added address.
//
// Exchanges whose stock handler checks the stock MON's own role and state, not
// the sender's membership. A Go peer outside the MonMap can drive them only by
// matching that state, and their effects land in stock state, so they run only
// on a disposable fixture:
//
//   - MMonScrub OP_SCRUB to a stock peon, answered when the version equals the
//     peon's Paxos version (Monitor::handle_scrub).
//   - MTimeCheck2 OP_PING or OP_REPORT to a stock peon, answered or applied
//     when epoch and round match (Monitor::handle_timecheck,
//     handle_timecheck_peon). The leader side (handle_timecheck_leader)
//     asserts that a PONG comes from a peon it pinged, so an unsolicited PONG
//     can abort a stock leader and the fixture never sends one.
//   - MMonGlobalID, MMonUsedPendingKeys and MMonHealthChecks, applied by the
//     stock leader through its Paxos service with no sender check
//     (AuthMonitor::prepare_global_id, AuthMonitor::prepare_used_pending_keys,
//     and HealthMonitor::prepare_health_checks, which files the checks under
//     the sender's presented rank).
//   - MLogAck, which LogClient::handle_log_ack (common/LogClient.cc) applies
//     from any MON peer by erasing the stock MON's own queued log entries up
//     to last. It acknowledges an MLog the stock MON sent, so an unsolicited
//     one from a Go peer drops stock log entries rather than completing an
//     exchange.
//
// Exchanges that need the Go side in the stock MonMap or quorum, and therefore
// fake-MON decision logic in integration/fixture: MMonPing
// (Elector::handle_ping maps the sender to a rank through monmap->get_rank of
// its address), election (Elector::dispatch discards a sender rank beyond the
// MonMap size or an address not in the MonMap) and Paxos (Paxos::dispatch
// drops messages outside leader or peon state and, on a peon, asserts that the
// sender rank is the elected leader, so a Paxos message from a non-leader can
// abort a stock peon and the fixture never sends one from a non-member).
//
// TestCephMonPeerSessionIntegration exercises a private two-member
// bootstrap. Rank one votes for the stock rank zero, checks the victory
// epoch and membership, exchanges a timestamped heartbeat and answers
// COLLECT with LAST. The test stops at the first nonempty BEGIN after
// the lease. The voter never accepts or commits that transaction.
//
// TestCephMonRoleIntegration checks a matching scrub result on a stock
// peon and a timecheck PONG bound to epoch and round. The stock leader
// acknowledges transport of a global ID request and empty pending-key
// and health reports. These ACKs establish no service state. A separate
// MLog receives MLogAck at the submitted sequence. Both full and recent
// sync end with LAST_CHUNK followed by NO_COOKIE on a fresh request.
// TestMonSyncLostReply uses two Go peers to isolate local uncertainty
// when a request reached the provider but its ACK and reply are lost.
//
// # Part 3: client and daemon service traffic
//
// The implementation covers the codecs in internal/proto/mon, internal/proto/osd,
// internal/proto/mgr, internal/proto/maps and internal/proto/mds, the client,
// OSD, MDS and MGR session masks in internal/policy, and the public types
// and Peer.SendMessage in this package. The evidence is TestMonMessagesDecodeNative,
// TestMonMessagesEncodeNative and TestMonMessagesRefuseNative (this package),
// TestMonSessionNative (internal/proto/mon, MKVData),
// TestMonServiceOSDControlMatchesNative and TestMonServicePingMatchesNative
// (internal/proto/mon and internal/proto/osd, over the existing OSD-role and MPing native vectors) and
// TestCephMonRoleIntegration (integration). The scope below is the
// requirement those satisfy.
//
// Required scope: every type of "Client and daemon service messages at an
// accepting MON", over the part-1 listener. For every inbound type a bounded
// decoder (or a raw envelope with a stated reason) delivered with the
// session's authenticated identity and generation; for every outbound type an
// explicit send or reply primitive whose map, digest, config and log payloads
// are consumer-supplied raw bytes encoded for the session's negotiated
// features. Admitted header versions are stated per type beside each Go
// declaration, as the message-type inventory requires, by the rule of the
// part-2 versions decision. Evidence: native encoder vectors in both
// directions per type (in the format of the existing *-native-provenance.json
// vectors), and stock-peer exchanges in which a native client and stock OSD,
// MDS and MGR daemons reach a Go MON-role endpoint driven by a test-fixture
// consumer under integration/fixture. For MKVData the consumer supplies
// the subscription policy, prefix, versions and changes. A starting stock
// MGR logs the full and incremental changes applied before module startup.
//
// # Accepting MON evidence by message
//
// TestCephMonRoleIntegration checks the following Tentacle exchanges.
// The service vectors cover the declared directions independently.
// Stock observations are limited to the operations below. A subscription
// alone does not demonstrate a push or application of a map.
//
//   - MonClient opens with MMonGetMap and MMonSubscribe. The fixture
//     serves MMonMap, MConfig and MOSDMap. Daemon ticket requests use
//     MAuth and MAuthReply in session, separate from initial authentication.
//     MMonGetVersion and MMonGetVersionReply precede OSD boot.
//   - The CLI completes MMonCommand and MMonCommandAck. Librados checks
//     MPing, targeted MCommand and MCommandReply, and MPoolOp with
//     MPoolOpReply. The fake result creates no pool. The rados df command
//     checks MGetPoolStats and MStatfs through MGetPoolStatsReply and
//     MStatfsReply with an empty pool list and a known object count.
//   - The OSD sends MOSDBoot and MLog and handles MLogAck. The fixture
//     advertises one full OSDMap at epoch N. At N = 1 the fresh store
//     advances its purge cursor with the map. At N > 1 it first needs
//     MMonGetPurgedSnaps and MMonGetPurgedSnapsReply before MOSDBoot,
//     even when the reply contains no purges (OSD::handle_osd_map and
//     OSD::_preboot in osd/OSD.cc).
//   - The rankless MDS sends MMDSBeacon, receives an echo and observes MMDSMap.
//     The MGR sends MMgrBeacon and MMonMgrReport. MMgrMap selects the
//     active instance. The test checks dispatch of MFSMap, MServiceMap,
//     MMgrDigest, a pushed MLog and full and incremental MKVData.
//
// The following paths are excluded from this stock profile. Their
// bounded wire forms remain available. Source paths below are relative
// to src at the pinned Tentacle tag.
//
//   - AuthMonitor.cc in mon sends MMonGlobalID from a peon. Its stock
//     endpoint is the leader in part 2. MonClient.cc in mon subscribes
//     to config rather than sending MGetConfig. Monitor::handle_subscribe
//     omits MMonSubscribeAck with MON_STATEFUL_SUB. MDSMonitor.cc routes
//     MFSMapUser to fsmap.user subscribers. No filesystem client runs here.
//   - NVMeofGwMon.cc in mon associates MNVMeofGwBeacon and MNVMeofGwMap
//     with gateway state and gateway subscriptions. None of the four
//     programs is a gateway. In mds/MDSRank.cc MMDSLoadTargets requires
//     rank export targets. The rankless MDS has none. In mds/SnapServer.cc
//     MRemoveSnaps requires a purge set. Without one there is no request
//     or matching OSDMonitor.cc reply.
//   - In osd/OSD.cc the full map at the trim lower bound needs no
//     MMonGetOSDMap. The fixture never commits the boot into an up map.
//     It cannot exercise an active
//     MOSDBeacon, an up_thru advance (MOSDAlive), a fullness change
//     (MOSDFull), heartbeat failure (MOSDFailure), shutdown from up
//     (MOSDMarkMeDown and its ACK) or a map marking it down
//     (MOSDMarkMeDead).
//   - The PG creation list in mon/OSDMonitor.cc has no placement for
//     this OSD, so MOSDPGCreate2 and MOSDPGCreated have no target.
//     In osd/OSD.cc MOSDPGTemp and MOSDPGReadyToMerge require acting
//     set changes or merge participants. This OSD owns no PGs.
//
// # Native profiles and limits
//
// Observed natively for part 1 (TestCephMonRoleIntegration, a three-MON
// Tentacle fixture over secure/aes256k IPv4 and IPv6 and CRC/aes IPv4):
// the stock MONs admit a Go MON peer advertising the
// MON-peer mask with the CRUSH-generation bits above, and a stock MGR, OSD
// and MDS admit the Go listener's service-session masks of part 3 (an OSD
// only with the CRUSH-generation admission bits).
// The mask a stock quorum computes with other compat sets or membership
// remains unverified.
//
// TestCephMonPeerSessionIntegration uses a private two-member Tentacle
// MonMap over IPv4 loopback with secure/aes256k and CRC/aes. The stock
// MON dials first with a bootstrap probe queued. When both sides dial,
// the lower msgr2 address wins the outgoing connection and the losing
// dial receives WAIT. The stock probe reaches the consumer once in each
// order. Losing SERVER_IDENT before the stock MON receives it forces a
// partial reset on the Go reconnect. The first unacknowledged ping is
// written again and the queued ping is written only in the new generation.
// Both are acknowledged there. The stock MON handles each once in this
// fault model, which loses the first write before remote delivery. An
// absent ACK alone cannot establish that a remote handler did not run.
//
// # Message encoding and delivery
//
// The MON role handles quorum and synchronization messages between monitors
// and service messages exchanged with clients and daemons. Each
// type's fields, header version and refusals are stated beside its codec in
// internal/proto/mon, internal/proto/osd, internal/proto/mgr,
// internal/proto/maps or internal/proto/mds.
//
// Every decoder admits exactly the header version and compat a
// pinned Tentacle encoder of that message writes for the session's
// negotiated features (MForward 4/4, MMonSubscribe 3/1, ...). An older
// version inside the compat range is refused with ceph.ErrMonMessageVersion even
// where the native decoder would admit it; a compat above the head, a
// truncated or trailing payload, or a segment the type does not carry is
// refused as malformed. Every encoder writes that version, and refuses with
// ceph.ErrMonMessageFeature a session whose features would make a pinned MON
// write another form (MOSDMap without PGID64, PGPOOL3 and OSDENC; MMDSMap
// without PGID64, MDSENC, MSG_ADDR2 and SERVER_NAUTILUS; MMonMap without
// MONENC and MSG_ADDR2, as is an MMonProbe carrying a MonMap; MMonJoin and
// MForward without SERVER_NAUTILUS).
//
// A message is bounded by MaxFrameSize, header included, before it
// is received; decoders bound every collection by the bytes left and a
// fixed entry cap, and nested messages (MForward, MRoute) are checked
// header, footer and segment by segment against the same limit. Encoders
// refuse, before anything is queued, a message whose frame would exceed
// MaxFrameSize.
//
// Content the library does not decode (monmap_bl, Paxos values,
// MMonSync chunks, election scoring and connection-tracker blobs, the
// nested message of MForward and MRoute, health_check_map_t, OSDMap,
// MDSMap, FSMap, MgrMap, ServiceMap and NVMeoF gateway maps, digests and
// the MGR report's PGMapDigest) is carried as the sender wrote it, and the
// consumer encodes what it supplies for the session's negotiated features
// (PeerIdentity.Features); the library never re-encodes it.
//
// The library never answers: probe replies, election acks, Paxos
// accepts, lease acks, sync chunks, MRoute replies, MAuthReply, map pushes,
// subscription acknowledgements and every command result are consumer
// calls of Peer.SendMessage. No dispatch guard (caps, epoch sanitizing,
// synchronizing state, stray-message dropping) runs in the library; the
// consumer applies the guard from the message, its session's identity and
// generation.
package mon
