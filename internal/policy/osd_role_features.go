package policy

import "github.com/JSYoo5B/ceph-msgr-go/ceph"

import "github.com/JSYoo5B/ceph-msgr-go/messenger"

// Feature masks of the OSD daemon role's sessions (daemon/osd,
// "Feature contracts and advertisement"). Bit numbers are from
// ceph/ceph/blob/v20.2.4/src/include/ceph_features.h; a feature of
// incarnation 2 also needs bit 57, which Features always carries.

// OSDMonFeatures is what the OSD role advertises on its MON session. Beyond
// the base Features and the map admission bits every MON session carries
// (monAdmissionFeatures), each bit is classified:
//
//   - UID (0): admission only. The stock OSD requires it of its MON
//     (osd_required in ceph_osd.cc) and so requires it here; no pinned code
//     reads it outside messenger policies.
//   - PGID64 (9), PGPOOL3 (11) and OSDENC (13): they select the MON's MOSDMap
//     header (4/3; 2/2 without OSDENC, 1/1 without PGID64 or PGPOOL3,
//     messages/MOSDMap.h) and the OSDMap encodings inside, which are
//     consumer bytes. The OSD role decodes only the 4/3 envelope.
//   - OSDMAP_ENC (39): bit 21 also names CRUSH_CHOOSE_ARGS. OSDMap::encode
//     passes negotiated features to CRUSH for full maps only with bit 39.
//     The classic encoding drops them and can trip CrushWrapper::encode's
//     assertion on per-pool weight-sets. Map contents remain opaque.
//   - SERVER_KRAKEN (14 with 57), SERVER_LUMINOUS (21 with 57) and
//     OSDHASHPSPOOL (30): admission only. A stock MON requires
//     SERVER_LUMINOUS of OSD peers (ceph_mon.cc), and
//     OSDMonitor::update_msgr_features adds what OSDMap::get_features
//     (osd/OSDMap.cc) computes for TYPE_OSD: SERVER_JEWEL (57), the
//     SERVER_KRAKEN mask and MSG_ADDR2 once require_osd_release reaches them,
//     CEPHX_V2 (61) from nautilus, the CRUSH bits of the map and OSDHASHPSPOOL
//     when a pool has that flag, as every default pool does. On this session
//     they select only OSDMap and pg_pool_t encodings, which are consumer
//     bytes; MonClient reads SERVER_KRAKEN only for its MGR key request,
//     which this role does not send.
//
// Bits OSDMap::get_features adds only for map content this role does not
// track (OSD_CACHEPOOL for tiered pools,
// SERVER_REEF for pg_upmap_primaries and STRETCH_MODE) are not advertised:
// a MON of such a cluster answers IDENT_MISSING_FEATURES, a reported
// outcome.
const OSDMonFeatures uint64 = Features | monAdmissionFeatures | 1<<ceph.FeatureUID | 1<<ceph.FeaturePGID64 | 1<<ceph.FeaturePGPool3 | 1<<ceph.FeatureOSDEnc | 1<<ceph.FeatureOSDMapEnc | 1<<ceph.FeatureServerKraken | 1<<ceph.FeatureServerLuminous | 1<<ceph.FeatureOSDHashPSPool

// OSDPeerRequiredFeatures is what the OSD role requires of its MON and MGR:
// a stock OSD's lossy_client(osd_required) policy for both (UID, PGID64,
// OSDENC), plus MSG_ADDR2.
const OSDPeerRequiredFeatures uint64 = messenger.RequiredFeatures | 1<<ceph.FeatureUID | 1<<ceph.FeaturePGID64 | 1<<ceph.FeatureOSDEnc

// OSDMgrFeatures is what the OSD role advertises on its MGR session: the
// same mask a MGR acceptor advertises to an OSD (MgrOSDPeerFeatures). The
// MGR requires SERVER_LUMINOUS of an OSD (mgr/DaemonServer.cc); it selects
// no encoding of MMgrOpen, MMgrReport or MPGStats, whose nested statistics
// are consumer bytes encoded for the session's negotiated features.
const OSDMgrFeatures uint64 = MgrOSDPeerFeatures

// OSDHeartbeatFeatures is what the OSD role advertises on heartbeat
// sessions, as connector and as acceptor: the base mask. Stock heartbeat
// policies require nothing beyond MSG_ADDR2 (lossy_client(0) and
// stateless_server(0), ceph_osd.cc), and MOSDPing has no feature-selected
// encoding.
const OSDHeartbeatFeatures uint64 = Features

// OSDPublicFeatures is what the OSD role's public acceptor advertises to
// clients and OSD objecter peers (daemon/osd, "Client operation
// traffic at an accepting OSD"). Beyond the base mask each bit is
// classified against what the stock peer sends or does on this session:
//
//   - OSDREPLYMUX (12): admission only. librados (lossy_client(OSDREPLYMUX),
//     librados/RadosClient.cc), a stock OSD's ms_objecter (ceph_osd.cc) and
//     a stock MDS require it of an OSD; no pinned code reads it outside
//     those policies.
//   - OBJECTLOCATOR (8), NEW_OSDOP_ENCODING (56), RESEND_ON_SPLIT (21 with
//     57) and SERVER_SQUID (49 with 57): they select MOSDOp's header
//     (messages/MOSDOp.h encode_payload: 1 without OBJECTLOCATOR, 6 without
//     NEW_OSDOP_ENCODING, 7 without RESEND_ON_SPLIT, 8 without SERVER_SQUID,
//     otherwise 9). With all of them a Tentacle peer writes 9/3, which the
//     role decodes; a session without SERVER_SQUID is admitted 8/3. Bit 21
//     also names RADOS_BACKOFF, which a stock OSD needs of a peer before
//     it sends MOSDBackoff (PrimaryLogPG::do_request) and the role needs
//     before SendBackoff; and OSDMAP_PG_UPMAP and CRUSH_CHOOSE_ARGS, which
//     select OSDMap encodings, consumer bytes in MOSDMap.
//   - PGID64 (9), PGPOOL3 (11) and OSDENC (13): MOSDOpReply 1 is written
//     without PGID64, MOSDMap 1/1 without PGID64 or PGPOOL3 and 2/2 without
//     OSDENC (messages/MOSDOpReply.h, MOSDMap.h). The role writes the
//     current forms only.
//   - NEW_OSDOPREPLY_ENCODING (58): MOSDOpReply 8 instead of 6. Its aliases
//     CRUSH_TUNABLES5 (a CRUSH encoding inside OSDMaps, consumer bytes) and
//     FS_FILE_LAYOUT_V2 (MDS messages, never on this session) change
//     nothing else here.
//   - SERVER_TENTACLE (50 with 57): no encoding of this session depends on
//     it. A stock OSD rewrites an erasure-coded shard other than 0 of an
//     MOSDOp from a peer without it (osd/OSD.cc ms_fast_dispatch); with it
//     the shard a Tentacle peer writes is current, and the role delivers
//     the shard as written either way.
//
// OSD_CACHEPOOL (35) is not advertised: a stock OSD answers -EOPNOTSUPP to
// an operation on a tiered pool from a peer without it
// (PrimaryLogPG::do_request), a rule about the peer that the consumer
// applies to the peer's supported mask, which the session identity reports.
const OSDPublicFeatures uint64 = Features | 1<<ceph.FeatureObjectLocator | 1<<ceph.FeaturePGID64 | 1<<ceph.FeaturePGPool3 | 1<<ceph.FeatureOSDReplyMux | 1<<ceph.FeatureOSDEnc | 1<<ceph.FeatureServerLuminous | 1<<ceph.FeatureServerSquid | 1<<ceph.FeatureServerTentacle | 1<<ceph.FeatureNewOSDOpEncoding | 1<<ceph.FeatureNewOSDOpReplyEncoding

// OSDClusterFeatures is what the OSD role advertises on its lossless
// cluster sessions with OSD peers, as connector and as acceptor. Beyond the
// base mask each bit is classified against what a stock peer writes or
// asserts on this session:
//
//   - UID (0): admission only. A stock OSD requires it of a cluster peer
//     (osd_required in ceph_osd.cc); no pinned code reads it outside
//     messenger policies.
//   - PGID64 (9), PGPOOL3 (11) and OSDENC (13): a stock OSD requires PGID64
//     and OSDENC of a cluster peer (osd_required), and the three select the
//     MOSDMap header (4/3; 2/2 without OSDENC, 1/1 without PGID64 or
//     PGPOOL3, messages/MOSDMap.h) of a map share. The OSDMaps inside are
//     consumer bytes, which the stock sender encodes for the session.
//   - SERVER_KRAKEN (14 with 57) and OSDMAP_PG_UPMAP (21 with 57):
//     admission only. A stock OSD adds to its cluster policy for OSD peers
//     what OSDMap::get_features (osd/OSDMap.cc) computes for TYPE_OSD
//     (OSD::check_osdmap_features): SERVER_JEWEL, the SERVER_KRAKEN mask
//     and MSG_ADDR2 once require_osd_release reaches kraken, as every
//     Tentacle cluster's does, and OSDMAP_PG_UPMAP once the map holds a
//     pg_upmap or pg_upmap_items entry; it refuses a peer without them.
//     They select only the OSDMap encodings inside a map share
//     (messages/MOSDMap.h), which are consumer bytes; bit 21's other names
//     select MOSDOp (RESEND_ON_SPLIT), MOSDBackoff to clients
//     (RADOS_BACKOFF) and CRUSH encodings (CRUSH_CHOOSE_ARGS), none of which
//     a stock OSD writes on this session, and no pinned encoder of these
//     messages reads SERVER_LUMINOUS.
//   - SERVER_OCTOPUS and OSD_REPOP_MLCOD (16 with 57): a stock primary
//     takes the common features of its peers from their notifies' sessions
//     (MOSDPGNotify2::get_event, PeeringState::apply_peer_features) and
//     asserts both of them before it builds a MOSDRepOp
//     (ReplicatedBackend::generate_subop, MOSDRepOp::encode_payload), and
//     SERVER_OCTOPUS selects the pg_missing_item form inside MOSDPGLog. The
//     role decodes MOSDRepOp 3 and carries pg_missing_t raw.
//   - OSD_FADVISE_FLAGS (46): selects ECSubRead 3/2, from an Umbrella OSD
//     4/2, inside MOSDECSubOpRead
//     (osd/ECMsgTypes.cc); without it a stock primary writes 2/1, which no
//     pinned decoder reads and the role refuses.
//   - SERVER_TENTACLE (50 with 57): selects ECSubWrite 5/1 and
//     ECSubReadReply 2/2, from an Umbrella OSD 3/2, whose data travel in the
//     data segment, and, in a
//     stock primary's common peer features, the aligned transaction
//     encoding of MOSDRepOp (middle and data segments). The role decodes
//     both forms of each.
//
// SERVER_NAUTILUS (2 with 57), which MOSDPGLog::encode_payload asserts, is
// in the base mask. RECOVERY_RESERVATION_2 (24 with 57) selects the
// extended backfill reservation. OSD_FIXED_COLLECTION_LIST (22)
// remains unadvertised. Part 5 needs no additional session bits.
// The Tentacle encoders for MOSDScrubReserve, MOSDRepScrub and
// MOSDRepScrubMap use fixed layouts regardless of negotiated features.
// A stock primary reads RECOVERY_RESERVATION_2 from the OSDMap features the
// consumer's boot claims (PeeringState upacting_features), not from this
// session. The CRUSH bits and OSDHASHPSPOOL, which OSDMap::get_features
// also adds when the map's rules or pools have them, OSD_CACHEPOOL,
// OSD_PRIMARY_AFFINITY, SERVER_REEF and STRETCH_MODE are not advertised: a
// stock OSD of such a cluster refuses the session at identification, which
// OSDCluster reports as a refusal.
const OSDClusterFeatures uint64 = Features | 1<<ceph.FeatureRecoveryReservation2 | 1<<ceph.FeatureUID | 1<<ceph.FeaturePGID64 | 1<<ceph.FeaturePGPool3 | 1<<ceph.FeatureOSDEnc | 1<<ceph.FeatureServerKraken | 1<<ceph.FeatureOSDRepOpMLCOD | 1<<ceph.FeatureServerLuminous | 1<<ceph.FeatureOSDFadviseFlags | 1<<ceph.FeatureServerTentacle

// OSDClusterRequiredFeatures is what the OSD role requires of its cluster
// peers: a stock OSD's lossless_peer(osd_required) mask (UID, PGID64,
// OSDENC, ceph_osd.cc) plus MSG_ADDR2. The remaining bits are optional at
// identification. Without RECOVERY_RESERVATION_2 the session uses
// MBackfillReserve 3/3 instead of 5/4. A message with a version the session
// does not admit ends the session with ErrLinkMessageRefused.
const OSDClusterRequiredFeatures uint64 = messenger.RequiredFeatures | 1<<ceph.FeatureUID | 1<<ceph.FeaturePGID64 | 1<<ceph.FeatureOSDEnc

// OSDObjecterFeatures selects the v6 objecter codec and admits tiered pools.
const OSDObjecterFeatures = MDSOSDFeatures | 1<<ceph.FeatureOSDCachePool

// OSDObjecterRequiredFeatures includes the stock lossy client's OSDREPLYMUX.
const OSDObjecterRequiredFeatures = MDSOSDRequiredFeatures
