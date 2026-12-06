package session

// Feature masks of the OSD daemon role's sessions (internal/osdrole,
// "Feature contracts and advertisement"). Bit numbers are from
// ceph/ceph/blob/v20.2.4/src/include/ceph_features.h; a feature of
// incarnation 2 also needs bit 57, which Features always carries.

// OSDMonFeatures is what the OSD role advertises on its MON session. Beyond
// the base Features and the CRUSH admission bits every MON session carries
// (monAdmissionFeatures), each bit is classified:
//
//   - UID (0): admission only. The stock OSD requires it of its MON
//     (osd_required in ceph_osd.cc) and so requires it here; no pinned code
//     reads it outside messenger policies.
//   - PGID64 (9), PGPOOL3 (11) and OSDENC (13): they select the MON's MOSDMap
//     header (4/3; 2/2 without OSDENC, 1/1 without PGID64 or PGPOOL3,
//     messages/MOSDMap.h) and the OSDMap encodings inside, which are
//     consumer bytes. The OSD role decodes only the 4/3 envelope.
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
// track (OSD_CACHEPOOL for tiered pools, OSD_PRIMARY_AFFINITY,
// SERVER_REEF for pg_upmap_primaries and STRETCH_MODE) are not advertised:
// a MON of such a cluster answers IDENT_MISSING_FEATURES, a reported
// outcome.
const OSDMonFeatures uint64 = Features | monAdmissionFeatures | 1<<0 | 1<<9 | 1<<11 | 1<<13 | 1<<14 | 1<<21 | 1<<30

// OSDPeerRequiredFeatures is what the OSD role requires of its MON and MGR:
// a stock OSD's lossy_client(osd_required) policy for both (UID, PGID64,
// OSDENC), plus MSG_ADDR2.
const OSDPeerRequiredFeatures uint64 = RequiredFeatures | 1<<0 | 1<<9 | 1<<13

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
