package session

// Feature masks of the MDS daemon role's MON, MGR and command sessions (part
// 1 of the internal/mdsrole contract). Bit numbers are from
// ceph/ceph/blob/v20.2.4/src/include/ceph_features.h; a feature of
// incarnation 2 also needs bit 57 and one of incarnation 3 bits 57 and 28,
// which Features always carries. The stock MDS policies these follow are in
// ceph/ceph/blob/v20.2.4/src/ceph_mds.cc main: lossy_client(UID | PGID64)
// for MON peers, lossy_client(OSDREPLYMUX) by default (MGR and OSD peers) and
// stateful_server(0) for CLIENT peers.

// MDSMonFeatures is what the MDS role advertises on its MON session. Beyond
// the base Features and the CRUSH admission bits every MON session carries
// (monAdmissionFeatures), each bit is classified:
//
//   - UID (0): admission only. The stock MDS requires it of its MON and so
//     requires it here; no pinned code reads it outside messenger policies.
//   - PGID64 (9) and MDSENC (29): with MSG_ADDR2 and the SERVER_NAUTILUS mask
//     they make the MON send MMDSMap's nested MDSMap in its current form
//     (messages/MMDSMap.h encode_payload), the only form the role decodes.
//     Both are required, as for a client that admits MDS maps.
//   - SERVER_OCTOPUS (16, incarnation 3): OSDMonitor::preprocess_remove_snaps
//     and prepare_remove_snaps answer an MRemoveSnaps with the same message
//     only on a session with this mask; the role decodes that answer. On this
//     session it otherwise selects only OSDMap encodings, which the role
//     delivers as raw bytes.
//   - OSDHASHPSPOOL (30): admission only. OSDMap::get_features adds it to
//     what the MON requires of MDS peers (OSDMonitor::update_msgr_features)
//     once any pool has FLAG_HASHPSPOOL; on this session it selects only
//     OSDMap and pg_pool_t encodings, which are raw bytes here.
//
// Bits OSDMap::get_features adds only for map content this role does not
// track (OSD_CACHEPOOL for tiered pools, OSD_PRIMARY_AFFINITY and
// SERVER_REEF for pg_upmap_primaries) are not advertised: a MON of such a
// cluster answers IDENT_MISSING_FEATURES, a reported outcome.
const MDSMonFeatures uint64 = Features | monAdmissionFeatures | 1<<0 | 1<<9 | 1<<16 | 1<<29 | 1<<30

// MDSMonRequiredFeatures is what the MDS role requires of its MON: the stock
// MDS's UID and PGID64, MDSENC for the MMDSMap form it decodes, and
// MSG_ADDR2.
const MDSMonRequiredFeatures uint64 = RequiredFeatures | 1<<0 | 1<<9 | 1<<29

// MDSMgrFeatures is what the MDS role advertises on its MGR session:
//
//   - SERVER_LUMINOUS (21, incarnation 2): admission only. A stock MGR
//     requires it of an MDS (stateless_server(SERVER_LUMINOUS),
//     mgr/DaemonServer.cc DaemonServer::init); no message of the MGR session
//     (MMgrOpen, MMgrReport, MMgrConfigure, MMgrClose) reads it, and the
//     aliases sharing the bit are read only by OSD and client code.
//   - OSDREPLYMUX (12): admission only. The stock MDS's default policy
//     requires it of MGR and OSD peers. At the pinned release the bit is
//     only a required peer feature in messenger policies (librados,
//     neorados, a stock OSD's ms_objecter and the stock MDS default policy)
//     and a member of CEPH_FEATURES_ALL; no encoder or decoder reads it.
const MDSMgrFeatures uint64 = Features | 1<<12 | 1<<21

// MDSMgrRequiredFeatures is what the MDS role requires of its MGR, as the
// stock default policy does: OSDREPLYMUX, and MSG_ADDR2.
const MDSMgrRequiredFeatures uint64 = RequiredFeatures | 1<<12

// MDSCommandClientFeatures and MDSCommandClientRequiredFeatures are the
// SERVER_IDENT masks the MDS role's command acceptor sends a CLIENT peer:
// the base mask, and MSG_ADDR2 alone, as stateful_server(0) requires
// nothing. MCommand and MCommandReply have no feature-selected encoding.
const (
	MDSCommandClientFeatures         uint64 = Features
	MDSCommandClientRequiredFeatures uint64 = RequiredFeatures
)

// MDSCommandMgrFeatures and MDSCommandMgrRequiredFeatures are the masks the
// command acceptor sends a MGR peer: the MGR session's, since the stock
// MDS's default policy lossy_client(OSDREPLYMUX) also governs MGR peers it
// accepts.
const (
	MDSCommandMgrFeatures         uint64 = MDSMgrFeatures
	MDSCommandMgrRequiredFeatures uint64 = MDSMgrRequiredFeatures
)

// MDSOSDFeatures is what the MDS role advertises on an OSD session (part 3 of
// the internal/mdsrole contract), the session of the stock MDS's Objecter.
// Beyond the base Features:
//
//   - OBJECTLOCATOR (8) and PGID64 (9): they select the MOSDOp v6 and
//     MOSDOpReply 6/2 forms of package internal/osd, the only forms this
//     session encodes and decodes (osd.EncodeRequest, osd.DecodeReply).
//     NEW_OSDOP_ENCODING (56) and NEW_OSDOPREPLY_ENCODING (58) are not
//     advertised, so the OSD never selects another form.
//   - OSDREPLYMUX (12): admission only. The stock MDS's default policy
//     lossy_client(OSDREPLYMUX) requires it of OSD peers (main in
//     ceph_mds.cc); no encoding of MOSDOp or MOSDOpReply reads it.
//
// A stock OSD admits an MDS under its public messenger's default policy,
// stateless_registered_server, whose required mask OSD::check_osdmap_features
// raises to what OSDMap::get_features(CEPH_ENTITY_TYPE_CLIENT) returns for the
// current map. No CRUSH bit is advertised here, not even the CRUSH_V2
// admission bit the CLIENT OSD session carries: an OSD whose map requires one
// answers IDENT_MISSING_FEATURES, a reported outcome.
const MDSOSDFeatures uint64 = Features | 1<<8 | 1<<9 | 1<<12

// MDSOSDRequiredFeatures is what the MDS role requires of an OSD: the stock
// MDS's OSDREPLYMUX, the OBJECTLOCATOR and PGID64 the session's codecs need,
// and MSG_ADDR2.
const MDSOSDRequiredFeatures uint64 = RequiredFeatures | 1<<8 | 1<<9 | 1<<12
