package policy

import "github.com/JSYoo5B/ceph-msgr-go/ceph"

import "github.com/JSYoo5B/ceph-msgr-go/messenger"

// Feature masks of the MDS daemon role's MON, MGR and command sessions, its OSD sessions, its
// MDS-peer sessions and its CLIENT sessions. Bit numbers are from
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
const MDSMonFeatures uint64 = Features | monAdmissionFeatures | 1<<ceph.FeatureUID | 1<<ceph.FeaturePGID64 | 1<<ceph.FeatureOSDRepOpMLCOD | 1<<ceph.FeatureMDSEnc | 1<<ceph.FeatureOSDHashPSPool

// MDSMonRequiredFeatures is what the MDS role requires of its MON: the stock
// MDS's UID and PGID64, MDSENC for the MMDSMap form it decodes, and
// MSG_ADDR2.
const MDSMonRequiredFeatures uint64 = messenger.RequiredFeatures | 1<<ceph.FeatureUID | 1<<ceph.FeaturePGID64 | 1<<ceph.FeatureMDSEnc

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
const MDSMgrFeatures uint64 = Features | 1<<ceph.FeatureOSDReplyMux | 1<<ceph.FeatureServerLuminous

// MDSMgrRequiredFeatures is what the MDS role requires of its MGR, as the
// stock default policy does: OSDREPLYMUX, and MSG_ADDR2.
const MDSMgrRequiredFeatures uint64 = messenger.RequiredFeatures | 1<<ceph.FeatureOSDReplyMux

// MDSCommandMgrFeatures and MDSCommandMgrRequiredFeatures are the masks the
// MDS messenger sends a MGR peer (a lossy command session): the MGR
// session's, since the stock MDS's default policy lossy_client(OSDREPLYMUX)
// also governs MGR peers it accepts. MCommand and MCommandReply have no
// feature-selected encoding.
const (
	MDSCommandMgrFeatures         uint64 = MDSMgrFeatures
	MDSCommandMgrRequiredFeatures uint64 = MDSMgrRequiredFeatures
)

// MDSOSDFeatures is what the MDS role advertises on an OSD session, the session of the stock MDS's Objecter.
// Beyond the base Features:
//
//   - OBJECTLOCATOR (8) and PGID64 (9): they select the MOSDOp v6 and
//     MOSDOpReply 6/2 forms of package internal/proto/osd, the only forms this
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
// current map. OSDHASHPSPOOL (30) and CRUSH_V2 (36) admit the session
// when a pool hashes its PG seed with the pool ID or an EC rule exists.
// The v6 front carries the negotiated mask, but neither bit selects
// another codec. Maps stay opaque and the caller chooses the primary.
const MDSOSDFeatures uint64 = Features | 1<<ceph.FeatureObjectLocator | 1<<ceph.FeaturePGID64 | 1<<ceph.FeatureOSDReplyMux | MDSOSDMapAdmissionFeatures

// MDSOSDMapAdmissionFeatures identifies the map-dependent admission bits
// the MDS role offers to an OSD without requiring them in return.
const MDSOSDMapAdmissionFeatures = 1<<ceph.FeatureOSDHashPSPool | crushV2AdmissionFeature

// MDSOSDRequiredFeatures is what the MDS role requires of an OSD: the stock
// MDS's OSDREPLYMUX, the OBJECTLOCATOR and PGID64 the session's codecs need,
// and MSG_ADDR2.
const MDSOSDRequiredFeatures uint64 = messenger.RequiredFeatures | 1<<ceph.FeatureObjectLocator | 1<<ceph.FeaturePGID64 | 1<<ceph.FeatureOSDReplyMux

// MDSPeerFeatures is what the MDS role advertises on its lossless sessions
// with MDS peers, as connector and as acceptor. Beyond the base
// Features:
//
//   - UID (0): admission only. A stock MDS requires it of an MDS peer
//     (lossless_peer(UID), ceph_mds.cc); no pinned code reads it outside
//     messenger policies, and MDS code reads no connection feature of an
//     MDS peer.
//   - PGID64 (9) and MDSENC (29): with MSG_ADDR2 and the SERVER_NAUTILUS
//     mask of the base they make a stock rank send MMDSMap's nested MDSMap as
//     it encoded it (messages/MMDSMap.h encode_payload), the only form the
//     role decodes (internal/proto/mds DecodeMDSMapMessage). MSG_ADDR2 and
//     SERVER_NAUTILUS also select the versioned entity_addr_t of the client
//     maps of MMDSCacheRejoin and MExportCaps, the form those codecs admit.
//
// No other bit selects an encoding of a cache or migrator message
// (internal/proto/mds).
const MDSPeerFeatures uint64 = Features | 1<<ceph.FeatureUID | 1<<ceph.FeaturePGID64 | 1<<ceph.FeatureMDSEnc

// MDSPeerRequiredFeatures is what the MDS role requires of an MDS peer: the
// stock MDS's UID, PGID64 and MDSENC for the MMDSMap form it decodes, and
// MSG_ADDR2. Every Tentacle MDS has them.
const MDSPeerRequiredFeatures uint64 = messenger.RequiredFeatures | 1<<ceph.FeatureUID | 1<<ceph.FeaturePGID64 | 1<<ceph.FeatureMDSEnc

// MDSClientFeatures is what the MDS role advertises in SERVER_IDENT to a
// CLIENT peer (stateful_server). Beyond the base Features, each bit
// selects a form the client-traffic codecs implement (internal/proto/mds):
//
//   - FLOCK (3) and EXPORT_PEER (37): a stock client writes, and the MDS
//     writes, MClientCaps 12/1 only with both (messages/MClientCaps.h); the
//     codecs implement that form alone.
//   - MDSENC (29): a client whose MDS does not advertise the CephFS feature
//     MULTI_RECONNECT writes MClientReconnect 3 with it (messages
//     MClientReconnect.h); the codecs implement 3 and 5, not 2 or 1.
//
// FS_BTIME, which selects the current MClientRequest head, shares bit 59
// with MSG_ADDR2 and is in the base. Required is MSG_ADDR2 alone, as
// stateful_server(0) requires nothing: a client without FLOCK or EXPORT_PEER
// writes a form the decoder refuses, which ends its session, not the
// handshake.
const MDSClientFeatures uint64 = Features | 1<<ceph.FeatureFlock | 1<<ceph.FeatureMDSEnc | 1<<ceph.FeatureExportPeer

// MDSClientRequiredFeatures is what the MDS role requires of a CLIENT peer.
const MDSClientRequiredFeatures uint64 = messenger.RequiredFeatures

// MDSClientContentFeatures are bits whose only effect is on content the
// consumer supplies, added to MDSClientFeatures when the consumer claims it
// writes that content in the forms they select. A stock MDS reads each from
// the client's connection (ceph/ceph/blob/v20.2.4/src/mds/CInode.cc
// encode_inodestat, mds/Capability.cc and mds/Server.cc):
//
//   - DIRLAYOUTHASH (7), MDS_INLINE_DATA (40), MDS_QUOTA (47) and
//     FS_FILE_LAYOUT_V2 (58): the legacy inodestat of a reply trace carries
//     the directory layout, the inline data, the quota and the layout pool
//     namespace; a capability's state omits inline data, quota and pool
//     namespace without them. MClientCaps carries non-empty inline data only
//     with MDS_INLINE_DATA, which the codec checks.
//   - CREATEPOOLID (26): a create request's layout pool is honoured.
//   - REPLY_CREATE_INODE (27): a create reply's extra data carries the
//     created inode number.
//
// The repository's own CephFS client requires all six of an MDS.
const MDSClientContentFeatures uint64 = 1<<ceph.FeatureDirLayoutHash | 1<<ceph.FeatureCreatePoolID | 1<<ceph.FeatureReplyCreateInode | 1<<ceph.FeatureMDSInlineData | 1<<ceph.FeatureMDSQuota | 1<<ceph.FeatureFSFileLayoutV2
