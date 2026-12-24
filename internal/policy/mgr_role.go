package policy

import "github.com/JSYoo5B/ceph-msgr-go/ceph"

import "github.com/JSYoo5B/ceph-msgr-go/messenger"

// Feature masks of the MGR acceptor (presence.Listener), per admitted
// peer type.

// MgrOSDPeerFeatures is what a MGR acceptor advertises to an OSD peer in
// SERVER_IDENT: the base Features, SERVER_LUMINOUS (21), which it requires,
// and the three bits a stock OSD requires of its MGR (src/ceph_osd.cc
// osd_required: UID 0, PGID64 9, OSDENC 13). OSDENC and PGID64 make the OSD
// encode its MGR messages in their current form, the only form a decoder of
// this repository reads (internal/proto/mgr PG statistics codecs); UID carries no field of
// its own. Native MGR
// advertises CEPH_FEATURES_ALL; promising every daemon encoding is not done
// here.
const MgrOSDPeerFeatures uint64 = Features | 1<<ceph.FeatureUID | 1<<ceph.FeaturePGID64 | 1<<ceph.FeatureOSDEnc | 1<<ceph.FeatureServerLuminous

// MgrOSDPeerRequiredFeatures is the native required mask DaemonServer sends
// an OSD: CEPH_FEATURE_SERVER_LUMINOUS (bit 21 alone; the call site uses the
// FEATURE macro, not FEATUREMASK, so bit 57 is not added) plus ProtocolV2's
// msgr2_required MSG_ADDR2 (bit 59), 0x0800000000200000.
const MgrOSDPeerRequiredFeatures uint64 = 1<<ceph.FeatureServerLuminous | messenger.RequiredFeatures

// MgrClientPeerFeatures is what a MGR acceptor advertises to a client
// peer: the OSD peer's mask plus OSDREPLYMUX (12), which librados requires
// of every server it talks to (src/librados/RadosClient.cc,
// lossy_client(CEPH_FEATURE_OSDREPLYMUX)). At the pinned release the bit is
// only a required peer feature in messenger policies (librados, neorados,
// a stock OSD's ms_objecter and the stock MDS default policy) and a member
// of CEPH_FEATURES_ALL; no encoder or decoder reads it, so advertising it to
// a client is admission only. The MGR messages a client sends (MMgrOpen,
// MMgrReport, MMgrClose, the two command families) and the replies sent to
// it have no feature-dependent encoding.
const MgrClientPeerFeatures uint64 = MgrOSDPeerFeatures | 1<<ceph.FeatureOSDReplyMux

// MgrClientPeerRequiredFeatures is the native required mask DaemonServer
// sends a client: its default Policy::stateless_server(0) requires nothing
// beyond ProtocolV2's MSG_ADDR2.
const MgrClientPeerRequiredFeatures uint64 = messenger.RequiredFeatures

// DaemonServer.cc (Ceph v20.2.4) uses lossy_client(UID|PGID64) for
// monitors. MgrMonPeerFeatures admits open, update, report, close and
// commands, including MMgrCommand proxied for a client. The rank is a
// claim on this connection. The ticket establishes only mon.
const MgrMonPeerFeatures uint64 = Features | 1<<ceph.FeatureUID | 1<<ceph.FeaturePGID64
const MgrMonPeerRequiredFeatures uint64 = 1<<ceph.FeatureUID | 1<<ceph.FeaturePGID64 | messenger.RequiredFeatures

// MgrMDSPeerFeatures admits open, update, report, close and commands.
// DaemonServer requires SERVER_LUMINOUS for MDS. Its peer requires
// OSDREPLYMUX for admission. SERVER_PACIFIC enables the MDS variants
// of report and configure in src/mgr/MetricTypes.h.
const MgrMDSPeerFeatures uint64 = Features | 1<<ceph.FeatureServerLuminous | 1<<ceph.FeatureOSDReplyMux | 1<<ceph.FeatureServerPacific
const MgrMDSPeerRequiredFeatures uint64 = 1<<ceph.FeatureServerLuminous | messenger.RequiredFeatures

// MgrMgrPeerFeatures admits open, update, report, close and commands
// under DaemonServer's default stateless_server(0) policy for standbys.
const MgrMgrPeerFeatures uint64 = Features
const MgrMgrPeerRequiredFeatures uint64 = messenger.RequiredFeatures

// osdMapFeatures are the v20.2.4 bits of OSDMap::SIGNIFICANT_FEATURES (osd/OSDMap.h),
// the only ones that select an OSDMap encoding.
const osdMapFeatures uint64 = 1<<ceph.FeatureServerNautilus | 1<<ceph.FeaturePGID64 | 1<<ceph.FeaturePGPool3 | 1<<ceph.FeatureOSDEnc | 1<<ceph.FeatureServerOctopus | 1<<ceph.FeatureServerLuminous | 1<<ceph.FeatureServerMimic | 1<<ceph.FeatureServerReef | 1<<ceph.FeatureOSDMapEnc | 1<<ceph.FeatureOSDPoolResend | 1<<ceph.FeatureServerTentacle | 1<<ceph.FeatureNewOSDOpEncoding | 1<<ceph.FeatureServerJewel | 1<<ceph.FeatureCrushTunables5 | 1<<ceph.FeatureMsgAddr2

// MgrMonFeatures is the Tentacle MGR-to-MON mask. A stock
// MON checks no OSDMap content bit of a MGR (OSDMonitor::update_msgr_features
// lists OSD, CLIENT, MDS and MON) and re-encodes maps for a session whose
// osdMapFeatures differ from the quorum's. That encoder asserts on content the
// session cannot carry: per-pool CRUSH weight-sets without both 21 and 39,
// upmap entries without 21, upmap primaries without 31. With all of
// osdMapFeatures the MON sends its stored maps, delivered as raw bytes.
//
// MDSENC (29) selects the current FSMap form, also raw. SERVER_OCTOPUS (16)
// also ends the MON's rerouting of old "tell"-style commands.
const MgrMonFeatures uint64 = Features | monAdmissionFeatures | osdMapFeatures | 1<<ceph.FeatureMDSEnc

// MgrMonSupported includes the additional significant OSDMap bit from
// v21.2.2 src/osd/OSDMap.h. A Tentacle peer negotiates the reference mask.
const MgrMonSupported uint64 = MgrMonFeatures | 1<<ceph.FeatureServerUmbrella
