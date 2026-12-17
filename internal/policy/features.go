package policy

import "github.com/JSYoo5B/ceph-msgr-go/ceph"

import "github.com/JSYoo5B/ceph-msgr-go/messenger"

// Features is the base mask of every session: the transport and map
// encodings used by MON/MGR sessions. Do not substitute CEPH_FEATURES_ALL:
// that also promises unsupported OSD message codecs.
const Features uint64 = 1<<ceph.FeatureNoSrcAddr | 1<<ceph.FeatureServerNautilus | 1<<ceph.FeatureSubscribe2 | 1<<ceph.FeatureMonNames | 1<<ceph.FeatureMonEnc | 1<<ceph.FeatureMsgAuth | 1<<ceph.FeatureServerMimic | 1<<ceph.FeatureMsgrKeepalive2 | 1<<ceph.FeatureServerJewel | 1<<ceph.FeatureMsgAddr2 | 1<<ceph.FeatureCephXV2

// Ceph MON admission requires these CRUSH-generation bits from every CLIENT,
// even clients that only issue commands. These bits satisfy MON admission
// only; they do not imply OSDMap subscriptions or CRUSH placement support.
// CRUSH_V2 (36) is required as soon as any rule uses indep or SET_*_TRIES
// steps, as every erasure-code rule does (OSDMap::get_features,
// CrushWrapper::is_v2_rule); see crushV2AdmissionFeature.
const monAdmissionFeatures uint64 = 1<<ceph.FeatureCrushTunables | 1<<ceph.FeatureCrushTunables2 | 1<<ceph.FeatureCrushTunables3 | 1<<ceph.FeatureCrushV4 | 1<<ceph.FeatureCrushTunables5 | crushV2AdmissionFeature

// crushV2AdmissionFeature is include/ceph_features.h CRUSH_V2. By explicit
// user policy (2026-10-17) it is the one CRUSH bit also advertised on OSD
// connections: MONs and OSDs refuse every client lacking it once the OSDMap
// holds an erasure-code rule, even for replicated-pool I/O. It is admission
// only; this client computes no CRUSH placement of any rule version.
const crushV2AdmissionFeature uint64 = 1 << ceph.FeatureCrushV2

func featuresForRole(role uint8) uint64 {
	if role == uint8(ceph.EntityTypeMon) {
		// PGID64 is implemented by our 64-bit pool/PG wire codecs. MON map
		// acquisition negotiates that same format while delivering inner maps
		// as opaque bytes; it does not enable placement or map application.
		return Features | monAdmissionFeatures | 1<<ceph.FeaturePGID64
	}
	if role == uint8(ceph.EntityTypeOSD) {
		// Implemented OSD object-locator and PGID64 encodings. In particular,
		// omit CRUSH, upmap, resend-on-split and new OSD reply encoding bits,
		// except the CRUSH_V2 admission bit erasure-code rules require.
		return Features | 1<<ceph.FeatureObjectLocator | 1<<ceph.FeaturePGID64 | crushV2AdmissionFeature
	}
	return Features
}

// Pinned Ceph 20.2.4 7f793731f1b39eb4f465e960113d2363c311b964:
// include/ceph_features.h OBJECTLOCATOR, PGID64, RESEND_ON_SPLIT (incarnation
// 2), OSDHASHPSPOOL and NEW_OSDOP_ENCODING. Bit 21 also promises RADOS_BACKOFF,
// OSDMAP_PG_UPMAP and CRUSH_CHOOSE_ARGS; selecting this internal profile is
// therefore conditional on the complete profile's caller/codec/control gates.
// NEW_OSDOPREPLY_ENCODING (58) is a separate explicit profile below.
// SERVER_SQUID (49) remains omitted from the v8-request profiles.
const replicatedPGV8Features uint64 = 1<<ceph.FeatureObjectLocator | 1<<ceph.FeaturePGID64 | 1<<ceph.FeatureServerLuminous | 1<<ceph.FeatureOSDHashPSPool | 1<<ceph.FeatureNewOSDOpEncoding | 1<<ceph.FeatureServerJewel

// Bit 58/incarnation 1 also names CRUSH_TUNABLES5 and FS_FILE_LAYOUT_V2.
// On this OSD-only profile it selects the audited reply wire encoding; it does
// not extend MON's CRUSH admission exception or enable filesystem operations.
const replicatedPGReplyV8Features uint64 = replicatedPGV8Features | 1<<ceph.FeatureNewOSDOpReplyEncoding

// Pinned MOSDOp.h:398-427 and common/tracer.h !HAVE_JAEGER implement the
// untraced v9 envelope. The full SERVER_SQUID mask is incarnation 2 (49|57).
// CRUSH_MSR is a distinct feature (38|57) and is not enabled here.
const replicatedPGRequestV9Features uint64 = replicatedPGReplyV8Features | 1<<ceph.FeatureServerSquid | 1<<ceph.FeatureServerJewel

func handshakeFeatures(role uint8, auth messenger.Authenticator) (supported, required uint64) {
	supported, required = featuresForRole(role), messenger.RequiredFeatures
	if role == uint8(ceph.EntityTypeMon) {
		if profile, ok := auth.(interface{ osdCachePoolsMON() bool }); ok && profile.osdCachePoolsMON() {
			supported |= 1 << ceph.FeatureOSDCachePool
			required |= 1 << ceph.FeatureOSDCachePool
		}
		if profile, ok := auth.(interface{ mdsMapsMON() bool }); ok && profile.mdsMapsMON() {
			// MMDSMap current encoding requires MDSENC (bit 29).
			supported |= 1 << ceph.FeatureMDSEnc
			required |= 1 << ceph.FeatureMDSEnc
		}
		if profile, ok := auth.(interface{ replicatedPGV8MON() bool }); ok && profile.replicatedPGV8MON() {
			// include/ceph_features.h OSDHASHPSPOOL, bit 30/incarnation 1.
			// MON admission precedes choosing an OSD target, so only this
			// fixed opt-in pool capability is declared on the MON session.
			supported |= 1 << ceph.FeatureOSDHashPSPool
			required |= 1 << ceph.FeatureOSDHashPSPool
		}
	}
	if role == uint8(ceph.EntityTypeOSD) {
		if profile, ok := auth.(interface{ osdCachePools() bool }); ok && profile.osdCachePools() {
			supported |= 1 << ceph.FeatureOSDCachePool
			required |= 1 << ceph.FeatureOSDCachePool
		}
		// The private boolean seam preserves the fixed ServiceAuth policy
		// through internal authentication wrappers without exposing mask bits.
		if profile, ok := auth.(interface{ replicatedPGV8() bool }); ok && profile.replicatedPGV8() {
			supported |= replicatedPGV8Features
			required |= replicatedPGV8Features
		}
		if profile, ok := auth.(interface{ replicatedPGReplyV8() bool }); ok && profile.replicatedPGReplyV8() {
			supported |= replicatedPGReplyV8Features
			required |= replicatedPGReplyV8Features
		}
		if profile, ok := auth.(interface{ replicatedPGRequestV9() bool }); ok && profile.replicatedPGRequestV9() {
			supported |= replicatedPGRequestV9Features
			required |= replicatedPGRequestV9Features
		}
	}
	return supported, required
}

// CephFSFeatures adds the Messenger features whose CephFS client encodings
// and MDS behaviors are implemented: FLOCK (3) and EXPORT_PEER (37) select
// MClientCaps v12 with flock/peer/barrier fields, DIRLAYOUTHASH (7) dir
// layouts, REPLY_CREATE_INODE (27) the created inode in create replies,
// CREATEPOOLID (26) caller pool IDs in open args, MDS_INLINE_DATA (40) inline
// data in caps and inodes, MDS_QUOTA (47) quota fields and MClientQuota, and
// FS_FILE_LAYOUT_V2 (58) pool namespaces. Pinned include/ceph_features.h.
const CephFSFeatures uint64 = Features | 1<<ceph.FeatureFlock | 1<<ceph.FeatureDirLayoutHash | 1<<ceph.FeatureCreatePoolID | 1<<ceph.FeatureReplyCreateInode | 1<<ceph.FeatureExportPeer | 1<<ceph.FeatureMDSInlineData | 1<<ceph.FeatureMDSQuota | 1<<ceph.FeatureFSFileLayoutV2
