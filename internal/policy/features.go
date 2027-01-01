package policy

import "github.com/JSYoo5B/ceph-msgr-go/ceph"

import "github.com/JSYoo5B/ceph-msgr-go/messenger"

// Features is the base mask of every session: the transport and map
// encodings used by MON/MGR sessions. Do not substitute CEPH_FEATURES_ALL:
// that also promises unsupported OSD message codecs.
const Features uint64 = 1<<ceph.FeatureNoSrcAddr | 1<<ceph.FeatureServerNautilus | 1<<ceph.FeatureSubscribe2 | 1<<ceph.FeatureMonNames | 1<<ceph.FeatureMonEnc | 1<<ceph.FeatureMsgAuth | 1<<ceph.FeatureServerMimic | 1<<ceph.FeatureMsgrKeepalive2 | 1<<ceph.FeatureServerJewel | 1<<ceph.FeatureMsgAddr2 | 1<<ceph.FeatureCephXV2

// OSDMap::get_features can require CRUSH, HASHPSPOOL (30) and upmap
// (21) even of command-only clients. These bits grant no placement
// capability or subscription. CRUSH_V2 also covers erasure-code rules.
const monAdmissionFeatures uint64 = 1<<ceph.FeatureCrushTunables | 1<<ceph.FeatureCrushTunables2 | 1<<ceph.FeatureCrushTunables3 | 1<<ceph.FeatureCrushV4 | 1<<ceph.FeatureCrushTunables5 | crushV2AdmissionFeature | 1<<ceph.FeatureOSDHashPSPool | 1<<ceph.FeatureOSDMapPGUpmap

// crushV2AdmissionFeature is include/ceph_features.h CRUSH_V2. It is the one CRUSH bit also advertised on OSD
// connections: MONs and OSDs refuse every client lacking it once the OSDMap
// holds an erasure-code rule, even for replicated-pool I/O. It is admission
// only; this client computes no CRUSH placement of any rule version.
const crushV2AdmissionFeature uint64 = 1 << ceph.FeatureCrushV2

// PGID64, PGPOOL3 and OSDENC together select MOSDMap 4/3 and preserve
// pg_pool_t flags. OSDENC also selects pool_stat_t 7 on MON replies.
// Ceph v20.2.4 src/messages/MOSDMap.h and src/osd/osd_types.cc.
const clientMapFeatures uint64 = 1<<ceph.FeaturePGID64 | 1<<ceph.FeaturePGPool3 | 1<<ceph.FeatureOSDEnc

// SERVER_REEF admits maps with pg_upmap_primaries. The base mask carries
// both incarnation markers. Only OSDMAP_ENC sessions receive the overrides
// in the raw map. On every path the consumer supplies the effective target.
const primaryUpmapFeature uint64 = 1 << ceph.FeatureServerReef

func featuresForRole(role uint8) uint64 {
	if role == uint8(ceph.EntityTypeMon) {
		// PGID64 selects 64-bit PGs. Pair CRUSH_CHOOSE_ARGS (21) with
		// OSDMAP_ENC (39) so CrushWrapper::encode can preserve per-pool
		// weight sets in full maps. The client delivers opaque map bytes.
		return Features | primaryUpmapFeature | monAdmissionFeatures | clientMapFeatures | 1<<ceph.FeatureOSDMapEnc
	}
	if role == uint8(ceph.EntityTypeOSD) {
		// Implemented OSD object-locator and PGID64 encodings. In particular,
		// omit CRUSH, upmap, resend-on-split and new OSD reply encoding bits,
		// except the CRUSH_V2 admission bit erasure-code rules require. A
		// caller that evaluates default CRUSH maps adds defaultCrushFeatures.
		return Features | primaryUpmapFeature | 1<<ceph.FeatureObjectLocator | clientMapFeatures | crushV2AdmissionFeature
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

// defaultCrushFeatures is what OSDMap::get_features (src/osd/OSDMap.cc)
// requires for default tunables and straw2 buckets, apart from
// CRUSH_TUNABLES5 (58), which the reply v8 profile already carries. The bits
// only admit the session: no OSDMap or CRUSH encoder reads them, and
// OSDMap::SIGNIFICANT_FEATURES omits them. Bit 41 is also
// OSD_PRIMARY_AFFINITY, so offering it admits maps with a changed affinity.
const defaultCrushFeatures uint64 = 1<<ceph.FeatureCrushTunables | 1<<ceph.FeatureCrushTunables2 | 1<<ceph.FeatureCrushTunables3 | 1<<ceph.FeatureCrushV4

// DaemonOSDCrush returns the optional offer for daemon sessions with
// stock OSDs. Bit 58 selects v8 replies on the two objecter paths.
func DaemonOSDCrush(enabled bool) uint64 {
	if !enabled {
		return 0
	}
	return defaultCrushFeatures | 1<<ceph.FeatureCrushTunables5
}

func handshakeFeatures(role uint8, profile Profile) (supported, required uint64) {
	supported, required = featuresForRole(role), messenger.RequiredFeatures
	if role == uint8(ceph.EntityTypeMon) {
		if profile.MonCache {
			supported |= 1 << ceph.FeatureOSDCachePool
			required |= 1 << ceph.FeatureOSDCachePool
		}
		if profile.MonMaps {
			// MMDSMap current encoding requires MDSENC (bit 29).
			supported |= 1 << ceph.FeatureMDSEnc
			required |= 1 << ceph.FeatureMDSEnc
		}
		if profile.MonFullOSDMap {
			supported |= osdMapFeatures | 1<<ceph.FeatureServerUmbrella
		}
		if profile.MonMgr {
			supported |= MgrMonSupported
		}
	}
	if role == uint8(ceph.EntityTypeOSD) {
		if profile.OSDCache {
			supported |= 1 << ceph.FeatureOSDCachePool
			required |= 1 << ceph.FeatureOSDCachePool
		}
		if profile.OSDCrush {
			supported |= defaultCrushFeatures
		}
		if profile.PG || profile.Reply || profile.Request {
			supported |= replicatedPGV8Features
			required |= replicatedPGV8Features
		}
		if profile.Reply || profile.Request {
			supported |= replicatedPGReplyV8Features
			required |= replicatedPGReplyV8Features
		}
		if profile.Request {
			supported |= replicatedPGRequestV9Features
			required |= replicatedPGRequestV9Features
		}
	}
	return supported, required
}

// CephFSFeatures adds the Messenger features whose CephFS client encodings
// and MDS behaviors are implemented: FLOCK (3) and EXPORT_PEER (37) allow
// MClientCaps v12 and v13 with flock/peer/barrier fields, DIRLAYOUTHASH (7) dir
// layouts, REPLY_CREATE_INODE (27) the created inode in create replies,
// CREATEPOOLID (26) caller pool IDs in open args, MDS_INLINE_DATA (40) inline
// data in caps and inodes, MDS_QUOTA (47) quota fields and MClientQuota, and
// FS_FILE_LAYOUT_V2 (58) pool namespaces. Pinned include/ceph_features.h.
const CephFSFeatures uint64 = Features | 1<<ceph.FeatureFlock | 1<<ceph.FeatureDirLayoutHash | 1<<ceph.FeatureCreatePoolID | 1<<ceph.FeatureReplyCreateInode | 1<<ceph.FeatureExportPeer | 1<<ceph.FeatureMDSInlineData | 1<<ceph.FeatureMDSQuota | 1<<ceph.FeatureFSFileLayoutV2
