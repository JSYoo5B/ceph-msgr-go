package policy

import "github.com/JSYoo5B/ceph-msgr-go/messenger"

// Features is the base mask of every session: the transport and map
// encodings used by MON/MGR sessions. Do not substitute CEPH_FEATURES_ALL:
// that also promises unsupported OSD message codecs.
const Features uint64 = 1<<1 | 1<<2 | 1<<4 | 1<<5 | 1<<15 | 1<<23 | 1<<28 | 1<<42 | 1<<57 | 1<<59 | 1<<61

// Ceph MON admission requires these CRUSH-generation bits from every CLIENT,
// even clients that only issue commands. These bits satisfy MON admission
// only; they do not imply OSDMap subscriptions or CRUSH placement support.
// CRUSH_V2 (36) is required as soon as any rule uses indep or SET_*_TRIES
// steps, as every erasure-code rule does (OSDMap::get_features,
// CrushWrapper::is_v2_rule); see crushV2AdmissionFeature.
const monAdmissionFeatures uint64 = 1<<18 | 1<<25 | 1<<41 | 1<<48 | 1<<58 | crushV2AdmissionFeature

// crushV2AdmissionFeature is include/ceph_features.h CRUSH_V2. By explicit
// user policy (2026-10-17) it is the one CRUSH bit also advertised on OSD
// connections: MONs and OSDs refuse every client lacking it once the OSDMap
// holds an erasure-code rule, even for replicated-pool I/O. It is admission
// only; this client computes no CRUSH placement of any rule version.
const crushV2AdmissionFeature uint64 = 1 << 36

func featuresForRole(role uint8) uint64 {
	if role == 1 {
		// PGID64 is implemented by our 64-bit pool/PG wire codecs. MON map
		// acquisition negotiates that same format while delivering inner maps
		// as opaque bytes; it does not enable placement or map application.
		return Features | monAdmissionFeatures | 1<<9
	}
	if role == 4 {
		// Implemented OSD object-locator and PGID64 encodings. In particular,
		// omit CRUSH, upmap, resend-on-split and new OSD reply encoding bits,
		// except the CRUSH_V2 admission bit erasure-code rules require.
		return Features | 1<<8 | 1<<9 | crushV2AdmissionFeature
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
const replicatedPGV8Features uint64 = 1<<8 | 1<<9 | 1<<21 | 1<<30 | 1<<56 | 1<<57

// Bit 58/incarnation 1 also names CRUSH_TUNABLES5 and FS_FILE_LAYOUT_V2.
// On this OSD-only profile it selects the audited reply wire encoding; it does
// not extend MON's CRUSH admission exception or enable filesystem operations.
const replicatedPGReplyV8Features uint64 = replicatedPGV8Features | 1<<58

// Pinned MOSDOp.h:398-427 and common/tracer.h !HAVE_JAEGER implement the
// untraced v9 envelope. The full SERVER_SQUID mask is incarnation 2 (49|57).
// CRUSH_MSR is a distinct feature (38|57) and is not enabled here.
const replicatedPGRequestV9Features uint64 = replicatedPGReplyV8Features | 1<<49 | 1<<57

func handshakeFeatures(role uint8, auth messenger.Authenticator) (supported, required uint64) {
	supported, required = featuresForRole(role), messenger.RequiredFeatures
	if role == 1 {
		if profile, ok := auth.(interface{ osdCachePoolsMON() bool }); ok && profile.osdCachePoolsMON() {
			supported |= 1 << 35
			required |= 1 << 35
		}
		if profile, ok := auth.(interface{ mdsMapsMON() bool }); ok && profile.mdsMapsMON() {
			// MMDSMap current encoding requires MDSENC (bit 29).
			supported |= 1 << 29
			required |= 1 << 29
		}
		if profile, ok := auth.(interface{ replicatedPGV8MON() bool }); ok && profile.replicatedPGV8MON() {
			// include/ceph_features.h OSDHASHPSPOOL, bit 30/incarnation 1.
			// MON admission precedes choosing an OSD target, so only this
			// fixed opt-in pool capability is declared on the MON session.
			supported |= 1 << 30
			required |= 1 << 30
		}
	}
	if role == 4 {
		if profile, ok := auth.(interface{ osdCachePools() bool }); ok && profile.osdCachePools() {
			supported |= 1 << 35
			required |= 1 << 35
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
const CephFSFeatures uint64 = Features | 1<<3 | 1<<7 | 1<<26 | 1<<27 | 1<<37 | 1<<40 | 1<<47 | 1<<58
