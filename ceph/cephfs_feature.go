package ceph

// CephFS client feature bits are Ceph's CEPHFS_FEATURE_* bit numbers
// (ceph/ceph/blob/v20.2.4/src/mds/cephfs_features.h). This package declares
// the bits the CephFS codec reads or writes by name. A constant names a bit;
// it is not a claim that this library declares the bit in a session. Which
// bits each session profile declares, and the decision on every other pinned
// bit, are internal to the CephFS codec.
const (
	// CephFSFeatureReplyEncoding is CEPHFS_FEATURE_REPLY_ENCODING.
	CephFSFeatureReplyEncoding = 9
	// CephFSFeatureReclaimClient is CEPHFS_FEATURE_RECLAIM_CLIENT, the
	// MDS-side feature a client checks before sending a reclaim.
	CephFSFeatureReclaimClient = 10
	// CephFSFeatureMultiReconnect is CEPHFS_FEATURE_MULTI_RECONNECT, the MDS
	// feature that selects the current MClientReconnect v5 (with the "more"
	// flag) on native clients.
	CephFSFeatureMultiReconnect = 12
	// CephFSFeatureDelegIno is CEPHFS_FEATURE_DELEG_INO: a session that
	// declares it receives openc_response_t create extras.
	CephFSFeatureDelegIno = 13
	// CephFSFeatureMetricCollect is CEPHFS_FEATURE_METRIC_COLLECT.
	CephFSFeatureMetricCollect = 14
	// CephFSFeature32BitsRetryFwd is CEPHFS_FEATURE_32BITS_RETRY_FWD.
	CephFSFeature32BitsRetryFwd = 18
	// CephFSFeatureNewSnaprealmInfo is CEPHFS_FEATURE_NEW_SNAPREALM_INFO.
	CephFSFeatureNewSnaprealmInfo = 19
	// CephFSFeatureHasOwnerUIDGID is CEPHFS_FEATURE_HAS_OWNER_UIDGID.
	CephFSFeatureHasOwnerUIDGID = 20
	// CephFSFeatureCharmap is CEPHFS_FEATURE_CHARMAP.
	CephFSFeatureCharmap = 22
)

const (
	// CephFSFeatureLuminous is CEPHFS_FEATURE_LUMINOUS.
	CephFSFeatureLuminous = 7
	// CephFSFeatureOpGetVxattr is CEPHFS_FEATURE_OP_GETVXATTR.
	CephFSFeatureOpGetVxattr = 17
	// CephFSFeatureBlockdiff is CEPHFS_FEATURE_BLOCKDIFF.
	CephFSFeatureBlockdiff = 23
)
