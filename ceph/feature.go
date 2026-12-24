package ceph

// Feature bits are the bit numbers of Ceph's messenger feature mask
// (ceph/ceph/blob/v20.2.4/src/include/ceph_features.h): plus SERVER_UMBRELLA from
// ceph/ceph/blob/v21.2.2/src/include/ceph_features.h. One constant per
// active DEFINE_CEPH_FEATURE name, so names that share a bit share a value.
// Retired names are not declared.
//
// An incarnation states which marker bits a peer must also set for the bit
// to carry this meaning: incarnation 1 has no marker, incarnation 2 also
// needs bit 57 (FeatureServerJewel) and incarnation 3 also needs bits 57 and
// 28 (FeatureServerMimic).
//
// A constant here names a bit. It is not a claim that this library
// advertises or requires the bit: the masks each session advertises and
// requires, and what advertising a bit obliges, are internal policy.
const (
	// FeatureUID is CEPH_FEATURE_UID: bit 0, incarnation 1.
	FeatureUID = 0
	// FeatureNoSrcAddr is CEPH_FEATURE_NOSRCADDR: bit 1, incarnation 1.
	FeatureNoSrcAddr = 1
	// FeatureServerNautilus is CEPH_FEATURE_SERVER_NAUTILUS: bit 2, incarnation 3.
	FeatureServerNautilus = 2
	// FeatureFlock is CEPH_FEATURE_FLOCK: bit 3, incarnation 1.
	FeatureFlock = 3
	// FeatureSubscribe2 is CEPH_FEATURE_SUBSCRIBE2: bit 4, incarnation 1.
	FeatureSubscribe2 = 4
	// FeatureMonNames is CEPH_FEATURE_MONNAMES: bit 5, incarnation 1.
	FeatureMonNames = 5
	// FeatureReconnectSeq is CEPH_FEATURE_RECONNECT_SEQ: bit 6, incarnation 1.
	FeatureReconnectSeq = 6
	// FeatureDirLayoutHash is CEPH_FEATURE_DIRLAYOUTHASH: bit 7, incarnation 1.
	FeatureDirLayoutHash = 7
	// FeatureObjectLocator is CEPH_FEATURE_OBJECTLOCATOR: bit 8, incarnation 1.
	FeatureObjectLocator = 8
	// FeaturePGID64 is CEPH_FEATURE_PGID64: bit 9, incarnation 1.
	FeaturePGID64 = 9
	// FeatureIncSubOSDMap is CEPH_FEATURE_INCSUBOSDMAP: bit 10, incarnation 1.
	FeatureIncSubOSDMap = 10
	// FeaturePGPool3 is CEPH_FEATURE_PGPOOL3: bit 11, incarnation 1.
	FeaturePGPool3 = 11
	// FeatureOSDReplyMux is CEPH_FEATURE_OSDREPLYMUX: bit 12, incarnation 1.
	FeatureOSDReplyMux = 12
	// FeatureOSDEnc is CEPH_FEATURE_OSDENC: bit 13, incarnation 1.
	FeatureOSDEnc = 13
	// FeatureServerKraken is CEPH_FEATURE_SERVER_KRAKEN: bit 14, incarnation 2.
	FeatureServerKraken = 14
	// FeatureMonEnc is CEPH_FEATURE_MONENC: bit 15, incarnation 1.
	FeatureMonEnc = 15
	// FeatureServerOctopus is CEPH_FEATURE_SERVER_OCTOPUS: bit 16, incarnation 3.
	FeatureServerOctopus = 16
	// FeatureOSDRepOpMLCOD is CEPH_FEATURE_OSD_REPOP_MLCOD: bit 16, incarnation 3.
	FeatureOSDRepOpMLCOD = 16
	// FeatureOSPerfStatNS is CEPH_FEATURE_OS_PERF_STAT_NS: bit 17, incarnation 3.
	FeatureOSPerfStatNS = 17
	// FeatureCrushTunables is CEPH_FEATURE_CRUSH_TUNABLES: bit 18, incarnation 1.
	FeatureCrushTunables = 18
	// FeatureOSDPGLogHardLimit is CEPH_FEATURE_OSD_PGLOG_HARDLIMIT: bit 19, incarnation 2.
	FeatureOSDPGLogHardLimit = 19
	// FeatureServerPacific is CEPH_FEATURE_SERVER_PACIFIC: bit 20, incarnation 3.
	FeatureServerPacific = 20
	// FeatureServerLuminous is CEPH_FEATURE_SERVER_LUMINOUS: bit 21, incarnation 2.
	FeatureServerLuminous = 21
	// FeatureResendOnSplit is CEPH_FEATURE_RESEND_ON_SPLIT: bit 21, incarnation 2.
	FeatureResendOnSplit = 21
	// FeatureRadosBackoff is CEPH_FEATURE_RADOS_BACKOFF: bit 21, incarnation 2.
	FeatureRadosBackoff = 21
	// FeatureOSDMapPGUpmap is CEPH_FEATURE_OSDMAP_PG_UPMAP: bit 21, incarnation 2.
	FeatureOSDMapPGUpmap = 21
	// FeatureCrushChooseArgs is CEPH_FEATURE_CRUSH_CHOOSE_ARGS: bit 21, incarnation 2.
	FeatureCrushChooseArgs = 21
	// FeatureOSDFixedCollectionList is CEPH_FEATURE_OSD_FIXED_COLLECTION_LIST: bit 22, incarnation 2.
	FeatureOSDFixedCollectionList = 22
	// FeatureMsgAuth is CEPH_FEATURE_MSG_AUTH: bit 23, incarnation 1.
	FeatureMsgAuth = 23
	// FeatureRecoveryReservation2 is CEPH_FEATURE_RECOVERY_RESERVATION_2: bit 24, incarnation 2.
	FeatureRecoveryReservation2 = 24
	// FeatureCrushTunables2 is CEPH_FEATURE_CRUSH_TUNABLES2: bit 25, incarnation 1.
	FeatureCrushTunables2 = 25
	// FeatureCreatePoolID is CEPH_FEATURE_CREATEPOOLID: bit 26, incarnation 1.
	FeatureCreatePoolID = 26
	// FeatureReplyCreateInode is CEPH_FEATURE_REPLY_CREATE_INODE: bit 27, incarnation 1.
	FeatureReplyCreateInode = 27
	// FeatureServerMimic is CEPH_FEATURE_SERVER_MIMIC: bit 28, incarnation 2.
	FeatureServerMimic = 28
	// FeatureMDSEnc is CEPH_FEATURE_MDSENC: bit 29, incarnation 1.
	FeatureMDSEnc = 29
	// FeatureOSDHashPSPool is CEPH_FEATURE_OSDHASHPSPOOL: bit 30, incarnation 1.
	FeatureOSDHashPSPool = 30
	// FeatureServerReef is CEPH_FEATURE_SERVER_REEF: bit 31, incarnation 3.
	FeatureServerReef = 31
	// FeatureStretchMode is CEPH_FEATURE_STRETCH_MODE: bit 32, incarnation 3.
	FeatureStretchMode = 32
	// FeatureServerQuincy is CEPH_FEATURE_SERVER_QUINCY: bit 33, incarnation 3.
	FeatureServerQuincy = 33
	// FeatureRangeBlocklist is CEPH_FEATURE_RANGE_BLOCKLIST: bit 34, incarnation 3.
	FeatureRangeBlocklist = 34
	// FeatureOSDCachePool is CEPH_FEATURE_OSD_CACHEPOOL: bit 35, incarnation 1.
	FeatureOSDCachePool = 35
	// FeatureCrushV2 is CEPH_FEATURE_CRUSH_V2: bit 36, incarnation 1.
	FeatureCrushV2 = 36
	// FeatureExportPeer is CEPH_FEATURE_EXPORT_PEER: bit 37, incarnation 1.
	FeatureExportPeer = 37
	// FeatureCrushMSR is CEPH_FEATURE_CRUSH_MSR: bit 38, incarnation 2.
	FeatureCrushMSR = 38
	// FeatureOSDMapEnc is CEPH_FEATURE_OSDMAP_ENC: bit 39, incarnation 1.
	FeatureOSDMapEnc = 39
	// FeatureMDSInlineData is CEPH_FEATURE_MDS_INLINE_DATA: bit 40, incarnation 1.
	FeatureMDSInlineData = 40
	// FeatureCrushTunables3 is CEPH_FEATURE_CRUSH_TUNABLES3: bit 41, incarnation 1.
	FeatureCrushTunables3 = 41
	// FeatureOSDPrimaryAffinity is CEPH_FEATURE_OSD_PRIMARY_AFFINITY: bit 41, incarnation 1.
	FeatureOSDPrimaryAffinity = 41
	// FeatureMsgrKeepalive2 is CEPH_FEATURE_MSGR_KEEPALIVE2: bit 42, incarnation 1.
	FeatureMsgrKeepalive2 = 42
	// FeatureOSDPoolResend is CEPH_FEATURE_OSD_POOLRESEND: bit 43, incarnation 1.
	FeatureOSDPoolResend = 43
	// FeatureNVMeofHA is CEPH_FEATURE_NVMEOFHA: bit 44, incarnation 2.
	FeatureNVMeofHA = 44
	// FeatureNVMeofHAMap is CEPH_FEATURE_NVMEOFHAMAP: bit 45, incarnation 2.
	FeatureNVMeofHAMap = 45
	// FeatureOSDFadviseFlags is CEPH_FEATURE_OSD_FADVISE_FLAGS: bit 46, incarnation 1.
	FeatureOSDFadviseFlags = 46
	// FeatureMDSQuota is CEPH_FEATURE_MDS_QUOTA: bit 47, incarnation 1.
	FeatureMDSQuota = 47
	// FeatureCrushV4 is CEPH_FEATURE_CRUSH_V4: bit 48, incarnation 1.
	FeatureCrushV4 = 48
	// FeatureServerSquid is CEPH_FEATURE_SERVER_SQUID: bit 49, incarnation 2.
	FeatureServerSquid = 49
	// FeatureServerTentacle is CEPH_FEATURE_SERVER_TENTACLE: bit 50, incarnation 2.
	FeatureServerTentacle = 50
	// FeatureServerUmbrella is CEPH_FEATURE_SERVER_UMBRELLA: bit 52, incarnation 2.
	FeatureServerUmbrella = 52
	// FeatureNewOSDOpEncoding is CEPH_FEATURE_NEW_OSDOP_ENCODING: bit 56, incarnation 1.
	FeatureNewOSDOpEncoding = 56
	// FeatureMonStatefulSub is CEPH_FEATURE_MON_STATEFUL_SUB: bit 57, incarnation 1.
	FeatureMonStatefulSub = 57
	// FeatureServerJewel is CEPH_FEATURE_SERVER_JEWEL: bit 57, incarnation 1.
	FeatureServerJewel = 57
	// FeatureCrushTunables5 is CEPH_FEATURE_CRUSH_TUNABLES5: bit 58, incarnation 1.
	FeatureCrushTunables5 = 58
	// FeatureNewOSDOpReplyEncoding is CEPH_FEATURE_NEW_OSDOPREPLY_ENCODING: bit 58, incarnation 1.
	FeatureNewOSDOpReplyEncoding = 58
	// FeatureFSFileLayoutV2 is CEPH_FEATURE_FS_FILE_LAYOUT_V2: bit 58, incarnation 1.
	FeatureFSFileLayoutV2 = 58
	// FeatureFSBTime is CEPH_FEATURE_FS_BTIME: bit 59, incarnation 1.
	FeatureFSBTime = 59
	// FeatureFSChangeAttr is CEPH_FEATURE_FS_CHANGE_ATTR: bit 59, incarnation 1.
	FeatureFSChangeAttr = 59
	// FeatureMsgAddr2 is CEPH_FEATURE_MSG_ADDR2: bit 59, incarnation 1.
	FeatureMsgAddr2 = 59
	// FeatureOSDRecoveryDeletes is CEPH_FEATURE_OSD_RECOVERY_DELETES: bit 60, incarnation 1.
	FeatureOSDRecoveryDeletes = 60
	// FeatureCephXV2 is CEPH_FEATURE_CEPHX_V2: bit 61, incarnation 1.
	FeatureCephXV2 = 61
	// FeatureReserved is CEPH_FEATURE_RESERVED: bit 62, incarnation 1.
	FeatureReserved = 62
)
