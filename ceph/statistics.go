package ceph

// ObjectStatSum is object_stat_sum_t version 20, in its field order. PG and
// pool statistics carry it. The values are as encoded: KB fields count KiB and
// nothing is scaled, summed or clamped.
type ObjectStatSum struct {
	NumBytes, NumObjects, NumObjectClones, NumObjectCopies                        int64
	NumObjectsMissingOnPrimary, NumObjectsDegraded, NumObjectsUnfound             int64
	NumRead, NumReadKB, NumWrite, NumWriteKB, NumScrubErrors                      int64
	NumObjectsRecovered, NumBytesRecovered, NumKeysRecovered                      int64
	NumShallowScrubErrors, NumDeepScrubErrors, NumObjectsDirty, NumWhiteouts      int64
	NumObjectsOmap, NumObjectsHitSetArchive, NumObjectsMisplaced                  int64
	NumBytesHitSetArchive, NumFlush, NumFlushKB, NumEvict, NumEvictKB, NumPromote int64
	NumFlushModeHigh, NumFlushModeLow, NumEvictModeSome, NumEvictModeFull         int32
	NumObjectsPinned, NumObjectsMissing, NumLegacySnapsets, NumLargeOmapObjects   int64
	NumObjectsManifest, NumOmapBytes, NumOmapKeys, NumObjectsRepaired             int64
}

// StoreStatfs is store_statfs_t, in bytes as encoded. An OSD reports one for
// its store and one for each pool, and pool statistics carry their sum.
type StoreStatfs struct {
	Total, Available, InternallyReserved uint64
	Allocated, DataStored                int64
	DataCompressed                       int64
	DataCompressedAllocated              int64
	DataCompressedOriginal               int64
	OmapAllocated, InternalMetadata      int64
}
