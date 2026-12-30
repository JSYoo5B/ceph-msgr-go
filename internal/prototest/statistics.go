package prototest

import "github.com/JSYoo5B/ceph-msgr-go/ceph"

// ObjectStatSum is s under the names Ceph's formatter gives the fields in the
// stat_sum of a PG or pool dump.
func ObjectStatSum(s ceph.ObjectStatSum) map[string]int64 {
	return map[string]int64{
		"num_bytes":                      s.NumBytes,
		"num_objects":                    s.NumObjects,
		"num_object_clones":              s.NumObjectClones,
		"num_object_copies":              s.NumObjectCopies,
		"num_objects_missing_on_primary": s.NumObjectsMissingOnPrimary,
		"num_objects_degraded":           s.NumObjectsDegraded,
		"num_objects_unfound":            s.NumObjectsUnfound,
		"num_read":                       s.NumRead,
		"num_read_kb":                    s.NumReadKB,
		"num_write":                      s.NumWrite,
		"num_write_kb":                   s.NumWriteKB,
		"num_scrub_errors":               s.NumScrubErrors,
		"num_objects_recovered":          s.NumObjectsRecovered,
		"num_bytes_recovered":            s.NumBytesRecovered,
		"num_keys_recovered":             s.NumKeysRecovered,
		"num_shallow_scrub_errors":       s.NumShallowScrubErrors,
		"num_deep_scrub_errors":          s.NumDeepScrubErrors,
		"num_objects_dirty":              s.NumObjectsDirty,
		"num_whiteouts":                  s.NumWhiteouts,
		"num_objects_omap":               s.NumObjectsOmap,
		"num_objects_hit_set_archive":    s.NumObjectsHitSetArchive,
		"num_objects_misplaced":          s.NumObjectsMisplaced,
		"num_bytes_hit_set_archive":      s.NumBytesHitSetArchive,
		"num_flush":                      s.NumFlush,
		"num_flush_kb":                   s.NumFlushKB,
		"num_evict":                      s.NumEvict,
		"num_evict_kb":                   s.NumEvictKB,
		"num_promote":                    s.NumPromote,
		"num_flush_mode_high":            int64(s.NumFlushModeHigh),
		"num_flush_mode_low":             int64(s.NumFlushModeLow),
		"num_evict_mode_some":            int64(s.NumEvictModeSome),
		"num_evict_mode_full":            int64(s.NumEvictModeFull),
		"num_objects_pinned":             s.NumObjectsPinned,
		"num_objects_missing":            s.NumObjectsMissing,
		"num_legacy_snapsets":            s.NumLegacySnapsets,
		"num_large_omap_objects":         s.NumLargeOmapObjects,
		"num_objects_manifest":           s.NumObjectsManifest,
		"num_omap_bytes":                 s.NumOmapBytes,
		"num_omap_keys":                  s.NumOmapKeys,
		"num_objects_repaired":           s.NumObjectsRepaired,
	}
}

// StoreStatfs is s under the names Ceph's formatter gives the fields in the
// store_stats of a pool dump.
func StoreStatfs(s ceph.StoreStatfs) map[string]int64 {
	return map[string]int64{
		"total": int64(s.Total), "available": int64(s.Available), "internally_reserved": int64(s.InternallyReserved),
		"allocated": s.Allocated, "data_stored": s.DataStored, "data_compressed": s.DataCompressed,
		"data_compressed_allocated": s.DataCompressedAllocated, "data_compressed_original": s.DataCompressedOriginal,
		"omap_allocated": s.OmapAllocated, "internal_metadata": s.InternalMetadata,
	}
}
