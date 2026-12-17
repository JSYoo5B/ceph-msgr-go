package ceph

// OSD operation codes are Ceph's CEPH_OSD_OP_* values
// (ceph/ceph/blob/v20.2.4/src/include/rados.h). This package declares the
// codes this library encodes; a comment on a code states the bounded subset
// the library builds. Which codes the OSD client admits, and why each other
// pinned code is not sent, is classified in internal/proto/osd beside
// SupportedOperation, which no code outside that catalog may pass.
const (
	// OSDOpSetAllocHint is the wire opcode for set alloc hint.
	OSDOpSetAllocHint uint16 = 0x2223
	// OSDOpCacheFlush is the wire opcode for cache flush.
	OSDOpCacheFlush uint16 = 0x821f
	// OSDOpCacheEvict is the wire opcode for cache evict.
	OSDOpCacheEvict uint16 = 0x8220
	// OSDOpCacheTryFlush is the wire opcode for cache try flush.
	OSDOpCacheTryFlush uint16 = 0x8221
	// OSDOpCachePin is the wire opcode for cache pin.
	OSDOpCachePin uint16 = 0x2224
	// OSDOpCacheUnpin is the wire opcode for cache unpin.
	OSDOpCacheUnpin uint16 = 0x2225
	// OSDOpChecksum is the wire opcode for checksum.
	OSDOpChecksum uint16 = 0x121f
	// OSDOpCall is the wire opcode for call.
	OSDOpCall uint16 = 0x1401
	// OSDOpCopyFrom is the wire opcode for copy from.
	OSDOpCopyFrom uint16 = 0x221a
	// OSDOpCopyFrom2 is the wire opcode for copy from2.
	OSDOpCopyFrom2 uint16 = 0x222d
	// OSDOpSetRedirect is the wire opcode for set redirect.
	OSDOpSetRedirect uint16 = 0x2227
	// OSDOpUnsetManifest is the wire opcode for unset manifest.
	OSDOpUnsetManifest uint16 = 0x222a
	// OSDOpIsdirty is the wire opcode for isdirty.
	OSDOpIsdirty uint16 = 0x121d
	// OSDOpUndirty is the wire opcode for undirty.
	OSDOpUndirty uint16 = 0x221c
	// OSDOpMapExt is the wire opcode for map ext.
	OSDOpMapExt uint16 = 0x1203
	// OSDOpPGNLS lists a placement group's objects (CEPH_OSD_OP_PGNLS).
	OSDOpPGNLS uint16 = 0x1505
	// OSDOpPGNLSFilter is PGNLS with an OSD-side filter (Objecter add_pgls_filter;
	// PrimaryLogPG::do_pg_op and get_pgls_filter).
	OSDOpPGNLSFilter uint16 = 0x1506
	// OSDOpScrubList (CEPH_OSD_OP_SCRUBLS) lists the scrub errors a PG primary
	// retained from its last scrub (librados get_inconsistent_objects/snapsets).
	OSDOpScrubList uint16 = 0x1507
	// OSDOpSetChunk is the wire opcode for set chunk.
	OSDOpSetChunk uint16 = 0x8228
	// OSDOpListSnaps is the wire opcode for list snaps.
	OSDOpListSnaps uint16 = 0x120a
	// OSDOpRollback is the wire opcode for rollback.
	OSDOpRollback uint16 = 0x220e
	// OSDOpSparseRead is the wire opcode for sparse read.
	OSDOpSparseRead uint16 = 0x1205
	// OSDOpTierPromote is the wire opcode for tier promote.
	OSDOpTierPromote uint16 = 0x2229
	// OSDOpTierFlush is the wire opcode for tier flush.
	OSDOpTierFlush uint16 = 0x822b
	// OSDOpTierEvict is the wire opcode for tier evict.
	OSDOpTierEvict uint16 = 0x822c
	// OSDOpRead is the wire opcode for read.
	OSDOpRead uint16 = 0x1201
	// OSDOpStat is the wire opcode for stat.
	OSDOpStat uint16 = 0x1202
	// OSDOpAssertVersion is the wire opcode for assert version.
	OSDOpAssertVersion uint16 = 0x1208
	// OSDOpCompareExtent is the wire opcode for compare extent.
	OSDOpCompareExtent uint16 = 0x1220
	// OSDOpOmapGetKeys is the wire opcode for omap get keys.
	OSDOpOmapGetKeys uint16 = 0x1211
	// OSDOpOmapGetValues is the wire opcode for omap get values.
	OSDOpOmapGetValues uint16 = 0x1212
	// OSDOpOmapGetHeader is the wire opcode for omap get header.
	OSDOpOmapGetHeader uint16 = 0x1213
	// OSDOpOmapGetValuesByKeys is the wire opcode for omap get values by keys.
	OSDOpOmapGetValuesByKeys uint16 = 0x1214
	// OSDOpOmapCompare is the wire opcode for omap compare.
	OSDOpOmapCompare uint16 = 0x1219
	// OSDOpOmapSetValues is the wire opcode for omap set values.
	OSDOpOmapSetValues uint16 = 0x2215
	// OSDOpOmapSetHeader is the wire opcode for omap set header.
	OSDOpOmapSetHeader uint16 = 0x2216
	// OSDOpOmapClear is the wire opcode for omap clear.
	OSDOpOmapClear uint16 = 0x2217
	// OSDOpOmapRemoveKeys is the wire opcode for omap remove keys.
	OSDOpOmapRemoveKeys uint16 = 0x2218
	// OSDOpOmapRemoveKeyRange is the wire opcode for omap remove key range.
	OSDOpOmapRemoveKeyRange uint16 = 0x222c
	// OSDOpGetXattr is the wire opcode for get xattr.
	OSDOpGetXattr uint16 = 0x1301
	// OSDOpGetXattrs is the wire opcode for get xattrs.
	OSDOpGetXattrs uint16 = 0x1302
	// OSDOpCompareXattr is the wire opcode for compare xattr.
	OSDOpCompareXattr uint16 = 0x1303
	// OSDOpSetXattr is the wire opcode for set xattr.
	OSDOpSetXattr uint16 = 0x2301
	// OSDOpRemoveXattr is the wire opcode for remove xattr.
	OSDOpRemoveXattr uint16 = 0x2304
	// OSDOpWrite is the wire opcode for write.
	OSDOpWrite uint16 = 0x2201
	// OSDOpWriteFull is the wire opcode for write full.
	OSDOpWriteFull uint16 = 0x2202
	// OSDOpWriteSame is the wire opcode for write same.
	OSDOpWriteSame uint16 = 0x2226
	// OSDOpTruncate is the wire opcode for truncate.
	OSDOpTruncate uint16 = 0x2203
	// OSDOpZero is the wire opcode for zero.
	OSDOpZero uint16 = 0x2204
	// OSDOpDelete is the wire opcode for delete.
	OSDOpDelete uint16 = 0x2205
	// OSDOpAppend is the wire opcode for append.
	OSDOpAppend uint16 = 0x2206
	// OSDOpCreate is the wire opcode for create.
	OSDOpCreate uint16 = 0x220d
	// OSDOpWatch is the wire opcode for watch.
	OSDOpWatch uint16 = 0x220f
	// OSDOpNotify is the wire opcode for notify.
	OSDOpNotify uint16 = 0x1206
	// OSDOpNotifyAck is the wire opcode for notify ack.
	OSDOpNotifyAck uint16 = 0x1207
	// OSDOpListWatchers is the wire opcode for list watchers.
	OSDOpListWatchers uint16 = 0x1209
)
