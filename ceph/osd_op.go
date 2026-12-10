package ceph

// OSD operation codes are Ceph's CEPH_OSD_OP_* values
// (ceph/ceph/blob/v20.2.4/src/include/rados.h). This package declares the
// codes this library encodes; a comment on a code states the bounded subset
// the library builds. Which codes the OSD client admits, and why each other
// pinned code is not sent, is classified in internal/proto/osd beside
// SupportedOperation, which no code outside that catalog may pass.
const (
	OSDOpSetAllocHint  uint16 = 0x2223
	OSDOpCacheFlush    uint16 = 0x821f
	OSDOpCacheEvict    uint16 = 0x8220
	OSDOpCacheTryFlush uint16 = 0x8221
	OSDOpCachePin      uint16 = 0x2224
	OSDOpCacheUnpin    uint16 = 0x2225
	OSDOpChecksum      uint16 = 0x121f
	OSDOpCall          uint16 = 0x1401
	OSDOpCopyFrom      uint16 = 0x221a
	OSDOpCopyFrom2     uint16 = 0x222d
	OSDOpSetRedirect   uint16 = 0x2227
	OSDOpUnsetManifest uint16 = 0x222a
	OSDOpIsdirty       uint16 = 0x121d
	OSDOpUndirty       uint16 = 0x221c
	OSDOpMapExt        uint16 = 0x1203
	// OSDOpPGNLS lists a placement group's objects (CEPH_OSD_OP_PGNLS).
	OSDOpPGNLS uint16 = 0x1505
	// OSDOpPGNLSFilter is PGNLS with an OSD-side filter (Objecter add_pgls_filter;
	// PrimaryLogPG::do_pg_op and get_pgls_filter).
	OSDOpPGNLSFilter uint16 = 0x1506
	// OSDOpScrubList (CEPH_OSD_OP_SCRUBLS) lists the scrub errors a PG primary
	// retained from its last scrub (librados get_inconsistent_objects/snapsets).
	OSDOpScrubList           uint16 = 0x1507
	OSDOpSetChunk            uint16 = 0x8228
	OSDOpListSnaps           uint16 = 0x120a
	OSDOpRollback            uint16 = 0x220e
	OSDOpSparseRead          uint16 = 0x1205
	OSDOpTierPromote         uint16 = 0x2229
	OSDOpTierFlush           uint16 = 0x822b
	OSDOpTierEvict           uint16 = 0x822c
	OSDOpRead                uint16 = 0x1201
	OSDOpStat                uint16 = 0x1202
	OSDOpAssertVersion       uint16 = 0x1208
	OSDOpCompareExtent       uint16 = 0x1220
	OSDOpOmapGetKeys         uint16 = 0x1211
	OSDOpOmapGetValues       uint16 = 0x1212
	OSDOpOmapGetHeader       uint16 = 0x1213
	OSDOpOmapGetValuesByKeys uint16 = 0x1214
	OSDOpOmapCompare         uint16 = 0x1219
	OSDOpOmapSetValues       uint16 = 0x2215
	OSDOpOmapSetHeader       uint16 = 0x2216
	OSDOpOmapClear           uint16 = 0x2217
	OSDOpOmapRemoveKeys      uint16 = 0x2218
	OSDOpOmapRemoveKeyRange  uint16 = 0x222c
	OSDOpGetXattr            uint16 = 0x1301
	OSDOpGetXattrs           uint16 = 0x1302
	OSDOpCompareXattr        uint16 = 0x1303
	OSDOpSetXattr            uint16 = 0x2301
	OSDOpRemoveXattr         uint16 = 0x2304
	OSDOpWrite               uint16 = 0x2201
	OSDOpWriteFull           uint16 = 0x2202
	OSDOpWriteSame           uint16 = 0x2226
	OSDOpTruncate            uint16 = 0x2203
	OSDOpZero                uint16 = 0x2204
	OSDOpDelete              uint16 = 0x2205
	OSDOpAppend              uint16 = 0x2206
	OSDOpCreate              uint16 = 0x220d
	OSDOpWatch               uint16 = 0x220f
	OSDOpNotify              uint16 = 0x1206
	OSDOpNotifyAck           uint16 = 0x1207
	OSDOpListWatchers        uint16 = 0x1209
)
