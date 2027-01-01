package osd

import (
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
)

type variant uint16

const (
	fieldOmap variant = 1 << iota
	fieldXattr
	fieldClass
	fieldAllocHint
	fieldChecksum
	fieldWatch
	fieldSparseRead
	fieldMapExt
	fieldListWatchers
	fieldListSnaps
	fieldCopyFrom
	fieldSetChunk
	fieldVersion
	fieldSnap
	fieldCopyGet
)

type operationRule struct {
	owns       variant
	standalone bool
	flags      uint32
	mode       uint64
}

var operationRules = map[uint16]operationRule{
	OpCopyGet:               {fieldCopyGet, false, OpFadviseMask, FlagRead},
	ceph.OSDOpRead:          {0, false, OpFailOK | OpFadviseMask, FlagRead},
	ceph.OSDOpStat:          {0, false, OpFailOK, FlagRead},
	ceph.OSDOpWrite:         {0, false, OpFailOK | OpFadviseMask, FlagWrite},
	ceph.OSDOpWriteFull:     {0, false, OpFailOK | OpFadviseMask, FlagWrite},
	ceph.OSDOpWriteSame:     {0, false, OpFailOK | OpFadviseMask, FlagWrite},
	ceph.OSDOpCopyFrom:      {fieldCopyFrom, false, OpFadviseMask, FlagWrite},
	ceph.OSDOpCopyFrom2:     {fieldCopyFrom, false, 0, FlagWrite},
	ceph.OSDOpSetRedirect:   {fieldCopyFrom, true, 0, FlagWrite},
	ceph.OSDOpUnsetManifest: {0, true, 0, FlagWrite},
	// ISDIRTY reads the committed dirty flag as one reply byte. UNDIRTY
	// clears it on commit. Neither takes input or shares a vector. The
	// OSD applies dirty state after executing the vector (Ceph v20.2.4
	// src/osd/PrimaryLogPG.cc do_osd_ops and make_writeable).
	ceph.OSDOpIsdirty:             {0, true, 0, FlagRead},
	ceph.OSDOpUndirty:             {0, true, 0, FlagWrite},
	ceph.OSDOpAppend:              {0, false, OpFailOK | OpFadviseMask, FlagWrite},
	ceph.OSDOpTruncate:            {0, false, OpFailOK, FlagWrite},
	ceph.OSDOpZero:                {0, false, OpFailOK, FlagWrite},
	ceph.OSDOpCreate:              {0, false, OpExclusive | OpFailOK, FlagWrite},
	ceph.OSDOpDelete:              {0, false, OpFailOK, FlagWrite},
	ceph.OSDOpAssertVersion:       {fieldVersion, false, OpFailOK, FlagRead},
	ceph.OSDOpCompareExtent:       {0, false, OpFailOK | OpFadviseMask, FlagRead},
	ceph.OSDOpGetXattr:            {fieldXattr, false, OpFailOK, FlagRead},
	ceph.OSDOpGetXattrs:           {fieldXattr, false, OpFailOK, FlagRead},
	ceph.OSDOpCompareXattr:        {fieldXattr, false, OpFailOK, FlagRead},
	ceph.OSDOpSetXattr:            {fieldXattr, false, OpFailOK, FlagWrite},
	ceph.OSDOpRemoveXattr:         {fieldXattr, false, OpFailOK, FlagWrite},
	ceph.OSDOpOmapGetKeys:         {fieldOmap, false, OpFailOK, FlagRead},
	ceph.OSDOpOmapGetValues:       {fieldOmap, false, OpFailOK, FlagRead},
	ceph.OSDOpOmapGetHeader:       {fieldOmap, false, OpFailOK, FlagRead},
	ceph.OSDOpOmapGetValuesByKeys: {fieldOmap, false, OpFailOK, FlagRead},
	ceph.OSDOpOmapCompare:         {fieldOmap, false, OpFailOK, FlagRead},
	ceph.OSDOpOmapSetValues:       {fieldOmap, false, OpFailOK, FlagWrite},
	ceph.OSDOpOmapSetHeader:       {fieldOmap, false, OpFailOK, FlagWrite},
	ceph.OSDOpOmapClear:           {fieldOmap, false, OpFailOK, FlagWrite},
	ceph.OSDOpOmapRemoveKeys:      {fieldOmap, false, OpFailOK, FlagWrite},
	ceph.OSDOpOmapRemoveKeyRange:  {fieldOmap, false, OpFailOK, FlagWrite},
	ceph.OSDOpCall:                {fieldClass, false, OpFailOK, 0},
	ceph.OSDOpSetAllocHint:        {fieldAllocHint, false, OpFailOK, FlagWrite},
	ceph.OSDOpRollback:            {fieldSnap, true, 0, FlagWrite},
	ceph.OSDOpListSnaps:           {fieldListSnaps, true, 0, FlagRead},
	ceph.OSDOpListWatchers:        {fieldListWatchers, true, 0, FlagRead},
	ceph.OSDOpMapExt:              {fieldMapExt, true, 0, FlagRead},
	ceph.OSDOpChecksum:            {fieldChecksum, false, OpFadviseMask, FlagRead},
	ceph.OSDOpSparseRead:          {fieldSparseRead, false, OpFadviseMask, FlagRead},
	ceph.OSDOpPGNLS:               {0, true, 0, FlagRead},
	ceph.OSDOpPGNLSFilter:         {0, true, 0, FlagRead},
	ceph.OSDOpScrubList:           {0, true, 0, FlagRead},
	ceph.OSDOpWatch:               {fieldWatch, true, 0, FlagWrite},
	ceph.OSDOpNotify:              {fieldWatch, true, 0, FlagRead},
	ceph.OSDOpNotifyAck:           {fieldWatch, true, 0, FlagRead},
	ceph.OSDOpCacheFlush:          {0, true, 0, FlagRead},
	ceph.OSDOpCacheEvict:          {0, true, 0, FlagRead},
	ceph.OSDOpCacheTryFlush:       {0, true, 0, FlagRead},
	ceph.OSDOpCachePin:            {0, true, 0, FlagWrite},
	ceph.OSDOpCacheUnpin:          {0, true, 0, FlagWrite},
	ceph.OSDOpSetChunk:            {fieldSetChunk, true, OpWithReference, FlagRead},
	ceph.OSDOpTierPromote:         {0, true, 0, FlagWrite},
	ceph.OSDOpTierFlush:           {0, true, 0, FlagRead},
	ceph.OSDOpTierEvict:           {0, true, 0, FlagRead},
}

// CALL selects its mode from the method declaration.
func (r operationRule) requestMode(op *Operation) uint64 {
	if op.Code == ceph.OSDOpCall {
		if op.Class.Mode == ClassWrite {
			return FlagWrite
		}
		return FlagRead
	}
	return r.mode
}
func (op *Operation) fields() variant {
	var used variant
	if !omapInputEmpty(op.Omap) {
		used |= fieldOmap
	}
	if op.Xattr != (XattrInput{}) {
		used |= fieldXattr
	}
	if op.Class != (ClassInput{}) {
		used |= fieldClass
	}
	if op.AllocHint != (AllocHintInput{}) {
		used |= fieldAllocHint
	}
	if op.Checksum != (cephosd.ChecksumInput{}) {
		used |= fieldChecksum
	}
	if op.Watch != (cephosd.WatchInput{}) {
		used |= fieldWatch
	}
	if op.SparseRead != (SparseReadInput{}) {
		used |= fieldSparseRead
	}
	if op.MapExt != (MapExtInput{}) {
		used |= fieldMapExt
	}
	if op.ListWatchers != (ListWatchersInput{}) {
		used |= fieldListWatchers
	}
	if op.ListSnaps != (ListSnapsInput{}) {
		used |= fieldListSnaps
	}
	if op.CopyGet != (cephosd.CopyGet{}) {
		used |= fieldCopyGet
	}
	if op.CopyFrom != (CopyFromInput{}) {
		used |= fieldCopyFrom
	}
	if op.SetChunk != (SetChunkInput{}) {
		used |= fieldSetChunk
	}
	if op.Version != 0 {
		used |= fieldVersion
	}
	if op.Snap != 0 {
		used |= fieldSnap
	}
	return used
}
