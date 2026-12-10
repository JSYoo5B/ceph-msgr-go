package osd

import (
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"reflect"

	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
)

// Validate this capability before shared-slot admission, monitor readiness or
// TID allocation. Ordinary requests retain their existing validation path.
func (o *OSDConnection) validateIgnoreCache(request OSDRequest) error {
	if !request.IgnoreCache {
		return nil
	}
	// A cache-tier operation has its own contract (validateCacheOperation),
	// and so does a manifest tier operation (validateTierOperation).
	if len(request.Operations) == 1 && osdproto.IsCacheOperation(uint16(request.Operations[0].Code)) {
		return nil
	}
	for _, op := range request.Operations {
		if osdproto.IsTierOperation(uint16(op.Code)) {
			return nil
		}
	}
	if !o.client.options.EnableOSDCachePools {
		return fmt.Errorf("%w: IgnoreCache requires EnableOSDCachePools", control.ErrUnsupportedFeatures)
	}
	if request.Resubmit != nil || request.Placement != nil && request.Placement.Erasure {
		return fmt.Errorf("%w: IgnoreCache refuses resubmission and erasure-coded placement", osdproto.ErrRequest)
	}
	input := osdproto.Request{IgnoreCache: true, ReadSnap: request.ReadSnapshot,
		SnapSeq: request.SnapContext.Sequence, Snaps: request.SnapContext.Snapshots, OrderSnap: request.OrderSnapshots, EnforceSnapContext: request.EnforceSnapContext,
		BalanceReads: request.BalanceReads, LocalizeReads: request.LocalizeReads, IgnoreRedirect: request.IgnoreRedirect,
		OrderReadsWrites: request.OrderReadsWrites, SkipRWLocks: request.SkipRWLocks, RetryAttempt: request.RetryAttempt}
	if len(request.Operations) == 1 {
		op := request.Operations[0]
		input.Operations = []osdproto.Operation{{Code: uint16(op.Code), Flags: uint32(op.Flags), TruncateSize: op.TruncateSize, TruncateSequence: op.TruncateSequence}}
	}
	if err := osdproto.ValidateIgnoreCache(input, o.features); err != nil {
		if errors.Is(err, osdproto.ErrFeatures) {
			return fmt.Errorf("%w: %w", control.ErrUnsupportedFeatures, err)
		}
		return err
	}
	return nil
}

// validateCopyFromCacheFlags refuses the cache-tier source-read flags of a
// copy unless the client opted into cache pools, before shared-slot
// admission, monitor readiness or TID allocation, like the IgnoreCache
// request flag. The copy's own validator checks every other input.
func (o *OSDConnection) validateCopyFromCacheFlags(request OSDRequest) error {
	for _, op := range request.Operations {
		if (op.CopyFrom.SourceIgnoreOverlay || op.CopyFrom.SourceIgnoreCache) && !o.client.options.EnableOSDCachePools {
			return fmt.Errorf("%w: the copy source cache flags require EnableOSDCachePools", control.ErrUnsupportedFeatures)
		}
	}
	return nil
}

// validateSetChunk applies the SET_CHUNK contract before shared-slot
// admission, monitor readiness or TID allocation. Requests without
// OSDSetChunk only refuse a Chunk input.
func (o *OSDConnection) validateSetChunk(request OSDRequest) error {
	chunk := false
	for _, op := range request.Operations {
		if op.Code != OSDSetChunk && op.Chunk != (OSDChunkInput{}) {
			return fmt.Errorf("%w: a chunk input belongs to OSDSetChunk alone", osdproto.ErrRequest)
		}
		chunk = chunk || op.Code == OSDSetChunk
	}
	if !chunk {
		return nil
	}
	if request.Resubmit != nil || request.Placement != nil && request.Placement.Erasure {
		return fmt.Errorf("%w: OSDSetChunk refuses resubmission and erasure-coded placement", osdproto.ErrRequest)
	}
	input := osdproto.Request{MTimeSeconds: request.ModificationTime.Seconds, MTimeNanoseconds: request.ModificationTime.Nanoseconds,
		Object: request.Object.Name, Locator: osdproto.Locator{Pool: request.Object.Pool, Key: request.Object.Key, Namespace: request.Object.Namespace, Hash: -1},
		ReadSnap: request.ReadSnapshot, SnapSeq: request.SnapContext.Sequence, Snaps: request.SnapContext.Snapshots,
		OrderSnap: request.OrderSnapshots, EnforceSnapContext: request.EnforceSnapContext, FullTry: request.FullTry, FullForce: request.FullForce,
		BalanceReads: request.BalanceReads, LocalizeReads: request.LocalizeReads, IgnoreRedirect: request.IgnoreRedirect,
		OrderReadsWrites: request.OrderReadsWrites, SkipRWLocks: request.SkipRWLocks, IgnoreCache: request.IgnoreCache,
		IgnoreOverlay: request.IgnoreOverlay, RetryAttempt: request.RetryAttempt}
	for _, op := range request.Operations {
		// SET_CHUNK carries only its flag and chunk input: every other field
		// must be zero, refused here rather than after slot admission.
		if op.Code == OSDSetChunk && !reflect.DeepEqual(op, OSDOperation{Code: op.Code, Flags: op.Flags, Chunk: op.Chunk}) {
			return fmt.Errorf("%w: OSDSetChunk carries only its flag and chunk input", osdproto.ErrRequest)
		}
		input.Operations = append(input.Operations, osdproto.Operation{Code: uint16(op.Code), Flags: uint32(op.Flags), SetChunk: setChunkWireInput(op)})
	}
	if err := osdproto.ValidateSetChunkRequest(input); err != nil {
		return err
	}
	// The frame bound is enforced again by the encoder.
	_, _, err := osdproto.ValidateOperations(input.Operations, ^uint32(0))
	return err
}

// validateTierOperation applies the manifest tier-operation contract before
// shared-slot admission, monitor readiness or TID allocation. Requests without
// a tier opcode are unaffected.
func (o *OSDConnection) validateTierOperation(request OSDRequest) error {
	tier := false
	for _, op := range request.Operations {
		if osdproto.IsTierOperation(uint16(op.Code)) {
			if len(request.Operations) != 1 {
				return osdproto.ErrOperation
			}
			tier = true
			break
		}
	}
	if !tier {
		return nil
	}
	if request.Resubmit != nil || request.Placement != nil && request.Placement.Erasure {
		return fmt.Errorf("%w: tier operations refuse resubmission and erasure-coded placement", osdproto.ErrRequest)
	}
	input := osdproto.Request{MTimeSeconds: request.ModificationTime.Seconds, MTimeNanoseconds: request.ModificationTime.Nanoseconds,
		ReadSnap: request.ReadSnapshot, SnapSeq: request.SnapContext.Sequence, Snaps: request.SnapContext.Snapshots,
		OrderSnap: request.OrderSnapshots, EnforceSnapContext: request.EnforceSnapContext, FullTry: request.FullTry, FullForce: request.FullForce,
		BalanceReads: request.BalanceReads, LocalizeReads: request.LocalizeReads, IgnoreRedirect: request.IgnoreRedirect,
		OrderReadsWrites: request.OrderReadsWrites, SkipRWLocks: request.SkipRWLocks, IgnoreCache: request.IgnoreCache,
		IgnoreOverlay: request.IgnoreOverlay, RetryAttempt: request.RetryAttempt}
	op := request.Operations[0]
	if !reflect.DeepEqual(op, OSDOperation{Code: op.Code}) {
		return fmt.Errorf("%w: tier operations carry no flags or input", osdproto.ErrOperation)
	}
	input.Operations = []osdproto.Operation{{Code: uint16(op.Code)}}
	if err := osdproto.ValidateTierRequest(input); err != nil {
		return err
	}
	_, _, err := osdproto.ValidateOperations(input.Operations, ^uint32(0))
	return err
}

// validateCacheOperation applies the cache-operation contract before
// shared-slot admission, monitor readiness or TID allocation. Requests without
// a cache opcode only refuse IgnoreOverlay, which a tier operation's own
// contract checks instead.
func (o *OSDConnection) validateCacheOperation(request OSDRequest) error {
	cache, tier := false, false
	for _, op := range request.Operations {
		cache = cache || osdproto.IsCacheOperation(uint16(op.Code))
		tier = tier || osdproto.IsTierOperation(uint16(op.Code))
	}
	if !cache && (!request.IgnoreOverlay || tier) {
		return nil
	}
	if cache && !o.client.options.EnableOSDCachePools {
		return fmt.Errorf("%w: cache-tier operations require EnableOSDCachePools", control.ErrUnsupportedFeatures)
	}
	if cache && (request.Resubmit != nil || request.Placement != nil && request.Placement.Erasure) {
		return fmt.Errorf("%w: cache-tier operations refuse resubmission and erasure-coded placement", osdproto.ErrRequest)
	}
	input := osdproto.Request{ReadSnap: request.ReadSnapshot, SnapSeq: request.SnapContext.Sequence, Snaps: request.SnapContext.Snapshots,
		OrderSnap: request.OrderSnapshots, EnforceSnapContext: request.EnforceSnapContext, FullTry: request.FullTry, FullForce: request.FullForce,
		BalanceReads: request.BalanceReads, LocalizeReads: request.LocalizeReads, IgnoreRedirect: request.IgnoreRedirect,
		OrderReadsWrites: request.OrderReadsWrites, SkipRWLocks: request.SkipRWLocks, IgnoreCache: request.IgnoreCache,
		IgnoreOverlay: request.IgnoreOverlay, RetryAttempt: request.RetryAttempt}
	for _, op := range request.Operations {
		// A cache operation is inputless and flagless: every other field
		// must be zero, refused here rather than after slot admission.
		if osdproto.IsCacheOperation(uint16(op.Code)) && !reflect.DeepEqual(op, OSDOperation{Code: op.Code}) {
			return fmt.Errorf("%w: cache-tier operations carry no flags or input", osdproto.ErrOperation)
		}
		input.Operations = append(input.Operations, osdproto.Operation{Code: uint16(op.Code)})
	}
	if err := osdproto.ValidateCacheRequest(input, o.features); err != nil {
		if errors.Is(err, osdproto.ErrFeatures) {
			return fmt.Errorf("%w: %w", control.ErrUnsupportedFeatures, err)
		}
		return err
	}
	return nil
}

// Only the explicit new snapshot flag takes this early preflight. Ordinary
// requests keep their existing complete validation/encoding path. Operation
// codes and CALL modes suffice to classify snapshot applicability; the full
// opcode, payload and compound validators still run before transmission.
func (o *OSDConnection) validateEnforceSnapContext(request OSDRequest) error {
	if !request.EnforceSnapContext {
		return nil
	}
	if len(request.Operations) == 0 || len(request.Operations) > osdproto.MaxOperations {
		return osdproto.ErrRequest
	}
	input := osdproto.Request{EnforceSnapContext: true, ReadSnap: request.ReadSnapshot, SnapSeq: request.SnapContext.Sequence,
		Snaps: request.SnapContext.Snapshots, OrderSnap: request.OrderSnapshots, Operations: make([]osdproto.Operation, len(request.Operations))}
	for i, op := range request.Operations {
		input.Operations[i] = osdproto.Operation{Code: uint16(op.Code), Class: osdproto.ClassInput{Mode: uint8(op.Class.Mode)}}
	}
	return osdproto.ValidateEnforceSnapContext(input, o.client.options.MaxFrameSize)
}

// The compound checksum subset is head-only; the sparse-read subset reads the
// head or a read snapshot, without a SnapContext. Both are caller-targeted at
// a replicated primary. This projection adds no policy to other vectors.
func (o *OSDConnection) validateChecksumCompound(request OSDRequest) error {
	if len(request.Operations) < 2 {
		return nil
	}
	checksum, sparse := false, false
	for _, op := range request.Operations {
		checksum = checksum || op.Code == OSDChecksum
		sparse = sparse || op.Code == OSDSparseRead
	}
	if !checksum && !sparse {
		return nil
	}
	if len(request.Operations) > osdproto.MaxOperations {
		return osdproto.ErrRequest
	}
	if request.Resubmit != nil || request.Placement != nil && request.Placement.Erasure {
		return osdproto.ErrRequest
	}
	input := osdproto.Request{ReadSnap: request.ReadSnapshot, SnapSeq: request.SnapContext.Sequence, Snaps: request.SnapContext.Snapshots,
		OrderSnap: request.OrderSnapshots, EnforceSnapContext: request.EnforceSnapContext,
		BalanceReads: request.BalanceReads, LocalizeReads: request.LocalizeReads, RetryAttempt: request.RetryAttempt,
		Operations: make([]osdproto.Operation, len(request.Operations))}
	for i, op := range request.Operations {
		input.Operations[i] = osdproto.Operation{Code: uint16(op.Code), Flags: uint32(op.Flags), TruncateSize: op.TruncateSize, TruncateSequence: op.TruncateSequence}
	}
	if err := osdproto.ValidateChecksumCompoundRequest(input); err != nil {
		return err
	}
	return osdproto.ValidateSparseReadCompoundRequest(input)
}

// validateErasureReexecution refuses, for an erasure-coded placement, a
// vector whose extent read the primary completes asynchronously beside an
// operation with output: the pinned EC primary runs the vector again after
// the read and can return that output once per run (osdproto.ErasureReexecutedVector).
func (o *OSDConnection) validateErasureReexecution(request OSDRequest) error {
	if request.Placement == nil || !request.Placement.Erasure || len(request.Operations) < 2 {
		return nil
	}
	if len(request.Operations) > osdproto.MaxOperations {
		return osdproto.ErrRequest
	}
	ops := make([]osdproto.Operation, len(request.Operations))
	for i, op := range request.Operations {
		ops[i] = osdproto.Operation{Code: uint16(op.Code)}
	}
	if osdproto.ErasureReexecutedVector(ops) {
		return fmt.Errorf("%w: an erasure-coded primary can repeat the output of an operation beside an extent read", ErrUnsupportedOSDOperation)
	}
	return nil
}

// osdOmapEntryBound applies osdproto.OmapEntryBound to the OMAP maps of ops.
func osdOmapEntryBound(ops []OSDOperation, limit uint32) error {
	return osdproto.OmapEntryBound(len(ops), func(i int) (int, int) { return len(ops[i].Omap.Entries), len(ops[i].Omap.Assertions) }, limit)
}
