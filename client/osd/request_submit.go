package osd

import (
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
)

func setChunkWireInput(op OSDOperation) osdproto.SetChunkInput {
	c := op.Chunk
	if c == (OSDChunkInput{}) {
		return osdproto.SetChunkInput{}
	}
	return osdproto.SetChunkInput{SourceOffset: c.SourceOffset, SourceLength: c.SourceLength, TargetObject: c.TargetName, TargetOffset: c.TargetOffset,
		Target: osdproto.Locator{Pool: c.TargetPool, Key: c.TargetKey, Namespace: c.TargetNamespace, Hash: -1}}
}

// Watch operations reserve event ownership before transmission. This private
// path prevents raw callers from reusing a live stream's cookie on another object.
func (o *OSDConnection) request(ctx context.Context, request OSDRequest, owner *OSDWatchStream) (OSDReply, error) {
	var result OSDReply
	c := o.client
	if err := ctx.Err(); err != nil {
		return result, err
	}
	if c.core.Ctx.Err() != nil || o.ctx.Err() != nil {
		return result, messenger.ErrClosed
	}
	if err := o.validatePlacement(request); err != nil {
		return result, err
	}
	if err := o.validateChecksumCompound(request); err != nil {
		return result, err
	}
	if err := o.validateErasureReexecution(request); err != nil {
		return result, err
	}
	if err := o.validateSetChunk(request); err != nil {
		return result, err
	}
	if err := o.validateIgnoreCache(request); err != nil {
		return result, err
	}
	if err := o.validateCacheOperation(request); err != nil {
		return result, err
	}
	if err := o.validateCopyFromCacheFlags(request); err != nil {
		return result, err
	}
	if err := o.validateTierOperation(request); err != nil {
		return result, err
	}
	if err := o.validateEnforceSnapContext(request); err != nil {
		return result, err
	}
	request.Placement = cloneOSDPlacement(request.Placement)
	if len(request.Operations) == 0 || len(request.Operations) > osdproto.MaxOperations {
		return result, osdproto.ErrRequest
	}
	for _, op := range request.Operations {
		if osdproto.IsWatchOperation(uint16(op.Code)) {
			if owner == nil || owner.connection != o || owner.cookie != op.Watch.Cookie || owner.request.Object != request.Object || owner.request.ClientIncarnation != request.ClientIncarnation {
				return result, ErrUnsupportedOSDOperation
			}
		} else if owner != nil {
			return result, ErrUnsupportedOSDOperation
		}
	}
	select {
	case c.core.Calls <- struct{}{}:
		defer func() { <-c.core.Calls }()
	case <-ctx.Done():
		return result, ctx.Err()
	case <-o.ctx.Done():
		return result, messenger.ErrClosed
	}
	operation, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(o.ctx, cancel)
	defer func() { stop(); cancel() }()
	if err := operation.Err(); err != nil {
		return result, o.operationError(err)
	}
	if _, err := c.core.Monitor(operation); err != nil {
		return result, o.operationError(err)
	}
	c.core.Mu.Lock()
	s, closed, globalID := o.session, c.core.Closed || o.closed, c.core.Auth.GlobalID
	c.core.Mu.Unlock()
	if closed {
		return result, messenger.ErrClosed
	}
	if globalID != o.globalID {
		return result, errors.New("ceph: OSD connection belongs to an earlier client identity")
	}
	var fixedTID uint64
	if request.Resubmit != nil || request.RetryAttempt != 0 {
		prior := request.Resubmit
		if prior == nil || owner != nil || request.RetryAttempt < 1 || request.RetryAttempt > OSDMaxRetryAttempt ||
			prior.Transaction == 0 || prior.Transaction > c.osdConns().next.Load() || prior.GlobalID != globalID || prior.ClientIncarnation != request.ClientIncarnation {
			return result, fmt.Errorf("%w: resubmission needs the earlier submission of this client identity and a positive retry attempt", osdproto.ErrRequest)
		}
		fixedTID = prior.Transaction
	}
	if err := osdOmapEntryBound(request.Operations, c.options.MaxFrameSize); err != nil {
		return result, err
	}
	input := osdproto.Request{
		ClientInc:        request.ClientIncarnation,
		MTimeSeconds:     request.ModificationTime.Seconds,
		MTimeNanoseconds: request.ModificationTime.Nanoseconds,
		MapEpoch:         request.MapEpoch, Object: request.Object.Name, Hash: request.Object.Hash,
		Locator:    osdproto.Locator{Pool: request.Object.Pool, Key: request.Object.Key, Namespace: request.Object.Namespace, Hash: -1},
		Operations: make([]osdproto.Operation, len(request.Operations)),
		ReadSnap:   request.ReadSnapshot, SnapSeq: request.SnapContext.Sequence, Snaps: request.SnapContext.Snapshots, OrderSnap: request.OrderSnapshots, EnforceSnapContext: request.EnforceSnapContext, FullTry: request.FullTry, FullForce: request.FullForce, BalanceReads: request.BalanceReads, LocalizeReads: request.LocalizeReads, IgnoreRedirect: request.IgnoreRedirect, OrderReadsWrites: request.OrderReadsWrites, SkipRWLocks: request.SkipRWLocks, IgnoreCache: request.IgnoreCache, IgnoreOverlay: request.IgnoreOverlay, RetryAttempt: request.RetryAttempt}
	for i, op := range request.Operations {
		if (op.Code == OSDSetRedirect) != (op.Redirect != OSDRedirectInput{}) || op.Code == OSDSetRedirect && op.CopyFrom != (OSDCopyFromInput{}) {
			return result, fmt.Errorf("%w: a redirect target belongs to OSDSetRedirect alone", osdproto.ErrRequest)
		}
		w := wireOperation(op)
		w.AllocHint = osdproto.AllocHintInput{ExpectedObjectSize: op.AllocHint.ExpectedObjectSize, ExpectedWriteSize: op.AllocHint.ExpectedWriteSize, Flags: uint32(op.AllocHint.Flags)}
		w.Watch = watchWireInput(op.Watch)
		w.SparseRead = osdproto.SparseReadInput{MaxOutputBytes: op.SparseRead.MaxOutputBytes}
		w.MapExt = osdproto.MapExtInput{MaxOutputBytes: op.MapExt.MaxOutputBytes}
		w.Checksum = osdproto.ChecksumInput{ChunkSize: op.Checksum.ChunkSize, Type: op.Checksum.Type, Seed: op.Checksum.Seed}
		w.ListWatchers = osdproto.ListWatchersInput{MaxOutputBytes: op.ListWatchers.MaxOutputBytes}
		w.CopyFrom = copyFromWireInput(op)
		w.SetChunk = setChunkWireInput(op)
		w.Snap, w.ListSnaps = op.Snapshot, osdproto.ListSnapsInput{MaxOutputBytes: op.ListSnapshots.MaxOutputBytes}
		input.Operations[i] = w
	}
	var m message.Message
	var err error
	if request.Placement != nil {
		p := request.Placement.PG
		if c.options.OSDProfile.RequestV9() {
			m, err = osdproto.EncodeRequestV9(osdproto.V9Request{Request: input, PG: osdproto.PG{Pool: p.Pool, Seed: p.Seed}, Shard: request.Placement.wireShard()}, o.features, c.options.MaxFrameSize)
		} else {
			m, err = osdproto.EncodeRequestV8(osdproto.V8Request{Request: input, PG: osdproto.PG{Pool: p.Pool, Seed: p.Seed}, Shard: request.Placement.wireShard()}, o.features, c.options.MaxFrameSize)
		}
	} else {
		m, err = osdproto.EncodeRequest(input, o.features, c.options.MaxFrameSize)
	}
	if err != nil {
		if errors.Is(err, osdproto.ErrFeatures) {
			err = fmt.Errorf("%w: %w", control.ErrUnsupportedFeatures, err)
		}
		return result, err
	}
	var reply message.Message
	if fixedTID != 0 {
		reply, err = s.CallAt(operation, m, fixedTID)
	} else {
		reply, err = s.Call(operation, m)
	}
	submission := OSDSubmission{Transaction: reply.Transaction, GlobalID: o.globalID, ClientIncarnation: request.ClientIncarnation, MapEpoch: request.MapEpoch, Placement: request.Placement}
	result.Submission = submission
	if err != nil {
		return result, o.operationError(err)
	}
	decoded, err := o.decodeReply(reply)
	result = publicOSDReply(decoded)
	if osdproto.ChecksumCompound(input.Operations) {
		// Public conversion precedes identity/completion validation so raw
		// replies remain available on failure. Compound checksum values are
		// withheld until that entire vector validates, even if its reported
		// aggregate is positive. Standalone conversion remains unchanged.
		for i := range result.Operations {
			result.Operations[i].Checksum.Values = nil
		}
	}
	if osdproto.SparseReadCompound(input.Operations) {
		// Decoded compound sparse-read output likewise waits for complete
		// validation; raw Data and RawData remain available.
		for i := range result.Operations {
			result.Operations[i].SparseRead = OSDSparseReadResult{}
		}
	}
	result.Submission = submission
	result.Transaction, result.GlobalID = reply.Transaction, o.globalID
	redirect := errors.Is(err, osdproto.ErrRedirect)
	if err == nil || redirect {
		if request.Placement != nil {
			input.Hash = request.Placement.PG.Seed
		}
		err = osdproto.ValidateReply(input, decoded, redirect)
	}
	if err != nil {
		cause := fmt.Errorf("%w: invalid OSD reply: %w", message.ErrFrame, err)
		s.Fail(cause)
		return result, &messenger.OutcomeUnknownError{Cause: cause}
	}
	if !redirect && osdproto.ChecksumCompound(input.Operations) {
		// Decode prefix values only after the complete compound validates,
		// including a valid signed error after an earlier checksum output.
		for i := 0; i < osdproto.ChecksumCompoundPrefix(decoded); i++ {
			if op := decoded.Operations[i]; op.Code == ceph.OSDOpChecksum {
				result.Operations[i].Checksum = publicChecksum(op.Checksum, op.Data)
			}
		}
	}
	if !redirect && osdproto.SparseReadCompound(input.Operations) {
		for i := 0; i < osdproto.SparseReadCompoundPrefix(decoded); i++ {
			if op := decoded.Operations[i]; op.Code == ceph.OSDOpSparseRead {
				result.Operations[i].SparseRead = publicSparseRead(op.Data)
			}
		}
	}
	if redirect {
		return result, ErrOSDRedirect
	}
	if result.Code < 0 {
		return result, &OSDError{Code: result.Code}
	}
	return result, nil
}

func copyFromWireInput(op OSDOperation) osdproto.CopyFromInput {
	if op.Code == OSDSetRedirect {
		r := op.Redirect
		return osdproto.CopyFromInput{Object: r.TargetName, Locator: osdproto.Locator{Pool: r.TargetPool, Key: r.TargetKey, Namespace: r.TargetNamespace, Hash: -1}, Version: r.TargetVersion}
	}
	in := op.CopyFrom
	if in == (OSDCopyFromInput{}) {
		return osdproto.CopyFromInput{}
	}
	out := osdproto.CopyFromInput{Object: in.SourceName, Locator: osdproto.Locator{Pool: in.SourcePool, Key: in.SourceKey, Namespace: in.SourceNamespace, Hash: -1}, Snap: in.SourceSnapshot, Version: in.SourceVersion, SourceFadvise: uint32(in.SourceFadvise)}
	if in.TruncateSequence != 0 || in.TruncateSize != 0 {
		out.Flags = osdproto.CopyFromTruncateSequence
		out.TruncateSequence, out.TruncateSize = in.TruncateSequence, in.TruncateSize
	}
	if in.SourceCloneID {
		out.Flags |= osdproto.CopyFromMapSnapClone
	}
	if in.SourceIgnoreOverlay {
		out.Flags |= osdproto.CopyFromIgnoreOverlay
	}
	if in.SourceIgnoreCache {
		out.Flags |= osdproto.CopyFromIgnoreCache
	}
	return out
}

// wireOperation copies the fields of op that every request operation carries;
// submit adds the inputs of the other operation families, and the MDS daemon
// role's object requests use it through internal/clientconv.
func wireOperation(op OSDOperation) osdproto.Operation {
	return osdproto.Operation{Code: uint16(op.Code), Flags: uint32(op.Flags), Offset: op.Offset, Length: op.Length,
		TruncateSize: op.TruncateSize, TruncateSequence: op.TruncateSequence, Data: op.Data, Version: op.Version,
		Xattr: xattrWireInput(op.Xattr), Omap: omapWireInput(op.Omap), Class: classWireInput(op.Class)}
}
