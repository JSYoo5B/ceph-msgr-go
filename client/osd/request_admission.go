package osd

import (
	"errors"
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
)

func (o *Connection) requestInput(request Request) (osdproto.Request, error) {
	if len(request.Operations) == 0 || len(request.Operations) > osdproto.MaxOperations {
		return osdproto.Request{}, osdproto.ErrRequest
	}
	if err := osdOmapEntryBound(request.Operations, o.client.options.MaxFrameSize); err != nil {
		return osdproto.Request{}, err
	}
	input, err := wireRequest(request)
	if err != nil {
		return input, err
	}
	if err := o.checkTargetOptions(request, input); err != nil {
		return input, err
	}
	return input, osdproto.ValidateEnforceSnapContext(input, o.client.options.MaxFrameSize)
}
func wireRequest(request Request) (osdproto.Request, error) {
	input := osdproto.Request{
		ClientInc:        request.ClientIncarnation,
		MTimeSeconds:     request.ModificationTime.Seconds,
		MTimeNanoseconds: request.ModificationTime.Nanoseconds,
		MapEpoch:         request.MapEpoch, Object: request.Object.Name, Hash: request.Object.Hash,
		Locator:            cephosd.Locator{Pool: request.Object.Pool, Key: request.Object.Key, Namespace: request.Object.Namespace, Hash: -1},
		Operations:         make([]osdproto.Operation, len(request.Operations)),
		ReadSnap:           request.ReadSnapshot,
		SnapSeq:            request.SnapContext.Sequence,
		Snaps:              request.SnapContext.Snapshots,
		OrderSnap:          request.OrderSnapshots,
		EnforceSnapContext: request.EnforceSnapContext,
		FullTry:            request.FullTry,
		FullForce:          request.FullForce,
		BalanceReads:       request.BalanceReads,
		LocalizeReads:      request.LocalizeReads,
		IgnoreRedirect:     request.IgnoreRedirect,
		OrderReadsWrites:   request.OrderReadsWrites,
		SkipRWLocks:        request.SkipRWLocks,
		IgnoreCache:        request.IgnoreCache,
		IgnoreOverlay:      request.IgnoreOverlay,
		RetryAttempt:       request.RetryAttempt,
	}
	for i := range request.Operations {
		op := &request.Operations[i]
		if (op.Code == SetRedirect) != (op.Redirect != RedirectInput{}) || op.Code == SetRedirect && op.CopyFrom != (CopyFromInput{}) {
			return osdproto.Request{}, fmt.Errorf("%w: a redirect target belongs to SetRedirect alone", osdproto.ErrRequest)
		}
		input.Operations[i] = requestOperation(*op)
	}

	return input, nil
}

// checkTargetOptions enforces client opt-ins and local resubmission constraints.
// The protocol layer owns wire flags, operation combinations and budgets.
func (o *Connection) checkTargetOptions(request Request, input osdproto.Request) error {
	restricted := request.Resubmit != nil || request.Placement != nil && request.Placement.Erasure
	tier := osdproto.IsTierRequest(input.Operations)
	for i := range request.Operations {
		op := &request.Operations[i]
		cache := osdproto.IsCacheOperation(uint16(op.Code))
		if !o.client.options.EnableOSDCachePools && (cache || request.IgnoreCache && !tier || op.CopyFrom.SourceIgnoreOverlay || op.CopyFrom.SourceIgnoreCache) {
			return fmt.Errorf("%w: cache operations require EnableOSDCachePools", ceph.ErrFeatures)
		}
		if restricted && (cache || tier || request.IgnoreCache || op.Code == SetChunk || len(input.Operations) > 1 && (op.Code == Checksum || op.Code == SparseRead)) {
			return osdproto.ErrRequest
		}
	}
	return nil
}

func selectEncoder[T any](profile control.OSDProfile, v6, v8, v9 T) T {
	if profile.RequestV9() {
		return v9
	}
	if profile.ReplicatedPG() {
		return v8
	}
	return v6
}

func (o *Connection) prepare(input osdproto.Request, placement *Placement) (osdproto.PreparedRequest, error) {
	r := osdproto.RoutedRequest{Request: input, Shard: -1}
	if placement != nil {
		r.PG = osdproto.PG{Pool: placement.PG.Pool, Seed: placement.PG.Seed}
		r.Shard = placement.wireShard()
	}
	version := selectEncoder[uint16](o.client.options.OSDProfile, 6, 8, 9)
	prepared, err := osdproto.PrepareRequest(r, o.features, o.client.options.MaxFrameSize, version)
	if errors.Is(err, osdproto.ErrFeatures) {
		err = fmt.Errorf("%w: %w", ceph.ErrFeatures, err)
	}
	return prepared, err
}

// osdOmapEntryBound applies osdproto.OmapEntryBound to the OMAP maps of ops.
func osdOmapEntryBound(ops []Operation, limit uint32) error {
	return osdproto.OmapEntryBound(len(ops), func(i int) (int, int) { return len(ops[i].Omap.Entries), len(ops[i].Omap.Assertions) }, limit)
}

func requestOperation(op Operation) osdproto.Operation {
	w := wireOperation(op)
	w.AllocHint = osdproto.AllocHintInput{ExpectedObjectSize: op.AllocHint.ExpectedObjectSize, ExpectedWriteSize: op.AllocHint.ExpectedWriteSize, Flags: uint32(op.AllocHint.Flags)}
	w.Watch = op.Watch
	w.SparseRead = osdproto.SparseReadInput{MaxOutputBytes: op.SparseRead.MaxOutputBytes}
	w.MapExt = osdproto.MapExtInput{MaxOutputBytes: op.MapExt.MaxOutputBytes}
	w.Checksum = op.Checksum
	w.ListWatchers = osdproto.ListWatchersInput{MaxOutputBytes: op.ListWatchers.MaxOutputBytes}
	w.CopyFrom = copyFromWireInput(op)
	w.SetChunk = setChunkWireInput(op)
	w.Snap, w.ListSnaps = op.Snapshot, osdproto.ListSnapsInput{MaxOutputBytes: op.ListSnapshots.MaxOutputBytes}
	return w
}
