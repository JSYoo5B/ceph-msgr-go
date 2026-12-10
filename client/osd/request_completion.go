package osd

import (
	"context"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
)

func (o *OSDConnection) operationError(err error) error {
	if o.ctx.Err() == nil || !errors.Is(err, context.Canceled) || errors.Is(err, messenger.ErrClosed) {
		return err
	}
	var unknown *messenger.OutcomeUnknownError
	if errors.As(err, &unknown) {
		return &messenger.OutcomeUnknownError{Cause: errors.Join(unknown.Cause, messenger.ErrClosed)}
	}
	return errors.Join(err, messenger.ErrClosed)
}

func publicOSDReply(r osdproto.Reply) OSDReply {
	result := OSDReply{Object: r.Object, PG: OSDPG{Pool: r.PG.Pool, Seed: r.PG.Seed}, Flags: r.Flags,
		Code: r.Result, MapEpoch: r.MapEpoch, RetryAttempt: r.RetryAttempt, UserVersion: r.UserVersion,
		LegacyVersion: OSDVersion{Epoch: r.LegacyVersion.Epoch, Version: r.LegacyVersion.Version},
		ReplayVersion: OSDVersion{Epoch: r.ReplayVersion.Epoch, Version: r.ReplayVersion.Version},
		Trace:         r.Trace, RawFront: r.RawFront, RawData: r.RawData,
		Redirect: OSDRedirect{Pool: r.Redirect.Locator.Pool, Key: r.Redirect.Locator.Key, Namespace: r.Redirect.Locator.Namespace,
			Hash: r.Redirect.Locator.Hash, Object: r.Redirect.Object, LegacyInstructions: r.Redirect.LegacyInstructions}}
	result.Operations = make([]OSDOperationResult, len(r.Operations))
	for i, op := range r.Operations {
		result.Operations[i] = OSDOperationResult{WriteSamePatternLength: op.WriteSamePatternLength, CopyFromVersion: op.CopyFrom.Version, CopyFromSnapshot: op.CopyFrom.Snap, Code: OSDOpcode(op.Code), Flags: op.Flags,
			Offset: op.Offset, Length: op.Length, TruncateSize: op.TruncateSize, TruncateSequence: op.TruncateSequence,
			PayloadLength: op.PayloadLength, Result: op.Result, Data: op.Data,
			Xattr:     OSDXattrResult{NameLength: op.Xattr.NameLength, ValueLength: op.Xattr.ValueLength, ComparisonOp: op.Xattr.ComparisonOp, ComparisonMode: op.Xattr.ComparisonMode},
			Class:     OSDClassResult{ClassLength: op.Class.ClassLength, MethodLength: op.Class.MethodLength, Argc: op.Class.Argc, InputLength: op.Class.InputLength, OutputLength: op.Class.OutputLength},
			AllocHint: OSDAllocHint{ExpectedObjectSize: op.AllocHint.ExpectedObjectSize, ExpectedWriteSize: op.AllocHint.ExpectedWriteSize, Flags: OSDAllocHintFlags(op.AllocHint.Flags)},
			Watch:     OSDWatchInput{Cookie: op.Watch.Cookie, Version: op.Watch.Version, NotifyID: op.Watch.NotifyID, Generation: op.Watch.Generation, TimeoutSeconds: op.Watch.TimeoutSeconds, ProtocolVersion: op.Watch.ProtocolVersion, Action: op.Watch.Action},
			Snapshot:  op.Snap, Checksum: OSDChecksumResult{ChunkSize: op.Checksum.ChunkSize, Type: op.Checksum.Type}}
		if op.Code == ceph.OSDOpSparseRead && r.Result >= 0 && op.Result >= 0 && r.Redirect.Empty() {
			result.Operations[i].SparseRead = publicSparseRead(op.Data)
		}
		if op.Code == ceph.OSDOpMapExt && r.Result >= 0 && op.Result >= 0 && r.Redirect.Empty() {
			result.Operations[i].Extents = publicMapExt(op.Data)
		}
		if op.Code == ceph.OSDOpChecksum && r.Result >= 0 && op.Result >= 0 && r.Redirect.Empty() {
			result.Operations[i].Checksum = publicChecksum(op.Checksum, op.Data)
		}
		if op.Code == ceph.OSDOpListWatchers && r.Result >= 0 && op.Result >= 0 && r.Redirect.Empty() {
			result.Operations[i].Watchers = publicWatchers(op.Data)
		}
		if op.Code == ceph.OSDOpListSnaps && r.Result >= 0 && op.Result >= 0 && r.Redirect.Empty() {
			result.Operations[i].Snapshots = publicSnapshotList(op.Data)
		}
		if op.Code == ceph.OSDOpIsdirty && r.Result >= 0 && op.Result >= 0 && r.Redirect.Empty() && len(op.Data) == 1 {
			result.Operations[i].Dirty = op.Data[0] != 0
		}
	}
	return result
}
