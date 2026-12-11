package osd

import (
	"context"
	"errors"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
)

func (o *Connection) operationError(err error) error {
	if o.ctx.Err() == nil || !errors.Is(err, context.Canceled) || errors.Is(err, messenger.ErrClosed) {
		return err
	}
	var unknown *messenger.OutcomeUnknownError
	if errors.As(err, &unknown) {
		return &messenger.OutcomeUnknownError{Cause: errors.Join(unknown.Cause, messenger.ErrClosed)}
	}
	return errors.Join(err, messenger.ErrClosed)
}

// publicOSDReply builds client/osd's reply view: per-operation results with
// decoded sparse-read, extent, checksum, watcher and snapshot data, and the
// redirect locator flattened into Redirect.
func publicOSDReply(r osdproto.Reply) Reply {
	result := Reply{Object: r.Object, PG: PG{Pool: r.PG.Pool, Seed: r.PG.Seed}, Flags: r.Flags,
		Code: r.Result, MapEpoch: r.MapEpoch, RetryAttempt: r.RetryAttempt, UserVersion: r.UserVersion,
		LegacyVersion: Version{Epoch: r.LegacyVersion.Epoch, Version: r.LegacyVersion.Version},
		ReplayVersion: Version{Epoch: r.ReplayVersion.Epoch, Version: r.ReplayVersion.Version},
		Trace:         r.Trace, RawFront: r.RawFront, RawData: r.RawData,
		Redirect: Redirect{Pool: r.Redirect.Locator.Pool, Key: r.Redirect.Locator.Key, Namespace: r.Redirect.Locator.Namespace,
			Hash: r.Redirect.Locator.Hash, Object: r.Redirect.Object, LegacyInstructions: r.Redirect.LegacyInstructions}}
	result.Operations = make([]OperationResult, len(r.Operations))
	for i, op := range r.Operations {
		result.Operations[i] = OperationResult{WriteSamePatternLength: op.WriteSamePatternLength, CopyFromVersion: op.CopyFrom.Version, CopyFromSnapshot: op.CopyFrom.Snap, Code: Opcode(op.Code), Flags: op.Flags,
			Offset: op.Offset, Length: op.Length, TruncateSize: op.TruncateSize, TruncateSequence: op.TruncateSequence,
			PayloadLength: op.PayloadLength, Result: op.Result, Data: op.Data,
			Xattr:     XattrResult{NameLength: op.Xattr.NameLength, ValueLength: op.Xattr.ValueLength, ComparisonOp: op.Xattr.ComparisonOp, ComparisonMode: op.Xattr.ComparisonMode},
			Class:     ClassResult{ClassLength: op.Class.ClassLength, MethodLength: op.Class.MethodLength, Argc: op.Class.Argc, InputLength: op.Class.InputLength, OutputLength: op.Class.OutputLength},
			AllocHint: AllocHint{ExpectedObjectSize: op.AllocHint.ExpectedObjectSize, ExpectedWriteSize: op.AllocHint.ExpectedWriteSize, Flags: AllocHintFlags(op.AllocHint.Flags)},
			Watch:     WatchInput{Cookie: op.Watch.Cookie, Version: op.Watch.Version, NotifyID: op.Watch.NotifyID, Generation: op.Watch.Generation, TimeoutSeconds: op.Watch.TimeoutSeconds, ProtocolVersion: op.Watch.ProtocolVersion, Action: op.Watch.Action},
			Snapshot:  op.Snap, Checksum: ChecksumResult{ChunkSize: op.Checksum.ChunkSize, Type: op.Checksum.Type}}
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
