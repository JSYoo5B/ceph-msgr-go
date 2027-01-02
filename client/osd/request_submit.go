package osd

import (
	"context"
	"errors"
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func setChunkWireInput(op Operation) osdproto.SetChunkInput {
	c := op.Chunk
	if c == (ChunkInput{}) {
		return osdproto.SetChunkInput{}
	}
	return osdproto.SetChunkInput{SourceOffset: c.SourceOffset, SourceLength: c.SourceLength, TargetObject: c.TargetName, TargetOffset: c.TargetOffset,
		Target: cephosd.Locator{Pool: c.TargetPool, Key: c.TargetKey, Namespace: c.TargetNamespace, Hash: -1}}
}

// Watch operations reserve event ownership before transmission. This private
// path prevents raw callers from reusing a live stream's cookie on another object.
func (o *Connection) request(ctx context.Context, request Request, owner *WatchStream) (Reply, error) {
	var result Reply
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
	request.Placement = cloneOSDPlacement(request.Placement)
	input, err := o.requestInput(request)
	if err != nil {
		return result, err
	}
	for i := range request.Operations {
		op := &request.Operations[i]
		if osdproto.IsWatchOperation(uint16(op.Code)) {
			if owner == nil || owner.connection != o || owner.cookie != op.Watch.Cookie || owner.request.Object != request.Object || owner.request.ClientIncarnation != request.ClientIncarnation {
				return result, cephosd.ErrOperation
			}
		} else if owner != nil {
			return result, cephosd.ErrOperation
		}
	}
	prepared, err := o.prepare(input, request.Placement)
	if err != nil {
		return result, err
	}
	var fixedTID uint64
	if request.Resubmit != nil || request.RetryAttempt != 0 {
		prior := request.Resubmit
		if prior == nil || owner != nil || request.RetryAttempt < 1 || request.RetryAttempt > cephosd.MaxRetryAttempt ||
			prior.Transaction == 0 || prior.Transaction > c.osdConns().next.Load() || prior.GlobalID != o.globalID || prior.ClientIncarnation != request.ClientIncarnation {
			return result, fmt.Errorf("%w: resubmission needs the earlier submission of this client identity and a positive retry attempt", osdproto.ErrRequest)
		}
		fixedTID = prior.Transaction
	}

	result, _, err = o.exchange(ctx, osdExchange{
		label: "object", dataBytes: prepared.DataBytes(), fixedTID: fixedTID, object: &prepared, operations: input.Operations,
		submission: Submission{Attempt: request.RetryAttempt, ClientIncarnation: request.ClientIncarnation, MapEpoch: request.MapEpoch, Placement: request.Placement},
	})
	return result, err
}

// osdExchange describes one call. An object request sets object and
// operations directly. Method values would copy or retain it once per
// callback. Other calls set encode and validate instead.
type osdExchange struct {
	label      string
	dataBytes  uint64
	fixedTID   uint64
	submission Submission
	object     *osdproto.PreparedRequest
	operations []osdproto.Operation
	encode     func() (message.Message, error)
	validate   func(osdproto.Reply, bool) error
}

func (call *osdExchange) message() (message.Message, error) {
	if call.object != nil {
		return call.object.Encode()
	}
	return call.encode()
}

func (call *osdExchange) check(reply osdproto.Reply, redirect bool) error {
	if call.object != nil {
		return call.object.ValidateReply(reply, redirect)
	}
	return call.validate(reply, redirect)
}

// exchange keeps the call slot through reply validation and retains the raw
// reply and submission identity even when completion is uncertain.
func (o *Connection) exchange(ctx context.Context, call osdExchange) (Reply, osdproto.Reply, error) {
	var result Reply
	c := o.client
	lease, err := c.core.Reserve(ctx, o.ctx.Done(), call.dataBytes)
	if err != nil {
		return result, osdproto.Reply{}, err
	}
	defer lease.Release()
	if err := c.core.AcquireCall(ctx, o.ctx.Done()); err != nil {
		return result, osdproto.Reply{}, err
	}
	defer c.core.ReleaseCall()
	operation, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(o.ctx, cancel)
	defer func() { stop(); cancel() }()
	if err := operation.Err(); err != nil {
		return result, osdproto.Reply{}, client.TargetError(o.ctx, err)
	}
	m, err := call.message()
	if err != nil {
		if errors.Is(err, osdproto.ErrFeatures) {
			err = fmt.Errorf("%w: %w", ceph.ErrFeatures, err)
		}
		return result, osdproto.Reply{}, err
	}
	if _, err := c.core.Monitor(operation); err != nil {
		return result, osdproto.Reply{}, client.TargetError(o.ctx, err)
	}
	c.core.Mu.Lock()
	s, closed, globalID := o.session, c.core.Closed || o.closed, c.core.Auth.GlobalID
	c.core.Mu.Unlock()
	if closed {
		return result, osdproto.Reply{}, messenger.ErrClosed
	}
	if globalID != o.globalID {
		return result, osdproto.Reply{}, ErrIdentityChanged
	}
	operation = lease.Context(operation)
	var reply message.Message
	if call.fixedTID != 0 {
		reply, err = s.CallAt(operation, m, call.fixedTID)
	} else {
		reply, err = s.Call(operation, m)
	}

	submission := call.submission
	submission.Transaction = reply.Transaction
	submission.GlobalID = o.globalID
	result.Submission = submission
	if err != nil {
		return result, osdproto.Reply{}, client.TargetError(o.ctx, err)
	}
	decoded, err := o.decodeObjectReply(reply, true)
	result = rawOSDReply(decoded)
	result.Submission = submission
	result.Transaction, result.GlobalID = reply.Transaction, o.globalID
	redirect := errors.Is(err, cephosd.ErrRedirect)
	if err == nil || redirect {
		err = call.check(decoded, redirect)
	}
	if err != nil {
		cause := fmt.Errorf("%w: invalid OSD %s reply: %w", message.ErrFrame, call.label, err)
		s.Fail(cause)
		return result, decoded, &messenger.OutcomeUnknownError{Cause: cause}
	}
	if call.object != nil && !redirect {
		result.fillObjectOutputs(call.operations, decoded)
	}
	if redirect {
		return result, decoded, cephosd.ErrRedirect
	}
	if result.Code < 0 {
		return result, decoded, &Error{Code: result.Code}
	}
	return result, decoded, nil
}

func (result *Reply) fillObjectOutputs(ops []osdproto.Operation, decoded osdproto.Reply) {
	if decoded.Result >= 0 {
		result.fillOutputs(decoded)
		return
	}
	if osdproto.ChecksumCompound(ops) {
		// Decode prefix values only after the complete compound validates,
		// including a valid signed error after an earlier checksum output.
		for i := range osdproto.ChecksumCompoundPrefix(decoded) {
			if op := decoded.Operations[i]; op.Code == ceph.OSDOpChecksum {
				result.Operations[i].Checksum = publicChecksum(op.Checksum, op.Data)
			}
		}
	}
	if osdproto.SparseReadCompound(ops) {
		for i := range osdproto.SparseReadCompoundPrefix(decoded) {
			if op := decoded.Operations[i]; op.Code == ceph.OSDOpSparseRead {
				result.Operations[i].SparseRead = publicSparseRead(op.Data)
			}
		}
	}

}

func copyFromWireInput(op Operation) osdproto.CopyFromInput {
	if op.Code == SetRedirect {
		r := op.Redirect
		return osdproto.CopyFromInput{Object: r.TargetName, Locator: cephosd.Locator{Pool: r.TargetPool, Key: r.TargetKey, Namespace: r.TargetNamespace, Hash: -1}, Version: r.TargetVersion}
	}
	in := op.CopyFrom
	if in == (CopyFromInput{}) {
		return osdproto.CopyFromInput{}
	}
	out := osdproto.CopyFromInput{
		Object:        in.SourceName,
		Locator:       cephosd.Locator{Pool: in.SourcePool, Key: in.SourceKey, Namespace: in.SourceNamespace, Hash: -1},
		Snap:          in.SourceSnapshot,
		Version:       in.SourceVersion,
		SourceFadvise: uint32(in.SourceFadvise),
	}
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
func wireOperation(op Operation) osdproto.Operation {
	return osdproto.Operation{Code: uint16(op.Code), Flags: uint32(op.Flags), Offset: op.Offset, Length: op.Length,
		TruncateSize: op.TruncateSize, TruncateSequence: op.TruncateSequence, Data: op.Data, Version: op.Version,
		Xattr: xattrWireInput(op.Xattr), Omap: op.Omap, Class: classWireInput(op.Class)}
}
