package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// TargetTell binds one command to an authenticated target. Validate checks
// any role-specific JSON fields and Submitted records the call identity.
type TargetTell struct {
	Core           *Core
	Context        context.Context
	Session        *messenger.Session
	Closed         *bool
	Identity       uint64
	IdentityError  error
	Limit          uint32
	OperationError func(error) error
	Validate       func(map[string]json.RawMessage) error
	Submitted      func(uint64)
}

// Call retains raw output on malformed replies and fails the session without replay.
func (t TargetTell) Call(ctx context.Context, input ceph.Command) (ceph.Result, error) {
	var result ceph.Result
	c := t.Core
	if err := ctx.Err(); err != nil {
		return result, err
	}
	if c.Ctx.Err() != nil || t.Context.Err() != nil {
		return result, messenger.ErrClosed
	}
	if !command.FitsCommand(input, t.Limit) {
		return result, fmt.Errorf("ceph: target command exceeds frame limit: %w", messenger.ErrLimitExceeded)
	}
	lease, err := c.Reserve(ctx, t.Context.Done(), uint64(len(input.JSON))+uint64(len(input.Input)))
	if err != nil {
		return result, err
	}
	defer lease.Release()
	if err := c.AcquireCall(ctx, t.Context.Done()); err != nil {
		return result, err
	}
	defer c.ReleaseCall()
	operation, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(t.Context, cancel)
	defer func() { stop(); cancel() }()
	if err := operation.Err(); err != nil {
		return result, t.OperationError(err)
	}
	s := t.Session
	if err := s.Err(); err != nil {
		return result, err
	}
	object, err := command.TargetObject(input.JSON)
	if err != nil {
		return result, err
	}
	if t.Validate != nil {
		if err := t.Validate(object); err != nil {
			return result, err
		}
	}
	if _, err := c.Monitor(operation); err != nil {
		return result, t.OperationError(err)
	}
	c.Mu.Lock()
	closed, globalID, fsid := c.Closed || *t.Closed, c.Auth.GlobalID, c.FSID
	c.Mu.Unlock()
	if closed {
		return result, messenger.ErrClosed
	}
	if globalID != t.Identity {
		return result, t.IdentityError
	}
	if fsid == [16]byte{} {
		return result, errors.New("ceph: target command requires an authenticated cluster FSID")
	}
	request := command.TargetRequest(fsid, input)
	reply, err := s.Call(lease.Context(operation), request)
	t.Submitted(reply.Transaction)
	if err != nil {
		return result, t.OperationError(err)
	}
	return TargetResult(s, reply, t.Limit)
}

// TargetResult preserves raw output and treats malformed replies as
// terminal with uncertain execution. Negative server results remain known.
func TargetResult(s *messenger.Session, reply message.Message, limit uint32) (ceph.Result, error) {
	result, err := command.TargetReply(reply, limit)
	if err != nil {
		cause := fmt.Errorf("%w: invalid target command reply: %w", message.ErrFrame, err)
		s.Fail(cause)
		return result, &messenger.OutcomeUnknownError{Cause: cause}
	}
	if result.Code < 0 {
		return result, &ceph.CommandError{Code: result.Code, Message: result.Message}
	}
	return result, nil
}
