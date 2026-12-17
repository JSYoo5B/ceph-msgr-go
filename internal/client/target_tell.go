package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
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
	if uint64(len(input.JSON))+uint64(len(input.Input))+256 > uint64(t.Limit) {
		return result, fmt.Errorf("ceph: target command exceeds frame limit: %w", messenger.ErrLimitExceeded)
	}
	select {
	case c.Calls <- struct{}{}:
		defer func() { <-c.Calls }()
	case <-ctx.Done():
		return result, ctx.Err()
	case <-t.Context.Done():
		return result, messenger.ErrClosed
	}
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
	var object map[string]json.RawMessage
	var prefix string
	if err := json.Unmarshal(input.JSON, &object); err != nil || object == nil || json.Unmarshal(object["prefix"], &prefix) != nil || strings.TrimSpace(prefix) == "" {
		return result, errors.New("ceph: command JSON requires a string prefix")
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
	request := command.TellCommand(fsid, []string{string(input.JSON)}, append([]byte(nil), input.Input...))
	// Message::encode normalizes the native MCommand constructor's unset compat
	// value to its version on a fresh payload. Use that exact current wire header
	// here without changing other Tell users' independently selected contracts.
	request.CompatVersion = 1
	reply, err := s.Call(operation, request)
	t.Submitted(reply.Transaction)
	if err != nil {
		return result, t.OperationError(err)
	}
	var code int32
	var msg string
	if reply.Type != ceph.TellCommandReplyMessage || reply.Version != 1 || reply.CompatVersion != 1 {
		err = wire.ErrVersion
	} else if len(reply.Middle) != 0 {
		err = message.ErrFrame
	} else if uint64(len(reply.Front))+uint64(len(reply.Middle))+uint64(len(reply.Data))+41 > uint64(t.Limit) {
		err = wire.ErrLimit
	} else {
		code, msg, err = command.CommandReply(reply, t.Limit)
	}
	result.Data = append([]byte(nil), reply.Data...)
	if err != nil {
		cause := fmt.Errorf("%w: invalid target command reply: %w", message.ErrFrame, err)
		s.Fail(cause)
		return result, &messenger.OutcomeUnknownError{Cause: cause}
	}
	result.Code, result.Message = code, msg
	if code < 0 {
		return result, &ceph.CommandError{Code: code, Message: msg}
	}
	return result, nil
}
