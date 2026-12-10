package cephmsgr

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"strings"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// MDSCommandSubmission preserves local attempt identity, including the original
// caller's target. Target.FilesystemID is a routing label, not an authenticated
// wire FSCID. This receipt does not prove execution or server permission.
type MDSCommandSubmission struct {
	Transaction, GlobalID, ConnectionGeneration uint64
	Target                                      MDSTarget
}

// MDSCommandResult preserves raw binary output, server text and the signed
// wire code (Linux numbering), including when Command returns CommandError.
type MDSCommandResult struct {
	ceph.Result
	Submission MDSCommandSubmission
}

// Command sends one raw MCommand to the explicitly targeted MDS. It sends no
// CephFS session OPEN, follows no redirect and never replays an uncertain send.
// ctx bounds slot admission and this local wait; cancellation after transmission
// starts preserves messenger.OutcomeUnknownError. A closed CephFS application session
// does not prevent native MDS command dispatch. Native allow_all command checks
// can ignore an fsname restriction when UID/path are unrestricted, so the local
// target and capability text do not establish filesystem permission isolation
// (pinned mds/MDSDaemon.cc handle_command uses MDSAuthCaps::allow_all, and
// mds/MDSAuthCaps.h is_match_all does not consider fs_name). MCommand and its
// reply use the canonical header version 1/compat 1 that msg/Message.cc
// encode normalizes a zero compat to; a compat 0 reply is refused.
func (m *MDSConnection) Command(ctx context.Context, input ceph.Command) (MDSCommandResult, error) {
	var result MDSCommandResult
	c := m.client
	if err := ctx.Err(); err != nil {
		return result, err
	}
	if c.core.Ctx.Err() != nil || m.ctx.Err() != nil {
		return result, messenger.ErrClosed
	}
	if uint64(len(input.JSON))+uint64(len(input.Input))+256 > uint64(c.options.MaxFrameSize) {
		return result, fmt.Errorf("ceph: MDS command exceeds frame limit: %w", messenger.ErrLimitExceeded)
	}
	select {
	case c.core.Calls <- struct{}{}:
		defer func() { <-c.core.Calls }()
	case <-ctx.Done():
		return result, ctx.Err()
	case <-m.ctx.Done():
		return result, messenger.ErrClosed
	}
	operation, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(m.ctx, cancel)
	defer func() { stop(); cancel() }()
	if err := operation.Err(); err != nil {
		return result, m.operationError(err)
	}
	c.core.Mu.Lock()
	s := m.session
	c.core.Mu.Unlock()
	if err := s.Err(); err != nil {
		return result, err
	}
	var object struct {
		Prefix string `json:"prefix"`
	}
	if err := json.Unmarshal(input.JSON, &object); err != nil || strings.TrimSpace(object.Prefix) == "" {
		return result, errors.New("ceph: command JSON requires a string prefix")
	}
	if _, err := c.core.Monitor(operation); err != nil {
		return result, m.operationError(err)
	}
	c.core.Mu.Lock()
	closed, globalID, fsid := c.core.Closed || m.closed, c.core.Auth.GlobalID, c.core.FSID
	c.core.Mu.Unlock()
	if closed {
		return result, messenger.ErrClosed
	}
	if globalID != m.globalID {
		return result, ErrMDSIdentityChanged
	}
	if fsid == [16]byte{} {
		return result, errors.New("ceph: MDS command requires an authenticated cluster FSID")
	}
	request := command.TellCommand(fsid, []string{string(input.JSON)}, append([]byte(nil), input.Input...))
	// Message::encode normalizes the native MCommand constructor's unset compat
	// value to its version on a fresh payload. Use that exact current wire header
	// here without changing other Tell users' independently selected contracts.
	request.CompatVersion = 1
	reply, err := s.Call(operation, request)
	result.Submission = MDSCommandSubmission{Transaction: reply.Transaction, GlobalID: m.globalID, ConnectionGeneration: m.generation, Target: m.target}
	if err != nil {
		return result, m.operationError(err)
	}
	var code int32
	var msg string
	if reply.Type != ceph.TellCommandReplyMessage || reply.Version != 1 || reply.CompatVersion != 1 {
		err = wire.ErrVersion
	} else if len(reply.Middle) != 0 {
		err = message.ErrFrame
	} else if uint64(len(reply.Front))+uint64(len(reply.Middle))+uint64(len(reply.Data))+41 > uint64(c.options.MaxFrameSize) {
		err = wire.ErrLimit
	} else {
		code, msg, err = command.CommandReply(reply, c.options.MaxFrameSize)
	}
	result.Data = append([]byte(nil), reply.Data...)
	if err != nil {
		cause := fmt.Errorf("%w: invalid MDS command reply: %w", message.ErrFrame, err)
		s.Fail(cause)
		return result, &messenger.OutcomeUnknownError{Cause: cause}
	}
	result.Code, result.Message = code, msg
	if code < 0 {
		return result, &ceph.CommandError{Code: code, Message: msg}
	}
	return result, nil
}
