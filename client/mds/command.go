package mds

import (
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"

	"context"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

// CommandSubmission preserves local attempt identity, including the original
// caller's target. Target.FilesystemID is a routing label, not an authenticated
// wire FSCID. This receipt does not prove execution or server permission.
type CommandSubmission struct {
	Transaction, GlobalID, ConnectionGeneration uint64
	Target                                      Target
}

// CommandResult preserves raw binary output, server text and the signed
// wire code (Linux numbering), including when Command returns CommandError.
type CommandResult struct {
	ceph.Result
	Submission CommandSubmission
}

// Command requires version 1 and compat 1 on replies and an exact lowercase JSON prefix key.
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
// encode normalizes a zero compat to. A compat 0 reply is refused. The
// JSON prefix key is case-sensitive, as for OSD commands.
func (m *Connection) Command(ctx context.Context, input ceph.Command) (CommandResult, error) {
	var result CommandResult
	t := client.TargetTell{Core: m.client.core, Context: m.ctx, Session: m.session, Closed: &m.closed, Identity: m.globalID, IdentityError: ErrIdentityChanged, Limit: m.client.options.MaxFrameSize, OperationError: m.operationError, Submitted: func(tid uint64) {
		result.Submission = CommandSubmission{Transaction: tid, GlobalID: m.globalID, ConnectionGeneration: m.generation, Target: m.target}
	}}
	var err error
	result.Result, err = t.Call(ctx, input)
	return result, err
}
