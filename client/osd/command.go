package osd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
)

// CommandPG identifies an actual placement group selected by the caller's
// routing layer. Seed is the already folded PG seed from the caller's OSDMap,
// not an object placement hash. Primary must equal the connection's OSD ID.
// MapEpoch is local submission metadata only; MCommand carries no epoch and
// the OSD resolves the pgid against its own current map.
type CommandPG struct {
	Pool     uint64
	Seed     uint32
	Primary  int32
	MapEpoch uint32
}

// CommandSubmission is local metadata retained when an admitted command
// ends with an error. It is not a server reply or proof of execution.
type CommandSubmission struct {
	Transaction, GlobalID uint64
	OSD                   int32
	PG                    *CommandPG
}

// CommandResult preserves the raw MCommandReply output. Result.Code is the
// server's signed wire errno (Linux numbering), not a host errno constant.
type CommandResult struct {
	ceph.Result
	Submission CommandSubmission
}

// ErrCommandTarget rejects a PG command whose JSON pgid or primary differs
// from the caller's explicit PG metadata, or a plain OSD command containing a
// pgid. It is returned before transmission.
var ErrCommandTarget = errors.New("ceph: OSD command target differs from its explicit metadata")

// Command sends one raw daemon-local command (MCommand) to this explicitly
// targeted OSD on the same lossy session as object requests. The OSD requires
// the client's allow-all OSD capability; a refusal is a CommandError with code
// -13. A JSON object containing "pgid" must use PGCommand. ctx governs the
// local wait including MaxInFlight admission; cancellation after transmission
// starts returns messenger.OutcomeUnknownError. Commands are never retried or resent
// after reconnection, an EAGAIN reply or a map change. The JSON key "prefix"
// must be lowercase. Replies must use version 1 and compat 1.
func (o *Connection) Command(ctx context.Context, command ceph.Command) (CommandResult, error) {
	return o.command(ctx, command, nil)
}

// PGCommand sends one raw PG command to this OSD, which the caller selected as
// the PG's primary. The JSON must contain "pgid" equal to the canonical
// "<pool>.<hex seed>" of pg; the client validates and never injects or rewrites
// it. A non-primary OSD replies -11 (EAGAIN) and an OSD without the PG -2
// (ENOENT); neither executed the command and neither is retried or redirected.
func (o *Connection) PGCommand(ctx context.Context, pg CommandPG, command ceph.Command) (CommandResult, error) {
	return o.command(ctx, command, &pg)
}

func (o *Connection) command(ctx context.Context, input ceph.Command, pg *CommandPG) (CommandResult, error) {
	var result CommandResult
	t := client.TargetTell{
		Core:          o.client.core,
		Context:       o.ctx,
		Session:       o.session,
		Closed:        &o.closed,
		Identity:      o.globalID,
		IdentityError: ErrIdentityChanged,
		Limit:         o.client.options.MaxFrameSize,
		Validate: func(object map[string]json.RawMessage) error {
			if pg == nil && !command.TargetsPG(object, "") {
				return fmt.Errorf("%w: pgid requires PGCommand", ErrCommandTarget)
			} else if pg != nil {
				if !command.TargetsPG(object, fmt.Sprintf("%d.%x", pg.Pool, pg.Seed)) || pg.Primary != o.target.ID {
					return ErrCommandTarget
				}
			}
			return nil
		},
		Submitted: func(tid uint64) {
			result.Submission = CommandSubmission{Transaction: tid, GlobalID: o.globalID, OSD: o.target.ID}
			if pg != nil {
				copied := *pg
				result.Submission.PG = &copied
			}
		},
	}
	var err error
	result.Result, err = t.Call(ctx, input)
	return result, err
}
