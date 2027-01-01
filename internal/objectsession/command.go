package objectsession

import (
	"context"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// Command sends one local or PG tell and retains submission metadata on loss.
func (s *Session[T]) Command(ctx context.Context, input ceph.Command, pg *osd.CommandPG) (osd.CommandResult, error) {
	var result osd.CommandResult
	id := s.owner.core.Identity()
	if err := ctx.Err(); err != nil {
		return result, daemon.NotSent(err)
	}
	if cause := s.session.Err(); cause != nil {
		return result, s.owner.role.Expire(cause)
	}
	if !command.FitsCommand(input, s.limit) {
		return result, daemon.NotSent(messenger.ErrLimitExceeded)
	}
	object, err := command.TargetObject(input.JSON)
	if err != nil {
		return result, daemon.NotSent(err)
	}
	var pgid string
	if pg != nil {
		if pg.Primary != s.target.ID {
			return result, daemon.NotSent(osd.ErrCommandTarget)
		}
		pgid = fmt.Sprintf("%d.%x", pg.Pool, pg.Seed)
	}
	if !command.TargetsPG(object, pgid) {
		return result, daemon.NotSent(osd.ErrCommandTarget)
	}
	err = s.call(ctx, func() (message.Message, error) {
		return command.TargetRequest(id.FSID, input), nil
	}, func(tid uint64) {
		result.Submission = osd.CommandSubmission{Transaction: tid, GlobalID: id.GlobalID, OSD: s.target.ID, PG: pg}
	}, func(reply message.Message) error {
		var err error
		result.Result, err = client.TargetResult(s.session, reply, s.limit)
		return err
	})
	return result, err
}
