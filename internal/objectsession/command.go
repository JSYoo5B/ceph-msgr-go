package objectsession

import (
	"context"
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// Command sends one local or PG tell and retains submission metadata on loss.
func (s *Session) Command(ctx context.Context, input ceph.Command, pg *osd.CommandPG) (osd.CommandResult, error) {
	var result osd.CommandResult
	id := s.owner.core.Identity()
	err := s.call(ctx, func() (message.Message, error) {
		if uint64(len(input.JSON))+uint64(len(input.Input))+256 > uint64(s.limit) {
			return message.Message{}, messenger.ErrLimitExceeded
		}
		object, err := command.TargetObject(input.JSON)
		if err != nil {
			return message.Message{}, err
		}
		var pgid string
		if pg != nil {
			if pg.Primary != s.target.ID {
				return message.Message{}, osd.ErrCommandTarget
			}
			pgid = fmt.Sprintf("%d.%x", pg.Pool, pg.Seed)
		}
		if !command.TargetsPG(object, pgid) {
			return message.Message{}, osd.ErrCommandTarget
		}
		return command.TellCommand(id.FSID, []string{string(input.JSON)}, append([]byte(nil), input.Input...)), nil
	}, func(tid uint64) {
		result.Submission = osd.CommandSubmission{Transaction: tid, GlobalID: id.GlobalID, OSD: s.target.ID, PG: pg}
	}, func(reply message.Message) error {
		var err error
		result.Result, err = command.TargetReply(reply, s.limit)
		if err != nil {
			return s.invalid(err)
		}
		if result.Code < 0 {
			return &ceph.CommandError{Code: result.Code, Message: result.Message}
		}
		return nil
	})
	return result, err
}
