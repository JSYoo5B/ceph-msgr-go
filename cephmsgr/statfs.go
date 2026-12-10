package cephmsgr

import (
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// StatfsResult is the MON's MStatfsReply. The three sizes are KiB; Version is
// the committed map version the answer was taken at. The figures come from the
// MGR stat service and lag the cluster by its reporting period.
type StatfsResult struct {
	Version                      uint64
	KB, KBUsed, KBAvail, Objects uint64
}

// Statfs asks the admitted MON for cluster-wide usage (dataPool nil, as
// librados cluster_stat) or for one pool's usage (as libcephfs statfs of a data
// pool). The MON has no error field: with insufficient "pg" read capability, an
// FSID mismatch or a removed pool it ignores the request and sends nothing, so
// the call then ends only when ctx does, as an messenger.OutcomeUnknownError (the request
// was sent but read-only, so nothing changed). Nothing is retried.
//
// The figures are returned unscaled (replication and CephFS rounding stay with
// the caller). A reply with another FSID or size fails the session as a
// protocol error. The FSID-mismatch ignore and a connected MON that dies
// during a request are not verified natively. Source:
// ceph/ceph/blob/v20.2.4/src/messages/MStatfs.h,
// ceph/ceph/blob/v20.2.4/src/messages/MStatfsReply.h and
// ceph/ceph/blob/v20.2.4/src/mon/MgrStatMonitor.cc (preprocess_statfs).
func (c *Client) Statfs(ctx context.Context, dataPool *int64) (StatfsResult, error) {
	var result StatfsResult
	if dataPool != nil && *dataPool < 0 {
		return result, errors.New("ceph: statfs pool id must not be negative")
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	if c.core.Ctx.Err() != nil {
		return result, messenger.ErrClosed
	}
	select {
	case c.core.Calls <- struct{}{}:
		defer func() { <-c.core.Calls }()
	case <-ctx.Done():
		return result, ctx.Err()
	case <-c.core.Ctx.Done():
		return result, messenger.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	if c.core.Ctx.Err() != nil {
		return result, messenger.ErrClosed
	}
	c.core.Mu.Lock()
	fsid := c.core.FSID
	c.core.Mu.Unlock()
	msg := mon.Statfs(fsid, dataPool)
	var s *messenger.Session
	var reply message.Message
	var err error
	for {
		if s, err = c.core.Monitor(ctx); err != nil {
			return result, err
		}
		reply, err = s.Call(ctx, msg)
		var unknown *messenger.OutcomeUnknownError
		if errors.Is(err, messenger.ErrRetired) && !errors.As(err, &unknown) {
			continue
		}
		break
	}
	if err != nil {
		return result, err
	}
	decoded, err := mon.DecodeStatfsReply(reply, c.options.MaxFrameSize)
	if err != nil || decoded.FSID != fsid {
		if err == nil {
			err = errors.New("reply FSID differs from the cluster")
		}
		cause := fmt.Errorf("%w: invalid statfs reply: %w", message.ErrFrame, err)
		s.Fail(cause)
		return result, &messenger.OutcomeUnknownError{Cause: cause}
	}
	return StatfsResult{Version: decoded.Version, KB: decoded.KB, KBUsed: decoded.KBUsed, KBAvail: decoded.KBAvail, Objects: decoded.Objects}, nil
}
