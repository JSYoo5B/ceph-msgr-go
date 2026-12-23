package control

import (
	"context"

	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// PoolStats asks the admitted MON for statistics of 1 to 1,048,576 nonempty
// pool names within MaxFrameSize. Keep names unchanged until the call returns.
// Repeated names share one result. Unknown pools and pools without statistics
// are omitted. The caller owns the returned data and handles reporting lag,
// replication scaling and rates.
//
// The MON silently ignores requests without pg read capability or with a
// different cluster FSID. Use a bounded context. If the session stays open,
// an unanswered call ends when ctx does, with a messenger.OutcomeUnknownError
// wrapping the context error after send. This read is never retried. A malformed
// reply or mismatched FSID fails the session. Size limits are reported through
// messenger.ErrLimitExceeded.
func (c *Client) PoolStats(ctx context.Context, names []string) (cephmon.PoolStatsResult, error) {
	var empty cephmon.PoolStatsResult
	if err := c.core.AcquireCall(ctx, nil); err != nil {
		return empty, err
	}
	defer c.core.ReleaseCall()
	c.core.Mu.Lock()
	req := cephmon.MonGetPoolStats{FSID: c.core.FSID, Pools: names}
	c.core.Mu.Unlock()
	msg, err := mon.EncodeGetPoolStats(req, c.options.MaxFrameSize)
	if err != nil {
		return empty, err
	}
	s, reply, err := c.core.CallMonitor(ctx, msg)
	if err != nil {
		return empty, err
	}
	result, err := mon.DecodeGetPoolStatsReply(reply, req, c.options.MaxFrameSize)
	if err != nil {
		s.Fail(err)
		return empty, &messenger.OutcomeUnknownError{Cause: err}
	}
	return result, nil
}
