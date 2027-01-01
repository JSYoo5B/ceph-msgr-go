package control

import (
	"context"
	"errors"
	"fmt"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"

	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// Statfs asks the admitted MON for cluster-wide usage (dataPool nil, as
// librados cluster_stat) or for one pool's usage (as libcephfs statfs of a data
// pool). The MON has no error field: with insufficient "pg" read capability, an
// FSID mismatch or a removed pool it ignores the request and sends nothing, so
// the call then ends only when ctx does, as a messenger.OutcomeUnknownError (the request
// was sent but read-only, so nothing changed). Nothing is retried.
//
// The figures are returned unscaled (replication and CephFS rounding stay with
// the caller). A reply with another FSID or size fails the session as a
// protocol error. The FSID-mismatch ignore and a connected MON that dies
// during a request are not verified natively. Source:
// ceph/ceph/blob/v20.2.4/src/messages/MStatfs.h,
// ceph/ceph/blob/v20.2.4/src/messages/MStatfsReply.h and
// ceph/ceph/blob/v20.2.4/src/mon/MgrStatMonitor.cc (preprocess_statfs).
func (c *Client) Statfs(ctx context.Context, dataPool *int64) (cephmon.StatfsReplyResult, error) {
	var result cephmon.StatfsReplyResult
	if dataPool != nil && *dataPool < 0 {
		return result, errors.New("ceph: statfs pool id must not be negative")
	}
	if err := c.core.AcquireCall(ctx, nil); err != nil {
		return result, err
	}
	defer c.core.ReleaseCall()
	c.core.Mu.Lock()
	fsid := c.core.FSID
	c.core.Mu.Unlock()
	msg := mon.Statfs(fsid, dataPool)
	s, reply, err := c.core.CallMonitor(ctx, msg)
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
	return decoded, nil
}
