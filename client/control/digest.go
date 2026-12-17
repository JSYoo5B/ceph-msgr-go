package control

import (
	"context"
	"encoding/json"

	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"

	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// DigestOptions bounds the unread full digest retained by a watch.
type DigestOptions struct {
	// MaxBufferedBytes bounds a conservative estimate of one unread digest:
	// 512 bytes plus the byte lengths of MonStatus and Health. The default is
	// the client's MaxFrameSize; accepted values are 1 KiB–1 GiB. This estimate
	// is not an exact Go heap measurement.
	MaxBufferedBytes uint32
}

// ClusterDigest contains the raw MON status and health buffers from one server
// publication. They are preserved without JSON validation or normalization.
// Both slices belong to the caller returned by Next.
type ClusterDigest struct {
	MonStatus json.RawMessage
	Health    json.RawMessage
}

// DigestStream receives periodic full cluster digests from the admitted MON.
// One unread pair is retained; a later digest replaces both buffers together.
// Concurrent Next calls each receive a digest at most once.
//
// Digest payloads have no subscription generation, correlated request ID,
// revision, cursor or FSID. A late response from a prior watch on the same MON
// session cannot be distinguished. Recovery resubscribes for a new full digest;
// intermediate publications and lossless delivery are not guaranteed. Close
// ends only this watch, without a remote unsubscribe. Accepted data drains
// before the stable first terminal error recorded by this watch.
type DigestStream struct {
	watch monSnapshotWatch[DigestStream]

	// Protected by client.Core.Mu.
	pending *ClusterDigest // nil means no unread digest; two empty buffers are valid.
}

func newDigestStream(c *Client, ctx context.Context, cancel context.CancelFunc, limit uint64) *DigestStream {
	s := &DigestStream{}
	s.watch = newMonSnapshotWatch(c, ctx, cancel, limit, &c.monWatches().digest, s, s.registerSource)
	return s
}

// registerSource subscribes to periodic full digests on an admitted MON session.
func (s *DigestStream) registerSource(ctx context.Context, monSession *messenger.Session, _ string) error {
	return s.watch.client.core.Subscribe(ctx, monSession, mon.ControlItems(cephmon.SubscribeItem{What: "mgrdigest"}))
}

// WatchDigest registers the client's single active cluster-digest watch.
// ctx governs the watch's full lifetime, including MON recovery; each Next
// context governs only that local wait. It submits no command, takes no command
// slot and does not open a MGR connection. Success registers a local worker,
// not a server permission or delivery acknowledgement. The MON determines the
// publication schedule; a new registration does not guarantee immediate data.
func (c *Client) WatchDigest(ctx context.Context, options DigestOptions) (*DigestStream, error) {
	return startSnapshot(ctx, c, options.MaxBufferedBytes, newDigestStream, (*DigestStream).state)
}

// Close releases the watch slot and joins its registration worker. The unread
// digest remains readable. ErrStreamClosed becomes the terminal cause only
// when no earlier cause was recorded.
func (s *DigestStream) Close() error {
	s.watch.closeWatch(ErrStreamClosed)
	return nil
}

// Next returns the latest unread full digest, transferring both buffers' ownership.
// A live context drains accepted data before returning the stable terminal cause.
// Cancellation affects only this call; an already canceled context consumes
// nothing. A pair of empty buffers is a valid full digest.
func (s *DigestStream) Next(ctx context.Context) (ClusterDigest, error) {
	return client.NextStreamItem(ctx, s.watch.client.core, s.watch.ctx, func() (ClusterDigest, bool, <-chan struct{}, error) {
		if s.pending != nil {
			next := *s.pending
			s.pending = nil
			return next, true, nil, nil
		}
		return ClusterDigest{}, false, s.watch.changed, s.watch.terminal
	}, s.watch.stop)
}

func (c *Client) handleDigest(source *messenger.Session, m message.Message) error {
	return handleSnapshot(c, source, &c.monWatches().digest, (*DigestStream).state, func() (mgr.Digest, uint64, error) {
		decoded, err := mgr.DecodeDigest(m, c.options.MaxFrameSize)
		bytes := uint64(512) + uint64(len(decoded.MonStatus)) + uint64(len(decoded.Health))

		return decoded, bytes, err
	}, func(s *DigestStream, decoded mgr.Digest) {
		s.pending = &ClusterDigest{MonStatus: decoded.MonStatus, Health: decoded.Health}
	})
}
func (s *DigestStream) state() *monSnapshotWatch[DigestStream] {
	return &s.watch
}
