package control

import (
	"context"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
)

func streamTestClient(lifetime context.Context) *Client {
	return &Client{core: &client.Core{Ctx: lifetime, Auth: &cephx.Client{}}}
}

// Each adapter uses the real stream implementation, including its queue and
// stop method. Empty maps, digests and batches must not become "no item".
var nextStreamFixtures = map[string]clienttest.StreamFactory{
	"config": func(lifetime, ctx context.Context, cancel context.CancelFunc) clienttest.StreamCase {
		c := streamTestClient(lifetime)
		s := newConfigStream(c, ctx, cancel, 0)
		return clienttest.StreamCase{
			Next:   func(ctx context.Context) error { _, err := s.Next(ctx); return err },
			Accept: func() { s.pending = map[string]string{} }, Stop: s.watch.stop, Lock: &c.core.Mu,
		}
	},
	"digest": func(lifetime, ctx context.Context, cancel context.CancelFunc) clienttest.StreamCase {
		c := streamTestClient(lifetime)
		s := newDigestStream(c, ctx, cancel, 0)
		return clienttest.StreamCase{
			Next:   func(ctx context.Context) error { _, err := s.Next(ctx); return err },
			Accept: func() { s.pending = &ClusterDigest{} }, Stop: s.watch.stop, Lock: &c.core.Mu,
		}
	},
	"service map": func(lifetime, ctx context.Context, cancel context.CancelFunc) clienttest.StreamCase {
		c := streamTestClient(lifetime)
		s := newServiceMapStream(c, ctx, cancel, 0)
		return clienttest.StreamCase{
			Next:   func(ctx context.Context) error { _, err := s.Next(ctx); return err },
			Accept: func() { s.pending = &ServiceMap{} }, Stop: s.watch.stop, Lock: &c.core.Mu,
		}
	},
	"log": func(lifetime, ctx context.Context, cancel context.CancelFunc) clienttest.StreamCase {
		c := streamTestClient(lifetime)
		s := &LogStream{client: c, ctx: ctx, cancel: cancel, changed: make(chan struct{})}
		return clienttest.StreamCase{
			Next:   func(ctx context.Context) error { _, err := s.Next(ctx); return err },
			Accept: func() { s.queue = []queuedLogBatch{{}} }, Stop: s.stop, Lock: &c.core.Mu,
		}
	},
}

func TestStreamNextCanceledWaitPreservesEmptyItemAndFirstCause(t *testing.T) {
	clienttest.StreamNextCanceledWait(t, nextStreamFixtures)
}

func TestStreamNextConcurrentWaitersTransferEmptyItemOnce(t *testing.T) {
	clienttest.StreamNextConcurrentCallers(t, nextStreamFixtures)
}

func TestStreamNextLifetimeStopRunsOutsideClientLock(t *testing.T) {
	clienttest.StreamNextLifetimeStop(t, nextStreamFixtures)
}
