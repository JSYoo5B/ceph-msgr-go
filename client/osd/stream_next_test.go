package osd

import (
	"context"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
)

// nextStreamFixtures supplies the OSD map stream to the same cancellation,
// concurrency and lifetime tests that client/control runs on MON watches.
var nextStreamFixtures = map[string]clienttest.StreamFactory{
	"OSD map": func(lifetime, ctx context.Context, cancel context.CancelFunc) clienttest.StreamCase {
		c := &clientRef{core: &client.Core{Ctx: lifetime, Auth: &cephx.Client{}}}
		s := &MapStream{client: c, ctx: ctx, cancel: cancel, changed: make(chan struct{})}
		return clienttest.StreamCase{
			Next:   func(ctx context.Context) error { _, err := s.Next(ctx); return err },
			Accept: func() { s.queue = []queuedOSDMap{{}} }, Stop: s.stop, Lock: &c.core.Mu,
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
