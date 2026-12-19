package client

import (
	"context"
	"errors"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// serviceRefusal is the refusal state of one service setup across the attempts it
// makes before writing a command: the next backoff and the last refusal.
type serviceRefusal struct {
	backoff time.Duration
	last    error
}

// ended returns err joined with the last refusal when err is the end of ctx,
// so a setup that ends while it presents a refused authorizer again returns
// both causes, wherever in the next attempt the context ended.
func (r *serviceRefusal) ended(ctx context.Context, err error) error {
	if err == nil || r.last == nil || ctx.Err() == nil || !errors.Is(err, ctx.Err()) {
		return err
	}
	return errors.Join(err, r.last)
}

// Wait only when every address refused the authorizer. A service may
// still be fetching rotating secrets after a MON election. On wakeup the
// caller rechecks MON admission and builds a fresh authorizer before any
// request can be written.
func (c *Core) awaitServiceRefusal(ctx context.Context, changed <-chan struct{}, refusal *serviceRefusal, failures []error) error {
	failed := failures[0]
	if len(failures) > 1 {
		failed = errors.Join(failures...)
	}
	for _, err := range failures {
		var refused *ceph.AuthenticationError
		if !errors.As(err, &refused) {
			return failed
		}
	}
	refusal.last = failed
	if refusal.backoff <= 0 {
		refusal.backoff = serviceRefusalInitialBackoff
	}
	timer := time.NewTimer(refusal.backoff)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-changed:
	case <-ctx.Done():
		return ctx.Err()
	case <-c.Ctx.Done():
		return messenger.ErrClosed
	}
	refusal.backoff = min(2*refusal.backoff, serviceRefusalMaxBackoff)
	return nil
}

// A stock client's messenger retries a connection whose authentication the
// service refused, from ms_initial_backoff (0.2 s) doubling to ms_max_backoff
// (15 s): ProtocolV2::handle_auth_bad_method faults the connection while it is
// still connecting, and ProtocolV2::_fault reconnects a connecting lossy
// connection with that backoff instead of resetting it
// (ceph/ceph/blob/v20.2.4/src/msg/async/ProtocolV2.cc,
// ceph/ceph/blob/v20.2.4/src/common/options/global.yaml.in).
const (
	serviceRefusalInitialBackoff = 200 * time.Millisecond
	serviceRefusalMaxBackoff     = 15 * time.Second
)
