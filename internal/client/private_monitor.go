package client

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// NamedMonitorError identifies client shutdown in the result of an operation
// on a private MON connection. Client cancellation can win the race with the
// session's messenger.ErrClosed result. It preserves every original cause and
// any transmission uncertainty while identifying shutdown to callers; it does
// not turn a prior refusal into cancel.
func (c *Core) NamedMonitorError(err error) error {
	if c.Ctx.Err() == nil || !errors.Is(err, context.Canceled) || errors.Is(err, messenger.ErrClosed) {
		return err
	}
	var unknown *messenger.OutcomeUnknownError
	if errors.As(err, &unknown) {
		return &messenger.OutcomeUnknownError{Cause: errors.Join(unknown.Cause, messenger.ErrClosed)}
	}
	return errors.Join(err, messenger.ErrClosed)
}

// OpenPrivateMonitor opens a private connection to the MON name at address.
// The private connection independently admits its MON before dispatching any
// operation payload: its MonMap must carry fsid and associate name with
// address, or the session fails with Config.MonitorTargetChanged. Once
// admitted, handle (when not nil) receives every other message. Its
// authentication never replaces the primary credentials. The core owns the
// returned session until it ends.
func (c *Core) OpenPrivateMonitor(ctx context.Context, name string, fsid ceph.FSID, address ceph.Address, handle func(message.Message) error) (_ *messenger.Session, err error) {
	// Tentacle's directed Tell connections start a full MON CephX exchange
	// with global ID zero. Their private credentials never replace c.Auth.
	auth, err := cephx.NewClient(c.Config.Identity, cephx.FromKey(c.Config.Key), 0)
	if err != nil {
		return nil, err
	}
	setup, release := c.LinkedContext(ctx)
	defer release()
	peerTransport, err := c.Open(setup, connect.DialAddress(address), policy.DialOptions{Target: address, Role: uint8(ceph.EntityTypeMon), Profile: c.Config.MonProfile, Auth: policy.MonAuth{Client: auth}})
	if err != nil {
		return nil, err
	}
	ready := make(chan struct{})
	var admitted sync.Once
	var verified bool // Accessed only by the session reader.
	config := c.SessionConfig()
	config.OnMessage = func(m message.Message) error {
		if m.Type != ceph.MonMapMessage {
			if verified && handle != nil {
				return handle(m)
			}
			return nil // No map/log subscriptions or shared-state publication.
		}
		if err := connect.ValidateMapMessageHeader(m); err != nil {
			return err
		}
		mon, err := maps.DecodeMon(m.Front, c.Config.MaxFrameSize)
		if err != nil {
			if errors.Is(err, ceph.ErrRelease) {
				return err
			}
			return fmt.Errorf("%w: invalid named MON map: %w", message.ErrFrame, err)
		}
		if mon.FSID != fsid {
			return fmt.Errorf("%w: named MON FSID mismatch", transport.ErrAuthentication)
		}
		for _, member := range mon.Members {
			if member.Name == name && slices.Contains(member.Addresses, address) {
				verified = true
				admitted.Do(func() { close(ready) })
				return nil
			}
		}
		return fmt.Errorf("%w: %q", c.Config.MonitorTargetChanged, name)
	}
	s := messenger.New(peerTransport, config)
	defer func() {
		if err != nil {
			s.Fail(err)
			s.Wait()
		}
	}()
	c.Mu.Lock()
	attached := c.Attach(s)
	c.Mu.Unlock()
	if !attached {
		return nil, messenger.ErrClosed
	}
	if err = s.Send(setup, mon.GetMonMap()); err == nil {
		err = WaitMonitorAdmission(setup, s, ready)
	}
	if err != nil {
		return nil, err
	}
	return s, nil
}
