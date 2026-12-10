package cephmsgr

import (
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"sync/atomic"
)

// PingMonitor sends one MPing to the exact bare name in the admitted MonMap
// and returns the reply's raw string bytes. It does not interpret the MON's
// JSON. A separately authenticated connection independently verifies the FSID,
// supported release and name-to-address association before sending the ping.
// The primary identity, subscriptions and command transaction IDs are preserved.
//
// MPing has no transaction correlation: each invocation owns one connection
// and sends one ping. Parallel invocations share MaxInFlight with commands.
// ctx governs admission, setup, transmission and the reply wait; Client.Close
// joins cleanup. After queue admission, loss or cancellation without a valid
// reply returns messenger.OutcomeUnknownError, even though this operation is read-only.
// No endpoint fallback, automatic retry or remote cancellation is performed.
//
// It is the Messenger primitive behind go-ceph rados.Conn.PingMonitor, not a
// MON command or a Messenger keepalive. Only the selected member's first valid
// v2 address is attempted, with the client's connection mode and no downgrade;
// a native MON's ability to answer a ping before command capability checks
// does not bypass this admission. A failure before queue admission is known
// unsent. Both directions are message type 2 with TID zero; the MON's reply
// is version 1 with compat 0, one bounded Ceph string in the front and no
// middle or data. Empty and binary strings are returned as sent. A valid
// accepted reply is kept when it races local cancellation or teardown.
// Source: ceph/ceph/blob/v20.2.4/src/messages/MPing.h and
// ceph/ceph/blob/v20.2.4/src/mon/Monitor.cc (handle_ping).
func (c *Client) PingMonitor(ctx context.Context, name string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.core.Ctx.Err() != nil {
		return nil, messenger.ErrClosed
	}
	select {
	case c.core.Calls <- struct{}{}:
		defer func() { <-c.core.Calls }()
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.core.Ctx.Done():
		return nil, messenger.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.core.Mu.Lock()
	if c.core.Closed {
		c.core.Mu.Unlock()
		return nil, messenger.ErrClosed
	}
	c.core.WG.Add(1)
	c.core.Mu.Unlock()
	defer c.core.WG.Done()
	operation, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(c.core.Ctx, cancel)
	defer func() { stop(); cancel() }()

	fsid, addresses, err := c.namedMonitorAddresses(operation, name)
	if err != nil {
		return nil, c.core.NamedMonitorError(err)
	}
	var address ceph.Address
	for _, candidate := range addresses {
		if candidate.Type == 2 && candidate.Endpoint.IsValid() {
			address = candidate
			break
		}
	}
	if !address.Endpoint.IsValid() {
		return nil, errors.New("ceph: named monitor has no Messenger v2 address")
	}
	response := make(chan []byte, 1)
	var armed atomic.Bool
	s, err := c.core.OpenPrivateMonitor(operation, name, fsid, address, func(m message.Message) error {
		if !armed.Load() {
			return nil
		}
		raw, err := mon.PingReply(m, c.options.MaxFrameSize)
		if err != nil {
			return fmt.Errorf("%w: invalid MON ping reply: %w", message.ErrFrame, err)
		}
		select {
		case response <- raw:
		default:
		}
		return nil
	})
	if err != nil {
		return nil, c.core.NamedMonitorError(err)
	}
	defer func() { s.Fail(messenger.ErrClosed); s.Wait() }()
	armed.Store(true)
	if err := s.Send(operation, mon.Ping()); err != nil {
		return nil, c.core.NamedMonitorError(err)
	}
	select {
	case raw := <-response:
		return raw, nil
	case <-s.Done():
	case <-operation.Done():
	}
	// A fully decoded reply wins over concurrent cancellation or source loss.
	select {
	case raw := <-response:
		return raw, nil
	default:
	}
	cause := s.Err()
	if cause == nil || !client.FatalSessionError(cause) && operation.Err() != nil {
		cause = operation.Err()
	}
	return nil, &messenger.OutcomeUnknownError{Cause: c.core.NamedMonitorError(cause)}
}
