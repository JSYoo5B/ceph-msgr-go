package control

import (
	"context"
	"errors"
	"fmt"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// ErrMonitorNotFound means the exact requested name is absent from the
// currently admitted MON map. No command has been sent.
var ErrMonitorNotFound = errors.New("ceph: named monitor not found")

// ErrMonitorTargetChanged means the independently received MON map no longer
// associates the requested name with the address selected for this operation.
// During admission no command has been sent. A later change can be the cause
// of a messenger.OutcomeUnknownError for a command whose transmission already started.
var ErrMonitorTargetChanged = errors.New("ceph: named monitor target changed")

// MonTellTo sends a daemon-local command to one named MON through a separately
// authenticated connection. name is the exact bare MonMap name, such as "a";
// no prefix removal, numeric-rank interpretation or wildcard expansion occurs.
// The primary MON/MGR connections, authentication identity and log watch are
// preserved. The main MON must first be admitted, and the target independently
// proves the same FSID, supported release and name-to-address association.
//
// ctx governs this whole operation. ConnectTimeout bounds each endpoint's
// setup, not the subsequent command wait. An unavailable named MON is never
// replaced with another MON. After transmission starts, cancellation or loss
// leaves a messenger.OutcomeUnknownError and the command is never automatically replayed.
// The daemon requires MON read, write and execute capabilities for Tell.
func (c *Client) MonTellTo(ctx context.Context, name string, request ceph.Command) (ceph.Result, error) {
	var result ceph.Result
	lease, err := c.reserveCommand(ctx, request)
	if err != nil {
		return result, err
	}
	defer lease.Release()
	if err := c.core.AcquireCall(ctx, nil); err != nil {
		return result, err
	}
	defer c.core.ReleaseCall()
	jsonCommand := string(request.JSON)
	input := append([]byte(nil), request.Input...)

	operation, release, err := c.beginMonitorOperation(ctx)
	if err != nil {
		return result, err
	}
	defer release()

	fsid, addresses, err := c.namedMonitorAddresses(operation, name)
	if err != nil {
		return result, c.core.NamedMonitorError(err)
	}
	var failures []error
	seen := make(map[ceph.Address]bool)
	for _, address := range addresses {
		if address.Type != ceph.AddressMsgr2 || !address.Endpoint.IsValid() || seen[address] {
			continue
		}
		seen[address] = true
		if err := operation.Err(); err != nil {
			return result, c.core.NamedMonitorError(errors.Join(append(failures, err)...))
		}
		s, err := c.openNamedMonitor(operation, name, fsid, address)
		if err != nil {
			failures = append(failures, err)
			if operation.Err() != nil || !messenger.RetryableSetupError(err) {
				return result, c.core.NamedMonitorError(errors.Join(failures...))
			}
			continue
		}
		// This connection serves one command. Its lifetime extends through
		// cleanup, including a started write or a pending reply on cancellation.
		defer func() { s.Fail(messenger.ErrClosed); s.Wait() }()
		reply, err := s.Call(lease.Context(operation), command.TellCommand(fsid, []string{jsonCommand}, input))
		if err != nil {
			return result, c.core.NamedMonitorError(err)
		}
		return c.commandResult(s, reply)
	}
	if len(failures) != 0 {
		return result, c.core.NamedMonitorError(errors.Join(failures...))
	}
	return result, errors.New("ceph: named monitor has no Messenger v2 address")
}

// Own private MON setup through transport cleanup. Context methods and
// callbacks run outside the core lock. ConnectTimeout applies per dial.
func (c *Client) beginMonitorOperation(ctx context.Context) (context.Context, func(), error) {
	if err := c.core.BeginSetup(); err != nil {
		return nil, nil, err
	}
	operation, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(c.core.Ctx, cancel)
	return operation, func() { stop(); cancel(); c.core.WG.Done() }, nil
}

func (c *Client) namedMonitorAddresses(ctx context.Context, name string) (ceph.FSID, []ceph.Address, error) {
	if err := c.lockNamedMap(ctx); err != nil {
		return ceph.FSID{}, nil, err
	}
	defer c.core.Mu.Unlock()
	for _, member := range c.core.MonMap.Members {
		if member.Name == name {
			return c.core.FSID, append([]ceph.Address(nil), member.Addresses...), nil
		}
	}
	return ceph.FSID{}, nil, fmt.Errorf("%w: %q", ErrMonitorNotFound, name)
}

func (c *Client) openNamedMonitor(ctx context.Context, name string, fsid ceph.FSID, address ceph.Address) (_ *messenger.Session, err error) {
	return c.core.OpenPrivateMonitor(ctx, name, fsid, address, nil)
}

// lockNamedMap returns with the core lock held on success. Both named
// lookups must read a map admitted by the selected primary.
func (c *Client) lockNamedMap(ctx context.Context) error {
	primary, err := c.core.Monitor(ctx)
	if err != nil {
		return err
	}
	return c.lockMapForPrimary(ctx, primary)
}

// A replacement between Monitor and the map read requires fresh admission.
// Never wait for the replacement while holding the map lock.
func (c *Client) lockMapForPrimary(ctx context.Context, primary *messenger.Session) error {
	for {
		c.core.Mu.Lock()
		switch {
		case c.core.Closed:
			c.core.Mu.Unlock()
			return messenger.ErrClosed
		case c.core.AuthErr != nil:
			err := c.core.AuthErr
			c.core.Mu.Unlock()
			return err
		case c.core.Mon == primary && c.core.MonReady && primary.Err() == nil:
			return nil
		}
		c.core.Mu.Unlock()
		var err error
		primary, err = c.core.Monitor(ctx)
		if err != nil {
			return err
		}
	}
}
