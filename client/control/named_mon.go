package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// ErrMonitorNotFound means the exact requested name is absent from the
// currently admitted MON map. No command has been sent.
var ErrMonitorNotFound = errors.New("ceph: named monitor not found")

// ErrMonitorTargetChanged means the independently received MON map no longer
// associates the requested name with the address selected for this operation.
// During admission no command has been sent. A later change can be the cause
// of an messenger.OutcomeUnknownError for a command whose transmission already started.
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
// leaves an messenger.OutcomeUnknownError and the command is never automatically replayed.
// The daemon requires MON read, write and execute capabilities for Tell.
func (c *Client) MonTellTo(ctx context.Context, name string, request ceph.Command) (ceph.Result, error) {
	var result ceph.Result
	if err := ctx.Err(); err != nil {
		return result, err
	}
	if c.core.Ctx.Err() != nil {
		return result, messenger.ErrClosed
	}
	if uint64(len(request.JSON))+uint64(len(request.Input))+256 > uint64(c.options.MaxFrameSize) {
		return result, fmt.Errorf("ceph: command exceeds frame limit: %w", messenger.ErrLimitExceeded)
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
	var object struct {
		Prefix string `json:"prefix"`
	}
	if err := json.Unmarshal(request.JSON, &object); err != nil || strings.TrimSpace(object.Prefix) == "" {
		return result, errors.New("ceph: command JSON requires a string prefix")
	}
	jsonCommand := string(request.JSON)
	input := append([]byte(nil), request.Input...)

	// Own setup before opening a socket, including a DialContext or handshake
	// still in progress when Close starts. Keep context methods and callbacks
	// outside c.mu; custom contexts and connections can invoke caller code.
	c.core.Mu.Lock()
	if c.core.Closed {
		c.core.Mu.Unlock()
		return result, messenger.ErrClosed
	}
	c.core.WG.Add(1)
	c.core.Mu.Unlock()
	defer c.core.WG.Done()
	operation, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(c.core.Ctx, cancel)
	defer func() { stop(); cancel() }()

	fsid, addresses, err := c.namedMonitorAddresses(operation, name)
	if err != nil {
		return result, c.core.NamedMonitorError(err)
	}
	var failures []error
	seen := make(map[ceph.Address]bool)
	for _, address := range addresses {
		if address.Type != 2 || !address.Endpoint.IsValid() || seen[address] {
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
		reply, err := s.Call(operation, command.TellCommand(fsid, []string{jsonCommand}, input))
		if err != nil {
			return result, c.core.NamedMonitorError(err)
		}
		code, msg, err := command.CommandReply(reply, c.options.MaxFrameSize)
		if err != nil {
			result.Data = append([]byte(nil), reply.Data...)
			cause := fmt.Errorf("%w: invalid command reply: %w", message.ErrFrame, err)
			s.Fail(cause)
			return result, &messenger.OutcomeUnknownError{Cause: cause}
		}
		result = ceph.Result{Data: append([]byte(nil), reply.Data...), Message: msg, Code: code}
		if code < 0 {
			return result, &ceph.CommandError{Code: code, Message: msg}
		}
		return result, nil
	}
	if len(failures) != 0 {
		return result, c.core.NamedMonitorError(errors.Join(failures...))
	}
	return result, errors.New("ceph: named monitor has no Messenger v2 address")
}

func (c *Client) namedMonitorAddresses(ctx context.Context, name string) (ceph.FSID, []ceph.Address, error) {
	for {
		primary, err := c.core.Monitor(ctx)
		if err != nil {
			return [16]byte{}, nil, err
		}
		c.core.Mu.Lock()
		if c.core.Closed {
			c.core.Mu.Unlock()
			return [16]byte{}, nil, messenger.ErrClosed
		}
		if c.core.AuthErr != nil {
			err = c.core.AuthErr
			c.core.Mu.Unlock()
			return [16]byte{}, nil, err
		}
		if c.core.Mon != primary || !c.core.MonReady || primary.Err() != nil {
			c.core.Mu.Unlock()
			continue
		}
		fsid := c.core.FSID
		for _, member := range c.core.MonMap.Members {
			if member.Name == name {
				addresses := append([]ceph.Address(nil), member.Addresses...)
				c.core.Mu.Unlock()
				return fsid, addresses, nil
			}
		}
		c.core.Mu.Unlock()
		return [16]byte{}, nil, fmt.Errorf("%w: %q", ErrMonitorNotFound, name)
	}
}

func (c *Client) openNamedMonitor(ctx context.Context, name string, fsid ceph.FSID, address ceph.Address) (_ *messenger.Session, err error) {
	return c.core.OpenPrivateMonitor(ctx, name, fsid, address, nil)
}
