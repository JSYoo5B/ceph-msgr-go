package cephmsgr

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"slices"
	"strings"
	"sync"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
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
		return result, c.namedMonitorError(err)
	}
	var failures []error
	seen := make(map[ceph.Address]bool)
	for _, address := range addresses {
		if address.Type != 2 || !address.Endpoint.IsValid() || seen[address] {
			continue
		}
		seen[address] = true
		if err := operation.Err(); err != nil {
			return result, c.namedMonitorError(errors.Join(append(failures, err)...))
		}
		s, err := c.openNamedMonitor(operation, name, fsid, address)
		if err != nil {
			failures = append(failures, err)
			if operation.Err() != nil || !retryableSetup(err) {
				return result, c.namedMonitorError(errors.Join(failures...))
			}
			continue
		}
		// This connection serves one command. Its lifetime extends through
		// cleanup, including a started write or a pending reply on cancellation.
		defer func() { s.Fail(messenger.ErrClosed); s.Wait() }()
		reply, err := s.Call(operation, command.TellCommand(fsid, []string{jsonCommand}, input))
		if err != nil {
			return result, c.namedMonitorError(err)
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
		return result, c.namedMonitorError(errors.Join(failures...))
	}
	return result, errors.New("ceph: named monitor has no Messenger v2 address")
}

func (c *Client) namedMonitorError(err error) error {
	// Client cancellation can win the race with the session's messenger.ErrClosed result.
	// Preserve every original cause and any transmission uncertainty while
	// identifying shutdown to callers; do not turn a prior refusal into cancel.
	if c.core.Ctx.Err() == nil || !errors.Is(err, context.Canceled) || errors.Is(err, messenger.ErrClosed) {
		return err
	}
	var unknown *messenger.OutcomeUnknownError
	if errors.As(err, &unknown) {
		return &messenger.OutcomeUnknownError{Cause: errors.Join(unknown.Cause, messenger.ErrClosed)}
	}
	return errors.Join(err, messenger.ErrClosed)
}

func (c *Client) namedMonitorAddresses(ctx context.Context, name string) ([16]byte, []ceph.Address, error) {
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

func (c *Client) openNamedMonitor(ctx context.Context, name string, fsid [16]byte, address ceph.Address) (_ *messenger.Session, err error) {
	return c.openPrivateMonitor(ctx, name, fsid, address, nil)
}

// The private connection independently admits its MON before dispatching any
// operation payload. Its authentication never replaces the primary credentials.
func (c *Client) openPrivateMonitor(ctx context.Context, name string, fsid [16]byte, address ceph.Address, handle func(message.Message) error) (_ *messenger.Session, err error) {
	// Tentacle's directed Tell connections start a full MON CephX exchange
	// with global ID zero. Their private credentials never replace c.auth.
	auth, err := cephx.NewClient(c.options.Identity, cephx.FromKey(c.options.Key), 0)
	if err != nil {
		return nil, err
	}
	setup, release := c.core.LinkedContext(ctx)
	defer release()
	peerTransport, err := c.core.Open(setup, connect.DialAddress(address), address, 1, 0, policy.MonAuth{Client: auth, MDSMaps: c.options.EnableMDSMaps, OSDCachePools: c.options.EnableOSDCachePools, ReplicatedPGV8: c.options.EnableOSD && c.options.OSDProfile.replicatedPG()})
	if err != nil {
		return nil, err
	}
	ready := make(chan struct{})
	var admitted sync.Once
	var verified bool // Accessed only by the session reader.
	s := messenger.New(peerTransport, c.core.SessionConfig(), func(m message.Message) error {
		if m.Type != ceph.MonMapMessage {
			if verified && handle != nil {
				return handle(m)
			}
			return nil // No map/log subscriptions or shared-state publication.
		}
		if err := connect.ValidateMapMessageHeader(m); err != nil {
			return err
		}
		mon, err := maps.DecodeMon(m.Front)
		if err != nil {
			if errors.Is(err, maps.ErrRelease) {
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
		return fmt.Errorf("%w: %q", ErrMonitorTargetChanged, name)
	}, nil)
	defer func() {
		if err != nil {
			s.Fail(err)
			s.Wait()
		}
	}()
	c.core.Mu.Lock()
	attached := c.core.Attach(s)
	c.core.Mu.Unlock()
	if !attached {
		return nil, messenger.ErrClosed
	}
	if err = s.Send(setup, mon.GetMonMap()); err == nil {
		err = client.WaitMonitorAdmission(setup, s, ready)
	}
	if err != nil {
		return nil, err
	}
	return s, nil
}
