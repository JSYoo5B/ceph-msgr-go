package control

import (
	"context"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
)

// ErrManagerNotFound means the exact requested name is absent from the last
// authenticated MgrMap. No command was sent.
var ErrManagerNotFound = errors.New("ceph: named manager not found")

// ErrManagerNotActive means the requested name is not the available active
// daemon. A standby tell is doubly impossible: the MgrMap publishes no standby
// command address (StandbyInfo carries only gid/name/modules/features), and a
// standby ceph-mgr dispatches no network commands (MgrStandby handles only
// MgrMap messages). No command was sent.
var ErrManagerNotActive = errors.New("ceph: named manager is not active")

// ErrManagerTargetChanged means the active daemon binding selected for a named
// tell changed before completion. A started command also returns an
// messenger.OutcomeUnknownError; the library never substitutes another active daemon.
var ErrManagerTargetChanged = fmt.Errorf("ceph: named manager target changed: %w", ErrManagerChanged)

// MgrTellTo sends a daemon-local command to the exact bare name of the current
// available active MGR. It shares the ordinary MGR session and service ticket.
// Empty names, prefix removal, rank interpretation, wildcards and standby
// connections are unsupported. A standby name is rejected locally rather than
// waiting for that daemon to become active.
//
// The operation binds the selected name, daemon GID, exact map address vector
// and authenticated client identity. A changed binding never selects another
// active daemon. ctx governs setup and the local reply wait; after transmission
// starts cancellation or loss leaves a messenger.OutcomeUnknownError. No uncertain
// command is replayed. The server requires allow-all MGR capabilities for tell.
//
// The binding is fixed after command-slot admission, before MGR setup, and is
// checked at the shared session writer before each write: a changed name,
// GID, v2 address vector or client identity refuses an unstarted call with
// ErrManagerTargetChanged, and a name change alone retires the old session.
// Epoch-only updates, standby changes and ticket renewal with the same
// GlobalID preserve the binding. If the session retires before transmission,
// even with the binding unchanged, the call can return messenger.ErrRetired.
// MgrTellTo does not retry it on a replacement session.
// Discarded v1 addresses are outside the binding. Loss of
// the MGR connection while the same daemon stays active is not a target
// change: a started call returns a messenger.OutcomeUnknownError caused by the
// connection error and is not sent again on the next session.
//
// The wire form is TellCommand (MCommand with the nonzero cluster FSID, which
// selects the manager's admin-socket path), never MMgrCommand or a zero-FSID
// MCommand, which route to modules. Native MgrClient retransmits pending
// commands on reconnect; this client deliberately does not. Source:
// ceph/ceph/blob/v20.2.4/src/mgr/MgrClient.cc,
// ceph/ceph/blob/v20.2.4/src/mgr/DaemonServer.cc and
// ceph/ceph/blob/v20.2.4/src/mon/MgrMap.h. Not supported: standby command
// service, arbitrary named-daemon address discovery and typed manager
// operations; manager replacement during an applied tell is not verified.
func (c *Client) MgrTellTo(ctx context.Context, name string, command ceph.Command) (ceph.Result, error) {
	if err := ctx.Err(); err != nil {
		return ceph.Result{}, err
	}
	if c.core.Ctx.Err() != nil {
		return ceph.Result{}, messenger.ErrClosed
	}
	if name == "" {
		return ceph.Result{}, errors.New("ceph: named manager requires an exact nonempty name")
	}
	return c.command(ctx, command, managerTell, name)
}

func (c *Client) namedManagerBinding(ctx context.Context, name string) (*client.ManagerBinding, error) {
	for {
		primary, err := c.core.Monitor(ctx)
		if err != nil {
			return nil, err
		}
		c.core.Mu.Lock()
		if c.core.Closed {
			c.core.Mu.Unlock()
			return nil, messenger.ErrClosed
		}
		if c.core.AuthErr != nil {
			err = c.core.AuthErr
			c.core.Mu.Unlock()
			return nil, err
		}
		if c.core.Mon != primary || !c.core.MonReady || primary.Err() != nil {
			c.core.Mu.Unlock()
			continue
		}
		m, changed := c.core.MgrMap, c.core.Changed
		if m.Epoch == 0 {
			c.core.Mu.Unlock()
			select {
			case <-changed:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-c.core.Ctx.Done():
				return nil, messenger.ErrClosed
			}
		}
		if m.Name == name && m.Available {
			b := client.BindManager(m, c.core.Auth.GlobalID)
			c.core.Mu.Unlock()
			return &b, nil
		}
		found := m.Name == name
		for _, standby := range m.Standbys {
			found = found || standby.Name == name
		}
		c.core.Mu.Unlock()
		if found {
			return nil, fmt.Errorf("%w: %q", ErrManagerNotActive, name)
		}
		return nil, fmt.Errorf("%w: %q", ErrManagerNotFound, name)
	}
}
