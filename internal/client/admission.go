package client

import (
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// monAdmission owns the candidate-local message state of one MON dial
// candidate until its first accepted MonMap. Before admission it drops
// subscription payloads and retains at most one early MgrMap, the highest
// epoch seen, because a MON can send mgrmap before monmap. The first MonMap
// the client accepts establishes cluster and release identity: that already
// validated map becomes the admission result, the retained MgrMap is applied
// and ready closes.
//
// The core still owns publication of tickets and readiness, stale-session
// checks, the auth-epoch refresh barrier and rollback to the previous session.
// Only the candidate's session reader calls handle, so the fields below need
// no lock; ConnectMonitor reads the result only after ready closes.
type monAdmission struct {
	client  *Core
	session *messenger.Session
	ready   chan struct{}

	admitted      bool
	monMap        maps.Mon // first accepted MonMap; valid once ready is closed
	bufferedMgr   *message.Message
	bufferedEpoch uint32
}

func newMonAdmission(c *Core) *monAdmission {
	return &monAdmission{client: c, ready: make(chan struct{})}
}

// result returns the candidate's first accepted MonMap. Call it only after
// ready has closed.
func (a *monAdmission) result() maps.Mon { return a.monMap }

// handle is the candidate session's message callback. A message type that a
// registered kind handles (Hooks.MonTypes) is a subscription payload.
func (a *monAdmission) handle(m message.Message) error {
	c, s := a.client, a.session
	if handle := c.monHandler(m.Type); handle != nil {
		if !a.admitted {
			return nil
		}
		return handle(s, m)
	}
	if m.Type == ceph.MgrMapMessage && !a.admitted {
		return a.bufferManagerMap(m)
	}
	accepted, err := c.HandleMap(s, m)
	if err != nil {
		a.bufferedMgr = nil
		return err
	}
	if accepted == nil || a.admitted {
		return nil
	}
	a.admitted, a.monMap = true, *accepted
	if buffered := a.bufferedMgr; buffered != nil {
		a.bufferedMgr = nil
		if _, err := c.HandleMap(s, *buffered); err != nil {
			return err
		}
	}
	close(a.ready)
	return nil
}

// bufferManagerMap validates an early MgrMap from the current candidate and
// keeps it only when its epoch is not older than the retained one.
func (a *monAdmission) bufferManagerMap(m message.Message) error {
	c := a.client
	c.Mu.Lock()
	current := c.Mon == a.session
	c.Mu.Unlock()
	if !current {
		return nil
	}
	if err := connect.ValidateMapMessageHeader(m); err != nil {
		a.bufferedMgr = nil
		return err
	}
	mgr, err := maps.DecodeMgr(m.Front, c.Config.MaxFrameSize)
	if err != nil {
		a.bufferedMgr = nil
		return fmt.Errorf("%w: invalid MGR map: %w", message.ErrFrame, err)
	}
	if a.bufferedMgr == nil || mgr.Epoch >= a.bufferedEpoch {
		a.bufferedMgr = &message.Message{Type: m.Type, Front: m.Front}
		a.bufferedEpoch = mgr.Epoch
	}
	return nil
}
