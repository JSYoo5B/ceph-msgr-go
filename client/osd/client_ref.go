package osd

import (
	"errors"
	"sync/atomic"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// clientRef is what the OSD and MON OSD map code of this package keeps of a
// control.Client: the client, its core and its resolved options, which that code
// reads and never changes. refOf returns the one clientRef of a client.
type clientRef struct {
	owner   *control.Client
	core    *client.Core
	options *control.Options
}

var clientRefKind = client.NewKind[clientRef]("OSD and MON OSD map reference")

func refOf(owner *control.Client) *clientRef {
	core := client.Of(owner)
	return clientRefKind.Of(core, func() (*clientRef, client.Hooks) {
		return &clientRef{owner: owner, core: core, options: client.OptionsOf[control.Client, control.Options](owner)}, client.Hooks{}
	})
}

// The state below is kept beside the client core as client kinds, never as
// fields of control.Client.

// osdMapWatchState holds the MON OSDMap watch of a client.
type osdMapWatchState struct {
	watch *OSDMapStream
}

var osdMapWatchKind = client.NewKind[osdMapWatchState]("MON OSDMap watch")

func (c *clientRef) osdMaps() *osdMapWatchState {
	return osdMapWatchKind.Of(c.core, func() (*osdMapWatchState, client.Hooks) {
		w := &osdMapWatchState{}
		return w, client.Hooks{
			MonTypes:     []uint16{ceph.OSDMapMessage},
			HandleMon:    c.handleMonOSDMap,
			SourceFailed: c.stopOSDMapForFailedSession,
			ResetSourcesLocked: func() {
				if w.watch != nil {
					w.watch.source = nil
				}
			},
			SettleSources: func() {
				c.core.Mu.Lock()
				var source *messenger.Session
				if watch := w.watch; watch != nil {
					source = watch.observed
				}
				c.core.Mu.Unlock()
				if source != nil {
					c.stopOSDMapForFailedSession(source, source.Err())
				}
			},
			AuthRejectedLocked: func(err error) func() {
				watch := w.watch
				if watch == nil || !watch.stopLocked(err) {
					return nil
				}
				return watch.cancel
			},
			// Close cancels the watch even when an earlier cause ended it.
			ClosingLocked: func(closed error) func() {
				watch := w.watch
				if watch == nil {
					return nil
				}
				watch.stopLocked(closed)
				return watch.cancel
			},
		}
	})
}

// osdConnectionState holds the OSD connections of a client and its OSD
// transaction IDs.
type osdConnectionState struct {
	// conns generations are local connection identities, separate from TIDs.
	conns client.Registry[int32, *OSDConnection]
	next  atomic.Uint64 // last issued OSD transaction ID; not guarded by the core lock
}

var osdConnectionKind = client.NewKind[osdConnectionState]("OSD connections")

func (c *clientRef) osdConns() *osdConnectionState {
	return osdConnectionKind.Of(c.core, func() (*osdConnectionState, client.Hooks) {
		k := &osdConnectionState{}
		return k, client.Hooks{
			IdentityChangedLocked: func() func() {
				var retired []*messenger.Session
				for _, conn := range k.conns.All() {
					if conn.session != nil {
						conn.session.Retire()
						retired = append(retired, conn.session)
					}
				}
				return func() {
					for _, s := range retired {
						s.Fail(errors.New("ceph: authenticated client identity changed"))
					}
				}
			},
		}
	})
}
