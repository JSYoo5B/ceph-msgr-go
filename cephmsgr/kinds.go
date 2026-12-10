package cephmsgr

import (
	"errors"
	"sync/atomic"

	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/msgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/session"
)

// The state below is kept beside the client core as client kinds, never as
// fields of Client: each kind registers the hooks through which the core
// reports MON session, identity and lifetime events, and each is guarded by
// the core lock unless a comment says otherwise. A kind is created by its
// first use, so a client that never opens one registers nothing for it.

// monWatchState holds the FIFO log watch and the full-snapshot watches
// (ConfigStream, DigestStream and ServiceMapStream) of a client.
type monWatchState struct {
	log        *LogStream
	config     *ConfigStream
	digest     *DigestStream
	serviceMap *ServiceMapStream
}

var monWatchKind = client.NewKind[monWatchState]("MON log and snapshot watches")

func (c *Client) monWatches() *monWatchState {
	return monWatchKind.Of(c.core, func() (*monWatchState, client.Hooks) {
		w := &monWatchState{}
		stop := func(err error, closing bool) func() {
			snapshots := c.stopMonSnapshotsLocked(err)
			log := w.log
			if log != nil && !log.stopLocked(err) && !closing {
				log = nil
			}
			return func() {
				for _, watch := range snapshots {
					watch.cancelWatch()
				}
				if log != nil {
					log.cancel()
				}
			}
		}
		return w, client.Hooks{
			MonTypes: []uint16{msgr.MgrDigestMessage, msgr.ServiceMapMessage, msgr.ConfigMessage, msgr.LogMessage},
			HandleMon: func(source *session.Session, m msgr.MessageData) error {
				switch m.Type {
				case msgr.MgrDigestMessage:
					return c.handleDigest(source, m)
				case msgr.ServiceMapMessage:
					return c.handleServiceMap(source, m)
				case msgr.ConfigMessage:
					return c.handleConfig(source, m)
				default:
					return c.handleLog(source, m)
				}
			},
			SourceFailed: func(source *session.Session, err error) {
				c.stopLogForFailedSession(source, err)
				c.stopMonSnapshotsForFailedSession(source, err)
			},
			ResetSourcesLocked: func() {
				if w.log != nil {
					w.log.source = nil
				}
				c.resetMonSnapshotSourcesLocked()
			},
			AuthRejectedLocked: func(err error) func() { return stop(err, false) },
			// Close cancels the log watch even when an earlier cause ended it.
			ClosingLocked: func(closed error) func() { return stop(closed, true) },
		}
	})
}

// osdMapWatchState holds the MON OSDMap watch of a client.
type osdMapWatchState struct {
	watch *OSDMapStream
}

var osdMapWatchKind = client.NewKind[osdMapWatchState]("MON OSDMap watch")

func (c *Client) osdMaps() *osdMapWatchState {
	return osdMapWatchKind.Of(c.core, func() (*osdMapWatchState, client.Hooks) {
		w := &osdMapWatchState{}
		return w, client.Hooks{
			MonTypes:     []uint16{msgr.OSDMapMessage},
			HandleMon:    c.handleMonOSDMap,
			SourceFailed: c.stopOSDMapForFailedSession,
			ResetSourcesLocked: func() {
				if w.watch != nil {
					w.watch.source = nil
				}
			},
			SettleSources: func() {
				c.core.Mu.Lock()
				var source *session.Session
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

// mdsMapWatchState holds the MON FSMap-user and MDSMap watches of a client
// and their per-MON-session bindings.
type mdsMapWatchState struct {
	fsMap, mdsMap     *monMDSMapWatch
	bindings          map[*session.Session]mdsMapBinding
	sourceGenerations map[*session.Session]uint64
	nextWatchID       uint64
	generation        uint64
}

var mdsMapWatchKind = client.NewKind[mdsMapWatchState]("MON FSMap and MDSMap watches")

func (c *Client) mdsMaps() *mdsMapWatchState {
	return mdsMapWatchKind.Of(c.core, func() (*mdsMapWatchState, client.Hooks) {
		w := &mdsMapWatchState{}
		stop := func(err error) func() {
			watches := c.stopMDSMapWatchesLocked(err)
			return func() {
				for _, watch := range watches {
					watch.cancel()
				}
			}
		}
		return w, client.Hooks{
			MonTypes:     []uint16{mds.FSMapUserMessage, mds.MDSMapMessageType},
			HandleMon:    c.handleMonMDSMap,
			SourceFailed: c.stopMDSMapsForFailedSession,
			SourceClosedLocked: func(source *session.Session) {
				delete(w.bindings, source)
				delete(w.sourceGenerations, source)
			},
			ResetSourcesLocked: c.resetMDSMapSourcesLocked,
			SettleSources: func() {
				c.core.Mu.Lock()
				var sources []*session.Session
				for _, watch := range []*monMDSMapWatch{w.fsMap, w.mdsMap} {
					if watch != nil {
						sources = append(sources, watch.observed)
					}
				}
				c.core.Mu.Unlock()
				for _, source := range sources {
					if source != nil {
						c.stopMDSMapsForFailedSession(source, source.Err())
					}
				}
			},
			AuthRejectedLocked: stop,
			ClosingLocked:      stop,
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

func (c *Client) osdConns() *osdConnectionState {
	return osdConnectionKind.Of(c.core, func() (*osdConnectionState, client.Hooks) {
		k := &osdConnectionState{}
		return k, client.Hooks{
			IdentityChangedLocked: func() func() {
				var retired []*session.Session
				for _, osd := range k.conns.All() {
					if osd.session != nil {
						osd.session.Retire()
						retired = append(retired, osd.session)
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

// mdsConnectionState holds the MDS connections of a client, its MDS
// transaction IDs and the CephFS session state shared by its connections.
type mdsConnectionState struct {
	conns client.Registry[mdsTargetKey, *MDSConnection]
	next  atomic.Uint64 // last issued MDS transaction ID; not guarded by the core lock
	// unresolved holds exact MDS addresses whose CephFS session ended
	// without a confirmed CLOSE/REJECT; sessionGeneration counts sessions.
	unresolved        map[msgr.Address]bool
	sessionGeneration uint64
}

var mdsConnectionKind = client.NewKind[mdsConnectionState]("MDS connections")

func (c *Client) mdsConns() *mdsConnectionState {
	return mdsConnectionKind.Of(c.core, func() (*mdsConnectionState, client.Hooks) {
		k := &mdsConnectionState{}
		return k, client.Hooks{
			IdentityChangedLocked: func() func() {
				var retired []*session.Session
				for _, mds := range k.conns.All() {
					if mds.session != nil {
						mds.session.Retire()
						retired = append(retired, mds.session)
					}
				}
				return func() {
					for _, s := range retired {
						s.Fail(ErrMDSIdentityChanged)
					}
				}
			},
		}
	})
}

// mgrServiceState holds the MGR service registrations of a client. Each owns
// a dedicated MGR connection, which binds the active MGR and fails on its own
// when the binding changes.
type mgrServiceState struct {
	services client.Registry[mgrServiceKey, *MgrService]
}

var mgrServiceKind = client.NewKind[mgrServiceState]("MGR service connections")

func (c *Client) mgrServiceConns() *mgrServiceState {
	return mgrServiceKind.Of(c.core, func() (*mgrServiceState, client.Hooks) {
		return &mgrServiceState{}, client.Hooks{}
	})
}
