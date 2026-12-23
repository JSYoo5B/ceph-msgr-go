package mds

import (
	"context"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/connect"
	"github.com/JSYoo5B/ceph-msgr-go/internal/policy"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"sync/atomic"
)

// clientRef is what the MDS and MON MDS map code of this package keeps of a
// control.Client: the client, its core and its resolved options, which that code
// reads and never changes. refOf returns the one clientRef of a client.
type clientRef struct {
	owner   *control.Client
	core    *client.Core
	options *control.Options
}

var clientRefKind = client.NewKind[clientRef]("MDS and MON MDS map reference")

func refOf(owner *control.Client) *clientRef {
	core := client.Of(owner)
	return clientRefKind.Of(core, func() (*clientRef, client.Hooks) {
		return &clientRef{owner: owner, core: core, options: client.OptionsOf[control.Client, control.Options](owner)}, client.Hooks{}
	})
}

// The state below is kept beside the client core as client kinds, never as
// fields of control.Client.

// mdsMapWatchState holds the MON FSMap, FSMapUser and MDSMap watches of a client
// and their per-MON-session bindings.
type mdsMapWatchState struct {
	fsMap, fullMap, mdsMap *monMDSMapWatch
	bindings               map[*messenger.Session]mdsMapBinding
	sourceGenerations      map[*messenger.Session]uint64
	nextWatchID            uint64
	generation             uint64
}

var mdsMapWatchKind = client.NewKind[mdsMapWatchState]("MON FSMap and MDSMap watches")

func (c *clientRef) mdsMaps() *mdsMapWatchState {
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
			MonTypes:     []uint16{ceph.FSMapUserMessage, ceph.FSMapMessage, ceph.MDSMapMessage},
			HandleMon:    c.handleMonMDSMap,
			SourceFailed: c.stopMDSMapsForFailedSession,
			SourceClosedLocked: func(source *messenger.Session) {
				delete(w.bindings, source)
				delete(w.sourceGenerations, source)
			},
			ResetSourcesLocked: c.resetMDSMapSourcesLocked,
			SettleSources: func() {
				c.core.Mu.Lock()
				var sources []*messenger.Session
				for _, watch := range []*monMDSMapWatch{w.fsMap, w.fullMap, w.mdsMap} {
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

// mdsConnectionState holds the MDS connections of a client, its MDS
// transaction IDs and the CephFS session state shared by its connections.
type mdsConnectionState struct {
	conns client.Registry[mdsTargetKey, *Connection]
	next  atomic.Uint64 // last issued MDS transaction ID; not guarded by the core lock
	// unresolved holds exact MDS addresses whose CephFS session ended
	// without a confirmed CLOSE/REJECT; sessionGeneration counts sessions.
	unresolved        map[ceph.Address]bool
	sessionGeneration uint64
}

var mdsConnectionKind = client.NewKind[mdsConnectionState]("MDS connections")

func (c *clientRef) mdsConns() *mdsConnectionState {
	return mdsConnectionKind.Of(c.core, func() (*mdsConnectionState, client.Hooks) {
		k := &mdsConnectionState{}
		return k, client.Hooks{
			IdentityChangedLocked: func() func() {
				var retired []*messenger.Session
				for _, mds := range k.conns.All() {
					if mds.session != nil {
						mds.session.Retire()
						retired = append(retired, mds.session)
					}
				}
				return func() {
					for _, s := range retired {
						s.Fail(ErrIdentityChanged)
					}
				}
			},
		}
	})
}

func (c *clientRef) openFreshMDS(ctx context.Context, address ceph.Address, rank int32, auth messenger.Authenticator) (*messenger.Transport, error) {
	conn, address, err := c.core.DialPeer(ctx, connect.DialAddress(address), address)
	if err != nil {
		return nil, err
	}
	// A fresh MDS transport identifies as the client's one instance, like
	// every OSD transport (client.Core.OpenInstance). Only this explicit MDS
	// entry selects fresh stateful admission; ordinary sessions stay lossy.
	if c.options.EnableCephFS {
		return policy.HandshakeFreshCephFS(ctx, conn, policy.DialOptions{Target: address,
			Instance: c.core.Instance,
			Auth:     auth,
			Mode:     connect.Mode(c.options.ConnectionMode),
			Limit:    c.options.MaxFrameSize,
			Timeout:  c.options.ConnectTimeout}, rank)
	}
	return policy.HandshakeFreshMDS(ctx, conn, policy.DialOptions{Target: address,
		Instance: c.core.Instance,
		Auth:     auth,
		Mode:     connect.Mode(c.options.ConnectionMode),
		Limit:    c.options.MaxFrameSize,
		Timeout:  c.options.ConnectTimeout}, rank)
}

// resumeCephFS dials the same MDS address and resumes a stateful CephFS
// Messenger session with SESSION_RECONNECT.
func (c *clientRef) resumeCephFS(ctx context.Context, address ceph.Address, auth messenger.Authenticator, state messenger.ResumeState) (*messenger.Transport, error) {
	conn, err := c.core.Config.DialContext(ctx, "tcp", connect.DialAddress(address))
	if err != nil {
		return nil, err
	}
	return policy.HandshakeResumeCephFS(ctx, conn, policy.DialOptions{Target: address,
		Auth:    auth,
		Mode:    connect.Mode(c.options.ConnectionMode),
		Limit:   c.options.MaxFrameSize,
		Timeout: c.options.ConnectTimeout}, state)
}
