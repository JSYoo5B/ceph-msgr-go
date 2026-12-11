package control

import (
	"context"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"net/netip"

	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// ErrServiceMapWatchActive means another watch owns this client's service map stream.
var ErrServiceMapWatchActive = errors.New("ceph: a service map watch is already active")

// ErrServiceMapStreamClosed is the terminal cause of an explicitly closed watch.
var ErrServiceMapStreamClosed = errors.New("ceph: service map stream closed")

// ErrServiceMapOverflow terminates a watch that cannot retain a full map.
// The previously accepted unread map and shared MON connection remain intact.
var ErrServiceMapOverflow = errors.New("ceph: service map watch buffer exceeded")

// ServiceMapOptions bounds the unread full map retained by a watch.
type ServiceMapOptions struct {
	// MaxBufferedBytes bounds the raw size of one unread map plus 512 bytes.
	// The default is the client's MaxFrameSize; accepted values are 1 KiB–1 GiB.
	MaxBufferedBytes uint32
}

// ServiceDaemon is one daemon registered under a service (for example an RGW
// or rbd-mirror instance): its client GID, address, the service map epoch it
// started in, its start time and its raw metadata and task status strings.
// Native service daemons can carry an unset (AF_UNSPEC) address, which decodes
// as no endpoint. StartEpoch can move when the daemon's MGR session
// re-registers, so compare it only between maps of the same epoch.
type ServiceDaemon struct {
	GID                  uint64
	Address              MDSMapAddress
	StartEpoch           uint32
	Started              MDSMapTime
	Metadata, TaskStatus map[string]string
}

// ServiceMap is one full MGR service map as the MON publishes it: its epoch,
// modification time, services by name (each with daemons by name and the MGR's
// summary string) and the raw encoded map. This layer interprets no metadata.
type ServiceMap struct {
	Epoch    uint32
	Modified MDSMapTime
	Services map[string]ServiceEntry
	Raw      []byte
}

// ServiceEntry is one named service in a ServiceMap.
type ServiceEntry struct {
	Daemons map[string]ServiceDaemon
	Summary string
}

// publicServiceMap groups the wire's separate seconds and nanoseconds into
// MDSMapTime values and gives addresses the MDSMapAddress type.
func publicServiceMap(m mgr.ServiceMap) ServiceMap {
	out := ServiceMap{Epoch: m.Epoch, Modified: MDSMapTime{Seconds: m.ModifiedSec, Nanoseconds: m.ModifiedNs}, Services: make(map[string]ServiceEntry, len(m.Services)), Raw: m.Raw}
	for name, s := range m.Services {
		entry := ServiceEntry{Summary: s.Summary, Daemons: make(map[string]ServiceDaemon, len(s.Daemons))}
		for dn, d := range s.Daemons {
			entry.Daemons[dn] = ServiceDaemon{GID: d.GID, Address: MDSMapAddress{Type: d.Address.Type, Nonce: d.Address.Nonce, Endpoint: d.Address.Endpoint, FlowInfo: d.Address.FlowInfo, ScopeID: d.Address.ScopeID},
				StartEpoch: d.StartEpoch, Started: MDSMapTime{Seconds: d.StartSec, Nanoseconds: d.StartNsec}, Metadata: d.Metadata, TaskStatus: d.TaskStatus}
		}
		out.Services[name] = entry
	}
	return out
}

// ServiceMapStream receives the MGR service map from the admitted MON with a
// continuous "servicemap" subscription: the current map, then each new epoch.
// Every message is a full map, so one unread map is retained and a later one
// replaces it; concurrent Next calls each receive a map at most once.
//
// Recovery resubscribes for the current full map; intermediate epochs and
// lossless delivery are not guaranteed, and the epoch lets the caller see
// skips or repeats. Close ends only this watch, without a remote unsubscribe.
// Accepted data drains before the stable first terminal error.
//
// Three bounds apply to a received map, at different scopes. A decodable map
// whose raw size plus 512 bytes exceeds MaxBufferedBytes ends only this watch
// with ErrServiceMapOverflow; the MON session stays admitted. A frame above
// Options.MaxFrameSize (front plus 41 header bytes) fails the MON session with
// messenger.ErrLimitExceeded. A map with more than 65536 services, daemons per service,
// or metadata or task-status entries per daemon fails the MON session with
// messenger.ErrLimitExceeded and ErrMalformedMessage. Native Ceph has no such count cap:
// v20.2.4 DaemonServer::handle_open copies a client's metadata unchecked and
// ServiceMap::encode writes 32-bit counts (ceph/ceph/blob/v20.2.4/src/mgr/ServiceMap.cc).
// After a session failure the watch reports that error, the client reconnects
// and the ended watch is not resubscribed. Only the metadata cap and the byte
// and frame bounds have been exercised with native maps; the service, daemon
// and task-status caps need more simultaneous native registrations than a
// test produces and are checked daemon-free only.
type ServiceMapStream struct {
	watch monSnapshotWatch[ServiceMapStream]

	// Protected by client.mu.
	pending *ServiceMap // nil means no unread map.
}

func newServiceMapStream(c *Client, ctx context.Context, cancel context.CancelFunc, limit uint64) *ServiceMapStream {
	s := &ServiceMapStream{}
	s.watch = newMonSnapshotWatch(c, ctx, cancel, limit, &c.monWatches().serviceMap, s, s.registerSource)
	return s
}

// registerSource subscribes from epoch 0 so an admitted MON session sends its
// current full service map, then each later epoch.
func (s *ServiceMapStream) registerSource(ctx context.Context, monSession *messenger.Session, _ string) error {
	return monSession.Send(ctx, mon.ServiceMapSubscribe(0, s.watch.client.options.Hostname))
}

// WatchServiceMap registers the client's single active service map watch.
// ctx governs the watch's full lifetime, including MON recovery; each Next
// context governs only that local wait. It submits no command, takes no command
// slot and does not open a MGR connection. Success registers a local worker,
// not a server permission or delivery acknowledgement. The MON sends a map only
// once the MGR has published one (epoch 1 or later).
func (c *Client) WatchServiceMap(ctx context.Context, options ServiceMapOptions) (*ServiceMapStream, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.core.Ctx.Err() != nil {
		return nil, messenger.ErrClosed
	}
	limit := options.MaxBufferedBytes
	if limit == 0 {
		limit = c.options.MaxFrameSize
	}
	if limit < 1<<10 || limit > 1<<30 {
		return nil, errors.New("ceph: invalid service map buffer limit")
	}
	watchCtx, cancel := context.WithCancel(ctx)
	s := newServiceMapStream(c, watchCtx, cancel, uint64(limit))
	c.core.Mu.Lock()
	if c.core.Closed {
		c.core.Mu.Unlock()
		cancel()
		return nil, messenger.ErrClosed
	}
	if c.monWatches().serviceMap != nil {
		c.core.Mu.Unlock()
		cancel()
		return nil, ErrServiceMapWatchActive
	}
	c.monWatches().serviceMap = s
	c.core.WG.Add(1)
	c.core.Mu.Unlock()
	go s.watch.run()
	return s, nil
}

// Close releases the watch slot and joins its registration worker. The unread
// map remains readable. ErrServiceMapStreamClosed becomes the terminal cause only
// when no earlier cause was recorded.
func (s *ServiceMapStream) Close() error {
	s.watch.closeWatch(ErrServiceMapStreamClosed)
	return nil
}

// Next returns the latest unread full map, transferring its ownership. A live
// context drains accepted data before returning the stable terminal cause.
// Cancellation affects only this call; an already canceled context consumes nothing.
func (s *ServiceMapStream) Next(ctx context.Context) (ServiceMap, error) {
	return client.NextStreamItem(ctx, s.watch.client.core, s.watch.ctx, func() (ServiceMap, bool, error, <-chan struct{}) {
		if s.pending != nil {
			next := *s.pending
			s.pending = nil
			return next, true, nil, nil
		}
		return ServiceMap{}, false, s.watch.terminal, s.watch.changed
	}, s.watch.stop)
}

func (c *Client) handleServiceMap(source *messenger.Session, m message.Message) error {
	c.core.Mu.Lock()
	s := c.monWatches().serviceMap
	accept := s != nil && s.watch.acceptsLocked(source)
	c.core.Mu.Unlock()
	if !accept {
		return nil
	}
	decoded, err := mgr.DecodeServiceMap(m, c.options.MaxFrameSize)
	bytes := uint64(512) + uint64(len(decoded.Raw))
	c.core.Mu.Lock()
	if !s.watch.acceptsLocked(source) {
		c.core.Mu.Unlock()
		return nil
	}
	if err != nil {
		s.watch.stopLocked(err)
		c.core.Mu.Unlock()
		s.watch.cancel()
		return err
	}
	if bytes > s.watch.limit {
		s.watch.stopLocked(ErrServiceMapOverflow)
		c.core.Mu.Unlock()
		s.watch.cancel()
		return nil
	}
	published := publicServiceMap(decoded)
	s.pending = &published
	s.watch.signalLocked()
	c.core.Mu.Unlock()
	return nil
}

// MDSMapTime is the wire ceph_timespec pair, without host-time conversion.
type MDSMapTime struct{ Seconds, Nanoseconds uint32 }

// MDSMapAddress preserves entity_addr_t type, nonce, endpoint and IPv6
// flow/scope metadata, including an unspecified address.
type MDSMapAddress struct {
	Type, Nonce       uint32
	Endpoint          netip.AddrPort
	FlowInfo, ScopeID uint32
}
