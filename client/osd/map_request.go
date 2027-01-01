package osd

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"

	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// MapRequest selects inclusive native full and incremental ranges. Each
// pair must be both zero (disabled) or satisfy 0 < First <= Last.
// The all-zero value instead requests one latest full map.
type MapRequest struct {
	FullFirst, FullLast               uint32
	IncrementalFirst, IncrementalLast uint32
}

// RequestMaps receives one raw MOSDMap on a private authenticated MON
// connection. The main MON's identity, subscriptions and commands are preserved.
// Parallel requests each own a connection, bounded by MaxInFlight alongside
// commands. ctx governs setup, transmission and the wait; control.Client.Close joins
// their workers. No OSD ticket or data connection is needed.
//
// The zero request subscribes once for the latest full map. Tentacle silently
// drops this subscription without MON osd read capability; a timeout does not
// identify a permission rejection. Nonzero ranges use MMonGetOSDMap directly.
// Tentacle clamps ranges to retained/current history and applies a shared count
// and byte budget, with full maps taking priority. One empty or partial batch is
// a normal reply, not proof that the requested range was obtained. NewestMap is
// advertised metadata, not a completion cursor. The caller's map layer decides
// whether more requests or a new full baseline are needed.
//
// MOSDMap replies have no request correlation ID. A fresh connection isolates
// this request from watches and prior replies. No automatic replay occurs after
// transmission. After send admission, a failed wait returns a
// messenger.OutcomeUnknownError wrapping the cause. An already delivered
// map takes precedence over cancellation or connection failure.
func RequestMaps(ctx context.Context, owner *control.Client, request MapRequest) (MapBatch, error) {
	c := refOf(owner)
	if err := ctx.Err(); err != nil {
		return MapBatch{}, err
	}
	if c.core.Ctx.Err() != nil {
		return MapBatch{}, messenger.ErrClosed
	}
	for _, pair := range [][2]uint32{{request.FullFirst, request.FullLast}, {request.IncrementalFirst, request.IncrementalLast}} {
		if (pair[0] == 0) != (pair[1] == 0) || pair[0] > pair[1] {
			return MapBatch{}, fmt.Errorf("%w: invalid OSD map epoch range", cephosd.ErrRequest)
		}
	}
	if err := c.core.AcquireCall(ctx, nil); err != nil {
		return MapBatch{}, err
	}
	defer c.core.ReleaseCall()
	c.core.Mu.Lock()
	if c.core.Closed {
		c.core.Mu.Unlock()
		return MapBatch{}, messenger.ErrClosed
	}
	c.core.WG.Add(1)
	c.core.Mu.Unlock()
	defer c.core.WG.Done()
	operation, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(c.core.Ctx, cancel)
	defer func() { stop(); cancel() }()
	if _, err := c.core.Monitor(operation); err != nil {
		return MapBatch{}, c.core.NamedMonitorError(err)
	}
	c.core.Mu.Lock()
	fsid := c.core.FSID
	members := append([]maps.MonMember(nil), c.core.MonMap.Members...)
	c.core.Mu.Unlock()
	var failures []error
	for _, member := range members {
		for _, address := range member.Addresses {
			if address.Type != ceph.AddressMsgr2 || !address.Endpoint.IsValid() {
				continue
			}
			if err := operation.Err(); err != nil {
				return MapBatch{}, c.core.NamedMonitorError(errors.Join(append(failures, err)...))
			}
			response := make(chan MapBatch, 1)
			var armed atomic.Bool
			s, err := c.core.OpenPrivateMonitor(operation, member.Name, fsid, address, func(m message.Message) error {
				if m.Type != ceph.OSDMapMessage || !armed.Load() {
					return nil
				}
				decoded, err := maps.DecodeOSDMessage(m, c.options.MaxFrameSize)
				if err == nil && decoded.FSID != fsid {
					err = errors.New("MON OSD map belongs to a different cluster")
				}
				if err != nil {
					return fmt.Errorf("%w: invalid requested OSD map: %w", message.ErrFrame, err)
				}
				select {
				case response <- publicOSDMapBatch(m, decoded):
				default:
				}
				return nil
			})
			if err != nil {
				failures = append(failures, err)
				if operation.Err() != nil || !messenger.RetryableSetupError(err) {
					return MapBatch{}, c.core.NamedMonitorError(errors.Join(failures...))
				}
				continue
			}
			defer func() { s.Fail(messenger.ErrClosed); s.Wait() }()
			msg := mon.GetOSDMaps(request.FullFirst, request.FullLast, request.IncrementalFirst, request.IncrementalLast)
			if request == (MapRequest{}) {
				msg, err = mon.SubscribeItems([]cephmon.SubscribeItem{{What: "osdmap", Flags: cephmon.SubscribeOnetime}}, c.options.Hostname, c.options.MaxFrameSize)
				if err != nil {
					return MapBatch{}, err
				}
			}
			armed.Store(true)
			if err := s.Send(operation, msg); err != nil {
				return MapBatch{}, c.requestedOSDMapError(s, err)
			}
			return c.awaitRequestedOSDMap(operation, s, response)
		}
	}
	if len(failures) != 0 {
		return MapBatch{}, c.core.NamedMonitorError(errors.Join(failures...))
	}
	return MapBatch{}, errors.New("ceph: MON map has no Messenger v2 address")
}

func (c *clientRef) awaitRequestedOSDMap(ctx context.Context, s *messenger.Session, response <-chan MapBatch) (MapBatch, error) {
	var err error
	select {
	case batch := <-response:
		return batch, nil
	case <-s.Done():
		err = s.Err()
	case <-ctx.Done():
		err = ctx.Err()
	}
	// Either signal may win the select after the reader delivered a map.
	select {
	case batch := <-response:
		return batch, nil
	default:
		return MapBatch{}, &messenger.OutcomeUnknownError{Cause: c.requestedOSDMapError(s, err)}
	}
}

// Operation cancellation and source failure can become visible together while
// private connection cleanup is still blocked. Preserve an already published
// fatal protocol cause before mapping local cancellation to client shutdown.
func (c *clientRef) requestedOSDMapError(source *messenger.Session, err error) error {
	if previous := source.Err(); client.FatalSessionError(previous) {
		err = previous
	}
	return c.core.NamedMonitorError(err)
}
