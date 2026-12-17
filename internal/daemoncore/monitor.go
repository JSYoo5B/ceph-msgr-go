package daemoncore

import (
	"context"

	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// MonitorSession is the role-neutral part of a daemon role's handle bound
// to one admitted MON session (the MonitorSession of daemon/mgr, daemon/osd
// and daemon/mds): the session as Monitor found it, its sends through
// MonitorSend and, for a role whose delivery queues messages of type T
// (QueueDelivery), the queue Next reads. Its identity is fixed when
// OpenMonitor returns it. A role's handle keeps its typed sends and Next
// and delegates the rest here.
type MonitorSession[T any] struct {
	daemon     *Daemon
	session    *messenger.Session
	Delivery   any // Session-local queue or role-specific inbox.
	generation uint64
	endpoint   string
	features   uint64
	// expire is the role's refusal of a send or Next whose session has
	// ended, built from the session's cause.
	expire func(error) error
}

// OpenMonitor waits under ctx for an admitted MON session of d (Monitor)
// and returns the role-neutral part of a handle bound to it. expire builds
// the role's refusal from the cause of a session that has ended. ctx bounds
// only this wait; a daemon that closed or failed returns its terminal
// cause.
func OpenMonitor[T any](ctx context.Context, d *Daemon, expire func(error) error) (*MonitorSession[T], error) {
	h, err := d.Monitor(ctx)
	if err != nil {
		return nil, err
	}
	s := &MonitorSession[T]{daemon: d, session: h.Session, generation: h.Generation, endpoint: h.Endpoint, features: h.Features, expire: expire}
	if h.Inbound != nil {
		s.Delivery = h.Inbound
	}
	return s, nil
}

// Generation is the MON session's local admission count.
func (s *MonitorSession[T]) Generation() uint64 { return s.generation }

// Endpoint is the MON session's peer address.
func (s *MonitorSession[T]) Endpoint() string { return s.endpoint }

// Features are the session's negotiated features.
func (s *MonitorSession[T]) Features() uint64 { return s.features }

// Done is closed once the MON session has ended.
func (s *MonitorSession[T]) Done() <-chan struct{} { return s.session.Done() }

// Session is the MON session the handle is bound to.
func (s *MonitorSession[T]) Session() *messenger.Session { return s.session }

// Next returns the session's oldest undelivered inbound message; after the
// session ended and its queue drained, the refusal expire builds from the
// session's cause. ctx bounds only this wait.
func (s *MonitorSession[T]) Next(ctx context.Context) (T, error) {
	return s.Delivery.(*daemon.Queue[T]).Next(ctx, s.session, s.expire)
}

// Limit is the daemon's frame limit, the bound of every encoded send.
func (s *MonitorSession[T]) Limit() uint32 { return s.daemon.options.MaxFrameSize }

// Send writes message on the session through MonitorSend with the role's
// expire, unless err, the refusal of its encoding, is set.
func (s *MonitorSession[T]) Send(ctx context.Context, message message.Message, err error) error {
	if err != nil {
		return err
	}
	return s.daemon.MonitorSend(ctx, s.session, message, s.expire)
}

// Subscribe sends MMonSubscribe for exactly items with the daemon's
// hostname. refuse, when set, marks a refusal of the encoder (empty or
// repeated names, more than 64, a frame over the limit) as the role's;
// such a refusal happens before anything is sent.
func (s *MonitorSession[T]) Subscribe(ctx context.Context, items []cephmon.SubscribeItem, refuse func(error) error) error {
	message, err := mon.SubscribeItems(items, s.daemon.options.Hostname, s.Limit())
	if refuse != nil {
		err = refuse(err)
	}
	return s.Send(ctx, message, err)
}

// SubscribeMonMap is the MonitorSubscribe of a role whose daemon subscribes
// to the MonMap only and leaves every other subscription to its consumer
// (MonitorSession.Subscribe): the OSD and MDS roles.
func SubscribeMonMap(hostname string, limit uint32) (message.Message, error) {
	return mon.SubscribeItems([]cephmon.SubscribeItem{{What: "monmap"}}, hostname, limit)
}

// QueueDelivery is the Delivery of a role whose MON sessions queue the
// delivered form of every message for MonitorSession.Next, the OSD and MDS
// roles: an inbound session (Delivery.Inbound) whose queue is bounded at
// max bytes. decode builds the delivered form, and its error ends the
// session; overflow is the cause a message the queue refuses returns.
func QueueDelivery[T any](max uint64, decode func(message.Message) (T, error), overflow func() error) Delivery {
	queue := daemon.NewQueue[T](max)
	return Delivery{Queue: queue, Inbound: true, Deliver: func(m message.Message) error {
		out, err := decode(m)
		if err != nil {
			return err
		}
		if !queue.Push(out, daemon.Cost(m)) {
			return overflow()
		}
		return nil
	}}
}
