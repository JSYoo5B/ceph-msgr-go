package daemoncore

import (
	"context"
	"errors"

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
	FrameLimit uint32
	session    *messenger.Session
	inbound    *daemon.Queue[T]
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
	s := &MonitorSession[T]{daemon: d, FrameLimit: d.options.MaxFrameSize, session: h.Session, generation: h.Generation, endpoint: h.Endpoint, features: h.Features, expire: expire}
	if h.Inbound != nil {
		var ok bool
		s.inbound, ok = h.Inbound.(*daemon.Queue[T])
		if !ok {
			return nil, errors.New("ceph: unexpected MON delivery type")
		}
	}
	return s, nil
}

// Generation is the local MON session number, counting failed admissions.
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
	return s.inbound.Next(ctx, s.session, s.expire)
}

// Limit is the daemon's frame limit, the bound of every encoded send.
func (s *MonitorSession[T]) Limit() uint32 { return s.FrameLimit }

// Send writes an encoded message on the bound MON session.
func (s *MonitorSession[T]) Send(ctx context.Context, message message.Message) error {
	return s.daemon.MonitorSend(ctx, s.session, message, s.expire)
}

// SendMonitor encodes role-specific content before entering the writer.
func SendMonitor[T, V any](ctx context.Context, s *MonitorSession[T], v V, encode func(V, uint32) (message.Message, error)) error {
	m, err := encode(v, s.Limit())
	if err != nil {
		return daemon.NotSent(err)
	}
	return s.Send(ctx, m)
}

// Subscribe sends MMonSubscribe for exactly items with the daemon's
// hostname. refuse, when set, marks a refusal of the encoder (empty or
// repeated names, more than 64, a frame over the limit) as the role's;
// such a refusal happens before anything is sent.
func (s *MonitorSession[T]) Subscribe(ctx context.Context, items []cephmon.SubscribeItem, refuse func(error) error) error {
	message, err := mon.SubscribeItems(items, s.daemon.options.Hostname, s.Limit())
	return s.request(ctx, message, err, refuse)
}

// SubscribeMonMap is the MonitorSubscribe of a role whose daemon subscribes
// to the MonMap only and leaves every other subscription to its consumer
// (MonitorSession.Subscribe): the OSD and MDS roles.
func SubscribeMonMap(hostname string, limit uint32) (message.Message, error) {
	return mon.SubscribeItems([]cephmon.SubscribeItem{{What: "monmap"}}, hostname, limit)
}

// Inbox couples a typed session queue with its decoder.
type Inbox[T any] struct {
	Queue   *daemon.Queue[T]
	Deliver func(message.Message) error
}

// Monitor adapts a typed inbox to the role-neutral MON connection.
func (i Inbox[T]) Monitor() Delivery {
	return Delivery{Queue: i.Queue, Deliver: i.Deliver, Inbound: true}
}

// QueueDelivery builds the inbound queue used by the OSD, MDS and MGR
// roles. MonitorSession.Next reads decoded messages in arrival order.
// A decode error ends the session. If the queue refuses a message under
// its max byte limit, Deliver returns the error from overflow.
func QueueDelivery[T any](max uint64, decode func(message.Message) (T, error), overflow func() error) Inbox[T] {
	queue := daemon.NewQueue[T](max)
	return Inbox[T]{Queue: queue, Deliver: func(m message.Message) error {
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
