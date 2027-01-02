package messenger

import (
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/payload"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
)

// outbound writes one transport generation's frames for its write loop. A
// frame goes out at once unless more work is already queued. Small frames are
// then held and share one write. The loop flushes before it blocks and after
// maxTaken items, so holding never delays a frame for work that has yet to
// arrive or for an endless supply of it.
type outbound struct {
	session      *Session
	transport    *Transport
	holding      bool
	acknowledged uint64 // highest inbound sequence carried on this transport
	taken        int    // items the loop took since the last flush
	// owed lists the held frames whose request or lease needs the outcome of
	// the shared write.
	owed []owedWrite
}

// maxTaken bounds the items taken between flushes. The joined size alone is no
// bound, because canceled and refused requests add no bytes.
const maxTaken = 32

type owedWrite struct {
	request *request // nil for a control frame
	lease   *payload.Lease
}

// settle reports the outcome of a started write and returns its lease.
func (o owedWrite) settle(err error) {
	if o.request != nil {
		o.request.written(err)
	}
	o.lease.Release()
}

// more reports queued work the write loop can take without blocking. The
// write loop is the only receiver, so the answer cannot turn false under it.
func (s *Session) more() bool {
	return len(s.queue) > 0 || len(s.controls) > 0 || len(s.ack) > 0
}

// write sends f or holds it behind earlier frames. The caller has made room.
func (o *outbound) write(f transport.Frame, size uint64, owed owedWrite) error {
	s, w := o.session, o.transport.writer
	if !o.holding && (!s.more() || !w.CanHold(size)) {
		err := s.writeFrame(o.transport, f)
		owed.settle(err)
		return err
	}
	if err := w.Hold(f); err != nil {
		// Frames held earlier are intact and were accepted for transmission.
		_ = o.flush()
		owed.settle(err)
		return err
	}
	o.holding = true
	if owed.lease != nil || owed.request != nil && owed.request.delivered != nil {
		o.owed = append(o.owed, owed)
	}
	return nil
}

// control writes one keepalive or acknowledgement frame.
func (o *outbound) control(f transport.Frame) error {
	size := uint64(len(f.Segments[0]))
	if o.holding && !o.transport.writer.CanHold(size) {
		if err := o.flush(); err != nil {
			return err
		}
	}
	return o.write(f, size, owedWrite{})
}

// makeRoom flushes the held frames unless r can join them. A request that the
// session is about to refuse cannot join: the refusal ends the session, which
// must not strand frames already accepted. Room found here cannot shrink,
// because only the write loop starts messages.
func (o *outbound) makeRoom(r *request) error {
	if !o.holding {
		return nil
	}
	s, w := o.session, o.transport.writer
	s.mu.Lock()
	size := r.message.FrameSize()
	joins := s.config.Resume == nil || len(s.unacked) < s.config.MaxUnacked
	s.mu.Unlock()
	if joins && w.CanHold(size) && w.CheckSize(size) == nil {
		return nil
	}
	return o.flush()
}

// flush writes the held frames and settles each of them with the result.
func (o *outbound) flush() error {
	o.taken = 0
	if !o.holding {
		return nil
	}
	o.holding = false
	t := o.transport
	err := t.Conn.SetWriteDeadline(time.Now().Add(o.session.config.WriteTimeout))
	if err != nil {
		t.writer.Abort(err)
	} else {
		err = t.writer.Flush()
	}
	for _, owed := range o.owed {
		owed.settle(err)
	}
	clear(o.owed)
	o.owed = o.owed[:0]
	if cap(o.owed) > 64 {
		o.owed = nil // Do not keep a burst's list on an idle connection.
	}
	return err
}

// request flushes before starting a message that does not fit. If the
// flush fails the unstarted request belongs to the next transport.
func (o *outbound) request(r *request) error {
	if err := o.makeRoom(r); err != nil {
		o.session.deferred = r
		return err
	}
	return o.session.writeRequest(o, r)
}
