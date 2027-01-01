package messenger

import (
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// nextOutboundLocked moves the first queued message to the unacknowledged list.
func (l *Link) nextOutboundLocked() message.Message {
	o := l.queue[0]
	l.queue[0] = nil
	l.queue = l.queue[1:]
	l.outSeq++
	o.seq, o.written = l.outSeq, true
	o.mu.Lock()
	o.noteWrittenLocked(l.identity.Generation)
	if o.state == SendQueued {
		o.state = SendWritten
	}
	o.mu.Unlock()
	m := o.message
	m.Sequence, m.AckSequence = o.seq, l.inSeq
	l.ackDue = false
	l.sent = append(l.sent, o)
	return m
}

// takeFrameLocked gives a queued message first chance to carry an ACK.
func (l *Link) takeFrameLocked() transport.Frame {
	switch {
	case len(l.controls) > 0:
		f := l.controls[0]
		l.controls[0] = transport.Frame{}
		l.controls = l.controls[1:]
		return f
	case len(l.queue) > 0:
		return transport.MessageFrame(l.nextOutboundLocked())
	default:
		l.ackDue = false
		return transport.Frame{Tag: transport.Ack, Segments: [][]byte{u64Payload(l.inSeq)}}
	}
}

// pendingSizeLocked reports the size of the next frame before starting its
// send. A large message stays queued if the preceding batch fails.
func (l *Link) pendingSizeLocked() (uint64, bool) {
	switch {
	case len(l.controls) > 0:
		return uint64(len(l.controls[0].Segments[0])), true
	case len(l.queue) > 0:
		return l.queue[0].charge, true
	default:
		return 8, l.ackDue
	}
}

// writeBatch joins only frames already available. The link retains started
// messages until ACK and requeues them together on a transport fault.
func (l *Link) writeBatch(t *Transport, attempt uint64) (bool, error) {
	w := t.writer
	for held := 0; ; held++ {
		l.mu.Lock()
		if l.attempt != attempt {
			l.mu.Unlock()
			w.Abort(errSuperseded)
			return false, errSuperseded
		}
		size, ready := l.pendingSizeLocked()
		if !ready || held == maxTaken || held > 0 && !w.CanHold(size) {
			l.mu.Unlock()
			if held == 0 {
				return false, nil
			}
			if err := t.Conn.SetWriteDeadline(time.Now().Add(l.reg.config.WriteTimeout)); err != nil {
				w.Abort(err)
				return true, err
			}
			return true, w.Flush()
		}
		f := l.takeFrameLocked()
		_, more := l.pendingSizeLocked()
		l.mu.Unlock()
		if held == 0 && (!more || !w.CanHold(size)) {
			if err := t.Conn.SetWriteDeadline(time.Now().Add(l.reg.config.WriteTimeout)); err != nil {
				return true, err
			}
			return true, w.Write(f)
		}
		if err := w.Hold(f); err != nil {
			w.Abort(err)
			return true, err
		}
	}
}

func (l *Link) writeLoop(t *Transport, attempt uint64, stop chan struct{}) {
	defer l.reg.wg.Done()
	cfg := l.reg.config
	ticker := time.NewTicker(cfg.KeepaliveInterval)
	defer ticker.Stop()
	for {
		wrote, err := l.writeBatch(t, attempt)
		if errors.Is(err, errSuperseded) {
			return
		}
		if err != nil {
			if unwritableFrame(err) {
				l.mu.Lock()
				owned := l.attempt == attempt
				if owned {
					l.closeLocked(fmt.Errorf("ceph messenger: lossless frame cannot be written: %w", err))
				}
				l.mu.Unlock()
				if owned {
					l.reg.remove(l)
				}
			} else {
				l.fault(attempt)
			}
			return
		}
		if !wrote {
			select {
			case <-l.wake:
			case <-stop:
				return
			case now := <-ticker.C:
				l.mu.Lock()
				if l.attempt == attempt && now.Sub(l.lastReceive) >= cfg.KeepaliveTimeout {
					l.mu.Unlock()
					l.fault(attempt)
					return
				}
				e := wire.Encoder{}
				e.U32(uint32(now.Unix()))
				e.U32(uint32(now.Nanosecond()))
				l.controlLocked(transport.Frame{Tag: transport.Keepalive, Segments: [][]byte{e.Data}})
				l.mu.Unlock()
			}
		}
	}
}

// unwritableFrame reports that the frame writer refused a frame before
// writing any of it, for a reason a new transport does not change.
func unwritableFrame(err error) bool {
	return errors.Is(err, wire.ErrLimit) || errors.Is(err, message.ErrFrame) || errors.Is(err, transport.ErrCompression)
}

func (l *Link) readLoop(t *Transport, attempt uint64) {
	defer l.reg.wg.Done()
	// Terminal inbound errors close the link under its lock. Remove it
	// only after unlocking, preserving registry-before-link lock order.
	// A retired transport of a live link must leave it registered.
	defer func() {
		select {
		case <-l.done:
			l.reg.remove(l)
		default:
		}
	}()
	for {
		f, err := t.reader.Read()
		if errors.Is(err, transport.ErrAborted) {
			continue
		}
		if errors.Is(err, wire.ErrLimit) {
			// A frame over MessageLimit is refused before it is read:
			// unacknowledged, the peer writes the same frame again after
			// every resumption, so the link ends instead of faulting.
			l.mu.Lock()
			if l.attempt == attempt {
				l.closeLocked(fmt.Errorf("%w: inbound frame larger than the frame limit: %w", ErrLinkOverflow, err))
			}
			l.mu.Unlock()
			return
		}
		if err != nil {
			l.fault(attempt)
			return
		}
		ok := true
		switch f.Tag {
		case transport.Message:
			m, err := transport.DecodeMessage(f)
			if err != nil {
				ok = false
				break
			}
			ok = l.received(attempt, m)
		case transport.Ack, transport.Keepalive, transport.KeepaliveAck:
			if len(f.Segments) != 1 || len(f.Segments[0]) != 8 {
				ok = false
				break
			}
			l.mu.Lock()
			if l.attempt != attempt {
				l.mu.Unlock()
				return
			}
			switch f.Tag {
			case transport.Ack:
				// An acknowledgement of a message never written is
				// malformed: it acknowledges nothing, and the fault
				// requeues every written message.
				if seq := binary.LittleEndian.Uint64(f.Segments[0]); seq <= l.outSeq {
					l.ackLocked(seq)
				} else {
					ok = false
				}
			case transport.Keepalive:
				l.controlLocked(transport.Frame{Tag: transport.KeepaliveAck, Segments: [][]byte{slices.Clone(f.Segments[0])}})
				l.poke()
			}
			if ok {
				l.lastReceive = time.Now()
			}
			l.mu.Unlock()
		default:
			ok = false
		}
		if !ok {
			// A malformed frame ends the transport, as native _fault does.
			l.fault(attempt)
			return
		}
	}
}

// received takes ownership of one inbound message; false faults the transport.
func (l *Link) received(attempt uint64, m message.Message) bool {
	cfg := l.reg.config
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.attempt != attempt {
		return true
	}
	if m.Sequence == 0 || m.AckSequence > l.outSeq {
		return false
	}
	l.lastReceive = time.Now()
	l.ackLocked(m.AckSequence)
	l.ackDue = true
	l.poke()
	if m.Sequence <= l.inSeq {
		return true // written again after a resumption
	}
	size := len(m.Front) + len(m.Middle) + len(m.Data) + 64
	if len(l.inbound) >= cfg.MaxInboundMessages || len(l.inbound) > 0 && l.inboundTotal+size > cfg.MaxInboundBytes {
		l.closeLocked(fmt.Errorf("%w: %w", ErrLinkOverflow, wire.ErrLimit))
		return true
	}
	var decoded any
	// Keep admission, decoding and publication in one critical section.
	// A reset or transport replacement must not separate the identity
	// used for decoding from the sequence we acknowledge and deliver.
	if cfg.DecodeSession != nil {
		var err error
		decoded, err = cfg.DecodeSession(l, l.identity, m)
		if err != nil {
			// Neither acknowledged nor delivered.
			l.closeLocked(fmt.Errorf("%w: type %#x version %d: %w", ErrLinkMessageRefused, m.Type, m.Version, err))
			return true
		}
	}
	l.inSeq = m.Sequence
	l.inbound = append(l.inbound, LinkMessage{Generation: l.identity.Generation, Identity: l.identity, Message: m, Decoded: decoded})
	l.inboundBytes = append(l.inboundBytes, size)
	l.inboundTotal += size
	l.signal()
	return true
}
