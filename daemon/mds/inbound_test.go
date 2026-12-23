package mds

import (
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemoncore"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// daemonInboundRawType is a type no daemon-role decoder knows: every
// receive path delivers it raw.
const daemonInboundRawType = 0x7f1

// Every MDS daemon-role receive path (the OSD role's are tested in
// package daemon/osd) queues a message of exactly
// MaxFrameSize when nothing is undelivered, with MaxInboundBytes equal to
// the frame limit (the smallest bound validation accepts), and refuses a
// second one behind it.
func TestDaemonInboundDeliversAMaximumFrameIntoAnEmptyQueue(t *testing.T) {
	const frame = 4096
	limit, err := daemon.Limit(frame, frame)
	if err != nil {
		t.Fatal(err)
	}
	largest := message.Message{Sequence: 1, Type: daemonInboundRawType, Version: 1, CompatVersion: 1, Front: make([]byte, frame-41)}
	if largest.FrameSize() != frame {
		t.Fatalf("frame size %d", largest.FrameSize())
	}
	monitor := &daemoncore.Admission{Generation: 1, MaxFrameSize: frame}
	type path struct {
		receive func(message.Message) error
		queued  func() int
		refusal error
	}
	paths := map[string]func() path{
		"mds peer": func() path {
			d := &Daemon{role: &presenceRole{maxInboundBytes: limit}}
			delivery := d.managerDelivery(1, frame)
			q := delivery.Queue.(*daemon.Queue[ControlMessage])
			return path{delivery.Deliver, func() int { return q.Len() }, ErrInboundOverflow}
		},
		"mds object session": func() path {
			delivery := (&presenceRole{maxInboundBytes: limit}).objectDelivery(1, frame)
			q := delivery.Queue.(*daemon.Queue[ControlMessage])
			return path{delivery.Deliver, func() int { return q.Len() }, ErrInboundOverflow}
		},
		"mds monitor": func() path {
			delivery := (&presenceRole{maxInboundBytes: limit}).MonitorInbound(monitor, &messenger.Transport{GlobalID: 4})
			q := delivery.Queue.(*daemon.Queue[ControlMessage])
			return path{delivery.Deliver, func() int { return q.Len() }, ErrInboundOverflow}
		},
	}
	for name, open := range paths {
		t.Run(name, func(t *testing.T) {
			p := open()
			if err := p.receive(largest); err != nil || p.queued() != 1 {
				t.Fatalf("a maximum frame into an empty queue: %v, %d queued", err, p.queued())
			}
			second := largest
			second.Sequence = 2
			if err := p.receive(second); !errors.Is(err, p.refusal) || p.queued() != 1 {
				t.Fatalf("a second maximum frame behind it: %v, %d queued", err, p.queued())
			}
		})
	}
}
