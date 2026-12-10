package cephmsgr

import (
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/presence"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// daemonInboundRawType is a type no daemon-role decoder knows: every
// receive path delivers it raw.
const daemonInboundRawType = 0x7f1

// Every OSD and MDS daemon-role receive path queues a message of exactly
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
	monitor := &presence.Admission{Generation: 1, MaxFrameSize: frame}
	type path struct {
		receive func(message.Message) error
		queued  func() int
		refusal error
	}
	paths := map[string]func() path{
		"osd peer": func() path {
			q := daemon.NewQueue[OSDControlMessage](limit)
			p := &osdPeer{inbound: q, peer: uint8(ceph.EntityTypeMgr), generation: 1, limit: frame}
			return path{p.receive, func() int { return q.Len() }, ErrOSDInboundOverflow}
		},
		"osd public peer": func() path {
			q := daemon.NewQueue[OSDControlMessage](limit)
			p := &osdPeer{inbound: q, peer: uint8(ceph.EntityTypeOSD), generation: 1, limit: frame, public: true}
			return path{p.receive, func() int { return q.Len() }, ErrOSDInboundOverflow}
		},
		"osd monitor": func() path {
			delivery := (&osdRole{maxInboundBytes: limit}).MonitorInbound(monitor, nil)
			q := delivery.Queue.(*daemon.Queue[OSDControlMessage])
			return path{delivery.Deliver, func() int { return q.Len() }, ErrOSDInboundOverflow}
		},
		"mds peer": func() path {
			q := daemon.NewQueue[MDSControlMessage](limit)
			p := &mdsPeer{inbound: q, generation: 1, limit: frame}
			return path{p.receive, func() int { return q.Len() }, ErrMDSInboundOverflow}
		},
		"mds object session": func() path {
			q := daemon.NewQueue[MDSControlMessage](limit)
			s := &MDSObjectSession{inbound: q, generation: 1, limit: frame}
			return path{s.receive, func() int { return q.Len() }, ErrMDSInboundOverflow}
		},
		"mds monitor": func() path {
			delivery := (&mdsRole{maxInboundBytes: limit}).MonitorInbound(monitor, &messenger.Transport{GlobalID: 4})
			q := delivery.Queue.(*daemon.Queue[MDSControlMessage])
			return path{delivery.Deliver, func() int { return q.Len() }, ErrMDSInboundOverflow}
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

// With the default MaxInboundBytes (64 MiB) and a MaxFrameSize of 48 MiB,
// a maximum frame costs about 96 MiB: it is still queued when nothing is
// undelivered, and nothing is queued behind it.
func TestDaemonInboundDefaultBoundQueuesAnAdmittedFrame(t *testing.T) {
	const largeFrame = 48 << 20
	limit, err := daemon.Limit(0, largeFrame)
	if err != nil {
		t.Fatal(err)
	}
	// make leaves the pages untouched: no 48 MiB is written.
	m := message.Message{Type: daemonInboundRawType, Front: make([]byte, largeFrame-41)}
	q := daemon.NewQueue[message.Message](limit)
	if cost := daemon.Cost(m); cost <= limit {
		t.Fatalf("cost %d within the default bound %d", cost, limit)
	}
	if !q.Push(m, daemon.Cost(m)) {
		t.Fatal("the default bound refused a maximum frame into an empty queue")
	}
	if q.Push(message.Message{}, daemon.Cost(message.Message{})) {
		t.Fatal("a message behind one beyond the bound was queued")
	}
}
