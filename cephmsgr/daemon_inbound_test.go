package cephmsgr

import (
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/session"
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
	limit, err := inboundLimit(frame, frame)
	if err != nil {
		t.Fatal(err)
	}
	largest := message.Message{Sequence: 1, Type: daemonInboundRawType, Version: 1, CompatVersion: 1, Front: make([]byte, frame-41)}
	if largest.FrameSize() != frame {
		t.Fatalf("frame size %d", largest.FrameSize())
	}
	monitor := &mgrDaemonSession{daemon: &MgrDaemon{options: MgrDaemonOptions{MaxFrameSize: frame}}, generation: 1}
	type path struct {
		receive func(message.Message) error
		queued  func() int
		refusal error
	}
	paths := map[string]func() path{
		"osd peer": func() path {
			q := newInboundQueue[OSDControlMessage](limit)
			p := &osdPeer{inbound: q, peer: uint8(ceph.EntityTypeMgr), generation: 1, limit: frame}
			return path{p.receive, func() int { return len(q.queue) }, ErrOSDInboundOverflow}
		},
		"osd public peer": func() path {
			q := newInboundQueue[OSDControlMessage](limit)
			p := &osdPeer{inbound: q, peer: uint8(ceph.EntityTypeOSD), generation: 1, limit: frame, public: true}
			return path{p.receive, func() int { return len(q.queue) }, ErrOSDInboundOverflow}
		},
		"osd monitor": func() path {
			queue, receive := (&osdRole{maxInboundBytes: limit}).monitorInbound(monitor, nil)
			q := queue.(*inboundQueue[OSDControlMessage])
			return path{receive, func() int { return len(q.queue) }, ErrOSDInboundOverflow}
		},
		"mds peer": func() path {
			q := newInboundQueue[MDSControlMessage](limit)
			p := &mdsPeer{inbound: q, generation: 1, limit: frame}
			return path{p.receive, func() int { return len(q.queue) }, ErrMDSInboundOverflow}
		},
		"mds object session": func() path {
			q := newInboundQueue[MDSControlMessage](limit)
			s := &MDSObjectSession{inbound: q, generation: 1, limit: frame}
			return path{s.receive, func() int { return len(q.queue) }, ErrMDSInboundOverflow}
		},
		"mds monitor": func() path {
			queue, receive := (&mdsRole{maxInboundBytes: limit}).monitorInbound(monitor, &session.Transport{GlobalID: 4})
			q := queue.(*inboundQueue[MDSControlMessage])
			return path{receive, func() int { return len(q.queue) }, ErrMDSInboundOverflow}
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
	limit, err := inboundLimit(0, largeFrame)
	if err != nil {
		t.Fatal(err)
	}
	// make leaves the pages untouched: no 48 MiB is written.
	m := message.Message{Type: daemonInboundRawType, Front: make([]byte, largeFrame-41)}
	q := newInboundQueue[message.Message](limit)
	if cost := messageCost(m); cost <= limit {
		t.Fatalf("cost %d within the default bound %d", cost, limit)
	}
	if !q.push(m, messageCost(m)) {
		t.Fatal("the default bound refused a maximum frame into an empty queue")
	}
	if q.push(message.Message{}, messageCost(message.Message{})) {
		t.Fatal("a message behind one beyond the bound was queued")
	}
}
