package daemon

import (
	"context"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/message"
)

// With the daemon roles' default MaxInboundBytes (64 MiB) and a MaxFrameSize of 48 MiB,
// a maximum frame costs about 96 MiB: it is still queued when nothing is
// undelivered, and nothing is queued behind it.
func TestDaemonInboundDefaultBoundQueuesAnAdmittedFrame(t *testing.T) {
	const largeFrame = 48 << 20
	limit, err := Limit(0, largeFrame)
	if err != nil {
		t.Fatal(err)
	}
	// make leaves the pages untouched: no 48 MiB is written.
	m := message.Message{Type: 0x7f1, Front: make([]byte, largeFrame-41)}
	q := NewQueue[message.Message](limit)
	if cost := Cost(m); cost <= limit {
		t.Fatalf("cost %d within the default bound %d", cost, limit)
	}
	if !q.Push(m, Cost(m)) {
		t.Fatal("the default bound refused a maximum frame into an empty queue")
	}
	if q.Push(message.Message{}, Cost(message.Message{})) {
		t.Fatal("a message behind one beyond the bound was queued")
	}
}

func TestCountedQueueReleasesDequeuedSlot(t *testing.T) {
	q := NewCountedQueue[*int](100, 1)
	value := 7
	if !q.Push(&value, 1) || q.Push(&value, 1) {
		t.Fatal("message count bound")
	}
	slots := q.queue
	got, err := q.Next(context.Background(), nil, nil)
	if err != nil || got != &value || slots[0] != nil || !q.Push(&value, 1) {
		t.Fatal("dequeue did not release slot", got, err)
	}
}

func TestInboundLimitDefault(t *testing.T) {
	for _, frame := range []uint32{1 << 10, 64 << 20, 64<<20 + 1, 128 << 20, 1 << 30} {
		if got, err := Limit(0, frame); err != nil || got != max(64<<20, uint64(frame)) {
			t.Errorf("frame %d: got %d, %v", frame, got, err)
		}
		if _, err := Limit(int(frame)-1, frame); err == nil {
			t.Errorf("accepted explicit limit below %d", frame)
		}
	}
}
