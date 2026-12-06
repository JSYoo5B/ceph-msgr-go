package cephmsgr

import (
	"context"
	"errors"
	"runtime"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/wire"
)

// allocatedBytes reports what f allocates on the heap; the inputs are built
// before it is called.
func allocatedBytes(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// A public session whose frame limit is small; nothing is written, so it
// needs no transport.
func smallPublicSession() *OSDPeerSession {
	p := &osdPeer{limit: 4096, features: allFeatures, public: true}
	return &OSDPeerSession{peer: p, identity: OSDPeerIdentity{Messenger: OSDMessengerPublic}}
}

func TestOSDPublicSendsBoundElementCountsBeforeConvertingThem(t *testing.T) {
	s := smallPublicSession()
	ctx := context.Background()
	op := &OSDClientOp{handle: &osdReply{peer: s.peer}}
	reply := OSDClientOpReply{Object: "o", Operations: make([]OSDOpReplyOperation, 1<<16)}
	notify := OSDWatchNotifyMessage{Opcode: OSDWatchCompletion, Replies: make([]OSDNotifyReply, 1<<16)}
	missed := OSDWatchNotifyMessage{Opcode: OSDWatchCompletion, Missed: make([]OSDNotifyIdentity, 1<<16)}
	share := OSDMapShare{FSID: [16]byte{1}, NewestMap: 1, FullMaps: make([]OSDMapBlob, 1<<16)}
	for name, send := range map[string]func() error{
		"reply operations":  func() error { return op.Reply(ctx, reply) },
		"notify replies":    func() error { return s.SendWatchNotify(ctx, notify) },
		"missed watchers":   func() error { return s.SendWatchNotify(ctx, missed) },
		"map share entries": func() error { return s.SendOSDMap(ctx, share) },
	} {
		var err error
		if n := allocatedBytes(func() { err = send() }); n > 64<<10 {
			t.Fatalf("%s: %d bytes allocated before the refusal", name, n)
		}
		if !errors.Is(err, ErrNotSent) {
			t.Fatal(name, err)
		}
		if name != "map share entries" && !errors.Is(err, wire.ErrLimit) {
			t.Fatal(name, err)
		}
	}
	// The reply handle stays open after a refusal that wrote nothing.
	if op.handle.state != replyOpen {
		t.Fatal("reply handle", op.handle.state)
	}
}
