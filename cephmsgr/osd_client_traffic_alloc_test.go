package cephmsgr

import (
	"context"
	"errors"
	"runtime"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/msgr"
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

// TestOSDCommandReplyCountsTheWholeMessage sends an MCommand on a public
// session and answers it with a reply one byte over the frame limit once
// the message header is counted: it must be refused before anything is
// written, leaving the handle open, and a reply at exactly the limit is
// then the one the client receives.
func TestOSDCommandReplyCountsTheWholeMessage(t *testing.T) {
	client, server := publicTrafficSession(t, allFeatures)
	cmd := wire.Encoder{}
	cmd.Raw(make([]byte, 16))
	cmd.U32(1)
	cmd.String(`{"prefix": "version"}`)
	client.message(t, msgr.MessageData{Sequence: 1, Transaction: 0x55, Type: msgr.TellCommandMessage, Version: 1, CompatVersion: 1, Front: cmd.Data})
	in, err := server.Next(bounded(t))
	if err != nil || in.Command == nil {
		t.Fatal("command", in, err)
	}
	// The command was decoded (the only read of limit on the receiving
	// goroutine, ordered before Next returned it); a small frame limit
	// makes the boundary cheap to reach.
	const limit = 4096
	server.peer.limit = limit
	status := "permission denied"
	fits := limit - osdMessageHeaderSize - 8 - len(status)
	m, err := msgr.CommandReplyFor(msgr.TellCommandMessage, 0x55, -13, status, make([]byte, fits), 1<<20)
	if err != nil || osdMessageHeaderSize+len(m.Front)+len(m.Middle)+len(m.Data) != limit {
		t.Fatal("counted size", len(m.Front), len(m.Data), err)
	}
	err = in.Command.Reply(bounded(t), -13, status, make([]byte, fits+1))
	if err == nil {
		t.Fatalf("reply of %d bytes over limit %d was sent", limit+1, limit)
	}
	if !errors.Is(err, wire.ErrLimit) || !errors.Is(err, ErrNotSent) {
		t.Fatal("oversized reply", err)
	}
	if in.Command.handle.state != replyOpen {
		t.Fatal("reply handle", in.Command.handle.state)
	}
	if err := in.Command.Reply(bounded(t), -13, status, make([]byte, fits)); err != nil {
		t.Fatal("reply at the limit", err)
	}
	got := client.next(t)
	if got.Type != msgr.TellCommandReplyMessage || got.Transaction != 0x55 || len(got.Data) != fits {
		t.Fatalf("client received %d data bytes, want the %d-byte reply at the limit", len(got.Data), fits)
	}
}
