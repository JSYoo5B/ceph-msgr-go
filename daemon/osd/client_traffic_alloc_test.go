package osd

import (
	"context"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/internal/alloctest"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/command"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// A public session whose frame limit is small; nothing is written, so it
// needs no transport.
func smallPublicSession() *PeerSession {
	p := &osdPeer{limit: 4096, features: allFeatures, public: true}
	return &PeerSession{peer: p, identity: PeerIdentity{Messenger: MessengerPublic}}
}

func TestOSDPublicSendsBoundElementCountsBeforeConvertingThem(t *testing.T) {
	s := smallPublicSession()
	ctx := context.Background()
	op := &ClientOp{handle: &osdReply{peer: s.peer}}
	reply := ClientOpReply{Object: "o", Operations: make([]cephosd.ReplyOperation, 1<<16)}
	notify := cephosd.WatchNotifyEvent{Opcode: cephosd.WatchEventComplete, Replies: make([]cephosd.NotifyReply, 1<<16)}
	missed := cephosd.WatchNotifyEvent{Opcode: cephosd.WatchEventComplete, Missed: make([]cephosd.NotifyIdentity, 1<<16)}
	share := MapShare{FSID: [16]byte{1}, NewestMap: 1, FullMaps: make([]cephmaps.OSDBlob, 1<<16)}
	for name, send := range map[string]func() error{
		"reply operations":  func() error { return op.Reply(ctx, reply) },
		"notify replies":    func() error { return s.SendWatchNotify(ctx, notify) },
		"missed watchers":   func() error { return s.SendWatchNotify(ctx, missed) },
		"map share entries": func() error { return s.SendOSDMap(ctx, share) },
	} {
		var err error
		if n := alloctest.Bytes(1, func() { err = send() }); n > 64<<10 {
			t.Fatalf("%s: %d bytes allocated before the refusal", name, n)
		}
		if !errors.Is(err, messenger.ErrNotSent) {
			t.Fatal(name, err)
		}
		if name != "map share entries" && !errors.Is(err, wire.ErrLimit) {
			t.Fatal(name, err)
		}
	}
	// The reply handle stays open after a refusal that wrote nothing.
	if op.handle.state != daemon.ReplyOpen {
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
	client.Message(t, message.Message{Sequence: 1, Transaction: 0x55, Type: ceph.TellCommandMessage, Version: 1, CompatVersion: 1, Front: cmd.Data})
	in, err := server.Next(daemontest.Bounded(t))
	if err != nil || in.Command == nil {
		t.Fatal("command", in, err)
	}
	// The command was decoded (the only read of limit on the receiving
	// goroutine, ordered before Next returned it); a small frame limit
	// makes the boundary cheap to reach.
	const limit = 4096
	server.peer.limit = limit
	status := "permission denied"
	fits := limit - 41 - 8 - len(status)
	m, err := command.CommandReplyFor(ceph.TellCommandMessage, 0x55, ceph.Result{Code: -13, Message: status, Data: make([]byte, fits)}, 1<<20)
	if err != nil || m.FrameSize() != limit {
		t.Fatal("counted size", len(m.Front), len(m.Data), err)
	}
	err = in.Command.Reply(daemontest.Bounded(t), -13, status, make([]byte, fits+1))
	if err == nil {
		t.Fatalf("reply of %d bytes over limit %d was sent", limit+1, limit)
	}
	if !errors.Is(err, wire.ErrLimit) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("oversized reply", err)
	}
	if in.Command.handle.state != daemon.ReplyOpen {
		t.Fatal("reply handle", in.Command.handle.state)
	}
	if err := in.Command.Reply(daemontest.Bounded(t), -13, status, make([]byte, fits)); err != nil {
		t.Fatal("reply at the limit", err)
	}
	got := client.Next(t)
	if got.Type != ceph.TellCommandReplyMessage || got.Transaction != 0x55 || len(got.Data) != fits {
		t.Fatalf("client received %d data bytes, want the %d-byte reply at the limit", len(got.Data), fits)
	}
}
