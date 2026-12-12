package osd

import (
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// messageBytes is what the frame limit counts: the 41-byte message header
// and the three segments.
func messageBytes(m message.Message) uint32 {
	return uint32(messageHeaderSize + len(m.Front) + len(m.Middle) + len(m.Data))
}

// TestServerEncodersBoundTheWholeMessage encodes each accepting-side
// message, then again with the limit at exactly its header and segments
// (accepted) and one byte less (refused with ErrLimit).
func TestServerEncodersBoundTheWholeMessage(t *testing.T) {
	op := cephosd.ReplyOperation{Code: ceph.OSDOpRead, Result: 0, Output: []byte("0123456789abcdef")}
	redirect := &Redirect{Locator: cephosd.Locator{Pool: 9, Hash: -1, Namespace: "ns2"}, Object: "other-obj", LegacyInstructions: []byte{1}}
	cursor := cephosd.PGCursor{Object: "a", Hash: 0x15, Pool: 5, Snap: cephosd.NoSnap}
	for name, encode := range map[string]func(uint32) (message.Message, error){
		"empty reply": func(l uint32) (message.Message, error) { return EncodeServerReply(ServerReply{}, 1, l) },
		"long object": func(l uint32) (message.Message, error) {
			return EncodeServerReply(ServerReply{Object: strings.Repeat("x", 904)}, 1, l)
		},
		"full reply": func(l uint32) (message.Message, error) {
			return EncodeServerReply(ServerReply{Object: "o", Operations: []cephosd.ReplyOperation{op, op}}, 1, l)
		},
		"redirect reply": func(l uint32) (message.Message, error) {
			return EncodeServerReply(ServerReply{Object: "o", Redirect: redirect}, 1, l)
		},
		"notify": func(l uint32) (message.Message, error) {
			return EncodeWatchNotify(cephosd.WatchNotifyEvent{Opcode: cephosd.WatchEventNotify, Payload: []byte("ping")}, l)
		},
		"completion": func(l uint32) (message.Message, error) {
			return EncodeWatchNotify(cephosd.WatchNotifyEvent{Opcode: cephosd.WatchEventComplete, Replies: []cephosd.NotifyReply{{NotifyIdentity: cephosd.NotifyIdentity{GlobalID: 1, Cookie: 2}, Data: []byte("pong")}},
				Missed: []cephosd.NotifyIdentity{{GlobalID: 3, Cookie: 4}}}, l)
		},
		"backoff": func(l uint32) (message.Message, error) {
			return EncodeBackoff(Backoff{PG: PG{Pool: 5, Seed: 0x15}, Shard: -1, Op: cephosd.BackoffBlock, ID: 9, Begin: cursor, End: cursor}, l)
		},
	} {
		m, err := encode(1 << 20)
		if err != nil {
			t.Fatal(name, err)
		}
		total := messageBytes(m)
		if got, err := encode(total); err != nil || messageBytes(got) != total {
			t.Fatalf("%s at its size %d: %v", name, total, err)
		}
		if _, err := encode(total - 1); !errors.Is(err, wire.ErrLimit) {
			t.Fatalf("%s one byte under its size %d: %v", name, total, err)
		}
	}
	// The review's cases: the empty reply is 143 bytes and the 904-byte
	// object 1047, so neither fits 120 or 1024.
	if _, err := EncodeServerReply(ServerReply{}, 1, 120); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("empty reply at 120", err)
	}
	if _, err := EncodeServerReply(ServerReply{Object: strings.Repeat("x", 904)}, 1, 1024); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("904-byte object at 1024", err)
	}
}

// TestServerReplyFrontIsComputedExactly keeps serverReplyFixedFront and the
// per-operation size equal to what the encoder writes.
func TestServerReplyFrontIsComputedExactly(t *testing.T) {
	r := ServerReply{Object: "obj", Operations: make([]cephosd.ReplyOperation, 3), Redirect: &Redirect{Locator: cephosd.Locator{Pool: 1, Hash: -1}, Object: "x"}}
	m, err := EncodeServerReply(r, 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	want := serverReplyFixedFront + 3 + 3*ReplyOperationWireSize + int(redirectWireSize(*r.Redirect))
	if len(m.Front) != want {
		t.Fatalf("front %d, computed %d", len(m.Front), want)
	}
	n, err := EncodeWatchNotify(cephosd.WatchNotifyEvent{Opcode: cephosd.WatchEventNotify, Payload: []byte("abc")}, 0)
	if err != nil || len(n.Front) != watchNotifyFixedFront+3 {
		t.Fatalf("notify front %d, computed %d: %v", len(n.Front), watchNotifyFixedFront+3, err)
	}
}
