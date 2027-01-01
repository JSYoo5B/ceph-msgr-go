package osd

import (
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// These tests check bounds and refusals on synthetic input.
// TestServerRequestDecodesNative and TestServerEncodersMatchNative
// compare the accepting OSD's codecs with native vectors.

func serverTestRequest(t *testing.T) message.Message {
	t.Helper()
	m, err := EncodeRequestV9(RoutedRequest{PG: PG{Pool: 5, Seed: 0x15}, Shard: -1, Request: Request{
		ClientInc: 7, MapEpoch: 77, Locator: cephosd.Locator{Pool: 5, Namespace: "ns", Hash: -1}, Object: "o", Hash: 0x15,
		Operations: []Operation{{Code: ceph.OSDOpWrite, Offset: 4096, Length: 3, Data: []byte("abc")}, {Code: ceph.OSDOpRead, Length: 8}},
	}}, ^uint64(0), 0)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestServerRequestBoundsAndRefusals(t *testing.T) {
	m := serverTestRequest(t)
	r, err := DecodeServerRequest(m, 0)
	if err != nil || len(r.Operations) != 2 || string(r.Operations[0].Payload) != "abc" || len(r.Operations[1].Payload) != 0 {
		t.Fatal(r, err)
	}
	for name, mutate := range map[string]func(*message.Message){
		"type":           func(m *message.Message) { m.Type = ceph.OSDOpReplyMessage },
		"short data":     func(m *message.Message) { m.Data = m.Data[:2] },
		"trailing data":  func(m *message.Message) { m.Data = append(m.Data, 0) },
		"truncated":      func(m *message.Message) { m.Front = m.Front[:len(m.Front)-1] },
		"trailing front": func(m *message.Message) { m.Front = append(m.Front, 0) },
		"middle":         func(m *message.Message) { m.Middle = []byte{1} },
		"compat":         func(m *message.Message) { m.CompatVersion = 2 },
	} {
		c := m
		c.Front, c.Data = append([]byte(nil), m.Front...), append([]byte(nil), m.Data...)
		mutate(&c)
		if _, err := DecodeServerRequest(c, 0); !errors.Is(err, message.ErrFrame) || name == "compat" && !errors.Is(err, wire.ErrVersion) {
			t.Fatal(name, "accepted")
		}
	}
	for _, v := range []uint16{1, 6, 7, 10} {
		c := m
		c.Version = v
		if _, err := DecodeServerRequest(c, 0); !errors.Is(err, ErrRequestVersion) {
			t.Fatal(v, err)
		}
	}
	if _, err := DecodeServerRequest(m, uint32(len(m.Front))); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("frame limit", err)
	}
}

func TestServerReplyAndNotifyRefusals(t *testing.T) {
	if _, err := EncodeServerReply(ServerReply{Operations: []cephosd.ReplyOperation{{Output: make([]byte, 64)}}}, 1, 100); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("reply over the limit", err)
	}
	if _, err := EncodeServerReply(ServerReply{Redirect: &Redirect{Locator: cephosd.Locator{Pool: -1, Hash: -1}}}, 1, 0); !errors.Is(err, ErrRequest) {
		t.Fatal("empty redirect", err)
	}
	if _, err := EncodeWatchNotify(cephosd.WatchNotifyEvent{Opcode: 4}, 0); !errors.Is(err, cephosd.ErrOperation) {
		t.Fatal("unknown opcode", err)
	}
	if _, err := EncodeWatchNotify(cephosd.WatchNotifyEvent{Opcode: cephosd.WatchEventNotify, Missed: []cephosd.NotifyIdentity{{}}}, 0); !errors.Is(err, cephosd.ErrOperation) {
		t.Fatal("a notify carries no completion data", err)
	}
	unordered := []cephosd.NotifyReply{{NotifyIdentity: cephosd.NotifyIdentity{GlobalID: 2}}, {NotifyIdentity: cephosd.NotifyIdentity{GlobalID: 1}}}
	if _, err := EncodeWatchNotify(cephosd.WatchNotifyEvent{Opcode: cephosd.WatchEventComplete, Replies: unordered}, 0); !errors.Is(err, cephosd.ErrOperation) {
		t.Fatal("unordered replies", err)
	}
	m, err := EncodeWatchNotify(cephosd.WatchNotifyEvent{Opcode: cephosd.WatchEventComplete, Replies: []cephosd.NotifyReply{{NotifyIdentity: cephosd.NotifyIdentity{GlobalID: 1, Cookie: 2}, Data: []byte("x")}}}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if e, err := DecodeWatchEvent(m, 0); err != nil || len(e.Replies) != 1 || string(e.Replies[0].Data) != "x" {
		t.Fatal(e, err)
	}
}

func TestServerReplyFieldBounds(t *testing.T) {
	base := ServerReply{PG: PG{Pool: 1}, Operations: []cephosd.ReplyOperation{{Code: ceph.OSDOpStat}}}
	if _, err := EncodeServerReply(base, 1, 0); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*ServerReply){
		"pool":            func(r *ServerReply) { r.PG.Pool = 1 << 63 },
		"attempt":         func(r *ServerReply) { r.RetryAttempt = -2 },
		"operation count": func(r *ServerReply) { r.Operations = make([]cephosd.ReplyOperation, 1<<16) },
		"empty redirect":  func(r *ServerReply) { r.Redirect = &Redirect{Locator: cephosd.Locator{Pool: -1, Hash: -1}} },
		"negative hash":   func(r *ServerReply) { r.Redirect = &Redirect{Locator: cephosd.Locator{Pool: 2, Hash: -2}} },
		"hash and key":    func(r *ServerReply) { r.Redirect = &Redirect{Locator: cephosd.Locator{Pool: 2, Hash: 1, Key: "k"}} },
	} {
		t.Run(name, func(t *testing.T) {
			bad := base
			change(&bad)
			if _, err := EncodeServerReply(bad, 1, 0); !errors.Is(err, ErrRequest) {
				t.Fatal(err)
			}
		})
	}
}
