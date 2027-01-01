package osd

import (
	"context"
	"encoding/binary"
	"errors"
	"testing"
	"time"

	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func osdValidationRequest() Request {
	return Request{MapEpoch: 11, Object: Object{Pool: 7, Name: "osd-codec", Key: "route-key", Namespace: "tenant", Hash: 0},
		Operations: []Operation{{Code: Stat}, {Code: Read, Offset: 2, Length: 4}}}
}

func TestOSDReplyValidationRetainsCompletionAndRejectsMismatch(t *testing.T) {
	for _, tc := range []struct {
		name    string
		fixture string
		edit    func(*message.Message)
		invalid bool
		want    error
	}{
		{name: "success", fixture: "reply-v6-success"},
		{name: "short read", fixture: "reply-v6-success", edit: func(m *message.Message) {
			binary.LittleEndian.PutUint64(m.Front[replySecondLength:], 2)
			binary.LittleEndian.PutUint32(m.Front[replySecondPayloadLen:], 2)
			m.Data = m.Data[:18]
		}},
		{name: "failed original read length", fixture: "reply-v6-enoent", edit: func(m *message.Message) {
			binary.LittleEndian.PutUint64(m.Front[replySecondLength:], 4)
		}, want: &Error{Code: -2}},
		{name: "unexecuted stat in failed vector", fixture: "reply-v6-enoent", edit: func(m *message.Message) {
			binary.LittleEndian.PutUint32(m.Front[twoOpFirstResult:], 0)
		}, want: &Error{Code: -2}},
		{name: "redirect retains identity", fixture: "reply-v6-redirect", want: cephosd.ErrRedirect},
		{name: "redirect wrong object", fixture: "reply-v6-redirect", edit: func(m *message.Message) { m.Front[replyObject] ^= 1 }, invalid: true},
		{name: "redirect wrong pool", fixture: "reply-v6-redirect", edit: func(m *message.Message) { binary.LittleEndian.PutUint64(m.Front[replyPool:], 8) }, invalid: true},
		{name: "redirect wrong raw hash", fixture: "reply-v6-redirect", edit: func(m *message.Message) { binary.LittleEndian.PutUint32(m.Front[replyHash:], 1) }, invalid: true},
		{name: "redirect wrong attempt", fixture: "reply-v6-redirect", edit: func(m *message.Message) { binary.LittleEndian.PutUint32(m.Front[twoOpRetry:], 1) }, invalid: true},
		{name: "redirect wrong count", fixture: "reply-v6-redirect", edit: func(m *message.Message) {
			front := append([]byte(nil), m.Front[:replySecondOp]...)
			front = append(front, m.Front[twoOpRetry:twoOpSecondResult]...)
			m.Front = append(front, m.Front[twoOpTail:]...)
			binary.LittleEndian.PutUint32(m.Front[replyOpCount:], 1)
		}, invalid: true},
		{name: "redirect wrong opcode", fixture: "reply-v6-redirect", edit: func(m *message.Message) { binary.LittleEndian.PutUint16(m.Front[replySecondOp:], uint16(Stat)) }, invalid: true},
		{name: "read wrong offset", fixture: "reply-v6-success", edit: func(m *message.Message) { binary.LittleEndian.PutUint64(m.Front[replySecondUnion:], 3) }, invalid: true},
		{name: "read length too large", fixture: "reply-v6-success", edit: func(m *message.Message) { binary.LittleEndian.PutUint64(m.Front[replySecondLength:], 5) }, invalid: true},
		{name: "read data too large", fixture: "reply-v6-success", edit: func(m *message.Message) {
			binary.LittleEndian.PutUint32(m.Front[replySecondPayloadLen:], 5)
			m.Data = append(m.Data, 0)
		}, invalid: true},
		{name: "read data differs from extent", fixture: "reply-v6-success", edit: func(m *message.Message) { binary.LittleEndian.PutUint64(m.Front[replySecondLength:], 3) }, invalid: true},
		{name: "successful stat missing mtime", fixture: "reply-v6-success", edit: func(m *message.Message) {
			binary.LittleEndian.PutUint32(m.Front[replyFirstPayloadLen:], 8)
			m.Data = append(m.Data[:8:8], m.Data[16:]...)
		}, invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, peers, _ := osdTestClient(t)
			o, err := Open(context.Background(), c, Target{Address: "192.0.2.1:6804"})
			if err != nil {
				t.Fatal(err)
			}
			peer := nextOSDPeer(t, peers)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			type result struct {
				reply Reply
				err   error
			}
			resultCh := make(chan result, 1)
			go func() { reply, err := o.Request(ctx, osdValidationRequest()); resultCh <- result{reply, err} }()
			request := peer.next(t)
			m := osdValidationFixture(t, tc.fixture)
			if tc.edit != nil {
				tc.edit(&m)
			}
			m.Transaction = request.Transaction
			if err := peer.writeMessage(m); err != nil {
				t.Fatal(err)
			}
			got := <-resultCh
			if got.reply.Transaction != request.Transaction || len(got.reply.RawFront) == 0 {
				t.Fatal("reply identity or raw output was discarded", got.reply)
			}
			if tc.invalid {
				var unknown *messenger.OutcomeUnknownError
				if !errors.As(got.err, &unknown) || !errors.Is(got.err, message.ErrFrame) || errors.Is(got.err, cephosd.ErrRedirect) {
					t.Fatal("invalid reply accepted as completed result", got.err)
				}
				if o.session.Err() == nil {
					t.Fatal("invalid reply did not fail the OSD session")
				}
			} else if tc.want == nil {
				if got.err != nil {
					t.Fatal(got.err)
				}
			} else if expected, ok := tc.want.(*Error); ok {
				var actual *Error
				if !errors.As(got.err, &actual) || actual.Code != expected.Code {
					t.Fatal("OSD error code was discarded", got.err)
				}
			} else if !errors.Is(got.err, tc.want) {
				t.Fatal(got.err)
			}
		})
	}
}
