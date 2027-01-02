package codec_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestFrontDecoderDataPolicy(t *testing.T) {
	h := codec.Header{Type: ceph.MgrOpenMessage, Version: 1, Compat: 1}
	m := message.Message{Type: h.Type, Version: 1, CompatVersion: 1, Data: []byte{1}}
	if _, err := codec.FrontDecoder(m, h, 0); !errors.Is(err, message.ErrFrame) {
		t.Fatal("undeclared data", err)
	}
	h.Data = true
	if _, err := codec.FrontDecoder(m, h, uint32(m.FrameSize()-1)); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("data outside frame limit", err)
	}
	if _, err := codec.FrontDecoder(m, h, 0); err != nil {
		t.Fatal("declared data", err)
	}
}

func TestFrontDecoderVersionRange(t *testing.T) {
	h := codec.Header{Type: ceph.MgrReportMessage, Version: 9, Compat: 1}
	m := message.Message{Type: h.Type, Version: 10, CompatVersion: 10}
	_, err := codec.FrontDecoder(m, h, 0)
	if !errors.Is(err, wire.ErrVersion) || !strings.Contains(err.Error(), "header 10/10, admitted versions 1..9 with compat <= 1") {
		t.Fatalf("unexpected header refusal: %v", err)
	}
}

func checkLimit[T any](t *testing.T, m message.Message, decode func(message.Message, uint32) (T, error)) {
	t.Helper()
	m.Front = make([]byte, 100)
	if _, err := decode(m, 50); !errors.Is(err, message.ErrFrame) || !errors.Is(err, wire.ErrLimit) {
		t.Fatalf("type %d limit: %v", m.Type, err)
	}
}

func TestClientDecoderFrameCauses(t *testing.T) {
	checkLimit(t, message.Message{Type: ceph.PingMessage, Version: 1}, mon.PingReply)
	checkLimit(t, message.Message{Type: ceph.PoolOpReplyMessage, Version: 1, CompatVersion: 1}, mon.DecodePoolOpReply)
	checkLimit(t, message.Message{Type: ceph.OSDMapMessage, Version: 4, CompatVersion: 3}, maps.DecodeOSDMessage)
	checkLimit(t, message.Message{Type: ceph.OSDOpReplyMessage, Version: 6, CompatVersion: 2}, osd.DecodeReply)
	checkLimit(t, message.Message{Type: ceph.OSDOpReplyMessage, Version: 8, CompatVersion: 2}, osd.DecodeReplyV8)
	checkLimit(t, message.Message{Type: ceph.OSDBackoffMessage, Version: 1, CompatVersion: 1}, osd.DecodeBackoff)
	checkLimit(t, message.Message{Type: ceph.WatchNotifyMessage, Version: 3, CompatVersion: 1}, osd.DecodeWatchEvent)
	checkLimit(t, message.Message{Type: ceph.ClientCapsMessage, Version: 12, CompatVersion: 1}, mds.DecodeCaps)
	checkLimit(t, message.Message{Type: ceph.ClientSessionMessage, Version: 7, CompatVersion: 1}, mds.DecodeClientSession)
	m := message.Message{Type: ceph.ClientReconnectMessage, Version: 5, CompatVersion: 4, Data: make([]byte, 100)}
	if _, _, _, err := mds.DecodeReconnect(m, 50); !errors.Is(err, message.ErrFrame) || !errors.Is(err, wire.ErrLimit) {
		t.Fatal(err)
	}
}
