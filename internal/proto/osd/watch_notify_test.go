package osd

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func watchEventInput(opcode uint8, payload, data []byte) message.Message {
	e := wire.Encoder{}
	e.U8(1)
	e.U8(opcode)
	e.U64(71)
	e.U64(0)
	e.U64(99)
	e.Bytes(payload)
	e.U32(0)
	e.U64(42)
	return message.Message{Type: ceph.WatchNotifyMessage, Version: 3, CompatVersion: 1, Front: e.Data, Data: data}
}

func TestWatchEventStrictEnvelopeAndOwnership(t *testing.T) {
	m := watchEventInput(cephosd.WatchEventNotify, []byte{0, 1, 255}, nil)
	e, err := DecodeWatchEvent(m, 1024)
	if err != nil || e.Cookie != 71 || e.NotifyID != 99 || e.NotifierGlobalID != 42 || !bytes.Equal(e.Payload, []byte{0, 1, 255}) {
		t.Fatal(e, err)
	}
	const (
		formatOffset  = 0
		opcodeOffset  = formatOffset + 1
		payloadOffset = opcodeOffset + 1 + 8 + 8 + 8 + 4 // cookie, version, notify ID, length
	)
	m.Front[payloadOffset] = 20
	if !bytes.Equal(e.Payload, []byte{0, 1, 255}) {
		t.Fatal("decoder retained source bytes")
	}
	m = watchEventInput(cephosd.WatchEventNotify, []byte{0, 1, 255}, nil)
	for n := 0; n < len(m.Front); n++ {
		invalid := m
		invalid.Front = m.Front[:n]
		if _, err := DecodeWatchEvent(invalid, 1024); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatal("front prefix", n, err)
		}
	}
	for _, tc := range []struct {
		name string
		edit func(*message.Message)
		want error
	}{
		{"version", func(m *message.Message) { m.Version = 2 }, wire.ErrVersion},
		{"compatibility", func(m *message.Message) { m.CompatVersion = 4 }, wire.ErrVersion},
		{"message type", func(m *message.Message) { m.Type = ceph.OSDOpReplyMessage }, message.ErrFrame},
		{"notify data", func(m *message.Message) { m.Data = []byte{0} }, message.ErrFrame},
		{"middle", func(m *message.Message) { m.Middle = []byte{0} }, message.ErrFrame},
		{"format", func(m *message.Message) { m.Front[formatOffset] = 2 }, wire.ErrVersion},
		{"opcode", func(m *message.Message) { m.Front[opcodeOffset] = 8 }, cephosd.ErrOperation},
	} {
		invalid := m
		invalid.Front = bytes.Clone(m.Front)
		tc.edit(&invalid)
		if event, err := DecodeWatchEvent(invalid, 1024); !errors.Is(err, tc.want) || !reflect.DeepEqual(event, WatchEvent{}) {
			t.Fatalf("%s: got %+v, %v, want empty event and %v", tc.name, event, err, tc.want)
		}
	}
	m.Front = append(m.Front, 0)
	if _, err := DecodeWatchEvent(m, 1024); !errors.Is(err, message.ErrFrame) || !strings.Contains(err.Error(), "trailing bytes") {
		t.Fatal("front trailer", err)
	}

}

func TestWatchCompletionCollectionBounds(t *testing.T) {
	d := wire.Encoder{}
	d.U32(2)
	d.U64(51)
	d.U64(81)
	d.Bytes([]byte{0, 255})
	d.U64(52)
	d.U64(82)
	d.Bytes(nil)
	d.U32(1)
	d.U64(53)
	d.U64(83)
	m := watchEventInput(cephosd.WatchEventComplete, nil, d.Data)
	const returnAndNotifier = 4 + 8
	binary.LittleEndian.PutUint32(m.Front[len(m.Front)-returnAndNotifier:], uint32(0xffffff92))
	e, err := DecodeWatchEvent(m, 1024)
	if err != nil || e.ReturnCode != -110 || len(e.Replies) != 2 || !bytes.Equal(e.Replies[0].Data, []byte{0, 255}) || len(e.Missed) != 1 || e.Missed[0] != (cephosd.NotifyIdentity{GlobalID: 53, Cookie: 83}) {
		t.Fatal(e, err)
	}
	for n := 0; n < len(m.Data); n++ {
		invalid := m
		invalid.Data = m.Data[:n]
		// A complete count must fit at least the fixed fields of its entries.
		const replyCountEnd = 4
		const minRepliesEnd = replyCountEnd + 2*NotifyReplyWireSize
		const missedCountEnd = minRepliesEnd + 2 + 4 // first reply payload and missed count
		want := io.ErrUnexpectedEOF
		if n >= replyCountEnd && n < minRepliesEnd || n >= missedCountEnd {
			want = wire.ErrLimit
		}
		if event, err := DecodeWatchEvent(invalid, 1024); !errors.Is(err, want) || !reflect.DeepEqual(event, WatchEvent{}) {
			t.Fatalf("data prefix %d: got %+v, %v, want empty event and %v", n, event, err, want)
		}
	}
	bad := m
	bad.Data = bytes.Clone(m.Data)
	binary.LittleEndian.PutUint32(bad.Data, ^uint32(0))
	if _, err := DecodeWatchEvent(bad, 1024); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("unbounded reply count", err)
	}
	bad = m
	bad.Data = bytes.Clone(m.Data)
	const secondReply = 4 + NotifyReplyWireSize + 2
	binary.LittleEndian.PutUint64(bad.Data[secondReply:], 50)
	if _, err := DecodeWatchEvent(bad, 1024); !errors.Is(err, message.ErrFrame) {
		t.Fatal("unordered map identity", err)
	}
}

func watchNativeOperation(name string) Operation {
	op := Operation{Code: ceph.OSDOpWatch, Watch: cephosd.WatchInput{Cookie: 71, Generation: 7, Action: cephosd.WatchRegister}}
	switch name {
	case "register":
		op.Watch.TimeoutSeconds = 37
	case "unwatch":
		op.Watch.Action = cephosd.WatchUnwatch
		op.Watch.Generation = 0
	case "ping":
		op.Watch.Action = cephosd.WatchPing
	case "reconnect":
		op.Watch.Action = cephosd.WatchReconnect
	case "notify":
		op = Operation{Code: ceph.OSDOpNotify, Watch: cephosd.WatchInput{Cookie: 71, ProtocolVersion: 1, TimeoutSeconds: 3}, Data: []byte{0, 'h', 'e', 'l', 'l', 'o', 255}}
	case "ack":
		op = Operation{Code: ceph.OSDOpNotifyAck, Watch: cephosd.WatchInput{Cookie: 71, NotifyID: 99}, Data: []byte{0, 'a', 'c', 'k', 255}}
	}
	return op
}

func TestWatchOperationsMatchFreshNative(t *testing.T) {
	for _, name := range []string{"register", "unwatch", "ping", "reconnect", "notify", "ack"} {
		t.Run(name, func(t *testing.T) {
			op := watchNativeOperation(name)
			r := Request{ClientInc: 1, MapEpoch: 11, Hash: 0x11223344, Object: "watch-notify-codec", Locator: cephosd.Locator{Pool: 7, Key: "route-key", Namespace: "tenant", Hash: -1}, Operations: []Operation{op}}
			got, err := EncodeRequest(r, oracleFeatures, wire.DefaultLimit)
			if err != nil {
				t.Fatal(err)
			}
			native := nativeV6Message(t, "watch-notify-native-request-v6-"+name)
			got.Sequence, got.Transaction, got.AckSequence = 1, 77, 3
			if !bytes.Equal(got.Front, native.Front) || !bytes.Equal(got.Data, native.Data) || !bytes.Equal(got.Segments()[0], native.Segments()[0]) {
				t.Fatal("watch wire differs from fresh native encoder")
			}
			reply, err := DecodeReply(nativeV6Message(t, "watch-notify-native-reply-v6-"+name), wire.DefaultLimit)
			if err != nil {
				t.Fatal(err)
			}
			if err := validateWatchReply(op, reply.Operations[0], outputPolicy{success: true}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestWatchEventsMatchFreshNative(t *testing.T) {
	for _, name := range []string{"notify", "complete", "timeout", "disconnect"} {
		t.Run(name, func(t *testing.T) {
			name = "watch-notify-native-event-v3-" + name
			m, err := message.Decode([][]byte{oracleBytes(t, name+".header"), oracleBytes(t, name+".front"), nil, oracleBytes(t, name+".data")})
			if err != nil {
				t.Fatal(err)
			}
			e, err := DecodeWatchEvent(m, wire.DefaultLimit)
			if err != nil || e.Cookie != 71 || e.NotifyID != 99 || e.NotifierGlobalID != 42 {
				t.Fatal(e, err)
			}
			if name == "watch-notify-native-event-v3-notify" && !bytes.Equal(e.Payload, []byte{0, 'h', 'e', 'l', 'l', 'o', 255}) {
				t.Fatal("binary payload lost")
			}
			if name == "watch-notify-native-event-v3-complete" || name == "watch-notify-native-event-v3-timeout" {
				if len(e.Replies) != 2 || !bytes.Equal(e.Replies[0].Data, []byte{0, 'a', 'c', 'k', 255}) {
					t.Fatal(e)
				}
			}
			if name == "watch-notify-native-event-v3-timeout" && (e.ReturnCode != -110 || len(e.Missed) != 1) {
				t.Fatal(e)
			}
		})
	}
}

func FuzzDecodeWatchEvent(f *testing.F) {
	f.Add(watchEventInput(cephosd.WatchEventNotify, []byte{0, 255}, nil).Front, []byte(nil))
	f.Fuzz(func(t *testing.T, front, data []byte) {
		if len(front)+len(data) > 65536 {
			t.Skip()
		}
		event, err := DecodeWatchEvent(message.Message{Type: ceph.WatchNotifyMessage, Version: 3, CompatVersion: 1, Front: front, Data: data}, 65536)
		if err != nil {
			return
		}
		if len(event.Payload) > len(front) || len(event.Replies)*20+len(event.Missed)*16 > len(data) {
			t.Fatal("event exceeds input")
		}
		m, err := EncodeWatchNotify(cephosd.WatchNotifyEvent{Opcode: event.Opcode, Cookie: event.Cookie, Version: event.Version, NotifyID: event.NotifyID, Payload: event.Payload, ReturnCode: event.ReturnCode, NotifierGlobalID: event.NotifierGlobalID, Replies: event.Replies, Missed: event.Missed}, 65536)
		if err != nil || !bytes.Equal(m.Front, front) || !bytes.Equal(m.Data, data) {
			t.Fatal("watch event round trip", err)
		}
	})
}

func TestNotifyCompletionIdentityAndLimits(t *testing.T) {
	event := cephosd.WatchNotifyEvent{Opcode: cephosd.WatchEventComplete, Replies: []cephosd.NotifyReply{
		{NotifyIdentity: cephosd.NotifyIdentity{GlobalID: 11, Cookie: 1}},
		{NotifyIdentity: cephosd.NotifyIdentity{GlobalID: 11, Cookie: 2}},
	}}
	m, err := EncodeWatchNotify(event, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = DecodeWatchEvent(m, 0); err != nil {
		t.Fatal(err)
	}
	withPayload := watchEventInput(event.Opcode, []byte("x"), m.Data)
	if _, err := DecodeWatchEvent(withPayload, 0); !errors.Is(err, message.ErrFrame) {
		t.Fatal("completion payload", err)
	}
	const secondCookie = 4 + NotifyReplyWireSize + 8
	binary.LittleEndian.PutUint64(m.Data[secondCookie:], 1)
	if _, err := DecodeWatchEvent(m, 0); !errors.Is(err, message.ErrFrame) {
		t.Fatal("duplicate cookie", err)
	}
	event.Replies[1].Cookie = 1
	if _, err := EncodeWatchNotify(event, 0); !errors.Is(err, cephosd.ErrOperation) {
		t.Fatal("duplicate encoded cookie", err)
	}
	event.Replies = nil
	event.Missed = make([]cephosd.NotifyIdentity, 65536)
	if _, err := EncodeWatchNotify(event, 0); err != nil {
		t.Fatal(err)
	}
	event.Missed = append(event.Missed, cephosd.NotifyIdentity{})
	if _, err := EncodeWatchNotify(event, 0); !errors.Is(err, cephosd.ErrOperation) {
		t.Fatal("missed count", err)
	}
}

func TestWatchRequestAndReplyFields(t *testing.T) {
	for _, tc := range []struct {
		name, kind string
		change     func(*Operation)
	}{
		{"offset", "register", func(op *Operation) { op.Offset = 1 }},
		{"length", "register", func(op *Operation) { op.Length = 1 }},
		{"register payload", "register", func(op *Operation) { op.Data = []byte{1} }},
		{"register protocol", "register", func(op *Operation) { op.Watch.ProtocolVersion = 1 }},
		{"register version", "register", func(op *Operation) { op.Watch.Version = 1 }},
		{"register notification", "register", func(op *Operation) { op.Watch.NotifyID = 1 }},
		{"notify generation", "notify", func(op *Operation) { op.Watch.Generation = 1 }},
		{"notify action", "notify", func(op *Operation) { op.Watch.Action = cephosd.WatchRegister }},
		{"notify id", "notify", func(op *Operation) { op.Watch.NotifyID = 1 }},
		{"notify version", "notify", func(op *Operation) { op.Watch.Version = 1 }},
		{"ack generation", "ack", func(op *Operation) { op.Watch.Generation = 1 }},
		{"ack action", "ack", func(op *Operation) { op.Watch.Action = cephosd.WatchRegister }},
		{"ack protocol", "ack", func(op *Operation) { op.Watch.ProtocolVersion = 1 }},
		{"ack timeout", "ack", func(op *Operation) { op.Watch.TimeoutSeconds = 1 }},
		{"ack version", "ack", func(op *Operation) { op.Watch.Version = 1 }},
		{"protocol", "notify", func(op *Operation) { op.Watch.ProtocolVersion = 0 }},
		{"missing id", "ack", func(op *Operation) { op.Watch.NotifyID = 0 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			op := watchNativeOperation(tc.kind)
			if _, _, err := ValidateOperations([]Operation{op}, 1024); err != nil {
				t.Fatal(err)
			}
			tc.change(&op)
			if _, _, err := ValidateOperations([]Operation{op}, 1024); !errors.Is(err, ErrRequest) {
				t.Fatal(err)
			}
		})
	}
	op := watchNativeOperation("notify")
	if _, _, err := validateWatchOperation(op, 1); !errors.Is(err, wire.ErrLimit) {
		t.Fatal(err)
	}
	r := OperationResult{Code: op.Code, Watch: cephosd.WatchInput{Cookie: op.Watch.Cookie}, PayloadLength: 8, Data: make([]byte, 8)}
	ok := outputPolicy{success: true}
	if err := validateWatchReply(op, r, ok); err != nil {
		t.Fatal(err)
	}
	if err := validateWatchReply(op, r, outputPolicy{}); !errors.Is(err, errFailedOutput) {
		t.Fatal(err)
	}
	bad := r
	bad.Watch.Cookie++
	if err := validateWatchReply(op, bad, ok); err == nil || !strings.Contains(err.Error(), "differs from request") {
		t.Fatal("cookie", err)
	}
	bad = r
	bad.Data = bad.Data[:7]
	if err := validateWatchReply(op, bad, ok); err == nil || !strings.Contains(err.Error(), "invalid output") {
		t.Fatal("output", err)
	}
}
