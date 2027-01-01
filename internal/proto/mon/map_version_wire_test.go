package mon_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestMapVersionCodec(t *testing.T) {
	m := mon.MonGetVersion(0x0102030405060708, "osdmap")
	want := []byte{8, 7, 6, 5, 4, 3, 2, 1, 6, 0, 0, 0, 'o', 's', 'd', 'm', 'a', 'p'}
	if m.Type != ceph.MonGetVersionMessage || m.Version != 1 || string(m.Front) != string(want) {
		t.Fatalf("request wire %+v", m)
	}
	e := wire.Encoder{}
	e.U64(9)
	e.U64(50)
	v1 := message.Message{Type: ceph.MonGetVersionReplyMessage, Version: 1, CompatVersion: 1, Front: e.Data}
	if r, err := mon.DecodeMonGetVersionReply(v1, 0); err != nil || r.Handle != 9 || r.Newest != 50 || r.Oldest != 0 {
		t.Fatal("v1 reply", r, err)
	}
	e.U64(2)
	v2 := message.Message{Type: ceph.MonGetVersionReplyMessage, Version: 2, CompatVersion: 2, Front: e.Data}
	if r, err := mon.DecodeMonGetVersionReply(v2, 0); err != nil || r.Oldest != 2 {
		t.Fatal("v2 reply", r, err)
	}
	v1.Front = e.Data // trailing oldest under a v1 header
	if _, err := mon.DecodeMonGetVersionReply(v1, 0); err == nil {
		t.Fatal("trailing bytes accepted")
	}
	v2.Version = 3
	if _, err := mon.DecodeMonGetVersionReply(v2, 0); err == nil {
		t.Fatal("unknown version accepted")
	}
}
