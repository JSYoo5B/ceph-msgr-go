package daemontest

import (
	"bytes"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestRotatingReplyKeepsEachSecret(t *testing.T) {
	principal := AcceptKey(1)
	keys := []cephx.RotatingKey{{ID: 1, Key: AcceptKey(2), Expires: time.Unix(1800000000, 0)}, {ID: 2, Key: AcceptKey(3), Expires: time.Unix(1800000300, 0)}}
	reply, err := EncodeRotatingReply(principal, keys, 42)
	if err != nil {
		t.Fatal(err)
	}
	d := wire.NewDecoder(reply.Front)
	d.U32()
	d.U32()
	d.U64()
	got, err := cephx.DecodeRotatingReply(d.Bytes(), principal)
	if err != nil || len(got.Keys) != len(keys) {
		t.Fatal("rotating reply", err)
	}
	for i, k := range keys {
		if !bytes.Equal(k.Key.Signature(nil), got.Keys[i].Key.Signature(nil)) {
			t.Fatal("wrong secret", i)
		}
	}
}
