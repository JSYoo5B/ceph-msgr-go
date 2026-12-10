package mon

import (
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestServiceMapSubscribeKeepsSortedKeys(t *testing.T) {
	m := ServiceMapSubscribe(5, "host")
	d := wire.NewDecoder(m.Front)
	if d.U32() != 3 {
		t.Fatal("subscription count")
	}
	var keys []string
	for i := 0; i < 3; i++ {
		keys = append(keys, d.String())
		next := d.U64()
		d.U8()
		if keys[i] == "servicemap" && next != 5 {
			t.Fatal("servicemap cursor", next)
		}
	}
	if keys[0] != "mgrmap" || keys[1] != "monmap" || keys[2] != "servicemap" || d.String() != "host" || d.Done() != nil {
		t.Fatal("subscription layout", keys)
	}
}
