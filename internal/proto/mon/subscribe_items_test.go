package mon

import (
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmon "github.com/JSYoo5B/ceph-msgr-go/ceph/mon"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestSubscribeItemsWritesMapOrderAndRefusesRepeats(t *testing.T) {
	m, err := SubscribeItems([]cephmon.SubscribeItem{{What: "osdmap", Start: 5}, {What: "mdsmap", Flags: 1}}, "h", 0)
	if err != nil {
		t.Fatal(err)
	}
	d := wire.NewDecoder(m.Front)
	if m.Type != ceph.SubscribeMessage || m.Version != 3 || m.CompatVersion != 1 || d.U32() != 2 ||
		d.String() != "mdsmap" || d.U64() != 0 || d.U8() != 1 || d.String() != "osdmap" || d.U64() != 5 || d.U8() != 0 ||
		d.String() != "h" || d.Done() != nil {
		t.Fatalf("%+v", m)
	}
	for _, items := range [][]cephmon.SubscribeItem{{{What: ""}}, {{What: "a"}, {What: "a"}}, make([]cephmon.SubscribeItem, MaxSubscribeItems+1)} {
		if _, err := SubscribeItems(items, "", 0); !errors.Is(err, codec.ErrDaemonClientContent) {
			t.Fatal(items, err)
		}
	}
}
