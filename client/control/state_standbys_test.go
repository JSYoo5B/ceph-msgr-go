package control

import (
	"os"
	"reflect"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func mockMgrMapWithStandbys(active cephmaps.Mgr, epoch uint32, standbys []StandbyManager) message.Message {
	e := wire.Encoder{}
	e.U32(epoch)
	codec.EncodeAddresses(&e, active.Addresses)
	e.U64(active.GlobalID)
	e.U8(1)
	e.String(active.Name)
	e.U32(uint32(len(standbys)))
	for _, standby := range standbys {
		e.U64(standby.GlobalID)
		info := wire.Encoder{}
		info.U64(standby.GlobalID)
		info.String(standby.Name)
		info.U32(0) // v2 legacy module-name set
		info.U32(0) // v3 available modules
		info.U64(0) // features
		e.Struct(4, 1, info.Data)
	}
	e.U32(0) // enabled modules
	e.U32(0) // services
	e.U32(0) // available modules
	clienttest.MgrMapTail(&e)
	out := wire.Encoder{}
	out.Struct(14, 6, e.Data)
	return message.Message{Type: ceph.MgrMapMessage, Version: 1, Front: out.Data}
}

func TestSnapshotManagerStandbysFollowAuthenticatedMap(t *testing.T) {
	blob, err := os.ReadFile("../../internal/proto/maps/testdata/mgrmap-ipv6-v20.2.4.bin")
	if err != nil {
		t.Fatal(err)
	}
	active, err := maps.DecodeMgr(blob, 0)
	if err != nil {
		t.Fatal(err)
	}
	f := namedTestFixtureFor(t, namedTestAddressB(), nil, nil)
	f.primary.next(t, f.ctx, ceph.SubscribeMessage)
	// This daemon-generated fixture follows the same authenticated MON reader
	// as live maps. The independently decoded standby is a with global ID 4114.
	f.primary.send(t, f.ctx, message.Message{Type: ceph.MgrMapMessage, Version: 1, Front: blob})
	clienttest.AwaitState(t, f.ctx, f.c.Snapshot, func(s State) bool { return s.Manager.MapEpoch == 4 })
	want := []StandbyManager{{Name: "a", GlobalID: 4114}}
	before := f.c.Snapshot()
	if !reflect.DeepEqual(before.Manager.Standbys, want) || !before.Monitor.Ready || before.Manager.Ready || before.Manager.Name != "b" || before.Manager.GlobalID != 4111 || !before.Manager.Available {
		t.Fatal("standby discovery lost native map values or claimed readiness", before)
	}
	owned := f.c.Snapshot()
	owned.Manager.Standbys[0] = StandbyManager{Name: "caller changed", GlobalID: 1}
	owned.Manager.Standbys = append(owned.Manager.Standbys[:0], StandbyManager{Name: "caller replaced", GlobalID: 2})
	if got := f.c.Snapshot().Manager.Standbys; !reflect.DeepEqual(got, want) {
		t.Fatal("caller modified retained standby discovery", got)
	}
	// Keep every active-MGR field intact while replacing only standby members.
	want = []StandbyManager{{Name: "a-renamed", GlobalID: 4114}, {Name: "c", GlobalID: 4120}}
	f.primary.send(t, f.ctx, mockMgrMapWithStandbys(active, 5, want))
	clienttest.AwaitState(t, f.ctx, f.c.Snapshot, func(s State) bool { return s.Manager.MapEpoch == 5 })
	after := f.c.Snapshot()
	if !reflect.DeepEqual(after.Manager.Standbys, want) || after.Manager.Ready || after.Manager.Name != before.Manager.Name || after.Manager.GlobalID != before.Manager.GlobalID || !reflect.DeepEqual(after.Manager.Endpoints, before.Manager.Endpoints) || !reflect.DeepEqual(before.Manager.Standbys, []StandbyManager{{Name: "a", GlobalID: 4114}}) {
		t.Fatal("standby-only replacement changed active state or an older snapshot", before, after)
	}
	if f.monDials.Load() != 1 || f.namedDials.Load() != 0 || f.mgrDials.Load() != 0 || len(f.primary.requests) != 0 || len(f.c.core.Calls) != 0 {
		t.Fatal("standby discovery dialed or sent a command", f.monDials.Load(), f.namedDials.Load(), f.mgrDials.Load(), len(f.primary.requests), len(f.c.core.Calls))
	}
	if err := f.c.Close(); err != nil {
		t.Fatal(err)
	}
	closed := f.c.Snapshot()
	if !closed.Closed || closed.Monitor.Ready || closed.Manager.Ready || closed.Manager.MapEpoch != 5 || !reflect.DeepEqual(closed.Manager.Standbys, want) {
		t.Fatal("Close discarded the last authenticated standby members", closed)
	}
	closed.Manager.Standbys[0].Name = "caller changed after Close"
	if got := f.c.Snapshot().Manager.Standbys; !reflect.DeepEqual(got, want) {
		t.Fatal("closed snapshots share standby storage", got)
	}
}
