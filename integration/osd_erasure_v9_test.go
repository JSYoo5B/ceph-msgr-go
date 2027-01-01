package integration_test

import (
	"bytes"
	"context"
	"testing"
	"time"

	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// TestCephOSDErasureV9Integration uses the three-OSD explicit-PG fixture
// for its topology and native pool controls. A separate client selects
// request v9 (available since Squid) for every object operation. Compare
// the write with a native read and check the same PG through PGNLS.
//
//ceph:cluster osd=1 osd_store=bluestore osd_replicas=3 osd_profile=replicated-pg-v8 since=19
//scenario:covers CLIENT to OSD
func TestCephOSDErasureV9Integration(t *testing.T) {
	testcluster.NeedsCeph(t, 19)
	if !nativeProfile().blueStore(erasureK2M1.topology) || !isReplicatedPGFixtureProfile() {
		t.Skip("requires the three-OSD BlueStore explicit-PG fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 90*time.Second)
		defer stop()
		if !nativePool(t, cleanup, "cleanup", nil).PoolsRemoved {
			t.Error("EC pool still present")
		}
	})
	created := nativePool(t, ctx, "create", map[string]any{"slot": 1, "pg_num": 8, "hashpspool": isReplicatedPGFixtureProfile(), "erasure": true, "width": erasureK2M1.name})
	options := integrationOptions(t)
	options.EnableOSD, options.OSDProfile = true, control.OSDProfileReplicatedPGRequestV9ReplyV8
	c, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	facts := erasurePoolMapFacts(t, ctx, c, created, erasureK2M1, false)
	const name = "erasure-object"
	route := poolPlace(t, ctx, 1, name, "")
	facts.checkPlacement(t, route)
	o := mutationConnection(t, c, ctx, route)
	defer cleanuptest.Close(o)
	data := bytes.Repeat([]byte{0x76, 0x39, 0, 0xff}, 2500)
	write := replicatedPGRequest(route, osd.Operation{Code: osd.WriteFull, Length: uint64(len(data)), Data: data})
	write.ModificationTime = osd.Time{Seconds: 1700002000}
	reply, err := o.Request(ctx, write)
	p := reply.Submission.Placement
	if err != nil || reply.Code != 0 || reply.Flags&cephosd.FlagOnDisk == 0 || p == nil || !p.Erasure || int(p.Shard) != int(route.Shard) {
		t.Fatal("EC write", reply.Code, p, err)
	}
	if native := poolObserve(t, ctx, 1, name, "", ""); native.Version != reply.UserVersion || !bytes.Equal(native.Data, data) {
		t.Fatal("native version or bytes differ", native.Version, reply.UserVersion)
	}
	read, err := o.Request(ctx, replicatedPGRequest(route, osd.Operation{Code: osd.Read, Length: uint64(len(data))}))
	if err != nil || read.Code < 0 || read.UserVersion != reply.UserVersion || !bytes.Equal(read.RawData, data) {
		t.Fatal("EC read", read.Code, read.UserVersion, reply.UserVersion, err)
	}
	pg := osd.PGListTarget{Pool: uint64(route.Pool), Seed: route.PG, Primary: route.ID, Erasure: true, Shard: uint8(route.Shard)}
	page, err := o.ListPG(ctx, osd.PGListRequest{MapEpoch: route.Epoch, PG: pg, Count: 16, MaxOutputBytes: 4096})
	if err != nil || len(page.Entries) != 1 || page.Entries[0].Object != name {
		t.Fatal("EC PGNLS", page.Entries, err)
	}
}
