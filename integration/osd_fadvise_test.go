package integration_test

import (
	"bytes"
	"context"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"slices"
	"testing"
	"time"
)

// FADVISE cache hints ride on the data-path operations and change no result:
// writes and reads carrying them match the native client's view of the object.
// Read replies echo the requested hint flags, COPY_FROM2 echoes its source
// hint mask in the union, and STAT or CREATE carrying a hint is refused
// before submission. Not verified: any cache or I/O-pattern effect inside
// BlueStore (the hints are advisory and invisible in results).
//
//scenario:covers CLIENT to OSD
//fixture:shareable hinted I/O in one owned pool only; checked owned-pool cleanup removes it and restores the config it changed
func TestCephOSDFadviseIntegration(t *testing.T) {
	fixture := osdFixture
	if isReplicatedPGFixtureProfile() {
		fixture = replicatedPGFixture
	}
	c, _, base, _ := fixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	pools := createOwnedPools(t, ctx, base, 1)
	const object = "fadvise-object"
	poolSeed(t, ctx, 1, object, "", []byte("seed"), nil)
	route := poolPlace(t, ctx, 1, object, "")
	o := mutationConnection(t, c, ctx, route)
	defer cleanuptest.Close(o)
	send := func(ops ...osd.Operation) (osd.Reply, error) {
		r := pools.request(route, ops...)
		r.ModificationTime = osd.Time{Seconds: 1700008000}
		if slices.Contains([]osd.Opcode{osd.Read, osd.CompareExtent, osd.Stat, osd.SparseRead, osd.Checksum}, ops[0].Code) {
			r.ModificationTime = osd.Time{}
		}
		return o.Request(ctx, r)
	}
	body := bytes.Repeat([]byte("fadvise\x00\xff"), 512)
	tail := []byte("tail")
	if _, err := send(osd.Operation{Code: osd.WriteFull, Flags: osd.FadviseDontNeed | osd.FadviseNoCache, Length: uint64(len(body)), Data: body}); err != nil {
		t.Fatal("writefull with DONTNEED|NOCACHE", err)
	}
	if _, err := send(osd.Operation{Code: osd.Append, Flags: osd.FadviseRandom, Length: uint64(len(tail)), Data: tail}); err != nil {
		t.Fatal("append with RANDOM", err)
	}
	want := append(bytes.Clone(body), tail...)
	if n := poolObserve(t, ctx, 1, object, "", ""); !bytes.Equal(n.Data, want) {
		t.Fatal("native bytes after hinted writes differ")
	}
	reply, err := send(
		osd.Operation{Code: osd.CompareExtent, Flags: osd.FadviseWillNeed, Length: uint64(len(tail)), Offset: uint64(len(body)), Data: tail},
		osd.Operation{Code: osd.Read, Flags: osd.FadviseSequential | osd.FadviseWillNeed, Length: uint64(len(want) + 16)})
	if err != nil || !bytes.Equal(reply.Operations[1].Data, want) {
		t.Fatal("hinted CMPEXT and READ", err)
	}
	t.Logf("echoed op flags: cmpext %#x, read %#x", reply.Operations[0].Flags, reply.Operations[1].Flags)
	// COPY_FROM2 carries hints for the OSD's own read of the source.
	copyRoute := poolPlace(t, ctx, 1, "fadvise-copy", "")
	co := mutationConnection(t, c, ctx, copyRoute)
	defer cleanuptest.Close(co)
	cp := pools.request(copyRoute, osd.Operation{Code: osd.CopyFrom2, CopyFrom: osd.CopyFromInput{SourcePool: pools.ids[1], SourceName: object, SourceFadvise: osd.FadviseDontNeed | osd.FadviseNoCache}})
	cp.ModificationTime = osd.Time{Seconds: 1700008001}
	if _, err := co.Request(ctx, cp); err != nil {
		t.Fatal("copy with source hints", err)
	}
	if n := poolObserve(t, ctx, 1, "fadvise-copy", "", ""); !bytes.Equal(n.Data, want) {
		t.Fatal("native copy differs")
	}
	// WRITESAME, SPARSE_READ and CHECKSUM accept the hints as well and return
	// what their unhinted forms and the native client see.
	pattern := []byte("ws")
	if _, err := send(osd.Operation{Code: osd.WriteSame, Flags: osd.FadviseDontNeed, Offset: uint64(len(want)), Length: 64, Data: pattern}); err != nil {
		t.Fatal("writesame with DONTNEED", err)
	}
	want = append(want, bytes.Repeat(pattern, 32)...)
	if n := poolObserve(t, ctx, 1, object, "", ""); !bytes.Equal(n.Data, want) {
		t.Fatal("native bytes after the hinted WRITESAME differ")
	}
	sparse := func(flags osd.OperationFlags) []byte {
		reply, err := send(osd.Operation{Code: osd.SparseRead, Flags: flags, Length: uint64(len(want)), SparseRead: osd.SparseReadInput{MaxOutputBytes: 64 << 10}})
		if err != nil {
			t.Fatal("sparse read", flags, err)
		}
		return reply.Operations[0].SparseRead.Data
	}
	if hinted := sparse(osd.FadviseSequential); !bytes.Equal(hinted, want) || !bytes.Equal(hinted, sparse(0)) {
		t.Fatal("hinted SPARSE_READ differs from the native bytes or the unhinted read")
	}
	checksum := func(flags osd.OperationFlags) []uint64 {
		reply, err := send(osd.Operation{Code: osd.Checksum, Flags: flags, Length: uint64(len(want)), Checksum: cephosd.ChecksumInput{Type: cephosd.ChecksumCRC32C, Seed: 0xffffffff}})
		if err != nil {
			t.Fatal("checksum", flags, err)
		}
		return reply.Operations[0].Checksum.Values
	}
	if hinted, plain := checksum(osd.FadviseWillNeed|osd.FadviseNoCache), checksum(0); len(hinted) != 1 || !slices.Equal(hinted, plain) {
		t.Fatalf("hinted CHECKSUM %v differs from the unhinted %v", hinted, plain)
	}
	for _, op := range []osd.Operation{{Code: osd.Stat, Flags: osd.FadviseNoCache}, {Code: osd.Create, Flags: osd.FadviseDontNeed}} {
		if reply, err := send(op); err == nil || reply.Submission != (osd.Submission{}) {
			t.Fatal("a hint on an opcode without a data path was submitted", op.Code, err)
		}
	}
}
