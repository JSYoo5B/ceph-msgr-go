package integration_test

import (
	"bytes"
	"context"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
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
	defer o.Close()
	send := func(ops ...osd.OSDOperation) (osd.OSDReply, error) {
		r := pools.request(route, ops...)
		r.ModificationTime = osd.OSDTime{Seconds: 1700008000}
		if slices.Contains([]osd.OSDOpcode{osd.OSDRead, osd.OSDCompareExtent, osd.OSDStat, osd.OSDSparseRead, osd.OSDChecksum}, ops[0].Code) {
			r.ModificationTime = osd.OSDTime{}
		}
		return o.Request(ctx, r)
	}
	body := bytes.Repeat([]byte("fadvise\x00\xff"), 512)
	tail := []byte("tail")
	if _, err := send(osd.OSDOperation{Code: osd.OSDWriteFull, Flags: osd.OSDFadviseDontNeed | osd.OSDFadviseNoCache, Length: uint64(len(body)), Data: body}); err != nil {
		t.Fatal("writefull with DONTNEED|NOCACHE", err)
	}
	if _, err := send(osd.OSDOperation{Code: osd.OSDAppend, Flags: osd.OSDFadviseRandom, Length: uint64(len(tail)), Data: tail}); err != nil {
		t.Fatal("append with RANDOM", err)
	}
	want := append(bytes.Clone(body), tail...)
	if n := poolObserve(t, ctx, 1, object, "", ""); !bytes.Equal(n.Data, want) {
		t.Fatal("native bytes after hinted writes differ")
	}
	reply, err := send(
		osd.OSDOperation{Code: osd.OSDCompareExtent, Flags: osd.OSDFadviseWillNeed, Length: uint64(len(tail)), Offset: uint64(len(body)), Data: tail},
		osd.OSDOperation{Code: osd.OSDRead, Flags: osd.OSDFadviseSequential | osd.OSDFadviseWillNeed, Length: uint64(len(want) + 16)})
	if err != nil || !bytes.Equal(reply.Operations[1].Data, want) {
		t.Fatal("hinted CMPEXT and READ", err)
	}
	t.Logf("echoed op flags: cmpext %#x, read %#x", reply.Operations[0].Flags, reply.Operations[1].Flags)
	// COPY_FROM2 carries hints for the OSD's own read of the source.
	copyRoute := poolPlace(t, ctx, 1, "fadvise-copy", "")
	co := mutationConnection(t, c, ctx, copyRoute)
	defer co.Close()
	cp := pools.request(copyRoute, osd.OSDOperation{Code: osd.OSDCopyFrom2, CopyFrom: osd.OSDCopyFromInput{SourcePool: pools.ids[1], SourceName: object, SourceFadvise: osd.OSDFadviseDontNeed | osd.OSDFadviseNoCache}})
	cp.ModificationTime = osd.OSDTime{Seconds: 1700008001}
	if _, err := co.Request(ctx, cp); err != nil {
		t.Fatal("copy with source hints", err)
	}
	if n := poolObserve(t, ctx, 1, "fadvise-copy", "", ""); !bytes.Equal(n.Data, want) {
		t.Fatal("native copy differs")
	}
	// WRITESAME, SPARSE_READ and CHECKSUM accept the hints as well and return
	// what their unhinted forms and the native client see.
	pattern := []byte("ws")
	if _, err := send(osd.OSDOperation{Code: osd.OSDWriteSame, Flags: osd.OSDFadviseDontNeed, Offset: uint64(len(want)), Length: 64, Data: pattern}); err != nil {
		t.Fatal("writesame with DONTNEED", err)
	}
	want = append(want, bytes.Repeat(pattern, 32)...)
	if n := poolObserve(t, ctx, 1, object, "", ""); !bytes.Equal(n.Data, want) {
		t.Fatal("native bytes after the hinted WRITESAME differ")
	}
	sparse := func(flags osd.OSDOperationFlags) []byte {
		reply, err := send(osd.OSDOperation{Code: osd.OSDSparseRead, Flags: flags, Length: uint64(len(want)), SparseRead: osd.OSDSparseReadInput{MaxOutputBytes: 64 << 10}})
		if err != nil {
			t.Fatal("sparse read", flags, err)
		}
		return reply.Operations[0].SparseRead.Data
	}
	if hinted := sparse(osd.OSDFadviseSequential); !bytes.Equal(hinted, want) || !bytes.Equal(hinted, sparse(0)) {
		t.Fatal("hinted SPARSE_READ differs from the native bytes or the unhinted read")
	}
	checksum := func(flags osd.OSDOperationFlags) []uint64 {
		reply, err := send(osd.OSDOperation{Code: osd.OSDChecksum, Flags: flags, Length: uint64(len(want)), Checksum: osd.OSDChecksumInput{Type: osd.OSDChecksumCRC32C, Seed: 0xffffffff}})
		if err != nil {
			t.Fatal("checksum", flags, err)
		}
		return reply.Operations[0].Checksum.Values
	}
	if hinted, plain := checksum(osd.OSDFadviseWillNeed|osd.OSDFadviseNoCache), checksum(0); len(hinted) != 1 || !slices.Equal(hinted, plain) {
		t.Fatalf("hinted CHECKSUM %v differs from the unhinted %v", hinted, plain)
	}
	for _, op := range []osd.OSDOperation{{Code: osd.OSDStat, Flags: osd.OSDFadviseNoCache}, {Code: osd.OSDCreate, Flags: osd.OSDFadviseDontNeed}} {
		if reply, err := send(op); err == nil || reply.Submission != (osd.OSDSubmission{}) {
			t.Fatal("a hint on an opcode without a data path was submitted", op.Code, err)
		}
	}
}
