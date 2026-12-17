package osd

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// The native wrapper built the same logical inputs with MOSDOp's snapshot
// setters and the pinned rollback/list_snaps builders, which add no per-op
// flag (see TestSnapshotRequestsMatchFreshNativeEncoder).
func snapNativeRequest(ops ...Operation) Request {
	return Request{ClientInc: 1, MapEpoch: 11, Hash: 0x11223344, Object: "snap-codec",
		Locator: cephosd.Locator{Pool: 7, Key: "route-key", Namespace: "tenant", Hash: -1}, Operations: ops}
}

func snapNativeWrite(r Request) Request {
	r.MTimeSeconds, r.MTimeNanoseconds = 1739999999, 5
	r.SnapSeq, r.Snaps = 7, []uint64{7, 4, 2}
	return r
}

var (
	snapNativeRead     = []Operation{{Code: ceph.OSDOpRead, Length: 4}, {Code: ceph.OSDOpStat}}
	snapNativeFull     = Operation{Code: ceph.OSDOpWriteFull, Length: 2, Data: []byte("v2")}
	snapNativeRollback = Operation{Code: ceph.OSDOpRollback, Snap: 4}
	snapNativeList     = Operation{Code: ceph.OSDOpListSnaps, ListSnaps: ListSnapsInput{MaxOutputBytes: 512}}
)

// TestSnapshotRequestsMatchFreshNativeEncoder compares the four requests of the
// eight snap-native-* vectors (regenerate with `encode-osd-snap`, see
// runNativeEncoder in integration/fixture; provenance in
// testdata/snap-native-provenance.json): READ/STAT at clone snap 4, an ORDERSNAP
// WRITEFULL and a ROLLBACK to snap 4 with context 7/[7,4,2], and LIST_SNAPS at
// SNAPDIR. Fresh native encoders built them through the public Objecter builders
// and request setters in the order Objecter::_prepare_osd_op uses
// (ceph/ceph/blob/v20.2.4/src/osdc/Objecter.cc 3394-3396); separate native
// decoders checked them. Headers use offline sequence/ACK inputs, not a live
// session.
func TestSnapshotRequestsMatchFreshNativeEncoder(t *testing.T) {
	read := snapNativeRequest(snapNativeRead...)
	read.ReadSnap = 4
	ordered := snapNativeWrite(snapNativeRequest(snapNativeFull))
	ordered.OrderSnap = true
	for _, tc := range []struct {
		name  string
		r     Request
		front int
		data  string
		flags uint64
	}{
		{"snap-native-request-v6-read", read, 249, "", FlagRead},
		{"snap-native-request-v6-write", ordered, 235, "v2", FlagWrite | FlagOrderSnap},
		{"snap-native-request-v6-rollback", snapNativeWrite(snapNativeRequest(snapNativeRollback)), 235, "", FlagWrite},
		{"snap-native-request-v6-list", snapNativeRequest(snapNativeList), 211, "", FlagRead},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, err := EncodeRequest(tc.r, oracleFeatures, wire.DefaultLimit)
			if err != nil {
				t.Fatal(err)
			}
			m.Sequence, m.Transaction, m.AckSequence = 1, 77, 3
			native := xattrNativeMessage(t, tc.name)
			if native.Type != ceph.OSDOpMessage || native.CompatVersion != 3 || len(native.Front) != tc.front || string(native.Data) != tc.data ||
				!bytes.Equal(m.Front, native.Front) || !bytes.Equal(m.Data, native.Data) || !bytes.Equal(m.Segments()[0], native.Segments()[0]) {
				t.Fatalf("Go snapshot request differs from fresh native encoding\nGo     front %x\nnative front %x", m.Front, native.Front)
			}
			if flags := uint64(binary.LittleEndian.Uint32(native.Front[8:12])); flags != tc.flags|cephosd.FlagOnDisk|FlagReturnVec {
				t.Fatalf("native snapshot request flags changed: %#x", flags)
			}
		})
	}
	// The pinned rollback builder: code 0x220e, no flag, le64 snapid 4 at
	// union offset 0, 20 zero union bytes and payload_len 0.
	native := xattrNativeMessage(t, "snap-native-request-v6-rollback")
	if !bytes.Contains(native.Front, xattrLiteral(t, "0e22 00000000 0400000000000000 0000000000000000 0000000000000000 00000000 00000000")) {
		t.Fatalf("native ROLLBACK op differs from the pinned snap union: %x", native.Front)
	}
	// The SnapContext follows hobj.snap: NOSNAP, seq 7 and [7, 4, 2].
	if !bytes.Contains(native.Front, xattrLiteral(t, "feffffffffffffff 0700000000000000 03000000 0700000000000000 0400000000000000 0200000000000000")) {
		t.Fatalf("native SnapContext layout changed: %x", native.Front)
	}
}

// TestDecodeFreshNativeSnapshotReplies decodes the four constructed snap-native
// replies. Their shapes follow ceph/ceph/blob/v20.2.4/src/osd/PrimaryLogPG.cc:
// the listing is obj_list_snap_response_t (src/osd/osd_types.h) with the head
// last, completed by complete_read_ctx (ACK|ONDISK, versions 0'0 and the head
// user version); ROLLBACK commits through the on-commit ACK|ONDISK callback;
// EOLDSNAPC (-85, rados.h, not a host errno) repeats OSDService::reply_op_error
// (src/osd/OSD.cc), keeping only the request's ONDISK bit, zero versions and the
// unexecuted op echo; the clone READ/STAT reply is complete_read_ctx output.
// They claim no live snapshot creation, clone layout, rollback or EOLDSNAPC
// detection.
func TestDecodeFreshNativeSnapshotReplies(t *testing.T) {
	read := FlagRead | cephosd.FlagAck | cephosd.FlagOnDisk | FlagReturnVec
	for _, tc := range []struct {
		name    string
		ops     []Operation
		code    int32
		flags   uint64
		legacy  Version
		replay  Version
		user    uint64
		payload []uint32
	}{
		{"snap-native-reply-v6-list", []Operation{snapNativeList}, 0, read, Version{Version: 20}, Version{}, 20, []uint32{180}},
		{"snap-native-reply-v6-rollback", []Operation{snapNativeRollback}, 0, FlagWrite | cephosd.FlagAck | cephosd.FlagOnDisk | FlagReturnVec, Version{Epoch: 11, Version: 21}, Version{Epoch: 11, Version: 21}, 21, []uint32{0}},
		// reply_op_error copies only the request's ACK/ONDISK bits; the
		// ORDERSNAP request flag is echoed and no version is reported.
		{"snap-native-reply-v6-eoldsnapc", []Operation{snapNativeFull}, cephosd.OldSnapContext, FlagWrite | FlagOrderSnap | cephosd.FlagOnDisk | FlagReturnVec, Version{}, Version{}, 0, []uint32{0}},
		{"snap-native-reply-v6-read", snapNativeRead, 0, read, Version{Version: 3}, Version{}, 3, []uint32{4, 16}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := xattrNativeMessage(t, tc.name)
			r, err := DecodeReply(m, wire.DefaultLimit)
			if err != nil {
				t.Fatal(err)
			}
			if r.Object != "snap-codec" || r.PG != (PG{Pool: 7, Seed: 0x11223344}) || r.Result != tc.code || r.Flags != tc.flags || r.MapEpoch != 11 ||
				r.LegacyVersion != tc.legacy || r.ReplayVersion != tc.replay || r.UserVersion != tc.user || len(r.Operations) != len(tc.ops) {
				t.Fatalf("native snapshot reply identity, flags or versions changed: %+v", r)
			}
			for i, op := range r.Operations {
				if op.Code != tc.ops[i].Code || op.Flags != 0 || op.Result != 0 || op.PayloadLength != tc.payload[i] {
					t.Fatal("native snapshot per-op metadata changed", op)
				}
			}
			switch tc.ops[0].Code {
			case ceph.OSDOpRollback:
				if r.Operations[0].Snap != 4 || validateRollbackReply(snapNativeRollback, r.Operations[0]) != nil {
					t.Fatal("native ROLLBACK echo rejected", r.Operations[0])
				}
				if validateRollbackReply(Operation{Code: ceph.OSDOpRollback, Snap: 3}, r.Operations[0]) == nil {
					t.Fatal("native ROLLBACK echo accepted for another snap id")
				}
			case ceph.OSDOpListSnaps:
				if err := validateListSnapsReply(snapNativeList, r.Operations[0], outputPolicy{success: true}); err != nil {
					t.Fatal("native listing rejected", err)
				}
				list, err := DecodeSnapList(r.Operations[0].Data)
				want := []Clone{{ID: 2, Snaps: []uint64{2}, Overlap: []cephosd.Extent{{Offset: 0, Length: 3}}, Size: 3},
					{ID: 7, Snaps: []uint64{4, 7}, Overlap: []cephosd.Extent{{Offset: 0, Length: 2}, {Offset: 4, Length: 4}}, Size: 9},
					{ID: cephosd.NoSnap, Snaps: []uint64{}, Overlap: []cephosd.Extent{}, Size: 11}}
				if err != nil || list.Seq != 7 || len(list.Clones) != len(want) {
					t.Fatal("native listing decode differs", list, err)
				}
				for i, c := range list.Clones {
					if c.ID != want[i].ID || c.Size != want[i].Size || !equalSnaps(c.Snaps, want[i].Snaps) || len(c.Overlap) != len(want[i].Overlap) {
						t.Fatalf("native clone %d differs: %+v", i, c)
					}
					for j, o := range c.Overlap {
						if o != want[i].Overlap[j] {
							t.Fatalf("native clone %d overlap differs: %+v", i, c.Overlap)
						}
					}
				}
				small := snapNativeList
				small.ListSnaps.MaxOutputBytes = 179
				if validateListSnapsReply(small, r.Operations[0], outputPolicy{success: true}) == nil {
					t.Fatal("native listing accepted above the local budget")
				}
			case ceph.OSDOpRead:
				stat := r.Operations[1].Data
				if string(r.Operations[0].Data) != "v1v1" || r.Operations[0].Length != 4 || binary.LittleEndian.Uint64(stat) != 4 ||
					binary.LittleEndian.Uint32(stat[8:]) != 1739990000 || binary.LittleEndian.Uint32(stat[12:]) != 3 {
					t.Fatal("native read-at-snapshot outputs changed", r.Operations)
				}
			}
		})
	}
}
