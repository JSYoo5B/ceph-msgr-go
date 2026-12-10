package osd

import (
	"bytes"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// TestMutationRequestMatchesIndependentNativeDecoderInput compares the
// mutation-request-v6-all decoder fixture (see oracleBytes). Regenerate the
// mutation-* fixtures by running tools/osd_mutation_codec_oracle.py inside a
// disposable container of the pinned image (one MON, no MGR/OSD); it prints
// bounded JSON with the validated front/data bytes and the
// mutation-provenance.json content, and fails on another release or a changed
// native export. The all-operations vector and the replies (EEXIST -17,
// CMPEXT mismatch at byte 2 as -4095-2, ZERO normalized to TRUNCATE at 1)
// isolate wire decoding; they claim no execution, atomicity or durability.
func TestMutationRequestMatchesIndependentNativeDecoderInput(t *testing.T) {
	// Independent Python field definitions and the pinned native decoder,
	// not a native payload encoder or a self-generated Go roundtrip.
	r := oracleRequest()
	r.Object = "mutation-codec"
	r.MTimeSeconds, r.MTimeNanoseconds = 1700000000, 123456789
	r.Operations = []Operation{
		{Code: ceph.OSDOpCreate, Flags: OpExclusive},
		{Code: ceph.OSDOpWrite, Offset: 2, Length: 4, Data: []byte{0, 255, 65, 10}},
		{Code: ceph.OSDOpWriteFull, Length: 3, Data: []byte("new")},
		{Code: ceph.OSDOpAppend, Length: 2, Data: []byte{128, 33}},
		{Code: ceph.OSDOpTruncate, Offset: 7},
		{Code: ceph.OSDOpZero, Offset: 1, Length: 2},
		{Code: ceph.OSDOpAssertVersion, Version: 19},
		{Code: ceph.OSDOpCompareExtent, Flags: OpFailOK, Offset: 1, Length: 2, Data: []byte{0, 255}},
		{Code: ceph.OSDOpDelete},
	}
	m, err := EncodeRequest(r, oracleFeatures, wire.DefaultLimit)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(m.Front, oracleBytes(t, "mutation-request-v6-all.front")) || !bytes.Equal(m.Data, oracleBytes(t, "mutation-request-v6-all.data")) {
		t.Fatal("mutation unions/flags/data differ from independent bytes accepted by the pinned native decoder")
	}
}

func TestDecodeIndependentNativeMutationReplyInputs(t *testing.T) {
	for _, tc := range []struct {
		name string
		code int32
		ops  []uint16
	}{
		{"mutation-reply-v6-all-success", 0, []uint16{ceph.OSDOpCreate, ceph.OSDOpWrite, ceph.OSDOpWriteFull, ceph.OSDOpAppend, ceph.OSDOpTruncate, ceph.OSDOpZero, ceph.OSDOpAssertVersion, ceph.OSDOpCompareExtent, ceph.OSDOpDelete}},
		{"mutation-reply-v6-exclusive-eexist", -17, []uint16{ceph.OSDOpCreate}},
		{"mutation-reply-v6-cmpext-mismatch", -4097, []uint16{ceph.OSDOpCompareExtent}},
		{"mutation-reply-v6-zero-as-truncate", 0, []uint16{ceph.OSDOpTruncate}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := message.Message{Type: ceph.OSDOpReplyMessage, Version: 6, CompatVersion: 2,
				Front: oracleBytes(t, tc.name+".front"), Data: oracleBytes(t, tc.name+".data")}
			r, err := DecodeReply(m, wire.DefaultLimit)
			if err != nil {
				t.Fatal(err)
			}
			if r.Result != tc.code || r.Object != "mutation-codec" || r.PG != (PG{Pool: 7, Seed: 0x11223344}) || !r.OnDisk() || r.MapEpoch != 11 || r.RetryAttempt != 0 || r.UserVersion != 19 || len(r.Operations) != len(tc.ops) || !bytes.Equal(r.RawFront, m.Front) {
				t.Fatal("mutation reply lost completion/identity/vector metadata", r)
			}
			for i, code := range tc.ops {
				if r.Operations[i].Code != code || r.Operations[i].Result != tc.code || len(r.Operations[i].Data) != 0 || r.Operations[i].PayloadLength != 0 {
					t.Fatal("per-op error or output boundary", r.Operations[i])
				}
			}
			if len(tc.ops) == 9 && (r.Operations[6].Length != 19 || r.Operations[7].Flags != OpFailOK) {
				t.Fatal("version/FAILOK union metadata")
			}
		})
	}
}
