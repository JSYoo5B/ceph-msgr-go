package osd

import (
	"bytes"
	"encoding/binary"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"math"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestMutationVectorWireAndOwnership(t *testing.T) {
	r := oracleRequest()
	r.MTimeSeconds, r.MTimeNanoseconds = 1700000001, 123456789
	r.Operations = []Operation{{Code: ceph.OSDOpAssertVersion, Version: 19}, {Code: ceph.OSDOpCompareExtent, Offset: 2, Length: 2, Data: []byte{0, 255}}, {Code: ceph.OSDOpWriteFull, Length: 3, Data: []byte{128, 0, 10}}, {Code: ceph.OSDOpAppend, Length: 1, Data: []byte{254}}}
	m, err := EncodeRequest(r, oracleFeatures, wire.DefaultLimit)
	if err != nil {
		t.Fatal(err)
	}
	// The independently specified fixed v6 prefix is unchanged from the native
	// stat/read fixture except for mode bits and explicit utime_t. Check packed
	// op union slots and data segmentation independently, without decoding with
	// our request encoder's matching implementation.
	if binary.LittleEndian.Uint32(m.Front[8:12]) != uint32(FlagRead|FlagWrite|cephosd.FlagOnDisk|FlagReturnVec) || binary.LittleEndian.Uint32(m.Front[12:16]) != r.MTimeSeconds || binary.LittleEndian.Uint32(m.Front[16:20]) != r.MTimeNanoseconds {
		t.Fatal("request modes or utime_t")
	}
	const start = 113 // native request-v6 front: locator + pg_t + object + count.
	if binary.LittleEndian.Uint16(m.Front[start-2:start]) != 4 {
		t.Fatal("op count")
	}
	if binary.LittleEndian.Uint16(m.Front[start:start+2]) != 0x1208 || binary.LittleEndian.Uint64(m.Front[start+6:start+14]) != 0 || binary.LittleEndian.Uint64(m.Front[start+14:start+22]) != 19 {
		t.Fatal("assert version must use second union uint64")
	}
	for i, length := range []uint32{0, 2, 3, 1} {
		if binary.LittleEndian.Uint32(m.Front[start+38*i+34:start+38*i+38]) != length {
			t.Fatal("packed per-op payload length", i)
		}
	}
	if !bytes.Equal(m.Data, []byte{0, 255, 128, 0, 10, 254}) {
		t.Fatal("ordered input segmentation")
	}
	r.Operations[1].Data[0] = 99
	if m.Data[0] != 0 {
		t.Fatal("request borrowed caller input")
	}
}

func TestMutationInputBoundsAndUnsupportedFields(t *testing.T) {
	write := Operation{Code: ceph.OSDOpWrite, Length: 1, Data: []byte{1}}
	version := Operation{Code: ceph.OSDOpAssertVersion, Version: 1}
	offset := func(o *Operation) { o.Offset = 1 }
	length := func(o *Operation) { o.Length = 1 }
	data := func(o *Operation) { o.Data = []byte{1} }
	for _, tc := range []struct {
		name string
		base Operation
		edit func(*Operation)
		want error
	}{
		{"write length", write, func(o *Operation) { o.Length++ }, ErrRequest},
		{"write overflow", write, func(o *Operation) { o.Offset = math.MaxUint64 }, ErrRequest},
		{"write full offset", Operation{Code: ceph.OSDOpWriteFull}, offset, ErrRequest},
		{"append offset", Operation{Code: ceph.OSDOpAppend}, offset, ErrRequest},
		{"truncate length", Operation{Code: ceph.OSDOpTruncate}, length, ErrRequest},
		{"zero data", Operation{Code: ceph.OSDOpZero}, data, ErrRequest},
		{"create offset", Operation{Code: ceph.OSDOpCreate}, offset, ErrRequest},
		{"delete data", Operation{Code: ceph.OSDOpDelete}, data, ErrRequest},
		{"assert zero", version, func(o *Operation) { o.Version = 0 }, ErrRequest},
		{"assert length", version, length, ErrRequest},
		{"compare data", Operation{Code: ceph.OSDOpCompareExtent, Length: 1, Data: []byte{1}}, func(o *Operation) { o.Data = nil }, ErrRequest},
		{"write version", write, func(o *Operation) { o.Version = 1 }, ErrRequest},
		{"exclusive write", write, func(o *Operation) { o.Flags = OpExclusive }, cephosd.ErrOperation},
		{"create flags", Operation{Code: ceph.OSDOpCreate}, func(o *Operation) { o.Flags = OpFadviseRandom }, cephosd.ErrOperation},
		{"empty xattr name", Operation{Code: ceph.OSDOpSetXattr, Xattr: XattrInput{Name: "k"}}, func(o *Operation) { o.Xattr.Name = "" }, ErrRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := oracleRequest()
			r.Operations = []Operation{tc.base}
			if _, err := EncodeRequest(r, oracleFeatures, 1024); err != nil {
				t.Fatal(err)
			}
			tc.edit(&r.Operations[0])
			if _, err := EncodeRequest(r, oracleFeatures, 1024); !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
	r := oracleRequest()
	r.Operations = []Operation{{Code: ceph.OSDOpRead, Length: math.MaxUint64}}
	if _, err := EncodeRequest(r, oracleFeatures, 1024); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("read reply budget overflow", err)
	}
	r.Operations = []Operation{{Code: ceph.OSDOpWriteFull, Length: 500, Data: make([]byte, 500)}, {Code: ceph.OSDOpAppend, Length: 500, Data: make([]byte, 500)}}
	if _, err := EncodeRequest(r, oracleFeatures, 1024); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("front plus aggregate data exceeded limit", err)
	}
	r.Operations = []Operation{{Code: ceph.OSDOpWriteFull}}
	r.MTimeNanoseconds = 1e9
	if _, err := EncodeRequest(r, oracleFeatures, 1024); !errors.Is(err, ErrRequest) {
		t.Fatal("invalid nanosecond field", err)
	}
	r = oracleRequest()
	r.MTimeSeconds = 1
	if _, err := EncodeRequest(r, oracleFeatures, 1024); !errors.Is(err, ErrRequest) {
		t.Fatal("read-only mtime would be ignored", err)
	}
}

func TestRejectFullReadAfterStagedWrite(t *testing.T) {
	for _, code := range []uint16{ceph.OSDOpWrite, ceph.OSDOpWriteFull, ceph.OSDOpAppend} {
		r := oracleRequest()
		r.Operations = []Operation{{Code: code, Length: 3, Data: []byte{99, 0, 254}}, {Code: ceph.OSDOpRead, Length: 20}}
		if _, err := EncodeRequest(r, oracleFeatures, wire.DefaultLimit); !errors.Is(err, cephosd.ErrOperation) {
			t.Fatal("unsafe native staged digest combination was sent", code, err)
		}
		r.Operations[1].Offset, r.Operations[1].Length = 1, 2
		if _, err := EncodeRequest(r, oracleFeatures, wire.DefaultLimit); err != nil {
			t.Fatal("partial read after staged replacement", code, err)
		}
		r.Operations = []Operation{{Code: ceph.OSDOpRead, Length: 20}, {Code: code, Length: 3, Data: []byte{99, 0, 254}}}
		if _, err := EncodeRequest(r, oracleFeatures, wire.DefaultLimit); err != nil {
			t.Fatal("read before replacement is safe", code, err)
		}
	}
	r := oracleRequest()
	r.Operations = []Operation{
		{Code: ceph.OSDOpWriteFull, Length: 3, Data: []byte{99, 0, 254}},
		{Code: ceph.OSDOpWriteFull, Flags: OpFailOK, Length: 10, Data: make([]byte, 10)},
		{Code: ceph.OSDOpRead, Length: 3},
	}
	if _, err := EncodeRequest(r, oracleFeatures, wire.DefaultLimit); !errors.Is(err, cephosd.ErrOperation) {
		t.Fatal("later FAILOK write erased an earlier dangerous digest boundary", err)
	}
}
