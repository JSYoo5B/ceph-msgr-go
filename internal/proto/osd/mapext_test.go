package osd

import (
	"bytes"
	"errors"
	"math"
	"reflect"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func mapExtBytes(extents ...cephosd.Extent) []byte {
	e := wire.Encoder{}
	e.U32(uint32(len(extents)))
	for _, x := range extents {
		e.U64(x.Offset)
		e.U64(x.Length)
	}
	return e.Data
}

func TestMapExtBoundsAndIsolation(t *testing.T) {
	op := Operation{Code: ceph.OSDOpMapExt, Offset: 3, Length: 97, MapExt: MapExtInput{MaxOutputBytes: 128}}
	if flags, n, err := ValidateOperations([]Operation{op}, 1024); err != nil || flags != FlagRead || n != 0 {
		t.Fatal(flags, n, err)
	}
	for _, change := range []func(*Operation){
		func(o *Operation) { o.Length = 0 }, func(o *Operation) { o.Offset = math.MaxUint64 },
		func(o *Operation) { o.MapExt.MaxOutputBytes = 3 }, func(o *Operation) { o.MapExt.MaxOutputBytes = 1025 },
		func(o *Operation) { o.Data = []byte{1} }, func(o *Operation) { o.Xattr.Name = "x" },
		func(o *Operation) { o.AllocHint.ExpectedWriteSize = 1 }, func(o *Operation) { o.Omap.Keys = []string{"x"} },
		func(o *Operation) { o.Class.Class = "x" }, func(o *Operation) { o.Snap = 1 },
		func(o *Operation) { o.ListSnaps.MaxOutputBytes = 10 }, func(o *Operation) { o.ListWatchers.MaxOutputBytes = 10 },
		func(o *Operation) { o.Flags = OpFailOK },
	} {
		bad := op
		change(&bad)
		want := ErrRequest
		if bad.Flags != 0 {
			want = cephosd.ErrOperation
		}
		if _, _, err := ValidateOperations([]Operation{bad}, 1024); !errors.Is(err, want) {
			t.Fatal("accepted invalid MAPEXT", bad, err)
		}
	}
	if _, _, err := ValidateOperations([]Operation{op, {Code: ceph.OSDOpStat}}, 1024); !errors.Is(err, cephosd.ErrOperation) {
		t.Fatal("compound accepted", err)
	}
	if _, _, err := ValidateOperations([]Operation{{Code: ceph.OSDOpStat, MapExt: op.MapExt}}, 1024); !errors.Is(err, ErrRequest) {
		t.Fatal("inactive budget accepted", err)
	}
	r := watchersNativeRequest()
	r.Operations = []Operation{op}
	if _, err := EncodeRequest(r, oracleFeatures, 350); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("aggregate reply budget escaped", err)
	}
	r.ReadSnap = 1
	if _, err := EncodeRequest(r, oracleFeatures, 1024); err != nil {
		t.Fatal("snapshot read refused", err)
	}
	if _, err := EncodeRequest(r, oracleFeatures, 350); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("snapshot aggregate reply budget escaped", err)
	}
}

func TestMapExtMalformedWireAndReplyBounds(t *testing.T) {
	valid := mapExtBytes(cephosd.Extent{Offset: 3, Length: 5}, cephosd.Extent{Offset: 20, Length: 8})
	got, err := DecodeMapExt(valid)
	if err != nil || !reflect.DeepEqual(got, []cephosd.Extent{{Offset: 3, Length: 5}, {Offset: 20, Length: 8}}) {
		t.Fatal(got, err)
	}
	malformed := [][]byte{nil, {0, 0, 0}, append(bytes.Clone(valid), 0), mapExtBytes(cephosd.Extent{Offset: 3, Length: 0}), mapExtBytes(cephosd.Extent{Offset: math.MaxUint64, Length: 1}), mapExtBytes(cephosd.Extent{Offset: 3, Length: 5}, cephosd.Extent{Offset: 3, Length: 1}), mapExtBytes(cephosd.Extent{Offset: 20, Length: 8}, cephosd.Extent{Offset: 3, Length: 5}), mapExtBytes(cephosd.Extent{Offset: 3, Length: 5}, cephosd.Extent{Offset: 7, Length: 1})}
	for cut := 4; cut < len(valid); cut++ {
		malformed = append(malformed, valid[:cut])
	}
	for _, data := range malformed {
		if _, err := DecodeMapExt(data); err == nil {
			t.Fatalf("accepted malformed map %x", data)
		}
	}
	requested := Operation{Code: ceph.OSDOpMapExt, Offset: 3, Length: 97, MapExt: MapExtInput{MaxOutputBytes: 128}}
	reply := OperationResult{Code: ceph.OSDOpMapExt, Offset: 3, Length: 97, PayloadLength: uint32(len(valid)), Data: valid}
	if err := validateMapExtReply(requested, reply, outputPolicy{success: true}); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*OperationResult){
		func(r *OperationResult) { r.Offset++ }, func(r *OperationResult) { r.Length-- },
		func(r *OperationResult) { r.TruncateSize = 1 }, func(r *OperationResult) { r.PayloadLength-- },
		func(r *OperationResult) {
			r.Data = mapExtBytes(cephosd.Extent{Offset: 2, Length: 1})
			r.PayloadLength = 20
		},
		func(r *OperationResult) {
			r.Data = mapExtBytes(cephosd.Extent{Offset: 99, Length: 2})
			r.PayloadLength = 20
		},
		func(r *OperationResult) {
			r.Data = mapExtBytes(cephosd.Extent{Offset: 100, Length: 1})
			r.PayloadLength = 20
		},
	} {
		bad := reply
		change(&bad)
		if err := validateMapExtReply(requested, bad, outputPolicy{success: true}); err == nil {
			t.Fatal("accepted invalid reply", bad)
		}
	}
	small := requested
	small.MapExt.MaxOutputBytes = 4
	if err := validateMapExtReply(small, reply, outputPolicy{success: true}); err == nil {
		t.Fatal("output budget ignored")
	}
	if err := validateMapExtReply(requested, reply, outputPolicy{success: false}); err == nil {
		t.Fatal("failed reply output accepted")
	}
	empty := reply
	empty.PayloadLength = 0
	empty.Data = nil
	if err := validateMapExtReply(requested, empty, outputPolicy{success: false}); err != nil {
		t.Fatal(err)
	}
	if err := validateMapExtReply(requested, empty, outputPolicy{success: true}); err == nil {
		t.Fatal("successful missing map accepted")
	}
}

func mapExtNativeRequest() Request {
	return Request{ClientInc: 1, MapEpoch: 11, Hash: 0x11223344, Object: "mapext-codec", Locator: cephosd.Locator{Pool: 7, Key: "route-key", Namespace: "tenant", Hash: -1}, Operations: []Operation{{Code: ceph.OSDOpMapExt, Offset: 3, Length: 97, MapExt: MapExtInput{MaxOutputBytes: 512}}}}
}

func TestMapExtRequestMatchesFreshNativeEncoder(t *testing.T) {
	r := mapExtNativeRequest()
	got, err := EncodeRequest(r, oracleFeatures, wire.DefaultLimit)
	if err != nil {
		t.Fatal(err)
	}
	got.Sequence, got.Transaction, got.AckSequence = 1, 77, 3
	native := nativeV6Message(t, "mapext-native-request-v6-map")
	if !bytes.Equal(got.Front, native.Front) || !bytes.Equal(got.Data, native.Data) || !bytes.Equal(got.Segments()[0], native.Segments()[0]) {
		t.Fatal("native MAPEXT request/header differs")
	}
	r.Operations[0].MapExt.MaxOutputBytes = 1024
	changed, err := EncodeRequest(r, oracleFeatures, wire.DefaultLimit)
	if err != nil || !bytes.Equal(changed.Front, native.Front) {
		t.Fatal("local budget altered wire", err)
	}
}

func TestDecodeFreshNativeMapExtReplies(t *testing.T) {
	for _, tc := range []struct {
		name    string
		code    int32
		extents []cephosd.Extent
	}{{"populated", 0, []cephosd.Extent{{Offset: 3, Length: 5}, {Offset: 20, Length: 8}}}, {"empty", 0, []cephosd.Extent{}}, {"enoent", -2, nil}, {"eacces", -13, nil}} {
		t.Run(tc.name, func(t *testing.T) {
			m := nativeV6Message(t, "mapext-native-reply-v6-"+tc.name)
			r, err := DecodeReply(m, wire.DefaultLimit)
			if err != nil {
				t.Fatal(err)
			}
			if r.Result != tc.code || r.Object != "mapext-codec" || r.PG != (PG{Pool: 7, Seed: 0x11223344}) || r.MapEpoch != 11 || r.UserVersion != 19 {
				t.Fatal("native metadata lost", r)
			}
			if err := validateMapExtReply(mapExtNativeRequest().Operations[0], r.Operations[0], outputPolicy{success: tc.code == 0}); err != nil {
				t.Fatal(err)
			}
			if tc.code == 0 {
				extents, err := DecodeMapExt(r.RawData)
				if err != nil || !reflect.DeepEqual(extents, tc.extents) {
					t.Fatal(extents, err)
				}
			}
		})
	}
}
