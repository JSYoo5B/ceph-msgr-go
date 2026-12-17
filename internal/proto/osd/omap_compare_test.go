package osd

import (
	"bytes"
	"encoding/binary"
	"errors"
	"reflect"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// Source-derived literals follow the pinned Objecter.h omap_cmp builder and
// denc map/pair encoding. Fresh native encoder vectors are separate evidence.
func TestOmapCompareSourceLiteralEncodingAndCallerOwnership(t *testing.T) {
	assertions := []cephosd.OmapAssertion{{Key: "z", Value: []byte("Z"), Comparison: cephosd.OmapEqual}, {Key: "", Comparison: cephosd.OmapEqual}, {Key: "\x00", Value: []byte{0x80}, Comparison: cephosd.OmapLess}}
	original := append([]cephosd.OmapAssertion(nil), assertions...)
	r := oracleRequest()
	r.Operations = []Operation{{Code: ceph.OSDOpOmapCompare, Omap: cephosd.OmapInput{Assertions: assertions}}}
	m, err := EncodeRequest(r, oracleFeatures, 1024)
	if err != nil {
		t.Fatal(err)
	}
	if binary.LittleEndian.Uint32(m.Front[8:12]) != uint32(FlagRead|cephosd.FlagOnDisk|FlagReturnVec) {
		t.Fatal("OMAP comparison changed mode/completion flags")
	}
	if !bytes.Equal(m.Front[113:151], xattrLiteral(t, "1912 00000000 0000000000000000 2c00000000000000 000000000000000000000000 2c000000")) {
		t.Fatal("native-source OMAP comparison envelope differs")
	}
	want := xattrLiteral(t, "03000000 00000000 00000000 01000000 01000000 00 01000000 80 05000000 01000000 7a 01000000 5a 01000000")
	if !bytes.Equal(m.Data, want) || !reflect.DeepEqual(assertions, original) {
		t.Fatal("comparison input bytes/order changed or caller assertions sorted in place")
	}
	assertions[0].Value[0] = 'X'
	if !bytes.Equal(m.Data, want) {
		t.Fatal("encoded OMAP comparison retained caller memory")
	}
	r.Operations = []Operation{{Code: ceph.OSDOpOmapCompare}}
	if m, err = EncodeRequest(r, oracleFeatures, 1024); err != nil || !bytes.Equal(m.Data, xattrLiteral(t, "00000000")) {
		t.Fatal("empty existence-only assertion set was not transmitted", err)
	}
}

func TestOmapCompareAdmissionBoundsAndVariantIsolation(t *testing.T) {
	valid := cephosd.OmapAssertion{Key: "k", Value: []byte{1}, Comparison: cephosd.OmapGreater}
	for _, tc := range []struct {
		name string
		op   Operation
		want error
	}{
		{"output budget", Operation{Code: ceph.OSDOpOmapCompare, Omap: cephosd.OmapInput{Assertions: []cephosd.OmapAssertion{valid}, MaxOutputBytes: 1}}, ErrRequest},
		{"keys variant", Operation{Code: ceph.OSDOpOmapCompare, Omap: cephosd.OmapInput{Keys: []string{}}}, ErrRequest},
		{"entries variant", Operation{Code: ceph.OSDOpOmapCompare, Omap: cephosd.OmapInput{Entries: []cephosd.OmapEntry{}}}, ErrRequest},
		{"header variant", Operation{Code: ceph.OSDOpOmapCompare, Omap: cephosd.OmapInput{Header: []byte{}}}, ErrRequest},
		{"cursor variant", Operation{Code: ceph.OSDOpOmapCompare, Omap: cephosd.OmapInput{StartAfter: "a"}}, ErrRequest},
		{"caller data", Operation{Code: ceph.OSDOpOmapCompare, Data: []byte{1}}, ErrRequest},
		{"caller extent", Operation{Code: ceph.OSDOpOmapCompare, Length: 16}, ErrRequest},
		{"assertions on page", Operation{Code: ceph.OSDOpOmapGetKeys, Omap: cephosd.OmapInput{Assertions: []cephosd.OmapAssertion{}, MaxOutputBytes: 8}}, ErrRequest},
		{"assertions on set", Operation{Code: ceph.OSDOpOmapSetValues, Omap: cephosd.OmapInput{Assertions: []cephosd.OmapAssertion{}}}, ErrRequest},
		{"duplicate keys", Operation{Code: ceph.OSDOpOmapCompare, Omap: cephosd.OmapInput{Assertions: []cephosd.OmapAssertion{valid, {Key: "k", Comparison: cephosd.OmapEqual}}}}, ErrRequest},
		{"exclusive flag", Operation{Code: ceph.OSDOpOmapCompare, Flags: OpExclusive}, cephosd.ErrOperation},
		{"large value", Operation{Code: ceph.OSDOpOmapCompare, Omap: cephosd.OmapInput{Assertions: []cephosd.OmapAssertion{{Key: "k", Value: make([]byte, 1024), Comparison: cephosd.OmapEqual}}}}, wire.ErrLimit},
		{"large count", Operation{Code: ceph.OSDOpOmapCompare, Omap: cephosd.OmapInput{Assertions: func() []cephosd.OmapAssertion {
			// Unique valid assertions, so only the encoded size is invalid.
			assertions := make([]cephosd.OmapAssertion, 90)
			for i := range assertions {
				assertions[i] = cephosd.OmapAssertion{Key: string([]byte{byte(i)}), Comparison: cephosd.OmapEqual}
			}
			return assertions
		}()}}, wire.ErrLimit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := oracleRequest()
			r.Operations = []Operation{tc.op}
			if _, err := EncodeRequest(r, oracleFeatures, 1024); !errors.Is(err, tc.want) {
				t.Fatal("invalid OMAP comparison admitted", err)
			}
		})
	}
	// NE/GTE/LTE exist for xattr but reach EINVAL in the OMAP handler.
	for _, id := range []cephosd.OmapComparison{0, 2, 4, 6, 7, -1, 1 << 30} {
		op := Operation{Code: ceph.OSDOpOmapCompare, Omap: cephosd.OmapInput{Assertions: []cephosd.OmapAssertion{valid, {Key: "z", Comparison: id}}}}
		if _, _, err := ValidateOperations([]Operation{op}, 1024); !errors.Is(err, cephosd.ErrOperation) {
			t.Fatal("unsupported OMAP comparison identifier admitted", id, err)
		}
	}
	for _, id := range []cephosd.OmapComparison{cephosd.OmapEqual, cephosd.OmapGreater, cephosd.OmapLess} {
		op := Operation{Code: ceph.OSDOpOmapCompare, Flags: OpFailOK, Omap: cephosd.OmapInput{Assertions: []cephosd.OmapAssertion{{Key: "", Comparison: id}}}}
		if flags, _, err := ValidateOperations([]Operation{op}, 1024); err != nil || flags != FlagRead {
			t.Fatal("supported OMAP comparison rejected or changed mode", id, err)
		}
	}
}

func TestOmapCompareOrderingAgainstStagedWrites(t *testing.T) {
	compare := Operation{Code: ceph.OSDOpOmapCompare, Omap: cephosd.OmapInput{Assertions: []cephosd.OmapAssertion{{Key: "k", Comparison: cephosd.OmapEqual}}}}
	set := Operation{Code: ceph.OSDOpOmapSetValues, Omap: cephosd.OmapInput{Entries: []cephosd.OmapEntry{{Key: "k"}}}}
	clear := Operation{Code: ceph.OSDOpOmapClear, Flags: OpFailOK}
	for _, ops := range [][]Operation{{set, compare}, {clear, compare}, {{Code: ceph.OSDOpDelete}, compare}, {set, {Code: ceph.OSDOpStat}, compare}} {
		if _, _, err := ValidateOperations(ops, 1024); !errors.Is(err, cephosd.ErrOperation) {
			t.Fatal("OMAP comparison after a staged OMAP write/DELETE admitted", err)
		}
	}
	for _, ops := range [][]Operation{{compare, set}, {compare, clear}, {compare, {Code: ceph.OSDOpDelete}}, {compare, {Code: ceph.OSDOpWrite, Length: 1, Data: []byte{1}}}} {
		if flags, _, err := ValidateOperations(ops, 1024); err != nil || flags != FlagRead|FlagWrite {
			t.Fatal("compare-before-write guard rejected", err)
		}
	}
}

func TestOmapCompareReplyValidation(t *testing.T) {
	op := Operation{Code: ceph.OSDOpOmapCompare, Omap: cephosd.OmapInput{Assertions: []cephosd.OmapAssertion{{Key: "k", Value: []byte{1}, Comparison: cephosd.OmapLess}}}}
	valid := syntheticOmapReply(t, op, nil)
	if valid.Length != 18 {
		t.Fatal("comparison input length differs from encoded map", valid.Length)
	}
	if err := validateOmapReply(op, valid, outputPolicy{success: true}); err != nil {
		t.Fatal("successful comparison rejected", err)
	}
	for _, code := range []int32{-125, -2, -22} {
		failed := valid
		failed.Result = code
		if err := validateOmapReply(op, failed, outputPolicy{success: false}); err != nil {
			t.Fatal("known comparison result rejected", code, err)
		}
	}
	for _, edit := range []func(*OperationResult){
		func(r *OperationResult) { r.PayloadLength, r.Data = 1, []byte{1} },
		func(r *OperationResult) { r.Length = 0 },
		func(r *OperationResult) { r.Offset = 1 },
		func(r *OperationResult) { r.Code = ceph.OSDOpOmapGetValuesByKeys },
	} {
		result := valid
		edit(&result)
		if err := validateOmapReply(op, result, outputPolicy{success: true}); err == nil {
			t.Fatal("contradictory comparison reply accepted")
		}
	}
}
