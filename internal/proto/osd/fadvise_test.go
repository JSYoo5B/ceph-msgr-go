package osd

import (
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestFadviseFlagsOnlyOnDataPaths(t *testing.T) {
	data := []byte("abc")
	for _, op := range []Operation{
		{Code: ceph.OSDOpRead, Length: 3, Flags: OpFadviseSequential | OpFadviseWillNeed},
		{Code: ceph.OSDOpWrite, Length: 3, Data: data, Flags: OpFadviseDontNeed | OpFadviseNoCache},
		{Code: ceph.OSDOpWriteFull, Length: 3, Data: data, Flags: OpFadviseNoCache},
		{Code: ceph.OSDOpAppend, Length: 3, Data: data, Flags: OpFadviseRandom},
		{Code: ceph.OSDOpCompareExtent, Length: 3, Data: data, Flags: OpFadviseWillNeed},
	} {
		if _, _, err := ValidateOperations([]Operation{op}, wire.DefaultLimit); err != nil {
			t.Fatalf("%#x with hints %#x refused: %v", op.Code, op.Flags, err)
		}
	}
	for _, op := range []Operation{
		{Code: ceph.OSDOpStat, Flags: OpFadviseNoCache},
		{Code: ceph.OSDOpCreate, Flags: OpFadviseDontNeed},
		{Code: ceph.OSDOpDelete, Flags: OpFadviseRandom},
		{Code: ceph.OSDOpRead, Length: 3, Flags: 0x80},
	} {
		if _, _, err := ValidateOperations([]Operation{op}, wire.DefaultLimit); !errors.Is(err, cephosd.ErrOperation) {
			t.Fatalf("%#x with flags %#x admitted: %v", op.Code, op.Flags, err)
		}
	}
}
