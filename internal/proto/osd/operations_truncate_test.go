package osd

import (
	"errors"
	"math"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

func TestTruncateFieldAdmission(t *testing.T) {
	for _, tc := range []struct {
		op Operation
		ok bool
	}{
		{Operation{Code: ceph.OSDOpRead, Length: 4, TruncateSize: 2, TruncateSequence: 3}, true},
		{Operation{Code: ceph.OSDOpWrite, Offset: 1, Length: 1, Data: []byte{1}, TruncateSize: 9, TruncateSequence: 1}, true},
		{Operation{Code: ceph.OSDOpTruncate, Offset: 9, TruncateSize: 9, TruncateSequence: 2}, true},
		{Operation{Code: ceph.OSDOpTruncate, Offset: 8, TruncateSize: 9, TruncateSequence: 2}, false},
		{Operation{Code: ceph.OSDOpRead, Length: 4, TruncateSize: 2}, false},
		{Operation{Code: ceph.OSDOpWrite, Length: 1, Data: []byte{1}, TruncateSize: math.MaxUint64, TruncateSequence: 1}, false},
		{Operation{Code: ceph.OSDOpZero, Length: 1, TruncateSize: 1, TruncateSequence: 1}, false},
		{Operation{Code: ceph.OSDOpWriteFull, Length: 1, Data: []byte{1}, TruncateSize: 1, TruncateSequence: 1}, false},
		{Operation{Code: ceph.OSDOpStat, TruncateSequence: 1}, false},
	} {
		_, _, err := ValidateOperations([]Operation{tc.op}, 1024)
		if tc.ok != (err == nil) || !tc.ok && !errors.Is(err, ErrRequest) {
			t.Fatalf("op %#x size %d seq %d: %v", tc.op.Code, tc.op.TruncateSize, tc.op.TruncateSequence, err)
		}
	}
}
