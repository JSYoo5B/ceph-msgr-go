package osd

import (
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestCopyFromCompoundAdmission(t *testing.T) {
	setx := Operation{Code: ceph.OSDOpSetXattr, Xattr: XattrInput{Name: "k"}, Data: []byte("v")}
	rmx := Operation{Code: ceph.OSDOpRemoveXattr, Xattr: XattrInput{Name: "old"}}
	type shape struct {
		name  string
		ops   []Operation
		allow bool
	}
	var shapes []shape
	for _, code := range []uint16{ceph.OSDOpCopyFrom, ceph.OSDOpCopyFrom2} {
		copyOp := Operation{Code: code, CopyFrom: CopyFromInput{Object: "src", Locator: cephosd.Locator{Pool: 1, Hash: -1}}}
		for _, test := range []shape{
			{"copy then xattrs", []Operation{copyOp, setx, rmx}, true},
			{"xattr prefix", []Operation{setx, copyOp}, false},
			{"read suffix", []Operation{copyOp, {Code: ceph.OSDOpRead, Length: 1}}, false},
			{"write suffix", []Operation{copyOp, {Code: ceph.OSDOpWriteFull, Length: 1, Data: []byte{1}}}, false},
			{"stat suffix", []Operation{copyOp, {Code: ceph.OSDOpStat}}, false},
			{"second copy", []Operation{copyOp, copyOp}, false},
		} {
			test.name = fmt.Sprintf("%#x/%s", code, test.name)
			shapes = append(shapes, test)
		}
	}
	shapes = append(shapes, shape{"redirect with xattr", []Operation{{Code: ceph.OSDOpSetRedirect, CopyFrom: CopyFromInput{Object: "src", Locator: cephosd.Locator{Pool: 1, Hash: -1}}}, setx}, false})
	// These adjacent opcodes retain standalone guards. Copy/xattr support must
	// not accidentally admit them to a vector through a shared encoder path.
	for name, op := range map[string]Operation{
		"mapext":      {Code: ceph.OSDOpMapExt, Length: 1, MapExt: MapExtInput{MaxOutputBytes: 32}},
		"sparse read": {Code: ceph.OSDOpSparseRead, Length: 1, SparseRead: SparseReadInput{MaxOutputBytes: 32}},
		"isdirty":     {Code: ceph.OSDOpIsdirty}, "undirty": {Code: ceph.OSDOpUndirty},
	} {
		shapes = append(shapes, shape{name + " then stat", []Operation{op, {Code: ceph.OSDOpStat}}, false})
		r := Request{MapEpoch: 11, Object: "destination", Locator: cephosd.Locator{Pool: 7, Hash: -1}, Operations: []Operation{op}}
		for version, encode := range inactiveCopyFromEncoders() {
			if _, err := encode(r); err != nil {
				t.Fatalf("%s standalone %s control: %v", name, version, err)
			}
		}
	}
	for _, test := range shapes {
		t.Run(test.name, func(t *testing.T) {
			_, _, validation := ValidateOperations(test.ops, wire.DefaultLimit)
			for version, encode := range inactiveCopyFromEncoders() {
				t.Run(version, func(t *testing.T) {
					r := Request{MapEpoch: 11, Object: "destination", Locator: cephosd.Locator{Pool: 7, Hash: -1}, Operations: test.ops}
					m, err := encode(r)
					if test.allow {
						if validation != nil || err != nil || m.Type != ceph.OSDOpMessage || len(m.Front) == 0 || len(m.Data) == 0 {
							t.Fatalf("admitted copy/xattr form failed: validation=%v encode=%v", validation, err)
						}
					} else if !errors.Is(validation, cephosd.ErrOperation) || !errors.Is(err, cephosd.ErrOperation) || m.Type != 0 || len(m.Front)+len(m.Middle)+len(m.Data) != 0 {
						t.Fatalf("refused vector produced a message: validation=%v encode=%v", validation, err)
					}
				})
			}
		})
	}
}
