package osd

import (
	"errors"
	"fmt"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// The native flag byte has six defined bits. Both opcodes admit any
// combination of IGNORE_OVERLAY (2), IGNORE_CACHE (4) and MAP_SNAP_CLONE (8),
// and COPY_FROM2 also TRUNCATE_SEQ (32); FLUSH (1), RWORDERED (16) and the
// undefined bits 64 and 128 are refused alone and in every mix. Exercise every
// byte at a clone snap id, and MAP_SNAP_CLONE again at the head.
func TestCopyFromFlagClassification(t *testing.T) {
	for _, code := range []uint16{ceph.OSDOpCopyFrom, ceph.OSDOpCopyFrom2} {
		for flag := 0; flag < 256; flag++ {
			for _, snap := range []uint64{5, 0, cephosd.NoSnap} {
				if snap != 5 && flag&int(CopyFromMapSnapClone) == 0 {
					continue
				}
				copyFromFlagCell(t, code, flag, snap)
			}
		}
	}
}

func copyFromFlagCell(t *testing.T, code uint16, flag int, snap uint64) {
	t.Helper()
	t.Run(fmt.Sprintf("%x/%02x/%x", code, flag, snap), func(t *testing.T) {
		op := copyFromOperation(code)
		op.CopyFrom.Flags = uint8(flag)
		op.CopyFrom.Snap = snap
		if flag&32 != 0 {
			op.CopyFrom.TruncateSequence = 2
		}
		readFlags := flag &^ 32
		admitted := readFlags&^0x0e == 0 && (flag&32 == 0 || code == ceph.OSDOpCopyFrom2) && (flag&8 == 0 || snap == 5)
		r := Request{MapEpoch: 11, Object: "destination", Locator: cephosd.Locator{Pool: 7, Hash: -1}, Operations: []Operation{op}}
		for name, encode := range inactiveCopyFromEncoders() {
			m, err := encode(r)
			// A clone id at the head is a refused input, not a refused flag.
			want := cephosd.ErrOperation
			if readFlags&^0x0e == 0 && (flag&32 == 0 || code == ceph.OSDOpCopyFrom2) {
				want = ErrRequest
			}
			if admitted {
				if err != nil || m.Type == 0 {
					t.Fatalf("%s admitted form: %v", name, err)
				}
			} else if !errors.Is(err, want) || m.Type != 0 || len(m.Front)+len(m.Middle)+len(m.Data) != 0 {
				t.Fatalf("%s refused flag emitted message: %v", name, err)
			}
		}
		_, _, err := ValidateOperations(r.Operations, wire.DefaultLimit)
		if admitted != (err == nil) {
			t.Fatal("validator classification", err)
		}
	})
}

// Numeric validity is independent of whether a snapshot/version exists on an
// OSD. These are encoder boundaries, not daemon acceptance of extreme values.
func TestCopyFromSnapshotVersionClassification(t *testing.T) {
	for _, code := range []uint16{ceph.OSDOpCopyFrom, ceph.OSDOpCopyFrom2} {
		for _, snap := range []uint64{0, 1, cephosd.MaxSnap, cephosd.NoSnap, SnapDir} {
			for _, version := range []uint64{0, 1, ^uint64(0)} {
				op := copyFromOperation(code)
				op.CopyFrom.Snap = snap
				op.CopyFrom.Version = version
				r := Request{MapEpoch: 11, Object: "destination", Locator: cephosd.Locator{Pool: 7, Hash: -1}, Operations: []Operation{op}}
				for name, encode := range inactiveCopyFromEncoders() {
					m, err := encode(r)
					if snap == SnapDir {
						if !errors.Is(err, ErrRequest) || m.Type != 0 || len(m.Front)+len(m.Middle)+len(m.Data) != 0 {
							t.Fatalf("%s snapdir accepted: %v", name, err)
						}
					} else if err != nil || m.Type == 0 {
						t.Fatalf("%s numeric input %d/%d refused: %v", name, snap, version, err)
					}
				}
			}
		}
	}
}

// A source equal to the destination is sent at the head, where the OSD answers
// -EINVAL, and refused at every other snap id, where the pinned OSD would wait
// on its own blocked head. Identity follows hobject_t: a key equal to the name
// is no key, and any differing pool, namespace, name or key is another object.
func TestCopyFromSelfSourceClassification(t *testing.T) {
	dst := Request{MapEpoch: 11, Object: "destination", Locator: cephosd.Locator{Pool: 7, Key: "", Namespace: "ns", Hash: -1}}
	self := func(snap uint64) CopyFromInput {
		return CopyFromInput{Object: "destination", Locator: cephosd.Locator{Pool: 7, Namespace: "ns", Hash: -1}, Snap: snap}
	}
	edit := func(snap uint64, f func(*CopyFromInput)) CopyFromInput { in := self(snap); f(&in); return in }
	cases := []struct {
		name    string
		in      CopyFromInput
		dstKey  string
		refused bool
	}{
		{"head-zero", self(0), "", false},
		{"head-nosnap", self(cephosd.NoSnap), "", false},
		{"snap-one", self(1), "", true},
		{"snap-max", self(cephosd.MaxSnap), "", true},
		{"snap-with-version", edit(5, func(in *CopyFromInput) { in.Version = ^uint64(0) }), "", true},
		{"source-key-equals-name", edit(5, func(in *CopyFromInput) { in.Locator.Key = "destination" }), "", true},
		{"destination-key-equals-name", self(5), "destination", true},
		{"same-key", edit(5, func(in *CopyFromInput) { in.Locator.Key = "k" }), "k", true},
		{"other-key", edit(5, func(in *CopyFromInput) { in.Locator.Key = "k" }), "", false},
		{"other-pool", edit(5, func(in *CopyFromInput) { in.Locator.Pool = 8 }), "", false},
		{"other-namespace", edit(5, func(in *CopyFromInput) { in.Locator.Namespace = "" }), "", false},
		{"other-name", edit(5, func(in *CopyFromInput) { in.Object = "destination2" }), "", false},
	}
	for _, code := range []uint16{ceph.OSDOpCopyFrom, ceph.OSDOpCopyFrom2} {
		for _, tc := range cases {
			t.Run(fmt.Sprintf("%x/%s", code, tc.name), func(t *testing.T) {
				r := dst
				r.Locator.Key = tc.dstKey
				op := copyFromOperation(code)
				op.CopyFrom = tc.in
				r.Operations = []Operation{op, {Code: ceph.OSDOpSetXattr, Xattr: XattrInput{Name: "a"}, Data: []byte("b")}}
				for name, encode := range inactiveCopyFromEncoders() {
					m, err := encode(r)
					if tc.refused {
						if !errors.Is(err, ErrRequest) || m.Type != 0 || len(m.Front)+len(m.Middle)+len(m.Data) != 0 {
							t.Fatalf("%s self source at a snap emitted a message: %v", name, err)
						}
					} else if err != nil || m.Type == 0 {
						t.Fatalf("%s admitted form refused: %v", name, err)
					}
				}
				if err := ValidateCopyFromRequest(r); tc.refused != (err != nil) {
					t.Fatal("request validator classification", err)
				}
			})
		}
	}
	// SET_REDIRECT has its own server-side self check and is not affected.
	redirect := dst
	redirect.Operations = []Operation{{Code: ceph.OSDOpSetRedirect, CopyFrom: self(5)}}
	if err := ValidateCopyFromRequest(redirect); err != nil {
		t.Fatal("redirect classified as a copy", err)
	}
}
