package msgr

import (
	"errors"
	"runtime"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/internal/wire"
)

// allocatedBytes reports what f allocates on the heap; the inputs are built
// before it is called.
func allocatedBytes(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

func TestRepOpBoundsTheObjectBeforeBuildingIt(t *testing.T) {
	big := strings.Repeat("x", 4<<20)
	for name, o := range map[string]HObject{
		"name": {Name: big}, "key": {Key: big}, "namespace": {Namespace: big},
	} {
		op := OSDRepOp{Object: o}
		var err error
		if n := allocatedBytes(func() { _, err = EncodeOSDRepOp(op, 1024) }); n > 256<<10 {
			t.Fatalf("%s: %d bytes allocated before the refusal", name, n)
		}
		if !errors.Is(err, wire.ErrLimit) || !errors.Is(err, ErrOSDPeerContent) {
			t.Fatal(name, err)
		}
	}
}

func TestHObjectWireSizeIsTheEncodedSize(t *testing.T) {
	for _, o := range []HObject{{}, {Key: "k", Name: "obj", Snap: 3, Hash: 9, Max: true, Namespace: "ns", Pool: 5}} {
		e := wire.Encoder{}
		encodeHObject(&e, o)
		if len(e.Data) != hobjectWireSize(o) {
			t.Fatalf("%+v: encoded %d, computed %d", o, len(e.Data), hobjectWireSize(o))
		}
	}
}
