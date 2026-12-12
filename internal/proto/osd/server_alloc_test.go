package osd

import (
	"errors"
	"runtime"
	"strings"
	"testing"

	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// allocatedBytes reports what f allocates on the heap. The inputs are
// built before it is called, so an encoder that bounds its content by the
// limit before building anything stays far below a payload-sized copy.
func allocatedBytes(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// Far below the 4 MiB inputs, far above the encoders' fixed buffers.
const allocationBound = 256 << 10

func TestServerReplyBoundsTheRedirectBeforeBuildingIt(t *testing.T) {
	big := strings.Repeat("x", 4<<20)
	for name, redirect := range map[string]Redirect{
		"object":       {Locator: cephosd.Locator{Pool: 1, Hash: -1}, Object: big},
		"key":          {Locator: cephosd.Locator{Pool: 1, Hash: -1, Key: big}},
		"namespace":    {Locator: cephosd.Locator{Pool: 1, Hash: -1, Namespace: big}},
		"instructions": {Locator: cephosd.Locator{Pool: 1, Hash: -1}, LegacyInstructions: []byte(big)},
	} {
		r := ServerReply{Object: "o", Redirect: &redirect}
		var err error
		if n := allocatedBytes(func() { _, err = EncodeServerReply(r, 1, 1024) }); n > allocationBound {
			t.Fatalf("%s: %d bytes allocated before the refusal", name, n)
		}
		if !errors.Is(err, wire.ErrLimit) {
			t.Fatal(name, err)
		}
	}
}

func TestRedirectWireSizeIsTheEncodedSize(t *testing.T) {
	for _, r := range []Redirect{
		{Locator: cephosd.Locator{Pool: 9, Hash: -1, Namespace: "ns2"}, Object: "other-obj"},
		{Locator: cephosd.Locator{Pool: 1, Hash: 7}, LegacyInstructions: []byte{1, 2, 3}},
		{Locator: cephosd.Locator{Pool: 1, Hash: -1, Key: "k"}},
	} {
		e := wire.Encoder{}
		encodeRedirect(&e, r)
		if uint64(len(e.Data)) != redirectWireSize(r) {
			t.Fatalf("%+v: encoded %d, computed %d", r, len(e.Data), redirectWireSize(r))
		}
	}
}

func TestWatchCompletionBoundsMissedWatchersBeforeBuildingThem(t *testing.T) {
	n := cephosd.WatchNotifyEvent{Opcode: cephosd.WatchEventComplete, Missed: make([]cephosd.NotifyIdentity, 65536)}
	for i := range n.Missed {
		n.Missed[i] = cephosd.NotifyIdentity{GlobalID: uint64(i), Cookie: 1}
	}
	var err error
	if b := allocatedBytes(func() { _, err = EncodeWatchNotify(n, 1024) }); b > 64<<10 {
		t.Fatalf("%d bytes allocated before the refusal", b)
	}
	if !errors.Is(err, wire.ErrLimit) {
		t.Fatal(err)
	}
}
