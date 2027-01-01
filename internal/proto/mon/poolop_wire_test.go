package mon_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
)

func TestPoolOpEncodingMatchesSourceDerivedLayout(t *testing.T) {
	m := mon.PoolOp([16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}, 0x01020304, mon.PoolOpDeleteUnmanagedSnap, 0x1112131415161718, "né")
	want := []byte{0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 0, 0, 0, 0, 0, 0, 0, 0} // paxos version, session -1, tid
	want = append(want, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16) // fsid
	want = append(want, 4, 3, 2, 1)                                            // pool
	want = append(want, 0x22, 0, 0, 0)                                         // op
	want = append(want, 0, 0, 0, 0, 0, 0, 0, 0)                                // auid
	want = append(want, 0x18, 0x17, 0x16, 0x15, 0x14, 0x13, 0x12, 0x11)        // snapid
	want = append(want, 3, 0, 0, 0, 'n', 0xc3, 0xa9)                           // name
	want = append(want, 0, 0, 0)                                               // pad, crush_rule
	if m.Type != ceph.PoolOpMessage || m.Version != 4 || m.CompatVersion != 2 || m.Priority != 127 || string(m.Front) != string(want) {
		t.Fatalf("pool op wire %+v", m)
	}
}
