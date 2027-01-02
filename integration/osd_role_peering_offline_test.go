package integration_test

import (
	"bytes"
	"encoding/binary"
	"slices"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/osd"
)

func TestEmptyPGInfoSetsOnlyThePG(t *testing.T) {
	tail := make([]byte, 23+53)
	copy(tail[23:], []byte{255, 4, 3, 33, 0, 0, 0})
	tail[63] = 1
	ec, err := replicaInfo(tail, 2)
	if err != nil || ec[23] != 2 || tail[23] != 255 || !bytes.Equal(ec[24:], tail[24:]) {
		t.Fatal(ec, err)
	}
	for _, bad := range [][]byte{nil, tail[:75], append(tail, 0)} {
		if _, err := replicaInfo(bad, 2); err == nil {
			t.Fatal("accepted malformed PG info tail")
		}
	}

	template := append([]byte{34, 26, 22, 0, 0, 0, 1}, make([]byte, 12)...)
	template = append(template, 0xff, 0xff, 0xff, 0xff, 9, 9, 9, 9, 9)
	info, err := emptyPGInfo(template, ceph.PGID{Pool: 5, Seed: 3})
	if err != nil || binary.LittleEndian.Uint64(info[7:]) != 5 || binary.LittleEndian.Uint32(info[15:]) != 3 || !bytes.Equal(info[19:], template[19:]) || !bytes.Equal(info[:7], template[:7]) {
		t.Fatal(info, err)
	}
	for _, bad := range [][]byte{template[:20], append([]byte{33}, template[1:]...), append(slices.Clone(template[:6]), append([]byte{2}, template[7:]...)...)} {
		if _, err := emptyPGInfo(bad, ceph.PGID{}); err == nil {
			t.Fatal("accepted", bad)
		}
	}
}

func TestPeeringReplicaInterval(t *testing.T) {
	r := peeringReplica{floor: 43}
	for _, epoch := range []uint32{42, 43, 44} {
		for _, m := range []*osd.ClusterMessage{
			{Query: &cephosd.OSDPGQuery2{Query: cephosd.PGQuery{EpochSent: epoch}}},
			{Log: &cephosd.OSDPGLog{Epoch: epoch}},
			{Info: &cephosd.OSDPGInfo2{EpochSent: epoch}},
			{Lease: &cephosd.OSDPGLease{Epoch: epoch}},
			{RepOp: &cephosd.OSDRepOp{MapEpoch: epoch}},
			{UpdateLogMissing: &cephosd.OSDPGUpdateLogMissing{MapEpoch: epoch}},
			{ECWrite: &cephosd.OSDECSubOpWrite{MapEpoch: epoch}},
		} {
			if r.stale(m) != (epoch == 42) {
				t.Fatalf("wrong decision for epoch %d: %+v", epoch, m)
			}
		}
	}
}
