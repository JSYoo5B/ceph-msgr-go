package integration_test

import (
	"testing"

	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/daemon/osd"
)

func TestRecoveryReplicaInterval(t *testing.T) {
	// Deliver requests from both sides of a map change after map 28 arrived.
	for _, epoch := range []uint32{27, 28} {
		for _, m := range []*osd.ClusterMessage{
			{Lease: &cephosd.OSDPGLease{Epoch: epoch}},
			{Query: &cephosd.OSDPGQuery2{Query: cephosd.PGQuery{EpochSent: epoch}}},
			{Log: &cephosd.OSDPGLog{Epoch: epoch}},
			{Info: &cephosd.OSDPGInfo2{EpochSent: epoch, Lease: &cephosd.PGLease{}}},
		} {
			if sent, requested := recoveryReplyEpochs(m); sent != epoch || requested != epoch {
				t.Fatalf("request at %d answered at %d/%d", epoch, sent, requested)
			}
		}
		for _, m := range []*osd.ClusterMessage{
			{Log: &cephosd.OSDPGLog{Epoch: epoch, QueryEpoch: 26}},
			{Info: &cephosd.OSDPGInfo2{EpochSent: epoch, MinEpoch: 26, Lease: &cephosd.PGLease{}}},
			{Scan: &cephosd.OSDPGScan{Op: 1, MapEpoch: epoch, QueryEpoch: 26}},
			{Backfill: &cephosd.OSDPGBackfill{Op: 3, MapEpoch: epoch, QueryEpoch: 26}},
		} {
			if sent, requested := recoveryReplyEpochs(m); sent != epoch || requested != 26 {
				t.Fatalf("request at %d/26 answered at %d/%d", epoch, sent, requested)
			}
		}
	}
}
