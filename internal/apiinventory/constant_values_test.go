package apiinventory

import (
	"testing"

	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/mon"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestPublicValuesMatchProtocolConstants(t *testing.T) {
	if control.PoolDelete != control.PoolOpKind(mon.PoolOpDelete) {
		t.Error("control.PoolDelete differs from its protocol value")
	}
	if control.PoolSnapshotCreate != control.PoolOpKind(mon.PoolOpCreateSnap) {
		t.Error("control.PoolSnapshotCreate differs from its protocol value")
	}
	if control.PoolSnapshotRemove != control.PoolOpKind(mon.PoolOpDeleteSnap) {
		t.Error("control.PoolSnapshotRemove differs from its protocol value")
	}
	if control.SelfManagedSnapshotCreate != control.PoolOpKind(mon.PoolOpCreateUnmanagedSnap) {
		t.Error("control.SelfManagedSnapshotCreate differs from its protocol value")
	}
	if control.SelfManagedSnapshotRemove != control.PoolOpKind(mon.PoolOpDeleteUnmanagedSnap) {
		t.Error("control.SelfManagedSnapshotRemove differs from its protocol value")
	}
	if osd.CallRead != osd.CallMode(osdproto.ClassRead) {
		t.Error("osd.CallRead differs from its protocol value")
	}
	if osd.CallWrite != osd.CallMode(osdproto.ClassWrite) {
		t.Error("osd.CallWrite differs from its protocol value")
	}
	if osd.ExclusiveCreate != osd.OperationFlags(osdproto.OpExclusive) {
		t.Error("osd.ExclusiveCreate differs from its protocol value")
	}
	if osd.FadviseDontNeed != osd.OperationFlags(osdproto.OpFadviseDontNeed) {
		t.Error("osd.FadviseDontNeed differs from its protocol value")
	}
	if osd.FadviseNoCache != osd.OperationFlags(osdproto.OpFadviseNoCache) {
		t.Error("osd.FadviseNoCache differs from its protocol value")
	}
	if osd.FadviseRandom != osd.OperationFlags(osdproto.OpFadviseRandom) {
		t.Error("osd.FadviseRandom differs from its protocol value")
	}
	if osd.FadviseSequential != osd.OperationFlags(osdproto.OpFadviseSequential) {
		t.Error("osd.FadviseSequential differs from its protocol value")
	}
	if osd.FadviseWillNeed != osd.OperationFlags(osdproto.OpFadviseWillNeed) {
		t.Error("osd.FadviseWillNeed differs from its protocol value")
	}
	if osd.FailOK != osd.OperationFlags(osdproto.OpFailOK) {
		t.Error("osd.FailOK differs from its protocol value")
	}
	if osd.WithReference != osd.OperationFlags(osdproto.OpWithReference) {
		t.Error("osd.WithReference differs from its protocol value")
	}
	if osd.XattrString != osd.XattrMode(osdproto.XattrCompareString) {
		t.Error("osd.XattrString differs from its protocol value")
	}
	if osd.XattrU64 != osd.XattrMode(osdproto.XattrCompareU64) {
		t.Error("osd.XattrU64 differs from its protocol value")
	}
	if messenger.CompressionBrotli != messenger.Compression(transport.CompAlgBrotli) {
		t.Error("messenger.CompressionBrotli differs from its protocol value")
	}
	if messenger.CompressionLZ4 != messenger.Compression(transport.CompAlgLZ4) {
		t.Error("messenger.CompressionLZ4 differs from its protocol value")
	}
	if messenger.CompressionNone != messenger.Compression(transport.CompAlgNone) {
		t.Error("messenger.CompressionNone differs from its protocol value")
	}
	if messenger.CompressionSnappy != messenger.Compression(transport.CompAlgSnappy) {
		t.Error("messenger.CompressionSnappy differs from its protocol value")
	}
	if messenger.CompressionZlib != messenger.Compression(transport.CompAlgZlib) {
		t.Error("messenger.CompressionZlib differs from its protocol value")
	}
	if messenger.CompressionZstd != messenger.Compression(transport.CompAlgZstd) {
		t.Error("messenger.CompressionZstd differs from its protocol value")
	}
}

// The public names are also the codec's definitions. Pin their wire
// values independently of the encoder and decoder.
func TestMDSSessionWireValues(t *testing.T) {
	ops := [...]uint32{cephmds.SessionRequestOpen, cephmds.SessionOpen, cephmds.SessionRequestClose, cephmds.SessionClose, cephmds.SessionRequestRenewCaps, cephmds.SessionRenewCaps}
	if ops != [6]uint32{0, 1, 2, 3, 4, 5} {
		t.Errorf("session operations %v", ops)
	}
	if cephmds.ReclaimReset != 1 || cephmds.ReclaimFinish != 1<<31 {
		t.Error("unexpected reclaim flags")
	}
	if cephmds.StateReconnect != 10 || cephmds.StateActive != 13 {
		t.Error("unexpected MDS states")
	}
}
