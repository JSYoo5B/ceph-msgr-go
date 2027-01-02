package mds

import (
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/prototest"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

func TestCapsRoundTripAllBodies(t *testing.T) {
	base := cephmds.Caps{Ino: 0x10000000001, Realm: 1, CapID: 7, Seq: 2, IssueSeq: 1, Caps: 0x55, Wanted: 0x15, Dirty: 0, MigrateSeq: 3, SnapFollows: 4,
		UID: 1000, GID: 1001, Mode: 0o100644, NLink: 1, XattrVersion: 2, Size: 12, MaxSize: 4 << 20, TruncateSize: ^uint64(0), TruncateSeq: 1,
		MTime: cephmds.Time{Seconds: 1700000000, Nanoseconds: 1}, ATime: cephmds.Time{Seconds: 1700000000, Nanoseconds: 2}, CTime: cephmds.Time{Seconds: 1700000000, Nanoseconds: 3}, Layout: cephmds.FileLayout{StripeUnit: 4 << 20, StripeCount: 1, ObjectSize: 4 << 20, Pool: 2, PoolNamespace: "ns"},
		TimeWarpSeq: 1, SnapTrace: []byte{1, 2, 3}, Xattrs: []byte{0, 0, 0, 0}, Flock: []byte{9}, InlineVersion: ^uint64(0), OSDEpochBarrier: 17, OldestFlushTID: 5,
		CallerUID: 1000, CallerGID: 1001, BTime: cephmds.Time{Seconds: 1600000000, Nanoseconds: 0}, ChangeAttr: 8, Flags: 1, Files: -1, Subdirs: -1, FscryptAuth: []byte{1}}
	for _, op := range []uint32{cephmds.CapOpGrant, cephmds.CapOpImport, cephmds.CapOpExport, cephmds.CapOpFlush} {
		c := base
		c.Op = op
		if op == cephmds.CapOpImport || op == cephmds.CapOpExport {
			c.Peer = cephmds.CapPeer{CapID: 9, IssueSeq: 2, MSeq: 3, MDS: 1, Flags: 1}
		}
		if op == cephmds.CapOpExport {
			c.Size, c.MaxSize, c.TruncateSize, c.TruncateSeq, c.TimeWarpSeq = 0, 0, 0, 0, 0
			c.MTime, c.ATime, c.CTime = cephmds.Time{}, cephmds.Time{}, cephmds.Time{}
			c.Layout = cephmds.FileLayout{PoolNamespace: "ns"}
		}
		m := EncodeCaps(c, 33)
		if m.Version != 12 || m.CompatVersion != 1 || m.Transaction != 33 || len(m.Middle) != 4 {
			t.Fatal("caps envelope", m)
		}
		if len(m.Front) < capsHeadBytes+capsBodyBytes {
			t.Fatal("short caps front")
		}
		got, err := DecodeCaps(m, 0)
		if err != nil {
			t.Fatal(op, err)
		}
		if !reflect.DeepEqual(got, c) {
			t.Fatalf("op %d\n got %+v\nwant %+v", op, got, c)
		}
	}
	m := EncodeCaps(base, 0)
	m.Middle = nil
	if _, err := DecodeCaps(m, 0); !errors.Is(err, message.ErrFrame) {
		t.Fatal("xattr length must match middle", err)
	}
	m = EncodeCaps(base, 0)
	m.Version = 10
	if _, err := DecodeCaps(m, 0); !errors.Is(err, wire.ErrVersion) {
		t.Fatal("old caps version accepted", err)
	}
	export := base
	export.Op = cephmds.CapOpExport
	m = EncodeCaps(export, 0)
	m.Front[capsHeadBytes+capPeerBytes] = 1
	if _, err := DecodeCaps(m, 0); !errors.Is(err, cephmds.ErrRequest) {
		t.Fatal("nonzero export padding accepted", err)
	}
}

func TestCapReleaseRoundTrip(t *testing.T) {
	items := []cephmds.CapItem{{Ino: 1, CapID: 2, MigrateSeq: 3, IssueSeq: 4}, {Ino: 5, CapID: 6}}
	m, err := EncodeCapRelease(items, 9)
	if err != nil || m.Version != 2 || len(m.Front) != 4+2*capItemBytes+4 {
		t.Fatal(m, err)
	}
	gotItems, barrier, err := DecodeCapRelease(m, 0)
	if err != nil || barrier != 9 || !reflect.DeepEqual(gotItems, items) {
		t.Fatal(gotItems, barrier, err)
	}
}

func TestLeaseRoundTrip(t *testing.T) {
	lease := cephmds.Lease{Action: cephmds.LeaseRevoke, Mask: 1, Ino: 1, First: 2, Last: NoSnap, Seq: 3, DurationMS: 0, DentryName: "f"}
	lm := EncodeLease(lease)
	if len(lm.Front) != leaseHeadBytes+5 {
		t.Fatal("lease size", len(lm.Front))
	}
	if got, err := DecodeLease(lm, 0); err != nil || got != lease {
		t.Fatal(got, err)
	}
}

func TestDecodeSnapSplit(t *testing.T) {
	e := wire.Encoder{}
	e.U32(cephmds.SnapOpSplit)
	e.U64(0x10000000002)
	e.U32(1)
	e.U32(1)
	e.U32(2)
	e.U64(0x10000000003)
	e.U64(0x10000000004)
	e.Raw([]byte{7, 8})
	snap, err := DecodeSnap(message.Message{Type: ceph.ClientSnapMessage, Version: 1, CompatVersion: 1, Front: e.Data}, 0)
	if err != nil || snap.Op != cephmds.SnapOpSplit || !reflect.DeepEqual(snap.SplitInos, []uint64{0x10000000003}) || !reflect.DeepEqual(snap.Trace, []byte{7, 8}) {
		t.Fatal(snap, err)
	}
	if _, err := DecodeSnap(message.Message{Type: ceph.ClientSnapMessage, Version: 1, CompatVersion: 1, Front: e.Data[:len(e.Data)-1]}, 0); !errors.Is(err, wire.ErrLimit) {
		t.Fatal("truncated snap accepted", err)
	}
}

func TestDecodeQuotaLimits(t *testing.T) {
	q := wire.Encoder{}
	q.U64(1)
	q.U32(1700000000)
	q.U32(0)
	q.U64(10)
	q.U64(2)
	q.U64(1)
	quota := wire.Encoder{}
	quota.U64(100)
	quota.U64(0)
	q.Struct(1, 1, quota.Data)
	got, err := DecodeQuota(message.Message{Type: ceph.ClientQuotaMessage, Version: 1, CompatVersion: 1, Front: q.Data}, 0)
	if err != nil || got.RBytes != 10 || got.MaxBytes != 100 || got.RFiles != 2 {
		t.Fatal(got, err)
	}
}

func FuzzDecodeCaps(f *testing.F) {
	m := EncodeCaps(cephmds.Caps{Op: cephmds.CapOpImport, SnapTrace: []byte{1}}, 0)
	f.Add(m.Front, m.Middle)
	const path = "testdata/umbrella/mds-caps-native-caps-grant."
	f.Add(prototest.HexFile(f, path+"front.hex"), prototest.HexFile(f, path+"middle.hex"))
	f.Fuzz(func(t *testing.T, front, middle []byte) {
		for _, v := range []uint16{11, 12, 13} {
			m := message.Message{Type: ceph.ClientCapsMessage, Version: v, CompatVersion: 1, Front: front, Middle: middle}
			prototest.CheckRoundTrip(t, m, DecodeCaps, func(c cephmds.Caps, _ uint32) (message.Message, error) { return EncodeCaps(c, 0), nil })
		}
		m := message.Message{Type: ceph.ClientSnapMessage, Version: 1, CompatVersion: 1, Front: front}
		prototest.CheckPeer(t, m, DecodeSnap)
		m.Type = ceph.ClientLeaseMessage
		prototest.CheckRoundTrip(t, m, DecodeLease, func(l cephmds.Lease, _ uint32) (message.Message, error) { return EncodeLease(l), nil })
	})
}

func TestQuincyCapsEndAfterSubdirs(t *testing.T) {
	want := cephmds.Caps{Op: cephmds.CapOpGrant, Ino: 5, Flags: 1, Files: 6, Subdirs: 7}
	m := EncodeCaps(want, 0)
	full := m.Front
	end := len(full) - 8 // Two empty fscrypt blobs.
	m.Version, m.Front = 11, full[:end]
	got, err := DecodeCaps(m, 0)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatal(got, err)
	}
	if in, known, err := DecodeClientInbound(m, serverTestFeatures, 0); !known || err != nil || !reflect.DeepEqual(in.Caps, &want) {
		t.Fatalf("accepting MDS: %+v %v", in.Caps, err)
	}
	for name, c := range map[string]struct {
		version  uint16
		front    []byte
		trailing bool
	}{
		"truncated":         {11, full[:end-1], false},
		"trailing":          {11, full[:end+1], true},
		"version 12 fields": {11, full, true},
		"11 as 12":          {12, full[:end], false},
	} {
		m.Version, m.Front = c.version, c.front
		checkCapsBoundary(t, name, m, c.trailing)
	}
	for _, version := range []uint16{0, 10} {
		m.Version, m.Front = version, full[:end]
		if _, err := DecodeCaps(m, 0); !errors.Is(err, wire.ErrVersion) {
			t.Error("version", version, err)
		}
	}
}

func checkCapsBoundary(t *testing.T, name string, m message.Message, trailing bool) {
	t.Helper()
	_, err := DecodeCaps(m, 0)
	if !errors.Is(err, message.ErrFrame) {
		t.Fatalf("%s: expected a malformed frame, got %v", name, err)
	}
	if trailing {
		// Decoder.Done reports trailing bytes without a dedicated sentinel.
		if !strings.Contains(err.Error(), "trailing bytes") {
			t.Errorf("%s: expected trailing bytes, got %v", name, err)
		}
	} else if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("%s: expected a truncated field, got %v", name, err)
	}
}

func TestSubvolumeBoundaries(t *testing.T) {
	for _, id := range []uint64{0, 0x1122334455667788} {
		c := cephmds.Caps{Op: cephmds.CapOpUpdate, SubvolumeID: &id}
		m := EncodeCaps(c, 17)
		if m.Version != 13 {
			t.Fatal(m.Version)
		}
		got, err := DecodeCaps(m, 0)
		if err != nil || !reflect.DeepEqual(got, c) {
			t.Fatal(got, err)
		}
		if _, _, err := DecodeClientInbound(m, serverTestFeatures, 0); err != nil {
			t.Fatal(err)
		}
		m.Version = 12
		checkCapsBoundary(t, "v13 subvolume in v12", m, true)
		m.Version = 13
		m.Front = m.Front[:len(m.Front)-1]
		checkCapsBoundary(t, "truncated subvolume", m, false)
	}
}
