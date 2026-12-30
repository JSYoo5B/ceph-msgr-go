package mds

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"reflect"
	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

var allMDSFeatures = []byte{0xff, 0xff, 0xff, 0, 0, 0, 0, 0}

func TestClientRequestRoundTripAndHeadLayout(t *testing.T) {
	r := cephmds.ClientRequest{OldestClientTID: 5, MDSMapEpoch: 9, Flags: cephmds.RequestFlagWantDentry, Retry: 0x1ff, Forward: 2, Op: cephmds.OpMkdir,
		CallerUID: 1000, CallerGID: 1001, Ino: 0, OwnerUID: 1000, OwnerGID: 1001,
		Path: cephmds.FilePath{Ino: 1, Path: "a/b"}, Path2: cephmds.FilePath{Path: "x"},
		Releases: []cephmds.RequestRelease{{Ino: 0x10000000000, CapID: 7, Caps: 1, Wanted: 2, Seq: 3, IssueSeq: 4, MSeq: 5, DentrySeq: 6, DentryName: "b"}},
		Stamp:    cephmds.Time{Seconds: 1700000000, Nanoseconds: 7}, GIDs: []uint64{1001, 1002}, AlternateName: []byte{0, 1}, FscryptAuth: []byte{9}}
	r.Args[0] = 0xed
	m, err := EncodeClientRequest(r, allMDSFeatures)
	if err != nil {
		t.Fatal(err)
	}
	if m.Type != ceph.ClientRequestMessage || m.Version != 6 || m.CompatVersion != 1 || m.Priority != 127 {
		t.Fatal("request envelope", m)
	}
	head := wire.NewDecoder(m.Front)
	if head.U16() != 3 || head.U64() != 5 || head.U32() != 9 || head.U32() != cephmds.RequestFlagWantDentry || head.U8() != 0xff || head.U8() != 2 || head.U16() != 1 {
		t.Fatal("head prefix")
	}
	if got := len(m.Front); got < RequestHeadBytes {
		t.Fatal("short head", got)
	}
	got, err := DecodeClientRequest(m, 0)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, r) {
		t.Fatalf("round trip\n got %+v\nwant %+v", got, r)
	}
	if _, err := EncodeClientRequest(r, []byte{0xff, 0xff, 0x0b}); !errors.Is(err, ErrRequest) {
		t.Fatal("MDS without HAS_OWNER_UIDGID accepted", err)
	}
	if _, err := EncodeClientRequest(r, nil); !errors.Is(err, ErrRequest) {
		t.Fatal("MDS without 32-bit retry/forward accepted", err)
	}
}

func encodeTestInode(e *wire.Encoder, ino uint64, symlink string, keys ...string) {
	b := wire.Encoder{}
	b.U64(ino)
	b.U64(NoSnap)
	b.U32(0)
	b.U64(3)
	b.U64(1)
	b.U32(0x55) // cap
	b.U32(0)
	b.U64(9)
	b.U32(1)
	b.U32(0)
	b.U64(1)
	b.U8(1)
	for _, v := range []uint32{4 << 20, 1, 4 << 20, 0, 0, 0, 2} {
		b.U32(v)
	}
	for range 3 {
		b.U32(1700000000)
		b.U32(1)
	}
	b.U32(0)
	b.U64(12)
	b.U64(0)
	b.U64(0)
	b.U32(1)
	b.U32(0o100644)
	b.U32(1000)
	b.U32(1000)
	b.U32(1)
	for range 5 {
		b.U64(0)
	}
	b.U32(0)
	b.U32(0)
	b.U32(1) // fragtree
	b.U32(0x01000000)
	b.U32(2)
	b.String(symlink)
	b.Raw([]byte{2, 0, 0, 0, 0, 0, 0, 0})
	x := wire.Encoder{}
	x.U32(1)
	x.String("user.a")
	x.Bytes([]byte{0, 1})
	b.Bytes(x.Data)
	b.U64(1)
	b.Bytes(nil)
	q := wire.Encoder{}
	q.U64(100)
	q.U64(10)
	b.Struct(1, 1, q.Data)
	b.String("ns")
	b.U32(1700000000)
	b.U32(2)
	b.U64(77)
	b.U32(^uint32(0))
	b.U64(0)
	b.U64(0)
	b.U32(uint32(len(keys)))
	for _, key := range keys {
		b.String(key)
		b.String("v")
	}
	b.U8(0)
	b.Bytes(nil)
	b.Bytes(nil)
	opt := wire.Encoder{}
	opt.U32(0)
	b.Struct(1, 1, opt.Data)
	e.Struct(8, 1, b.Data)
}

func TestReefInodeEndsAfterFscrypt(t *testing.T) {
	var e wire.Encoder
	encodeTestInode(&e, 127, "link")
	data := e.Data[:len(e.Data)-10]
	data[0] = 7
	binary.LittleEndian.PutUint32(data[2:], uint32(len(data)-6))
	tr, err := DecodeTrace(data, TraceShape{Target: true})
	if err != nil || tr.Target == nil || tr.Target.Ino != 127 || tr.Target.OptionalMetadata != nil {
		t.Fatal(tr, err)
	}
	data[0] = 8
	if _, err := DecodeTrace(data, TraceShape{Target: true}); err == nil {
		t.Fatal("missing v8 metadata accepted")
	}
}

func TestQuincyInodeEndsAfterFscryptFlag(t *testing.T) {
	var e wire.Encoder
	encodeTestInode(&e, 127, "link")
	// Version 8 ends with two empty fscrypt blobs and ten bytes of metadata.
	end := len(e.Data) - 10 - 8
	shaped := func(version byte, data []byte) []byte {
		inode := bytes.Clone(data)
		inode[0] = version
		binary.LittleEndian.PutUint32(inode[2:], uint32(len(inode)-6))
		return inode
	}
	for _, flag := range []bool{false, true} {
		data := shaped(6, e.Data[:end])
		if flag {
			data[end-1] = 1
		}
		tr, err := DecodeTrace(data, TraceShape{Target: true})
		if err != nil || tr.Target == nil || tr.Target.Ino != 127 || tr.Target.Fscrypt != flag || tr.Target.FscryptAuth != nil || tr.Target.FscryptFile != nil || tr.Target.OptionalMetadata != nil || tr.Target.SubvolumeID != nil {
			t.Fatal(tr.Target, err)
		}
	}
	for name, data := range map[string][]byte{"truncated": shaped(6, e.Data[:end-1]), "trailing": shaped(6, e.Data[:end+1]),
		"version 7 fields": shaped(6, e.Data[:end+8]), "6 as 7": shaped(7, e.Data[:end])} {
		if _, err := DecodeTrace(data, TraceShape{Target: true}); err == nil {
			t.Error("accepted", name)
		}
	}
	if _, err := DecodeTrace(shaped(5, e.Data[:end]), TraceShape{Target: true}); !errors.Is(err, wire.ErrVersion) {
		t.Error("version 5", err)
	}
}

func TestDecodeTraceSnapMetadata(t *testing.T) {
	keys := make([]string, MaxSnapMetadata+1)
	for i := range keys {
		keys[i] = fmt.Sprintf("%08x", i)
	}
	for _, tc := range []struct {
		name string
		keys []string
		want error
	}{
		{"empty", nil, nil},
		{"at limit", keys[:MaxSnapMetadata], nil},
		{"over limit", keys, wire.ErrLimit},
		{"duplicate", []string{"a", "a"}, ErrRequest},
		{"descending", []string{"b", "a"}, ErrRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var e wire.Encoder
			encodeTestInode(&e, 1, "", tc.keys...)
			trace, err := DecodeTrace(e.Data, TraceShape{Target: true})
			if !errors.Is(err, tc.want) || err != nil && trace.Target != nil {
				t.Fatalf("target=%+v, err=%v, want %v", trace.Target, err, tc.want)
			}
			if err == nil {
				got := trace.Target.SnapMetadata
				if len(got) != len(tc.keys) || len(tc.keys) == 0 && got != nil {
					t.Fatalf("metadata count %d, nil=%t", len(got), got == nil)
				}
			}
		})
	}
}

func TestDecodeTraceAndReaddir(t *testing.T) {
	e := wire.Encoder{}
	encodeTestInode(&e, 1, "", "k")
	dir := wire.Encoder{}
	dir.U32(0)
	dir.U32(0)
	dir.U32(2)
	dir.U32(0)
	dir.U32(1)
	e.Struct(1, 1, dir.Data)
	e.String("file")
	lease := wire.Encoder{}
	lease.U16(1)
	lease.U32(30000)
	lease.U32(4)
	lease.Bytes(nil)
	e.Struct(2, 1, lease.Data)
	encodeTestInode(&e, 0x10000000001, "target", "k")
	trace, err := DecodeTrace(e.Data, TraceShape{Dentry: true, Target: true})
	if err != nil {
		t.Fatal(err)
	}
	if trace.DirInode.Ino != 1 || !reflect.DeepEqual(trace.Dir.Distribution, []int32{0, 1}) || trace.DentryName != "file" || trace.Lease.DurationMS != 30000 || trace.Target.Symlink != "target" {
		t.Fatal("trace", trace)
	}
	s := trace.Target
	if s.Cap.Caps != 0x55 || s.Cap.Flags != 1 || s.Layout.Pool != 2 || s.Layout.PoolNamespace != "ns" || s.Size != 12 || s.Mode != 0o100644 || s.QuotaMaxBytes != 100 || s.DirPin != -1 || s.ChangeAttr != 77 || s.SnapMetadata["k"] != "v" || !reflect.DeepEqual(s.FragTree, []cephmds.FragSplit{{Frag: 0x01000000, Bits: 2}}) || s.DirHash != 2 {
		t.Fatalf("inode %+v", s)
	}
	xattrs, err := DecodeXattrs(s.Xattrs)
	if err != nil || !reflect.DeepEqual(xattrs, map[string][]byte{"user.a": {0, 1}}) {
		t.Fatal("xattrs", xattrs, err)
	}
	if _, err := DecodeTrace(e.Data, TraceShape{Dentry: true, Target: false}); err == nil {
		t.Fatal("trailing target accepted")
	}
	if _, err := DecodeTrace(nil, TraceShape{Dentry: false, Target: false}); err != nil {
		t.Fatal("empty trace", err)
	}
	extra := wire.Encoder{}
	extra.Struct(1, 1, dir.Data)
	extra.U32(1)
	extra.U16(cephmds.ReaddirFragEnd | cephmds.ReaddirFragComplete)
	extra.String("file")
	extra.Struct(2, 1, lease.Data)
	encodeTestInode(&extra, 0x10000000001, "", "k")
	readdir, err := DecodeReaddir(extra.Data)
	if err != nil || len(readdir.Entries) != 1 || readdir.Flags != cephmds.ReaddirFragEnd|cephmds.ReaddirFragComplete || readdir.Entries[0].Name != "file" || readdir.Entries[0].Inode.Ino != 0x10000000001 {
		t.Fatal("readdir", readdir, err)
	}
	bad := wire.Encoder{}
	bad.Struct(1, 1, []byte{0, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 1, 0, 0, 0, 1, 0, 0, 0})
	if _, err := DecodeTrace(append(bad.Data, 0), TraceShape{Dentry: false, Target: false}); err == nil {
		t.Fatal("trailing bytes accepted")
	}
}

func TestDecodeReplyEnvelopeForwardAndSnapTrace(t *testing.T) {
	e := wire.Encoder{}
	e.U32(cephmds.OpLookup)
	e.U32(uint32(-2 & 0xffffffff))
	e.U32(5)
	e.U8(1)
	e.U8(0)
	e.U8(1)
	e.Bytes([]byte{1})
	e.Bytes(nil)
	e.Bytes([]byte{2, 3})
	r, err := DecodeClientReply(message.Message{Type: ceph.ClientReplyMessage, Version: 1, CompatVersion: 1, Front: e.Data}, 0)
	if err != nil || r.Result != -2 || !r.Safe || r.IsDentry || !r.IsTarget || r.MDSMapEpoch != 5 || len(r.Trace) != 1 || r.Extra != nil || len(r.Snap) != 2 {
		t.Fatal("reply", r, err)
	}
	if _, err := DecodeClientReply(message.Message{Type: ceph.ClientReplyMessage, Version: 2, CompatVersion: 1, Front: e.Data}, 0); !errors.Is(err, wire.ErrVersion) {
		t.Fatal("reply version", err)
	}
	f := wire.Encoder{}
	f.U32(1)
	f.U32(3)
	f.U8(1)
	fwd, err := DecodeRequestForward(message.Message{Type: ceph.ClientRequestForwardMessage, Version: 1, CompatVersion: 1, Front: f.Data}, 0)
	if err != nil || fwd != (cephmds.RequestForward{DestinationMDS: 1, Forward: 3, MustResend: true}) {
		t.Fatal("forward", fwd, err)
	}
	snap := wire.Encoder{}
	for _, ino := range []uint64{0x10000000000, 1} {
		b := wire.Encoder{}
		b.U64(ino)
		b.U64(2)
		b.U64(1)
		b.U64(0)
		b.U64(3)
		b.U32(1)
		b.U32(0)
		b.U64(3)
		b.U32(1700000000)
		b.U32(0)
		b.U64(4)
		if ino == 1 {
			b.U32(0)
			snap.Struct(2, 1, b.Data)
		} else {
			snap.Struct(1, 1, b.Data)
		}
	}
	realms, err := DecodeSnapTrace(snap.Data)
	if err != nil || len(realms) != 2 || realms[0].Ino != 0x10000000000 || !reflect.DeepEqual(realms[0].Snaps, []uint64{3}) || realms[1].ChangeAttr != 4 || realms[0].Flags != nil || realms[1].Flags == nil || *realms[1].Flags != 0 {
		t.Fatal("snap trace", realms, err)
	}
	if _, err := DecodeSnapTrace(snap.Data[:len(snap.Data)-1]); err == nil {
		t.Fatal("truncated snap trace accepted")
	}
}

func FuzzDecodeTrace(f *testing.F) {
	e := wire.Encoder{}
	encodeTestInode(&e, 1, "x", "k")
	f.Add(e.Data, false, true)
	f.Fuzz(func(t *testing.T, raw []byte, dentry, target bool) {
		_, _ = DecodeTrace(raw, TraceShape{Dentry: dentry, Target: target})
		_, _ = DecodeReaddir(raw)
		_, _ = DecodeSnapTrace(raw)
		_, _ = DecodeXattrs(raw)
		_, _ = DecodeOptionalMetadata(raw)
	})
}

func TestInodeSubvolumeWireOrder(t *testing.T) {
	var base wire.Encoder
	encodeTestInode(&base, 172, "link")
	for _, v := range []byte{8, 9} {
		raw := append([]byte(nil), base.Data...)
		if v == 9 {
			raw = append(raw, 8, 7, 6, 5, 4, 3, 2, 1)
			raw[0] = 9
			binary.LittleEndian.PutUint32(raw[2:], uint32(len(raw)-6))
		}
		tr, err := DecodeTrace(raw, TraceShape{Target: true})
		if err != nil {
			t.Fatal(err)
		}
		id := tr.Target.SubvolumeID
		if v == 8 && id != nil || v == 9 && (id == nil || *id != 0x0102030405060708) {
			t.Fatal(v, id)
		}
		got, err := EncodeInodeStat(*tr.Target)
		if err != nil || !reflect.DeepEqual(got, raw) {
			t.Fatal(v, err)
		}
		raw[0] = 17 - v
		if _, err := DecodeTrace(raw, TraceShape{Target: true}); err == nil {
			t.Fatal("inconsistent inode version accepted")
		}
	}
}

func TestSnapTraceErrors(t *testing.T) {
	for _, version := range []byte{1, 2, 3} {
		header := []byte{version, 1, 0, 0, 0, 0}
		for n := 1; n < len(header); n++ {
			want := io.ErrUnexpectedEOF
			if n == 2 || n == 3 {
				// The four-byte length exceeds the decoder's whole input limit.
				want = wire.ErrLimit
			}
			if _, err := DecodeSnapTrace(header[:n]); !errors.Is(err, want) {
				t.Fatalf("version %d cut at %d: %v", version, n, err)
			}
		}
	}
	if _, err := DecodeSnapTrace([]byte{3, 1, 0, 0, 0, 0}); !errors.Is(err, wire.ErrVersion) {
		t.Fatal(err)
	}
}
