package mds

import (
	"bytes"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/internal/alloctest"
	"io"
	"reflect"
	"strings"

	"testing"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
	"github.com/JSYoo5B/ceph-msgr-go/message"

	"github.com/JSYoo5B/ceph-msgr-go/wire"
)

// peerRaw builds one raw collection or structure for the samples below.
func peerRaw(build func(e *wire.Encoder)) []byte {
	e := wire.Encoder{}
	build(&e)
	return e.Data
}

func peerStruct(e *wire.Encoder, version, compat uint8, build func(e *wire.Encoder)) {
	e.Struct(version, compat, peerRaw(build))
}

func samplePeerRequests() []byte {
	return peerRaw(func(e *wire.Encoder) {
		e.U32(2)
		encodeReqID(e, cephmds.MetaReqID{Name: cephmds.EntityName{Type: 8, Num: -5}, TID: 2})
		peerStruct(e, 1, 1, func(e *wire.Encoder) { e.Bytes([]byte("caps")); e.U8(0) })
		encodeReqID(e, cephmds.MetaReqID{Name: cephmds.EntityName{Type: 8, Num: 4100}, TID: 1})
		peerStruct(e, 1, 1, func(e *wire.Encoder) { e.Bytes(nil); e.U8(1) })
	})
}

func sampleTableClients() []byte {
	return peerRaw(func(e *wire.Encoder) {
		e.U32(2)
		e.U8(1)
		e.U32(2)
		e.U64(5)
		e.U64(9)
		e.U8(0)
		e.U32(0)
	})
}

func sampleClientMap() []byte {
	return peerRaw(func(e *wire.Encoder) {
		e.U32(2)
		for _, client := range []int64{-5, 4100} {
			e.U64(uint64(client))
			e.U8(8)
			e.U64(uint64(client))
			codec.EncodeAddress(e, ceph.Address{Type: 2, Nonce: 77})
		}
	})
}

func sampleClientMetadata() []byte {
	return peerRaw(func(e *wire.Encoder) {
		e.U32(1)
		e.U64(4100)
		peerStruct(e, 3, 1, func(e *wire.Encoder) { e.U32(0); e.U32(0); peerStruct(e, 1, 1, func(e *wire.Encoder) { e.U32(0) }) })
	})
}

func sampleStringSnap(e *wire.Encoder, name string, snap uint64) {
	peerStruct(e, 2, 2, func(e *wire.Encoder) { e.String(name); e.U64(snap) })
}

func sampleCacheRejoin() cephmds.CacheRejoin {
	peerReqID := func(e *wire.Encoder, tid uint64) {
		encodeReqID(e, cephmds.MetaReqID{Name: cephmds.EntityName{Type: 8, Num: 4100}, TID: tid})
		e.U32(2)
	}
	return cephmds.CacheRejoin{
		TID: 0, Op: cephmds.CacheRejoinStrong,
		StrongInodes: peerRaw(func(e *wire.Encoder) { e.U32(1); e.U64(3); e.U64(NoSnap); e.Raw(make([]byte, 20)) }),
		InodeBase:    []byte("base"),
		InodeLocks:   []byte("locks"),
		InodeScatterlocks: peerRaw(func(e *wire.Encoder) {
			e.U32(1)
			e.U64(3)
			e.Bytes([]byte("f"))
			e.Bytes(nil)
			e.Bytes([]byte("d"))
		}),
		AuthpinnedInodes: peerRaw(func(e *wire.Encoder) {
			e.U32(1)
			e.U64(3)
			e.U64(2)
			e.U32(2)
			peerReqID(e, 1)
			peerReqID(e, 2)
		}),
		FrozenAuthpinInodes: peerRaw(func(e *wire.Encoder) {
			e.U32(2)
			e.U64(3)
			e.U64(2)
			peerReqID(e, 1)
			e.U64(3)
			e.U64(5)
			peerReqID(e, 2)
		}),
		XlockedInodes: peerRaw(func(e *wire.Encoder) {
			e.U32(1)
			e.U64(3)
			e.U64(2)
			e.U32(2)
			e.U32(0xffffffff)
			peerReqID(e, 1)
			e.U32(128)
			peerReqID(e, 2)
		}),
		WrlockedInodes: peerRaw(func(e *wire.Encoder) {
			e.U32(1)
			e.U64(3)
			e.U64(2)
			e.U32(1)
			e.U32(64)
			e.U32(1)
			peerReqID(e, 3)
		}),
		CapExports: peerRaw(func(e *wire.Encoder) {
			e.U32(1)
			e.U64(3)
			e.U32(1)
			e.U64(4100)
			peerStruct(e, 2, 1, func(e *wire.Encoder) { e.String("opaque cap") })
		}),
		ClientMap:      sampleClientMap(),
		ImportedCaps:   []byte("imported"),
		StrongDirfrags: peerRaw(func(e *wire.Encoder) { e.U32(1); e.U64(1); e.U32(0); e.U32(7); e.U8(1) }),
		DirfragBases:   peerRaw(func(e *wire.Encoder) { e.U32(1); e.U64(1); e.U32(0); e.Bytes([]byte("dir")) }),
		Weak: peerRaw(func(e *wire.Encoder) {
			e.U32(1)
			e.U64(1)
			e.U32(2)
			sampleStringSnap(e, "a", 5)
			e.U64(2)
			e.U64(9)
			sampleStringSnap(e, "a", NoSnap)
			e.U64(2)
			e.U64(10)
		}),
		WeakDirfrags: peerRaw(func(e *wire.Encoder) { e.U32(2); e.U64(1); e.U32(0); e.U64(1); e.U32(0x01000000) }),
		WeakInodes:   peerRaw(func(e *wire.Encoder) { e.U32(2); e.U64(3); e.U64(5); e.U64(3); e.U64(NoSnap) }),
		StrongDentries: peerRaw(func(e *wire.Encoder) {
			e.U32(1)
			e.U64(1)
			e.U32(0)
			e.U32(1)
			sampleStringSnap(e, "b", NoSnap)
			e.Raw(make([]byte, 33))
			e.String("alt")
		}),
		AuthpinnedDentries: peerRaw(func(e *wire.Encoder) {
			e.U32(1)
			e.U64(1)
			e.U32(0)
			e.U32(1)
			sampleStringSnap(e, "c", NoSnap)
			e.U32(1)
			peerReqID(e, 4)
		}),
		XlockedDentries: peerRaw(func(e *wire.Encoder) {
			e.U32(1)
			e.U64(1)
			e.U32(0)
			e.U32(1)
			sampleStringSnap(e, "d", 7)
			peerReqID(e, 5)
		}),
		ClientMetadataMap: sampleClientMetadata(),
	}
}

func sampleAncestors() []cephmds.Backpointer {
	return []cephmds.Backpointer{{DirIno: 0x10000000001, Name: "leaf", Version: 12}, {DirIno: 1, Name: "dir", Version: 4}}
}

// samplePeerMessages returns one representative value of every inter-rank message.
func samplePeerMessages() map[string]cephmds.PeerMessage {
	a, b, c := cephmds.DirFrag{Ino: 0x10000000001, Frag: 0x01800000}, cephmds.DirFrag{Ino: 0x10000000002}, cephmds.DirFrag{Ino: 0x10000000002, Frag: 0x01000000}
	reqA, reqB := cephmds.MetaReqID{Name: cephmds.EntityName{Type: 8, Num: 4100}, TID: 17}, cephmds.MetaReqID{Name: cephmds.EntityName{Type: 2, Num: 1}, TID: 3}
	rejoin := sampleCacheRejoin()
	return map[string]cephmds.PeerMessage{
		"peer":         {PeerRequest: &cephmds.PeerRequest{TID: 19, ReqID: reqA, Attempt: 3, Op: -7, Flags: 2, LockType: 4, Object: cephmds.RankObject{Ino: 91, Name: "obj"}, AuthPins: []cephmds.RankObject{{DirFrag: a, Name: "pin", Snap: 5}}, Source: cephmds.FilePath{Ino: 1, Path: "src"}, Destination: cephmds.FilePath{Ino: 2, Path: "dst"}, Witnesses: []int32{-1, 2}, Inode: []byte{7}, InodeVersion: 3, SourceRank: -1, Stray: []byte{1}, SourceSnap: []byte{2}, DestinationSnap: []byte{3}, AlternateName: "alt"}},
		"lock":         {Lock: &cephmds.Lock{TID: 53, ReqID: reqB, Action: -2, Asker: 7, Data: []byte("lock")}},
		"caps":         {InodeFileCaps: &cephmds.InodeFileCaps{TID: 2, Ino: 90, Caps: 17}},
		"table":        {TableRequest: &cephmds.TableRequest{TID: 91, Table: 1, Op: -4, ReqID: 37, Body: []byte("table")}},
		"heartbeat":    {Heartbeat: &cephmds.Heartbeat{TID: 2, Beat: -5, Load: cephmds.RankLoad{Auth: [5]float64{1, 2}, CPU: 3.5}, Imports: []cephmds.RankImport{{Rank: 2, Load: 1.5}}}},
		"ping":         {RankPing: &cephmds.RankPing{TID: 3, Sequence: 53}},
		"metrics":      {RankMetrics: &cephmds.RankMetrics{Rank: 1, Sequence: 53}},
		"scrub":        {Scrub: &cephmds.Scrub{Ino: 22, Tag: "tag", Origin: 19, Flags: 1}},
		"stats":        {ScrubStats: &cephmds.ScrubStats{Epoch: 14, Tags: []byte{1, 0, 0, 0, 1, 0, 0, 0, 'x'}, Update: true, Aborting: true}},
		"listing":      {QuiesceListing: &cephmds.QuiesceListing{Origin: 49, Epoch: 7, Version: 12, Age: 73}},
		"ack":          {QuiesceAck: &cephmds.QuiesceAck{Origin: 49, Epoch: 7, Version: 12}},
		"rank-request": {RankRequest: &cephmds.RankRequest{TID: 71, Request: cephmds.ClientRequest{Ino: 9, Op: 2}}},
		"rank-reply":   {RankReply: &cephmds.RankReply{TID: 71, Reply: cephmds.ClientReply{ReplyHead: cephmds.ReplyHead{Op: 2, Result: -2}}}},
		"resolve": {Resolve: &cephmds.Resolve{
			Subtrees:         []cephmds.SubtreeBounds{{Root: cephmds.DirFrag{Ino: 1}}, {Root: a, Bounds: []cephmds.DirFrag{c, b}}},
			AmbiguousImports: []cephmds.SubtreeBounds{{Root: b, Bounds: []cephmds.DirFrag{a}}},
			PeerRequests:     samplePeerRequests(), TableClients: sampleTableClients(),
		}},
		"resolve-ack": {ResolveAck: &cephmds.ResolveAck{
			Commit: []cephmds.ResolveCommit{{ReqID: reqB}, {ReqID: reqA, Data: []byte("rollback")}},
			Abort:  []cephmds.MetaReqID{reqA, reqB},
		}},
		"cache-rejoin": {CacheRejoin: &rejoin},
		"discover": {Discover: &cephmds.Discover{TID: 77, BaseIno: a.Ino, BaseFrag: a.Frag, SnapID: NoSnap,
			Want: cephmds.FilePath{Path: "sub/leaf"}, PathLocked: true}},
		"discover-reply": {DiscoverReply: &cephmds.DiscoverReply{TID: 77, BaseIno: a.Ino, BaseFrag: a.Frag, PathLocked: true,
			WantedSnapID: NoSnap, ErrorDentry: true, ErrorDentryName: "missing", DirAuthHint: 1, Unsolicited: true,
			StartsWith: 1, Trace: []byte("trace")}},
		"dir-update": {DirUpdate: &cephmds.DirUpdate{FromMDS: 1, DirFrag: a, DirRep: 2, Discover: 5, DirRepBy: []int32{0, 2},
			Path: cephmds.FilePath{Ino: 1, Path: "dir/sub"}}},
		"cache-expire": {CacheExpire: &cephmds.CacheExpire{From: 1, Realms: []cephmds.ExpireRealm{
			{Root: cephmds.DirFrag{Ino: 1}, Inodes: []cephmds.ExpireInode{{Ino: 3, Snap: 5, Nonce: 4}, {Ino: 3, Snap: NoSnap, Nonce: 3}},
				Dirs:     []cephmds.ExpireDir{{DirFrag: b, Nonce: 5}},
				Dentries: []cephmds.ExpireDentries{{DirFrag: a, Dentries: []cephmds.ExpireDentry{{Name: "y", Last: 8, Nonce: 7}, {Name: "z", Last: NoSnap, Nonce: 6}}}}},
			{Root: a, Dentries: []cephmds.ExpireDentries{{DirFrag: c, Dentries: []cephmds.ExpireDentry{{Name: "x", Last: NoSnap, Nonce: 8}}}}},
		}}},
		"dentry-unlink": {DentryUnlink: &cephmds.DentryUnlink{DirFrag: a, Name: "victim", Stray: []byte("stray")}},
		"dentry-link": {DentryLink: &cephmds.DentryLink{Subtree: cephmds.DirFrag{Ino: 1}, DirFrag: a, Name: "linked", IsPrimary: true,
			Replica: []byte("replica")}},
		"fragment-notify": {FragmentNotify: &cephmds.FragmentNotify{TID: 91, BaseDirFrag: a, Bits: -2, Base: []byte("base"),
			AckWanted: true}},
		"fragment-notify-ack": {FragmentNotifyAck: &cephmds.FragmentNotifyAck{TID: 91, BaseDirFrag: c, Bits: 3}},
		"find-ino":            {FindIno: &cephmds.FindIno{RequestTID: 15, Ino: 0x1000000000b}},
		"find-ino-reply":      {FindInoReply: &cephmds.FindInoReply{RequestTID: 15, Path: cephmds.FilePath{Ino: 1, Path: "dir/found"}}},
		"open-ino":            {OpenIno: &cephmds.OpenIno{TID: 33, Ino: 0x1000000000c, Ancestors: sampleAncestors()}},
		"open-ino-reply": {OpenInoReply: &cephmds.OpenInoReply{TID: 33, Ino: 0x1000000000c, Ancestors: sampleAncestors(),
			Hint: 2, Error: -2}},
		"snap-update": {SnapUpdate: &cephmds.SnapUpdate{TID: 44, Ino: 0x1000000000d, SnapOp: 3, SnapBlob: []byte("snap")}},
		"export-dir-discover": {ExportDirDiscover: &cephmds.ExportDirDiscover{TID: 101, DirFrag: a,
			Path: cephmds.FilePath{Ino: 1, Path: "dir/sub"}}},
		"export-dir-discover-ack": {ExportDirDiscoverAck: &cephmds.ExportDirDiscoverAck{TID: 101, DirFrag: a}},
		"export-dir-cancel":       {ExportDirCancel: &cephmds.ExportDirCancel{TID: 101, DirFrag: a}},
		"export-dir-prep": {ExportDirPrep: &cephmds.ExportDirPrep{TID: 101, DirFrag: a, BaseDir: []byte("base"),
			Bounds: []cephmds.DirFrag{c, b}, Traces: [][]byte{[]byte("one"), nil}, Bystanders: []int32{1, 3}}},
		"export-dir-prep-ack": {ExportDirPrepAck: &cephmds.ExportDirPrepAck{TID: 101, DirFrag: a, Success: true}},
		"export-dir": {ExportDir: &cephmds.ExportDir{TID: 101, DirFrag: a, Bounds: []cephmds.DirFrag{c, b}, ExportData: []byte("data"),
			ClientMap: []byte("clients")}},
		"export-dir-ack": {ExportDirAck: &cephmds.ExportDirAck{TID: 101, DirFrag: a, ImportedCaps: []byte("caps")}},
		"export-dir-notify": {ExportDirNotify: &cephmds.ExportDirNotify{TID: 101, Base: a, Ack: true,
			OldAuth: cephmds.Authority{First: 0, Second: -2}, NewAuth: cephmds.Authority{First: 0, Second: 1}, Bounds: []cephmds.DirFrag{c, b}}},
		"export-dir-notify-ack": {ExportDirNotifyAck: &cephmds.ExportDirNotifyAck{TID: 101, DirFrag: a,
			NewAuth: cephmds.Authority{First: 1, Second: -2}}},
		"export-dir-finish": {ExportDirFinish: &cephmds.ExportDirFinish{TID: 101, DirFrag: a, Last: true}},
		"export-caps": {ExportCaps: &cephmds.ExportCaps{Ino: 0x1000000000f, Caps: []byte("caps"), ClientMap: sampleClientMap(),
			ClientMetadata: sampleClientMetadata()}},
		"export-caps-ack": {ExportCapsAck: &cephmds.ExportCapsAck{Ino: 0x1000000000f, Caps: []byte("ack")}},
		"gather-caps":     {GatherCaps: &cephmds.GatherCaps{Ino: 0x10000000010}},
	}
}

// peerValue returns the one message a PeerMessage holds.
func peerValue(t *testing.T, p cephmds.PeerMessage) reflect.Value {
	t.Helper()
	var set []reflect.Value
	v := reflect.ValueOf(p)
	for i := range v.NumField() {
		if !v.Field(i).IsNil() {
			set = append(set, v.Field(i).Elem())
		}
	}
	if len(set) != 1 {
		t.Fatalf("%d messages set", len(set))
	}
	return set[0]
}

func TestPeerMessagesRoundTripEveryMessage(t *testing.T) {
	samples := samplePeerMessages()
	covered := map[string]bool{}
	types := map[uint16]bool{}
	for name, p := range samples {
		t.Run(name, func(t *testing.T) {
			m, err := EncodePeerMessage(p, wire.DefaultLimit)
			if err != nil {
				t.Fatal(err)
			}
			h := peerHeaders[m.Type]
			if m.Version != h[0] || m.CompatVersion != h[1] || m.Priority != 127 || len(m.Middle) != 0 || len(m.Data) != 0 {
				t.Fatalf("envelope %+v", m)
			}
			got, known, err := DecodePeerMessage(m, wire.DefaultLimit)
			if err != nil || !known {
				t.Fatal(known, err)
			}
			if !reflect.DeepEqual(got, p) {
				t.Fatalf("round trip differs:\n got  %+v\n want %+v", peerValue(t, got), peerValue(t, p))
			}
			if again, err := EncodePeerMessage(got, wire.DefaultLimit); err != nil || !bytes.Equal(again.Front, m.Front) || again.Transaction != m.Transaction {
				t.Fatal("re-encoding differs", err)
			}
			covered[peerValue(t, p).Type().Name()] = true
			types[m.Type] = true
		})
	}
	if len(covered) != reflect.TypeOf(cephmds.PeerMessage{}).NumField() || len(types) != len(peerHeaders) {
		t.Fatalf("samples cover %d of %d messages and %d of %d types", len(covered), reflect.TypeOf(cephmds.PeerMessage{}).NumField(), len(types), len(peerHeaders))
	}
}

func TestPeerMessagesRefuseMalformedEnvelopes(t *testing.T) {
	rankNames := map[string]string{
		"peer": "MMDSPeerRequest", "lock": "MLock", "caps": "MInodeFileCaps",
		"table": "MMDSTableRequest", "heartbeat": "MHeartbeat", "ping": "MMDSPing",
		"metrics": "MMDSMetrics", "scrub": "MMDSScrub", "stats": "MMDSScrubStats",
		"listing": "MMDSQuiesceDbListing", "ack": "MMDSQuiesceDbAck",
		"rank-request": "MClientRequest", "rank-reply": "MClientReply",
	}
	for name, p := range samplePeerMessages() {
		t.Run(name, func(t *testing.T) {
			m, err := EncodePeerMessage(p, wire.DefaultLimit)
			if err != nil {
				t.Fatal(err)
			}
			rankName := rankNames[name]
			decode := func(m message.Message, limit uint32) error {
				got, known, err := DecodePeerMessage(m, limit)
				if !known || err != nil && got != (cephmds.PeerMessage{}) {
					t.Fatalf("known=%v, decoded %+v on error %v", known, got, err)
				}
				if err != nil && (!errors.Is(err, message.ErrFrame) || rankName != "" && !strings.Contains(err.Error(), rankName+":")) {
					t.Fatalf("want frame error naming %s, got %v", rankName, err)
				}
				return err
			}
			for cut := range len(m.Front) {
				short := m
				short.Front = m.Front[:cut]
				if decode(short, 0) == nil {
					t.Fatalf("front truncated to %d bytes decoded", cut)
				}
			}
			long := m
			long.Front = append(bytes.Clone(m.Front), 0)
			if decode(long, 0) == nil {
				t.Fatal("trailing byte decoded")
			}
			for _, header := range [][2]uint16{{m.Version + 1, m.CompatVersion}, {m.Version, m.CompatVersion + 1}, {m.Version, 0}} {
				other := m
				other.Version, other.CompatVersion = header[0], header[1]
				if err := decode(other, 0); !errors.Is(err, cephmds.ErrPeerMessageVersion) || !errors.Is(err, wire.ErrVersion) {
					t.Fatalf("header %d/%d: %v", header[0], header[1], err)
				}
			}
			for _, segment := range []string{"middle", "data"} {
				other := m
				if segment == "middle" {
					other.Middle = []byte{1}
				} else {
					if p.RankRequest != nil {
						continue
					}
					other.Data = []byte{1}
				}
				if err := decode(other, 0); !errors.Is(err, message.ErrFrame) {
					t.Fatalf("%s segment: %v", segment, err)
				}
			}
			limit := uint32(m.FrameSize())
			if err := decode(m, limit); err != nil {
				t.Fatal("exact limit refused", err)
			}
			if err := decode(m, limit-1); !errors.Is(err, wire.ErrLimit) {
				t.Fatal("over-limit frame decoded", err)
			}
			if _, err := EncodePeerMessage(p, limit-1); !errors.Is(err, cephmds.ErrPeerMessageContent) || !errors.Is(err, wire.ErrLimit) {
				t.Fatal("over-limit frame encoded", err)
			}
			if _, err := EncodePeerMessage(p, limit); err != nil {
				t.Fatal("exact limit refused on encode", err)
			}
		})
	}
}

func TestPeerMessagesRefuseContentThePinnedEncoderCannotWrite(t *testing.T) {
	a, b := cephmds.DirFrag{Ino: 2}, cephmds.DirFrag{Ino: 1}
	bad := map[string]cephmds.PeerMessage{
		"unsorted subtrees":         {Resolve: &cephmds.Resolve{Subtrees: []cephmds.SubtreeBounds{{Root: a}, {Root: b}}}},
		"repeated ambiguous import": {Resolve: &cephmds.Resolve{AmbiguousImports: []cephmds.SubtreeBounds{{Root: a}, {Root: a}}}},
		"truncated peer requests":   {Resolve: &cephmds.Resolve{PeerRequests: samplePeerRequests()[:20]}},
		"trailing table clients":    {Resolve: &cephmds.Resolve{TableClients: append(sampleTableClients(), 0)}},
		"unsorted commits": {ResolveAck: &cephmds.ResolveAck{Commit: []cephmds.ResolveCommit{
			{ReqID: cephmds.MetaReqID{Name: cephmds.EntityName{Type: 8, Num: 1}}}, {ReqID: cephmds.MetaReqID{Name: cephmds.EntityName{Type: 8, Num: -1}}}}}},
		"rejoin op 0":          {CacheRejoin: &cephmds.CacheRejoin{}},
		"rejoin op 4":          {CacheRejoin: &cephmds.CacheRejoin{Op: 4}},
		"unsorted weak inodes": {CacheRejoin: &cephmds.CacheRejoin{Op: 1, WeakInodes: peerRaw(func(e *wire.Encoder) { e.U32(2); e.U64(3); e.U64(9); e.U64(3); e.U64(5) })}},
		"unsorted signed lock keys": {CacheRejoin: &cephmds.CacheRejoin{Op: 1, XlockedInodes: peerRaw(func(e *wire.Encoder) {
			e.U32(1)
			e.U64(3)
			e.U64(2)
			e.U32(2)
			e.U32(1)
			e.Raw(make([]byte, 21))
			e.U32(0xffffffff)
			e.Raw(make([]byte, 21))
		})}},
		"string snap version": {CacheRejoin: &cephmds.CacheRejoin{Op: 1, Weak: peerRaw(func(e *wire.Encoder) {
			e.U32(1)
			e.U64(1)
			e.U32(1)
			peerStruct(e, 3, 2, func(e *wire.Encoder) { e.String("a"); e.U64(1) })
			e.Raw(make([]byte, 16))
		})}},
		"legacy client address": {CacheRejoin: &cephmds.CacheRejoin{Op: 1, ClientMap: peerRaw(func(e *wire.Encoder) {
			e.U32(1)
			e.U64(1)
			e.U8(8)
			e.U64(1)
			e.U8(0)
			e.Raw(make([]byte, 5))
		})}},
		"client metadata compat":        {ExportCaps: &cephmds.ExportCaps{ClientMetadata: peerRaw(func(e *wire.Encoder) { e.U32(1); e.U64(1); peerStruct(e, 3, 2, func(*wire.Encoder) {}) })}},
		"client map count over entries": {ExportCaps: &cephmds.ExportCaps{ClientMap: peerRaw(func(e *wire.Encoder) { e.U32(5); e.U64(1) })}},
		"unsorted dir_rep_by":           {DirUpdate: &cephmds.DirUpdate{DirRepBy: []int32{2, 0}}},
		"repeated bystanders":           {ExportDirPrep: &cephmds.ExportDirPrep{Bystanders: []int32{1, 1}}},
		"unsorted realms":               {CacheExpire: &cephmds.CacheExpire{Realms: []cephmds.ExpireRealm{{Root: a}, {Root: b}}}},
		"unsorted expired dentries": {CacheExpire: &cephmds.CacheExpire{Realms: []cephmds.ExpireRealm{{Root: a, Dentries: []cephmds.ExpireDentries{{DirFrag: a,
			Dentries: []cephmds.ExpireDentry{{Name: "b"}, {Name: "a", Last: 9}}}}}}}},
		"no message":  {},
		"two message": {GatherCaps: &cephmds.GatherCaps{}, ExportCapsAck: &cephmds.ExportCapsAck{}},
	}
	for name, p := range bad {
		t.Run(name, func(t *testing.T) {
			if _, err := EncodePeerMessage(p, 0); !errors.Is(err, cephmds.ErrPeerMessageContent) {
				t.Fatalf("encoded: %v", err)
			}
		})
	}
	// The decoders refuse the same content on receipt.
	received := map[string]struct {
		typ   uint16
		front []byte
	}{
		"scrub duplicate fragments": {ceph.MDSScrubMessage, peerRaw(func(e *wire.Encoder) {
			e.U32(1)
			e.U64(22)
			e.U32(2)
			e.U32(0)
			e.U32(0)
			e.String("tag")
			e.U64(19)
			e.U32(1)
		})},
		"unsorted subtrees": {ceph.MDSResolveMessage, peerRaw(func(e *wire.Encoder) {
			encodeSubtrees(e, []cephmds.SubtreeBounds{{Root: a}, {Root: b}})
			e.U32(0)
			e.U32(0)
			e.U32(0)
		})},
		"rejoin op 4": {ceph.MDSCacheRejoinMessage, peerRaw(func(e *wire.Encoder) { e.U32(4); e.Raw(make([]byte, 4*20)) })},
		"bool 2":      {ceph.MDSExportDirFinishMessage, peerRaw(func(e *wire.Encoder) { encodeDirFrag(e, a); e.U8(2) })},
		"unsorted dir_rep_by": {ceph.MDSDirUpdateMessage, peerRaw(func(e *wire.Encoder) {
			e.U32(1)
			encodeDirFrag(e, a)
			e.U32(0)
			e.U32(0)
			encodeRankSet(e, []int32{2, 0})
			encodeFilePath(e, cephmds.FilePath{})
		})},
		"unsorted weak inodes": {ceph.MDSCacheRejoinMessage, peerRaw(func(e *wire.Encoder) {
			e.U32(1)
			for i := range 20 {
				if i == 15 {
					e.U32(2)
					e.U64(3)
					e.U64(9)
					e.U64(3)
					e.U64(5)
					continue
				}
				e.U32(0)
			}
		})},
	}
	for name, r := range received {
		t.Run("decode "+name, func(t *testing.T) {
			h := peerHeaders[r.typ]
			_, known, err := DecodePeerMessage(message.Message{Type: r.typ, Version: h[0], CompatVersion: h[1], Front: r.front}, 0)
			if !known || !errors.Is(err, cephmds.ErrPeerMessageContent) {
				t.Fatal(known, err)
			}
		})
	}
}

func TestPeerMessageCountsAreBoundedBeforeAllocation(t *testing.T) {
	huge := peerRaw(func(e *wire.Encoder) {
		e.U32(1)
		encodeDirFrag(e, cephmds.DirFrag{})
		e.U32(0)
		e.U32(0)
		e.U32(0xffffffff)
	})
	_, _, err := DecodePeerMessage(message.Message{Type: ceph.MDSDirUpdateMessage, Version: 1, CompatVersion: 1, Front: huge}, 0)
	if !errors.Is(err, wire.ErrLimit) {
		t.Fatal(err)
	}
	// A count the remaining bytes could hold but above MaxPeerEntries.
	front := peerRaw(func(e *wire.Encoder) {
		e.U32(0)
		e.U32(MaxPeerEntries + 1)
		e.Raw(make([]byte, 24*(MaxPeerEntries+1)))
	})
	_, _, err = DecodePeerMessage(message.Message{Type: ceph.MDSCacheExpireMessage, Version: 1, CompatVersion: 1, Front: front}, 64<<20)
	if !errors.Is(err, wire.ErrLimit) {
		t.Fatal(err)
	}
	_, _, err = DecodePeerMessage(message.Message{Type: ceph.MDSExportCapsAckMessage, Version: 1, CompatVersion: 1, Front: []byte{1, 0, 0, 0, 0, 0, 0, 0, 9, 0, 0, 0, 1}}, 0)
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
}

func TestDecodePeerMessageLeavesOtherTypesRaw(t *testing.T) {
	for _, typ := range []uint16{0x205, 0x20a, 0x302, 0x454, 0x455, ceph.MDSMapMessage, 0x504} {
		p, known, err := DecodePeerMessage(message.Message{Type: typ, Version: 1, CompatVersion: 1, Front: []byte{1}}, 0)
		if known || err != nil || !reflect.DeepEqual(p, cephmds.PeerMessage{}) {
			t.Fatal(typ, known, err)
		}
	}
}

func TestDecodedPeerMessageOwnsItsBytes(t *testing.T) {
	m, err := EncodePeerMessage(samplePeerMessages()["cache-rejoin"], 0)
	if err != nil {
		t.Fatal(err)
	}
	p, _, err := DecodePeerMessage(m, 0)
	if err != nil {
		t.Fatal(err)
	}
	want := bytes.Clone(p.CacheRejoin.ClientMap)
	for i := range m.Front {
		m.Front[i] = 0xee
	}
	if !bytes.Equal(p.CacheRejoin.ClientMap, want) {
		t.Fatal("decoded raw set aliases the message front")
	}
}

func TestEncodeMDSMapMessageCarriesTheMapUnchanged(t *testing.T) {
	blob, _ := testMDSMap()
	want := testMDSMessage(blob)
	m, err := EncodeMDSMapMessage(ceph.FSID(want.Front[:16]), blob, "wire-map-name", 0)
	if err != nil || !bytes.Equal(m.Front, want.Front) {
		t.Fatal("map envelope changed", err)
	}
	m, err = EncodeMDSMapMessage([16]byte{1}, nil, "", 0)
	if !errors.Is(err, cephmds.ErrPeerMessageContent) {
		t.Fatal("empty map encoded", m, err)
	}
}

// TestPeerDirFragsOrderAsFragT checks the frag_t order of dirfrag keys: by
// value, then bit count. Frag 0/2 (0x02000000) sorts before 1/1
// (0x01800000) although its encoded word is larger.
func TestPeerDirFragsOrderAsFragT(t *testing.T) {
	left, right := cephmds.DirFrag{Ino: 1, Frag: 0x02000000}, cephmds.DirFrag{Ino: 1, Frag: 0x01800000}
	coarse := cephmds.DirFrag{Ino: 1, Frag: 0x01000000} // value 0, 1 bit: before 0/2
	sorted := []cephmds.SubtreeBounds{{Root: coarse}, {Root: left}, {Root: right}}
	m, err := EncodePeerMessage(cephmds.PeerMessage{Resolve: &cephmds.Resolve{Subtrees: sorted}}, 0)
	if err != nil {
		t.Fatal("frag_t order refused", err)
	}
	if _, _, err := DecodePeerMessage(m, 0); err != nil {
		t.Fatal("frag_t order refused on receipt", err)
	}
	unsorted := []cephmds.SubtreeBounds{{Root: coarse}, {Root: right}, {Root: left}}
	if _, err := EncodePeerMessage(cephmds.PeerMessage{Resolve: &cephmds.Resolve{Subtrees: unsorted}}, 0); !errors.Is(err, cephmds.ErrPeerMessageContent) {
		t.Fatal("encoded-word order encoded", err)
	}
	front := peerRaw(func(e *wire.Encoder) {
		encodeSubtrees(e, unsorted)
		e.U32(0)
		e.U32(0)
		e.U32(0)
	})
	if _, _, err := DecodePeerMessage(message.Message{Type: ceph.MDSResolveMessage, Version: 1, CompatVersion: 1, Front: front}, 0); !errors.Is(err, cephmds.ErrPeerMessageContent) {
		t.Fatal("encoded-word order decoded", err)
	}
	weak := peerRaw(func(e *wire.Encoder) { e.U32(2); encodeDirFrag(e, left); encodeDirFrag(e, right) })
	if _, err := EncodePeerMessage(cephmds.PeerMessage{CacheRejoin: &cephmds.CacheRejoin{Op: cephmds.CacheRejoinWeak, WeakDirfrags: weak}}, 0); err != nil {
		t.Fatal("raw dirfrag set in frag_t order refused", err)
	}
}

// TestDecodedPeerFieldsDoNotShareCapacity appends to every byte field of a
// decoded MMDSCacheRejoin and requires the other fields unchanged.
func TestDecodedPeerFieldsDoNotShareCapacity(t *testing.T) {
	m, err := EncodePeerMessage(samplePeerMessages()["cache-rejoin"], 0)
	if err != nil {
		t.Fatal(err)
	}
	p, _, err := DecodePeerMessage(m, 0)
	if err != nil {
		t.Fatal(err)
	}
	sets := cacheRejoinSets(p.CacheRejoin)
	for i, s := range sets {
		want := make([][]byte, len(sets))
		for j, other := range sets {
			want[j] = bytes.Clone(*other)
		}
		_ = append(*s, bytes.Repeat([]byte{0xee}, 64)...)
		for j, other := range sets {
			if j != i && !bytes.Equal(*other, want[j]) {
				t.Fatalf("appending to set %d wrote set %d", i, j)
			}
		}
	}
}

// TestPeerDecodersRefuseNestedVersionsAsContent requires a nested structure
// or filepath at a version the pinned encoder does not write to be refused
// on receipt as content (ErrPeerMessageContent wrapping wire.ErrVersion), as
// the encoders refuse it, and not as a header version.
func TestPeerDecodersRefuseNestedVersionsAsContent(t *testing.T) {
	received := map[string]struct {
		typ   uint16
		front []byte
	}{
		"filepath version 2": {ceph.MDSFindInoReplyMessage, peerRaw(func(e *wire.Encoder) { e.U64(1); e.U8(2); e.U64(1); e.String("a") })},
		"backpointer 3/2": {ceph.MDSOpenInoMessage, peerRaw(func(e *wire.Encoder) {
			e.U64(1)
			e.U32(1)
			peerStruct(e, 3, 2, func(e *wire.Encoder) { e.U64(1); e.String("a"); e.U64(1) })
		})},
		"client metadata 3/2": {ceph.MDSExportCapsMessage, peerRaw(func(e *wire.Encoder) {
			e.U64(1)
			e.U32(0)
			e.U32(0)
			e.U32(1)
			e.U64(1)
			peerStruct(e, 3, 2, func(*wire.Encoder) {})
		})},
		"string snap 3/2": {ceph.MDSCacheRejoinMessage, peerRaw(func(e *wire.Encoder) {
			e.U32(1)
			for i := range 20 {
				if i == 13 {
					e.U32(1)
					e.U64(1)
					e.U32(1)
					peerStruct(e, 3, 2, func(e *wire.Encoder) { e.String("a"); e.U64(1) })
					e.Raw(make([]byte, 16))
					continue
				}
				e.U32(0)
			}
		})},
	}
	for name, r := range received {
		t.Run(name, func(t *testing.T) {
			h := peerHeaders[r.typ]
			_, _, err := DecodePeerMessage(message.Message{Type: r.typ, Version: h[0], CompatVersion: h[1], Front: r.front}, 0)
			if !errors.Is(err, cephmds.ErrPeerMessageContent) || !errors.Is(err, wire.ErrVersion) || errors.Is(err, cephmds.ErrPeerMessageVersion) {
				t.Fatal(err)
			}
		})
	}
}

// TestPeerEncodersRefuseOversizedContentBeforeBuilding requires an encoder
// to count every variable part before it builds the front: a message whose
// decoded collections alone exceed the limit is refused without growing an
// encoding.
func TestPeerEncodersRefuseOversizedContentBeforeBuilding(t *testing.T) {
	many := make([]cephmds.SubtreeBounds, 1<<16)
	realms := make([]cephmds.ExpireRealm, 1<<16)
	for i := range many {
		many[i].Root = cephmds.DirFrag{Ino: uint64(i + 1)}
		realms[i].Root = many[i].Root
	}
	ranks := make([]int32, 1<<18)
	for i := range ranks {
		ranks[i] = int32(i)
	}
	const limit = 1 << 16
	for name, encode := range map[string]func() error{
		"resolve subtrees": func() error { _, err := EncodeResolve(cephmds.Resolve{Subtrees: many}, limit); return err },
		"resolve ambiguous": func() error {
			_, err := EncodeResolve(cephmds.Resolve{AmbiguousImports: many}, limit)
			return err
		},
		"dir_rep_by": func() error { _, err := EncodeDirUpdate(cephmds.DirUpdate{DirRepBy: ranks}, limit); return err },
		"prep bystanders": func() error {
			_, err := EncodeExportDirPrep(cephmds.ExportDirPrep{Bystanders: ranks}, limit)
			return err
		},
		"cache expire realms": func() error { _, err := EncodeCacheExpire(cephmds.CacheExpire{Realms: realms}, limit); return err },
	} {
		t.Run(name, func(t *testing.T) {
			if err := encode(); !errors.Is(err, cephmds.ErrPeerMessageContent) || !errors.Is(err, wire.ErrLimit) {
				t.Fatal(err)
			}
			measured := alloctest.Bytes(1, func() { _ = encode() })
			if grown := measured; grown > limit/4 {
				t.Fatalf("%d bytes allocated before the refusal", grown)
			}
		})
	}
}

// TestPeerEncoderSizeChecksAreExact encodes every sample at the exact frame
// limit and one byte below, with and without its raw collections, so a size
// check that overcounts or undercounts a part fails.
func TestPeerEncoderSizeChecksAreExact(t *testing.T) {
	samples := samplePeerMessages()
	samples["resolve without raw"] = cephmds.PeerMessage{Resolve: &cephmds.Resolve{Subtrees: samples["resolve"].Resolve.Subtrees}}
	samples["rejoin without raw"] = cephmds.PeerMessage{CacheRejoin: &cephmds.CacheRejoin{Op: cephmds.CacheRejoinAck}}
	samples["export caps without raw"] = cephmds.PeerMessage{ExportCaps: &cephmds.ExportCaps{Ino: 1}}
	for name, p := range samples {
		t.Run(name, func(t *testing.T) {
			m, err := EncodePeerMessage(p, 0)
			if err != nil {
				t.Fatal(err)
			}
			limit := uint32(m.FrameSize())
			if _, err := EncodePeerMessage(p, limit); err != nil {
				t.Fatal("exact limit refused", err)
			}
			if _, err := EncodePeerMessage(p, limit-1); !errors.Is(err, wire.ErrLimit) {
				t.Fatal("over-limit frame encoded", err)
			}
		})
	}
}

func TestRankFieldBounds(t *testing.T) {
	for _, p := range []cephmds.PeerMessage{
		{RankRequest: &cephmds.RankRequest{Request: cephmds.ClientRequest{Forward: 256}}},
		{RankRequest: &cephmds.RankRequest{Request: cephmds.ClientRequest{OwnerUID: 23}}},
		{Heartbeat: &cephmds.Heartbeat{Imports: []cephmds.RankImport{{Rank: 2}, {Rank: 1}}}},
		{RankMetrics: &cephmds.RankMetrics{Clients: []byte{255, 255, 255, 255}}},
		{ScrubStats: &cephmds.ScrubStats{Failures: []byte{1, 0, 0, 0, 0, 0, 0, 0, 255, 255, 255, 255}}},
		{QuiesceListing: &cephmds.QuiesceListing{Sets: []byte{255, 255, 255, 255}}},
		{QuiesceAck: &cephmds.QuiesceAck{Roots: []byte{1, 0, 0, 0}}},
	} {
		if _, err := EncodePeerMessage(p, 0); !errors.Is(err, cephmds.ErrPeerMessageContent) {
			t.Fatalf("%+v: %v", p, err)
		}
	}
}

func TestRankMetricsCompatibility(t *testing.T) {
	// Synthetic metrics_message_t from v20.2.4 and v21.2.2 src/mds/MDSPerfMetricTypes.h.
	for _, version := range []uint8{1, 2, 3} {
		var b, front wire.Encoder
		b.U64(53)
		b.U32(7)
		b.U32(0) // client metrics
		if version >= 2 {
			b.U32(0) // subvolume metrics
		}
		if version >= 3 {
			var rank wire.Encoder
			rank.U64(12)
			rank.U64(34)
			b.Struct(1, 1, rank.Data)
		}
		front.Struct(version, 1, b.Data)
		m := message.Message{Type: ceph.MDSMetricsMessage, Version: 1, CompatVersion: 1, Transaction: 91, Front: front.Data}
		got, known, err := DecodePeerMessage(m, 0)
		want := &cephmds.RankMetrics{TID: 91, Sequence: 53, Rank: 7}
		if err != nil || !known || !reflect.DeepEqual(got.RankMetrics, want) {
			t.Fatalf("version %d: %+v %v", version, got.RankMetrics, err)
		}
		for name, bad := range map[string][]byte{
			"incompatible":     append([]byte{version, 2}, front.Data[2:]...),
			"truncated":        front.Data[:len(front.Data)-1],
			"outside envelope": append(bytes.Clone(front.Data), 0),
			"short prefix":     peerRaw(func(e *wire.Encoder) { e.Struct(version, 1, b.Data[:15]) }),
			"v1 trailing":      peerRaw(func(e *wire.Encoder) { e.Struct(1, 1, append(bytes.Clone(b.Data), 0)) }),
		} {
			m.Front = bad
			if _, _, err := DecodePeerMessage(m, 0); err == nil {
				t.Fatalf("version %d accepted %s", version, name)
			}
		}
	}
}

func TestScrubHeader(t *testing.T) {
	const dirty = 1 << 4
	for _, flags := range []uint32{0, 15, dirty, dirty | 15} {
		want := cephmds.PeerMessage{Scrub: &cephmds.Scrub{TID: 71, Op: 1, Tag: "dir", Flags: flags}}
		m, err := EncodePeerMessage(want, 0)
		version := uint16(1)
		if flags&dirty != 0 {
			version = 2
		}
		if err != nil || m.Version != version || m.CompatVersion != version {
			t.Fatalf("flags %#x: header %d/%d, %v", flags, m.Version, m.CompatVersion, err)
		}
		for _, v := range []uint16{1, 2} {
			m.Version, m.CompatVersion = v, v
			got, known, err := DecodePeerMessage(m, 0)
			if !known {
				t.Fatal("unknown scrub")
			}
			if v < version {
				if !errors.Is(err, cephmds.ErrPeerMessageContent) || !errors.Is(err, message.ErrFrame) || got.Scrub != nil {
					t.Fatalf("dirty flag under 1/1: %+v %v", got.Scrub, err)
				}
			} else if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("version %d, flags %#x: %+v %v", v, flags, got.Scrub, err)
			}
		}
		m.CompatVersion = 1
		if _, _, err := DecodePeerMessage(m, 0); !errors.Is(err, cephmds.ErrPeerMessageVersion) {
			t.Fatalf("2/1 scrub: %v", err)
		}
	}
}
