package integration_test

import (
	"bytes"
	"testing"
)

func TestSetChunkGoRefsOrderAndTargetGate(t *testing.T) {
	a, b := setChunkGoRef{name: "a", hash: 0x00000001}, setChunkGoRef{name: "b", hash: 0x80000000}
	// Bit-reversed 0x80000000 (1) sorts before bit-reversed 0x00000001.
	if !bytes.Equal(setChunkGoRefs(3, a, b), setChunkGoRefs(3, b, a)) {
		t.Fatal("reference multiset depends on argument order")
	}
	two := setChunkGoRefs(3, a, b)
	if first, second := bytes.Index(two, []byte("\x01\x00\x00\x00b")), bytes.Index(two, []byte("\x01\x00\x00\x00a")); first < 0 || second < first {
		t.Fatal("hobject order not by bit-reversed hash")
	}
	one := setChunkGoRefs(3, a)
	if !bytes.Equal(one, setChunkRefsEncoding(1, "a", 1, 3)) {
		t.Fatal("single reference differs from the native checkpoint encoding")
	}
	target := nativeXattrSnapshot{Data: setChunkGoTargetData, Version: 5, Attributes: []nativeXattrEntry{{Name: []byte("chunk_refs"), Value: one}}}
	if !setChunkGoTargetHolds(target, one, 4) {
		t.Fatal("referenced target refused")
	}
	for name, c := range map[string]struct {
		s     nativeXattrSnapshot
		refs  []byte
		floor uint64
	}{
		"stale version":  {s: target, refs: one, floor: 5},
		"wrong refs":     {s: target, refs: two, floor: 4},
		"missing refs":   {s: nativeXattrSnapshot{Data: setChunkGoTargetData, Version: 5}, refs: one, floor: 4},
		"refs not gone":  {s: target, refs: nil, floor: 4},
		"changed bytes":  {s: nativeXattrSnapshot{Data: []byte("x"), Version: 5, Attributes: target.Attributes}, refs: one, floor: 4},
		"absent target":  {s: nativeXattrSnapshot{Code: -2}, refs: nil, floor: 0},
		"failed observe": {s: nativeXattrSnapshot{Code: -5, Data: setChunkGoTargetData, Version: 9}, refs: nil, floor: 0},
	} {
		if setChunkGoTargetHolds(c.s, c.refs, c.floor) {
			t.Error("contradictory target observation accepted:", name)
		}
	}
	seeded := nativeXattrSnapshot{Data: setChunkGoSourceData, Version: 3, Seconds: 1700000000, Nanos: 5}
	// After UNSET_MANIFEST the version and mtime may move; deletion, emptied
	// or changed bytes, a version going back and a changed inventory may not.
	modified := seeded
	modified.Version, modified.Seconds, modified.Nanos = 4, setChunkGoUnsetSeconds, 0
	if !setChunkGoSourceKept(seeded, seeded) || !setChunkGoSourceKept(seeded, modified) {
		t.Fatal("kept source refused")
	}
	for name, after := range map[string]nativeXattrSnapshot{
		"deleted":        {Code: -2},
		"emptied":        {Version: 4},
		"changed bytes":  {Data: setChunkGoOtherData, Version: 4},
		"older version":  {Data: setChunkGoSourceData, Version: 2},
		"new xattr":      {Data: setChunkGoSourceData, Version: 4, Attributes: []nativeXattrEntry{{Name: []byte("k")}}},
		"failed observe": {Code: -5, Data: setChunkGoSourceData, Version: 4},
	} {
		if setChunkGoSourceKept(seeded, after) {
			t.Error("lost or changed source accepted after UNSET_MANIFEST:", name)
		}
	}
	if setChunkGoSourceKept(nativeXattrSnapshot{Code: -2}, nativeXattrSnapshot{Code: -2}) || setChunkGoSourceKept(nativeXattrSnapshot{}, nativeXattrSnapshot{}) {
		t.Error("absent or empty seed accepted as a kept source")
	}
	for name, mutate := range map[string]func(*nativeXattrSnapshot){
		"seconds": func(s *nativeXattrSnapshot) { s.Seconds++ },
		"nanos":   func(s *nativeXattrSnapshot) { s.Nanos++ },
		"version": func(s *nativeXattrSnapshot) { s.Version++ },
		"bytes":   func(s *nativeXattrSnapshot) { s.Data = []byte("other") },
		"xattr":   func(s *nativeXattrSnapshot) { s.Attributes = []nativeXattrEntry{{Name: []byte("k")}} },
	} {
		got := seeded
		mutate(&got)
		if setChunkGoSame(seeded, got) {
			t.Error("changed source accepted:", name)
		}
	}
}
