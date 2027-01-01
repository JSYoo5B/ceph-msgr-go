package integration_test

import (
	"testing"
)

func TestSetChunkSourceKeptRequiresMTime(t *testing.T) {
	seeded := nativeXattrSnapshot{Data: setChunkSourceData, Version: 3, Seconds: 1700000000, Nanos: 5}
	if !setChunkSourceKept(seeded, seeded) {
		t.Fatal("unchanged source refused")
	}
	for name, mutate := range map[string]func(*nativeXattrSnapshot){
		"seconds": func(s *nativeXattrSnapshot) { s.Seconds++ },
		"nanos":   func(s *nativeXattrSnapshot) { s.Nanos++ },
		"version": func(s *nativeXattrSnapshot) { s.Version++ },
		"bytes":   func(s *nativeXattrSnapshot) { s.Data = []byte("other") },
		"code":    func(s *nativeXattrSnapshot) { s.Code = -2 },
	} {
		got := seeded
		mutate(&got)
		if setChunkSourceKept(seeded, got) {
			t.Error("changed source accepted:", name)
		}
	}
}
