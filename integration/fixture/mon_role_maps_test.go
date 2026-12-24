package main

import (
	"encoding/hex"
	"encoding/json"
	"os"
	"testing"
)

func TestMonRoleMaps(t *testing.T) {
	raw, err := os.ReadFile("../../internal/proto/mon/testdata/mon-service-native-provenance.json")
	if err != nil {
		t.Fatal(err)
	}
	var proof struct {
		Fixtures map[string]struct {
			Structure string `json:"structure_hex"`
		}
	}
	if err = json.Unmarshal(raw, &proof); err != nil {
		t.Fatal(err)
	}
	var maps map[string][]byte
	if err = json.Unmarshal(monRoleMaps, &maps); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"mdsmap", "fsmap", "servicemap"} {
		if len(maps[name]) == 0 || hex.EncodeToString(maps[name]) != proof.Fixtures[name].Structure {
			t.Errorf("%s differs from native encoding", name)
		}
	}
}
