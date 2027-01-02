package integration_test

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"testing"
)

func TestPersistedDupRestart(t *testing.T) {
	raw := `{"pg_log_t":{"head":"30'5","tail":"30'4","log":[{"op":"modify","object":"x","version":"30'5","prior_version":"30'4","reqid":"client.4700.11:5","extra_reqids":[],"mtime":"0.0","return_code":0}],"dups":[{"reqid":"client.4700.11:4","version":"30'4","user_version":"4","return_code":"0"}]}}`
	makeSnapshot := func(epoch uint32) shardHistorySnapshot {
		s := shardHistorySnapshot{Complete: true, AllActingShards: true, PGID: "2.0", Acting: []int32{0, 1, 2, 3}, IntervalSince: epoch, Before: osdFixtureOracle{Epoch: epoch}, After: osdFixtureOracle{Epoch: epoch}}
		for i := 0; i < 4; i++ {
			s.Shards = append(s.Shards, shardHistoryShard{Complete: true, Index: i, OSD: int32(i), SPG: fmt.Sprintf("2.0s%d", i), Head: "30'5", Tail: "30'4", LogEntries: 1, DupEntries: 1, Raw: base64.StdEncoding.EncodeToString([]byte(raw))})
		}
		return s
	}
	before := makeSnapshot(40)
	if err := persistedDupRestart(before, makeSnapshot(50)); err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*shardHistorySnapshot){
		"same interval": func(s *shardHistorySnapshot) { s.IntervalSince = 40 },
		"old epoch":     func(s *shardHistorySnapshot) { s.Before.Epoch = 40 },
		"other PG":      func(s *shardHistorySnapshot) { s.PGID = "3.0" },
		"other acting":  func(s *shardHistorySnapshot) { s.Acting[3] = 4 },
		"missing shard": func(s *shardHistorySnapshot) { s.Shards = s.Shards[:3] },
		"incomplete":    func(s *shardHistorySnapshot) { s.Complete = false },
		"wrong OSD":     func(s *shardHistorySnapshot) { s.Shards[2].OSD = 3 },
		"wrong index":   func(s *shardHistorySnapshot) { s.Shards[2].Index = 3 },
		"changed bound": func(s *shardHistorySnapshot) { s.Shards[2].Tail = "30'3" },
		"changed request": func(s *shardHistorySnapshot) {
			s.Shards[2].Raw = base64.StdEncoding.EncodeToString([]byte(strings.ReplaceAll(raw, "client.4700.11:4", "client.4700.12:4")))
		},
		"changed version": func(s *shardHistorySnapshot) {
			s.Shards[2].Raw = base64.StdEncoding.EncodeToString([]byte(strings.ReplaceAll(raw, `"user_version":"4"`, `"user_version":"5"`)))
		},
		"duplicate result": func(s *shardHistorySnapshot) {
			s.Shards[2].Raw = base64.StdEncoding.EncodeToString([]byte(strings.ReplaceAll(raw, `"return_code":"0"`, `"return_code":"-5"`)))
		},
		"ordinary result": func(s *shardHistorySnapshot) {
			s.Shards[2].Raw = base64.StdEncoding.EncodeToString([]byte(strings.ReplaceAll(raw, `"return_code":0`, `"return_code":-5`)))
		},
		"missing duplicate result": func(s *shardHistorySnapshot) {
			s.Shards[2].Raw = base64.StdEncoding.EncodeToString([]byte(strings.ReplaceAll(raw, `,"return_code":"0"`, ``)))
		},
		"missing ordinary result": func(s *shardHistorySnapshot) {
			s.Shards[2].Raw = base64.StdEncoding.EncodeToString([]byte(strings.ReplaceAll(raw, `,"return_code":0`, ``)))
		},
		"ordinary op returns": func(s *shardHistorySnapshot) {
			s.Shards[2].Raw = base64.StdEncoding.EncodeToString([]byte(strings.ReplaceAll(raw, `"return_code":0`, `"return_code":0,"op_returns":[{"rval":-5,"bl_length":0}]`)))
		},
		"duplicate op returns": func(s *shardHistorySnapshot) {
			s.Shards[2].Raw = base64.StdEncoding.EncodeToString([]byte(strings.ReplaceAll(raw, `"return_code":"0"`, `"return_code":"0","op_returns":[{"rval":-5,"bl_length":0}]`)))
		},
	} {
		t.Run(name, func(t *testing.T) {
			after := makeSnapshot(50)
			mutate(&after)
			if persistedDupRestart(before, after) == nil {
				t.Fatal("accepted invalid restart evidence")
			}
		})
	}
}

func TestDupRestartBoot(t *testing.T) {
	before := osdMapState{OSD: 2, Epoch: 40, Up: true, In: true, UpFrom: 10}
	valid := osdMapState{OSD: 2, Epoch: 50, Up: true, In: true, UpFrom: 48}
	if err := dupRestartBoot(before, valid); err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*osdMapState){
		"same boot": func(a *osdMapState) { a.UpFrom = 10 }, "old boot": func(a *osdMapState) { a.UpFrom = 40 }, "future boot": func(a *osdMapState) { a.UpFrom = 51 }, "wrong OSD": func(a *osdMapState) { a.OSD = 3 }, "down": func(a *osdMapState) { a.Up = false }, "out": func(a *osdMapState) { a.In = false }, "old map": func(a *osdMapState) { a.Epoch = 40 },
	} {
		t.Run(name, func(t *testing.T) {
			after := valid
			mutate(&after)
			if dupRestartBoot(before, after) == nil {
				t.Fatal("accepted missing restart proof")
			}
		})
	}
}

// Synthetic values isolate result semantics from request identity and version.
func TestPersistedPGLogResults(t *testing.T) {
	wrap := func(entry string) []byte {
		return []byte(`{"pg_log_t":{"head":"30'5","tail":"30'4","log":[` + entry + `],"dups":[]}}`)
	}
	entry := `{"reqid":"client.1.1:1","return_code":0,"extra_reqids":[{"reqid":"client.1.1:2","return_code":0}],"op_returns":[{"rval":0,"bl_length":9007199254740992}]}`
	before, err := persistedPGLog(wrap(entry))
	if err != nil {
		t.Fatal(err)
	}
	// Formatting and map key order are not persisted semantic differences.
	reordered := `{"op_returns":[{"bl_length":9007199254740992,"rval":0}],"extra_reqids":[{"return_code":0,"reqid":"client.1.1:2"}],"return_code":0,"reqid":"client.1.1:1"}`
	same, err := persistedPGLog(wrap(reordered))
	if err != nil || !reflect.DeepEqual(before, same) {
		t.Fatal("equivalent formatted dump differs", err)
	}
	for name, changed := range map[string]string{
		"extra negative override": strings.Replace(entry, `"client.1.1:2","return_code":0`, `"client.1.1:2","return_code":-5`, 1),
		"extra absent override":   strings.Replace(entry, `"client.1.1:2","return_code":0`, `"client.1.1:2"`, 1),
		"extra null override":     strings.Replace(entry, `"client.1.1:2","return_code":0`, `"client.1.1:2","return_code":null`, 1),
		"operation result":        strings.Replace(entry, `"rval":0`, `"rval":-5`, 1),
		"operation result absent": strings.Replace(entry, `"rval":0,`, "", 1),
		"large operation length":  strings.Replace(entry, "9007199254740992", "9007199254740993", 1),
		"operation length absent": strings.Replace(entry, `,"bl_length":9007199254740992`, "", 1),
		"empty operations":        strings.Replace(entry, `[{"rval":0,"bl_length":9007199254740992}]`, `[]`, 1),
		"absent operations":       strings.Replace(entry, `,"op_returns":[{"rval":0,"bl_length":9007199254740992}]`, "", 1),
		"null operations":         strings.Replace(entry, `[{"rval":0,"bl_length":9007199254740992}]`, `null`, 1),
	} {
		t.Run(name, func(t *testing.T) {
			after, err := persistedPGLog(wrap(changed))
			if err != nil {
				t.Fatal(err)
			}
			if reflect.DeepEqual(before, after) {
				t.Fatal("dropped persisted result difference")
			}
		})
	}
}

// A broad suite on the wrong topology or without capture must skip before
// the first restart cell registers its receipt and cleanup checks.
func TestDupRestartProfileSkip(t *testing.T) {
	const name = "TestCephOSDErasureOptimizedK2M2DupHistoryRestartIntegration"
	for _, store := range []string{"memstore", "bluestore"} {
		dir := t.TempDir()
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.v", "-test.run=^"+name+"$", "-test.timeout=20s")
		cmd.Env = append(os.Environ(), "CEPH_MSGR_CONTROL_DIR="+dir, "CEPH_MSGR_TEST_OSD_STORE="+store, "CEPH_MSGR_TEST_OSD_REPLICAS=4", "CEPH_MSGR_NATIVE_SHARD_HISTORY=0")
		out, err := cmd.CombinedOutput()
		if err != nil || !bytes.Contains(out, []byte("--- SKIP: "+name+" ")) || bytes.Contains(out, []byte(name+"/")) {
			t.Fatalf("expected only a parent skip for %s: %v\n%s", store, err, out)
		}
		if files, err := os.ReadDir(dir); err != nil || len(files) != 0 {
			t.Fatal("unexpected restart evidence", files, err)
		}
	}
}
