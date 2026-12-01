package main

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestMDSCephFSRanksTwoRankAdmitsOpTrackerAndInodeReads(t *testing.T) {
	token := strings.Repeat("c3", 16)
	base := mdsCephFSRanksPlanFor(token, false)
	for _, tc := range []struct {
		fields              []string
		name, target, value string
		gid                 uint64
	}{
		{[]string{"10", token, "ops", "1", "42"}, "ops", "", "1", 42},
		{[]string{"10", token, "ops-in-flight", "0", "42"}, "ops-in-flight", "", "0", 42},
		{[]string{"10", token, "inode", "1", "1099511627776"}, "inode", "1099511627776", "1", 0},
	} {
		id, action, err := parseMDSCephFSRanksRequest(tc.fields, token, base, 2, false, 9)
		if err != nil || id != 10 || action.name != tc.name || action.target != tc.target || action.value != tc.value || action.gid != tc.gid {
			t.Fatal("two-rank diagnostic action differs", tc.fields, action, err)
		}
	}
	for _, fields := range [][]string{
		{"10", token, "ops", "2", "42"}, {"10", token, "ops-in-flight", "0"}, {"10", token, "inode", "2", "1099511627776"}, {"10", token, "inode", "0"},
		{"10", token, "inode", "0", "0"}, {"10", token, "inode", "0", "01"}, {"10", token, "inode", "0", "-1"}, {"10", token, "inode", "0", "0x10000000000"},
		{"10", token, "inode", "0", "1", "2"}, {"10", token, "list", "fwd"}, {"10", token, "replay-enable"},
	} {
		if _, _, err := parseMDSCephFSRanksRequest(fields, token, base, 2, false, 0); err == nil {
			t.Fatal("caller-selected two-rank action admitted", fields)
		}
	}
}

// ranksInodeDump is a native `dump inode` shape (CInode::dump with
// DUMP_DEFAULT|DUMP_PATH): a replica in mix with an unlocked sync lock dumped
// as an empty object.
func ranksInodeDump(path string, ino uint64) map[string]any {
	d := map[string]any{
		"path": path, "ino": ino, "is_auth": false, "auth_state": map[string]any{"replicas": map[string]any{}},
		"replica_state": map[string]any{"authority": []int{0, -2}, "replica_nonce": 3}, "auth_pins": 0, "is_frozen": false, "is_freezing": false,
		"states": []string{"auth"}, "client_caps": []any{map[string]any{"client_id": 4711, "pending": "pAsLsXsFs", "issued": "pAsLsXsFs", "wanted": "-", "last_sent": 2}},
		"loner": -1, "want_loner": -1, "mds_caps_wanted": []any{},
	}
	for _, name := range mdsCephFSRanksInodeLocks {
		d[name] = map[string]any{}
	}
	d["filelock"] = map[string]any{"gather_set": []int{0}, "state": "mix", "type": "ifile", "is_leased": false, "num_rdlocks": 0, "num_wrlocks": 1, "num_xlocks": 0, "xlock_by": map[string]any{}}
	return d
}

func TestMDSCephFSRanksInodeDumpIsOwnedAndKeepsLockState(t *testing.T) {
	dir := "ceph-msgr-ranks-" + strings.Repeat("c3", 16)
	for _, wrap := range []bool{false, true} {
		var dump any = ranksInodeDump("/"+dir+"/cmap", 1099511627790)
		if wrap {
			dump = map[string]any{"inode": dump}
		}
		data, _ := json.Marshal(dump)
		got, err := parseMDSCephFSRanksInode(data, 1099511627790, dir)
		if err != nil || got.IsAuth || got.Authority != [2]int32{0, -2} || got.ReplicaNonce != 3 || got.Path != "/"+dir+"/cmap" || len(got.ClientCaps) != 1 || got.ClientCaps[0].ClientID != 4711 {
			t.Fatal("inode dump differs", wrap, got, err)
		}
		if f := got.Locks["filelock"]; f.State != "mix" || f.Wrlocks != 1 || len(f.GatherSet) != 1 || f.Xlocked {
			t.Fatal("filelock state lost", f)
		}
		if a := got.Locks["authlock"]; a.State != "sync" || a.GatherSet == nil || len(got.Locks) != len(mdsCephFSRanksInodeLocks) {
			t.Fatal("an unlocked sync lock is not reported as sync", a, len(got.Locks))
		}
	}
	for name, change := range map[string]func(map[string]any){
		"foreign path":    func(d map[string]any) { d["path"] = "/other/cmap" },
		"prefix sibling":  func(d map[string]any) { d["path"] = "/" + dir + "-x/cmap" },
		"other ino":       func(d map[string]any) { d["ino"] = 7 },
		"missing lock":    func(d map[string]any) { delete(d, "nestlock") },
		"stateless lock":  func(d map[string]any) { d["xattrlock"] = map[string]any{"num_rdlocks": 1} },
		"no authority":    func(d map[string]any) { d["replica_state"] = map[string]any{} },
		"no auth flag":    func(d map[string]any) { delete(d, "is_auth") },
		"unbounded caps":  func(d map[string]any) { d["client_caps"] = make([]any, 65) },
		"not cached":      func(d map[string]any) { clear(d) },
		"xlocked by req":  nil,
		"wrapped foreign": nil,
	} {
		d := ranksInodeDump("/"+dir+"/cmap", 1099511627790)
		switch name {
		case "xlocked by req":
			d["linklock"] = map[string]any{"gather_set": []int{}, "state": "xlock", "num_xlocks": 1, "xlock_by": map[string]any{"reqid": "client.1:2"}}
			data, _ := json.Marshal(d)
			if got, err := parseMDSCephFSRanksInode(data, 1099511627790, dir); err != nil || !got.Locks["linklock"].Xlocked || got.Locks["linklock"].State != "xlock" {
				t.Fatal("xlock holder lost", got.Locks["linklock"], err)
			}
			continue
		case "wrapped foreign":
			d["path"] = "/"
			data, _ := json.Marshal(map[string]any{"inode": d})
			if _, err := parseMDSCephFSRanksInode(data, 1099511627790, dir); err == nil {
				t.Fatal("wrapped root inode admitted")
			}
			continue
		}
		change(d)
		data, _ := json.Marshal(d)
		if got, err := parseMDSCephFSRanksInode(data, 1099511627790, dir); err == nil {
			t.Fatal("unsafe inode dump admitted", name, got)
		}
	}
	if _, err := parseMDSCephFSRanksInode([]byte(`{}`), 1, ""); err == nil {
		t.Fatal("empty owned directory admitted")
	}
}
