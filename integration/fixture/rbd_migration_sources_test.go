package main

import (
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"
	"testing"
)

// The migration-sources plan is bound to its token, its requests run in
// order once each, and its driver output is admitted only in the shape of
// the admitted action.
func TestRBDMigrationSourcesPlanAndRequests(t *testing.T) {
	token := strings.Repeat("ab", 16)
	plan := rbdMigrationSourcesPlanFor(token)
	if !plan.owned(token) || plan.owned(strings.Repeat("cd", 16)) {
		t.Fatal("RBD migration-sources plan is not bound to its token", plan)
	}
	for name, mutate := range map[string]func(*rbdMigrationSourcesPlan){
		"base image as the parent":      func(p *rbdMigrationSourcesPlan) { p.Parent = p.BaseImage },
		"destination in the first pool": func(p *rbdMigrationSourcesPlan) { p.SecondPool = p.Pool },
		"clone as its own destination":  func(p *rbdMigrationSourcesPlan) { p.CloneDest = p.Clone },
		"journaling dropped":            func(p *rbdMigrationSourcesPlan) { p.JournalFeatures = 1 | 4 },
		"no clone writes":               func(p *rbdMigrationSourcesPlan) { p.CloneWrites = nil },
		"flatten onto the clone":        func(p *rbdMigrationSourcesPlan) { p.FlattenedDest = p.CloneDest },
		"snapshot image journaled":      func(p *rbdMigrationSourcesPlan) { p.SnapshotFeatures = p.JournalFeatures },
		"no snapshot writes":            func(p *rbdMigrationSourcesPlan) { p.SnapshotWrites = nil },
		"abort onto its own source":     func(p *rbdMigrationSourcesPlan) { p.RevertedDest = p.Reverted },
		"no prepared-destination write": func(p *rbdMigrationSourcesPlan) { p.RevertDestWrites = nil },
	} {
		foreign := rbdMigrationSourcesPlanFor(token)
		mutate(&foreign)
		if foreign.owned(token) {
			t.Fatal("RBD migration-sources plan admitted:", name)
		}
	}
	for i, action := range rbdMigrationSourcesActions {
		id, got, err := parseRBDMigrationSourcesRequest([]string{fmt.Sprint(i + 1), token, action}, token, int64(i), i)
		if err != nil || id != int64(i+1) || got != action {
			t.Fatal("ordered RBD migration-sources request refused", action, err)
		}
	}
	for _, fields := range [][]string{
		{"1", token, "prepare-clone"}, // out of order
		{"1", token, "observe"},       // not admitted
		{"0", token, "setup"},         // no identity
		{"1", "ab", "setup"},          // foreign token
		{"1", token, "setup", "x"},    // extra field
	} {
		if _, _, err := parseRBDMigrationSourcesRequest(fields, token, 0, 0); err == nil {
			t.Fatal("RBD migration-sources request admitted", fields)
		}
	}
	n := len(rbdMigrationSourcesActions)
	if _, _, err := parseRBDMigrationSourcesRequest([]string{fmt.Sprint(n + 1), token, "cleanup"}, token, int64(n), n); err == nil {
		t.Fatal("RBD migration-sources action admitted after the sequence ended")
	}

	// One observation of every image, the destination slots without an image.
	images := []map[string]any{}
	for _, key := range rbdMigrationSourcesKeys {
		name, pool := plan.image(key)
		dir := map[string]any{"object": "rbd_directory", "class": "rbd", "method": "dir_get_id", "input_hex": "00", "code": -2, "output_hex": ""}
		images = append(images, map[string]any{"key": key, "name": name, "pool": pool, "pool_id": 3, "image_id": "", "id_source": "", "header_errno": 0,
			"calls": []any{dir}, "objects": []any{}, "native": map[string]any{}})
	}
	output := func(action string, change func(map[string]any)) []byte {
		out := map[string]any{"action": action, "token": token, "request_id": 7, "pool": plan.Pool, "pool_id": 3, "second_pool_id": 4, "native_global_id": 99,
			"parent_snap_id": 4, "images": images}
		if change != nil {
			change(out)
		}
		data, err := json.Marshal(out)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	if _, err := decodeRBDMigrationSourcesNative("execute-flatten", token, 7, plan, output("execute-flatten", nil)); err != nil {
		t.Fatal("RBD migration-sources observation refused", err)
	}
	for name, change := range map[string]func(map[string]any){
		"another action":       func(o map[string]any) { o["action"] = "commit-clone" },
		"one pool":             func(o map[string]any) { o["second_pool_id"] = 3 },
		"an image missing":     func(o map[string]any) { o["images"] = images[1:] },
		"writes after setup":   func(o map[string]any) { o["writes"] = []any{} },
		"an unknown field":     func(o map[string]any) { o["extra"] = 1 },
		"a removal mid-course": func(o map[string]any) { o["removed"] = []any{} },
	} {
		if _, err := decodeRBDMigrationSourcesNative("execute-flatten", token, 7, plan, output("execute-flatten", change)); err == nil {
			t.Fatal("RBD migration-sources output admitted:", name)
		}
	}
	// write-revert alone reports writes after setup: one per planned write
	// of the prepared destination.
	writes := func(n int) func(map[string]any) {
		return func(o map[string]any) {
			w := []any{}
			for range n {
				w = append(w, map[string]any{"image": "r2", "offset": 0, "length": 1, "sha256": "00"})
			}
			o["writes"] = w
		}
	}
	if _, err := decodeRBDMigrationSourcesNative("write-revert", token, 7, plan, output("write-revert", writes(len(plan.RevertDestWrites)))); err != nil {
		t.Fatal("RBD migration-sources write-revert output refused", err)
	}
	for _, change := range []func(map[string]any){writes(0), writes(1), writes(3), nil} {
		if _, err := decodeRBDMigrationSourcesNative("write-revert", token, 7, plan, output("write-revert", change)); err == nil {
			t.Fatal("RBD migration-sources write-revert output admitted without its writes")
		}
	}
}

// The embedded driver must compile with the key prelude where an
// interpreter is available, read its key only from NATIVE_KEY and call only
// read methods through librados exec.
func TestRBDMigrationSourcesNativeDriverCompiles(t *testing.T) {
	script := rbdMigrationSourcesNativePython
	if strings.Contains(script, ".keyring") || strings.Contains(script, "'keyring'") || !strings.Contains(script, "NATIVE_KEY") {
		t.Fatal("RBD migration-sources driver names a keyring path")
	}
	reads := []string{"'dir_get_id'", "'migration_get'", "'get_features'", "'parent_get'", "'parent_overlap_get'", "'children_list'", "'mirror_image_get'", "'client_list'",
		"'get_snapcontext'", "'snapshot_get'"}
	count := 0
	for _, method := range reads {
		if !strings.Contains(script, method) {
			t.Fatal("RBD migration-sources driver lacks its read call", method)
		}
		count += strings.Count(script, method)
	}
	if calls := strings.Count(script, "call("); calls-1 > count || strings.Contains(script, "write_full") || strings.Contains(script, "mirror_image_set") {
		t.Fatal("RBD migration-sources driver issues an unexpected class call", calls, count)
	}
	python := fixturePython(t)
	cmd := exec.CommandContext(t.Context(), python, "-I", "-c", "import sys; compile(sys.stdin.read(), 'worker', 'exec')")
	cmd.Stdin = strings.NewReader(nativeKeyPrelude + script)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatal("native RBD migration-sources driver is not valid Python", err, string(output))
	}
}

func TestRBDMigrationSourcesParentRequiresNativeOpen(t *testing.T) {
	for _, tc := range [][2]string{{"setup", "c"}, {"setup", "f"}, {"prepare-clone", "c2"}, {"execute-clone", "c2"}, {"commit-clone", "c2"}} {
		v := rbdMigrationSourcesImage{Key: tc[1]}
		for _, errno := range []int{0, 5} {
			v.Native.Errno = errno
			if err := v.requireParent(tc[0]); err == nil || !strings.Contains(err.Error(), "native parent evidence") {
				t.Fatal(tc, errno, err)
			}
		}
	}
}
