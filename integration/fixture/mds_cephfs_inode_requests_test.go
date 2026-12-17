package main

import (
	"fmt"
	"strings"
	"testing"
)

// The inode-request action and the Go identity's "p" and "s" flags are an
// inode-request run's only, the request takes no caller argument, and the
// fixed plan names only the owned child, its children and bounded values.
func TestMDSCephFSInodeRequestsAreOwnedAndBounded(t *testing.T) {
	inode := profile{mdsFresh: true, mdsCephFSCompletion: true, testRun: "^TestCephMDSCephFSInodeRequestsIntegration$", capabilities: capMDSInodeRequests.name}
	other := profile{mdsFresh: true, mdsCephFSCompletion: true, testRun: "^TestCephMDSCephFSCompletionIntegration$"}
	consumer := profile{mdsFresh: true, mdsCephFSCompletion: true, testRun: "^TestCephMDSCephFSConsumerRequestsIntegration$", capabilities: capMDSConsumerRequests.name}
	for _, action := range mdsCephFSInodeActions {
		if err := admitMDSCephFSInode(action, inode); err != nil {
			t.Fatal("inode-request action refused under its capability", action, err)
		}
		for _, p := range []profile{other, consumer} {
			if err := admitMDSCephFSInode(action, p); err == nil {
				t.Fatal("inode-request action admitted without its capability", action, p.capabilities)
			}
		}
	}
	if caps := mdsCephFSCompletionGoCapsFor(inode, "owned"); caps.MDS != "allow rwps fsname=owned" || caps.OSD != "allow r tag cephfs data=owned" {
		t.Fatal("inode-request Go identity lacks the layout and snapshot flags", caps)
	}
	for _, p := range []profile{other, consumer} {
		if caps := mdsCephFSCompletionGoCapsFor(p, "owned"); caps != mdsCephFSCompletionGoCaps("owned") {
			t.Fatal("another completion run's Go identity changed", p.capabilities, caps)
		}
	}
	if caps := mdsCephFSCompletionNativeCapsFor(inode, "owned"); caps.MDS != "allow rws fsname=owned" {
		t.Fatal("the inode-request native identity gained a flag", caps)
	}

	token := strings.Repeat("d4", 16)
	plan := mdsCephFSCompletionPlanFor(token)
	id, action, err := parseMDSCephFSCompletionRequest([]string{"7", token, "inode-read"}, token, plan, 0)
	if err != nil || id != 7 || action != (mdsCephFSCompletionAction{name: "inode-read", target: "inode"}) {
		t.Fatal("closed inode-read request differs", action, err)
	}
	for _, fields := range [][]string{{"1", token, "inode-read", "inode"}, {"1", token, "inode"}, {"1", token, "inode-write"}} {
		if _, _, err := parseMDSCephFSCompletionRequest(fields, token, plan, 0); err == nil {
			t.Fatal("unsafe inode-request admitted", fields)
		}
	}
	if path, err := plan.inodePath(); err != nil || path != "/ceph-msgr-completion-"+token+"/inode" {
		t.Fatal("inode-request path differs", path, err)
	}
	if !plan.Inode.valid() {
		t.Fatal("the fixed inode-request plan is not valid", plan.Inode)
	}
	for _, mutate := range []func(*mdsCephFSInodePlan){
		func(p *mdsCephFSInodePlan) { p.Dir = "../inode" },
		func(p *mdsCephFSInodePlan) { p.Sub = "layout/x" },
		func(p *mdsCephFSInodePlan) { p.Xattr = "ceph.dir.layout" },
		func(p *mdsCephFSInodePlan) { p.Snapshots[1] = p.Snapshots[0] },
		func(p *mdsCephFSInodePlan) { p.Snapshots[0] = "a/b" },
		func(p *mdsCephFSInodePlan) { p.Snapshots[0] = "_" + p.Snapshots[0] },
		func(p *mdsCephFSInodePlan) { p.Snapshots = p.Snapshots[:1] },
		func(p *mdsCephFSInodePlan) { p.Metadata = map[string]string{} },
		func(p *mdsCephFSInodePlan) { p.Metadata = map[string]string{"a/b": "c"} },
		func(p *mdsCephFSInodePlan) { p.ObjectSize = 4096 },
	} {
		p := mdsCephFSInodePlanFor(token)
		mutate(&p)
		if p.valid() {
			t.Fatal("an unsafe inode-request plan is valid", p)
		}
	}
}

// An inode-read is accepted only in its exact shape: four existing entries
// of the right kinds, bounded values with ENODATA as the only absence, and at
// most the plan's two snapshots, of the subdirectory, in id order.
func TestMDSCephFSInodeReadOutputShape(t *testing.T) {
	plan := mdsCephFSInodePlanFor(strings.Repeat("d4", 16))
	stat := func(ino uint64, mode uint32) string {
		return fmt.Sprintf(`{"exists":true,"errno":0,"ino":%d,"mode":%d,"uid":0,"gid":0,"nlink":1,"size":0}`, ino, mode)
	}
	snapshot := func(name string, id uint64, ino uint64) string {
		return fmt.Sprintf(`{"name":%q,"id":%d,"metadata":{"ceph-msgr":"x"},"btime":"1.000000002","stat":%s}`, name, id, stat(ino, 0o40755))
	}
	read := func(sub, snapshots, xattr string) []byte {
		return []byte(`{"action":"read","path":"/d/inode","native_global_id":7,"stat":` + stat(10, 0o40755) + `,"sub_stat":` + sub + `,"file_stat":` + stat(12, 0o100644) +
			`,"layout_file_stat":` + stat(13, 0o100644) + `,"xattr":` + xattr + `,"dir_layout":{"errno":61,"value_hex":""},"file_layout":{"errno":0,"value_hex":"7b7d"}` +
			`,"default_layout":{"errno":0,"value_hex":"7b7d"},"snapshots":` + snapshots + `}`)
	}
	value := `{"errno":0,"value_hex":"31"}`
	two := "[" + snapshot(plan.Snapshots[0], 3, 11) + "," + snapshot(plan.Snapshots[1], 5, 11) + "]"
	for _, good := range [][]byte{read(stat(11, 0o40755), "[]", value), read(stat(11, 0o40755), two, `{"errno":61,"value_hex":""}`)} {
		if _, err := decodeMDSCephFSInodeNative("read", "/d/inode", plan, good); err != nil {
			t.Fatalf("a valid inode-read was refused: %s: %v", good, err)
		}
	}
	for _, bad := range [][]byte{
		read(stat(11, 0o100644), "[]", value),
		read(`{"exists":false,"errno":2,"ino":0,"mode":0,"uid":0,"gid":0,"nlink":0,"size":0}`, "[]", value),
		read(stat(11, 0o40755), "null", value),
		read(stat(11, 0o40755), "[]", `{"errno":61,"value_hex":"31"}`),
		read(stat(11, 0o40755), "[]", `{"errno":5,"value_hex":""}`),
		read(stat(11, 0o40755), "["+snapshot("other", 3, 11)+"]", value),
		read(stat(11, 0o40755), "["+snapshot(plan.Snapshots[0], 3, 12)+"]", value),
		read(stat(11, 0o40755), "["+snapshot(plan.Snapshots[0], 0, 11)+"]", value),
		read(stat(11, 0o40755), "["+snapshot(plan.Snapshots[1], 5, 11)+","+snapshot(plan.Snapshots[0], 3, 11)+"]", value),
		[]byte(strings.Replace(string(read(stat(11, 0o40755), "[]", value)), `"native_global_id":7`, `"native_global_id":0`, 1)),
		[]byte(strings.Replace(string(read(stat(11, 0o40755), "[]", value)), `"snapshots":[]`, `"snapshots":[],"extra":1`, 1)),
	} {
		if _, err := decodeMDSCephFSInodeNative("read", "/d/inode", plan, bad); err == nil {
			t.Fatalf("an invalid inode-read was accepted: %s", bad)
		}
	}
	if _, err := decodeMDSCephFSInodeNative("read", "/d/other", plan, read(stat(11, 0o40755), "[]", value)); err == nil {
		t.Fatal("an inode-read of another path was accepted")
	}
}
