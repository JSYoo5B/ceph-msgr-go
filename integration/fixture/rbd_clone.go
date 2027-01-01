package main

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// The RBD clone acceptance reuses the RBD base scope (token, owned pool and
// both identities) and adds a parent image and its clone (layering, clone
// format 2) to the owned pool, created only on the test's request. The Go
// test then reads the clone header and its parent through the explicit OSD
// API, reads never-written clone blocks from the parent object at the parent
// snapshot, copies parent data up into the clone the way librbd's
// CopyupRequest does (one vector rbd.sparse_copyup, SETALLOCHINT and the
// write, or a separate copy-up under an empty SnapContext once the clone has
// a snapshot) and reads native copy-ups back. The closed control here only
// lets native librbd and librados create the images, write the clone, take a
// clone snapshot, flatten the clone and observe everything read-only after
// each step; the clone write and the flatten run in a separate native client
// whose Messenger requests to data objects (debug_ms 1) are kept as the
// independent record of the native op vectors, and its librbd copy-up
// extent maps (debug_rbd 20, CopyupRequest::convert_copyup_extent_map) are
// kept as the record of each copy-up's sparse parent map. Every native action is
// journaled in rbd-base-owned.json before it is issued and is never
// reissued; both images go with the owned pool at cleanup. Clone layout,
// class encodings and the copy-up construction stay in the test-only
// consumer. Native behavior relied upon:
// librbd/api/Image.cc and image/CloneRequest.cc (clone v2), image/
// AttachChildRequest.cc, image/RefreshRequest.cc (parent_get,
// parent_overlap_get, enable_sparse_copyup), io/ObjectRequest.cc,
// io/CopyupRequest.cc (convert_copyup_extent_map log line, debug_rbd 20),
// io/Utils.cc (read_parent), operation/FlattenRequest.cc,
// cls/rbd/cls_rbd.cc (copyup, sparse_copyup, get_parent, parent_get,
// parent_overlap_get, children_list, parent detach), msg/async/
// AsyncConnection.cc and msg/DispatchQueue.cc (debug_ms 1 lines),
// messages/MOSDOp.h and MOSDOpReply.h (print), pybind/rbd/rbd.pyx and
// pybind/rados/rados.pyx at v20.2.4 (LGPL-2.1 references; no code
// copied).

// rbdCloneActions is the closed, ordered action sequence of the clone
// control. Each action runs at most once and only after its predecessors.
var rbdCloneActions = []string{"setup", "observe-copyup", "write", "snapshot", "observe-snapshot", "flatten"}

// rbdCloneHasSnapshot reports the actions after which the clone holds its
// snapshot (and the observation adds the snapshot views).
func rbdCloneHasSnapshot(action string) bool {
	return action == "snapshot" || action == "observe-snapshot" || action == "flatten"
}

// rbdCloneTraced reports the actions whose native mutation runs in the
// traced client.
func rbdCloneTraced(action string) bool { return action == "write" || action == "flatten" }

// rbdCloneBlobViews names the binary views of every native clone action; the
// file of view v for action a is rbd-clone-<a>-<v>.bin. The two clone
// snapshot views exist only once the clone has its snapshot.
var rbdCloneBlobViews = map[string]string{
	"clone_head":          "clone-head",
	"clone_objects_head":  "clone-objects-head",
	"clone_snap":          "clone-snap",
	"clone_objects_snap":  "clone-objects-snap",
	"parent_head":         "parent-head",
	"parent_snap":         "parent-snap",
	"parent_objects_snap": "parent-objects-snap",
}

func rbdCloneBlobName(action, key string) string {
	return "rbd-clone-" + action + "-" + rbdCloneBlobViews[key] + ".bin"
}

func rbdCloneBlobKeys(action string) []string {
	keys := []string{"clone_head", "clone_objects_head", "parent_head", "parent_snap", "parent_objects_snap"}
	if rbdCloneHasSnapshot(action) {
		keys = append(keys, "clone_snap", "clone_objects_snap")
	}
	return keys
}

// The fixed native exec lists of every observation: the clone's id object
// and header (librbd's open and refresh reads, the legacy get_parent and the
// operation features), the clone header at the clone snapshot once it exists
// (librbd's per-snapshot refresh reads, get_parent and get_size), and the
// parent's id object and header at the parent snapshot.
var rbdCloneCalls = [][3]string{
	{"id", "rbd", "get_id"}, {"header", "rbd", "get_size"}, {"header", "rbd", "get_features"}, {"header", "rbd", "get_flags"},
	{"header", "rbd", "get_snapcontext"}, {"header", "lock", "get_info"}, {"header", "rbd", "parent_get"}, {"header", "rbd", "parent_overlap_get"},
	{"header", "rbd", "get_parent"}, {"header", "rbd", "get_object_prefix"}, {"header", "rbd", "op_features_get"},
}

var rbdCloneSnapshotCalls = []string{"snapshot_get", "parent_overlap_get", "get_flags", "get_protection_status", "get_parent", "get_size"}

var rbdCloneParentCalls = [][3]string{
	{"id", "rbd", "get_id"}, {"header", "rbd", "get_object_prefix"}, {"header", "rbd", "get_size"}, {"header", "rbd", "get_snapcontext"},
	{"header", "rbd", "snapshot_get"}, {"header", "rbd", "children_list"}, {"header", "rbd", "op_features_get"},
}

// rbdCloneTraceLimit and rbdCloneTraceWidth bound the kept native Messenger
// lines of one traced action; rbdCloneCopyupLimit bounds its kept librbd
// copy-up extent-map lines (same width).
const (
	rbdCloneTraceLimit  = 96
	rbdCloneTraceWidth  = 600
	rbdCloneCopyupLimit = 16
)

// rbdCloneCopyupPrefix starts every kept librbd copy-up line: the method
// name and the data object (CopyupRequest's dout prefix, without the
// request pointer).
const rbdCloneCopyupPrefix = "convert_copyup_extent_map: rbd_data."

// rbdClonePlan is the fixed recipe of the parent and the clone. The native
// driver writes the parent around its snapshot, clones it, writes
// NativeWrites to the clone, takes the clone snapshot and flattens the clone;
// GoCopyupWrites and GoSnapshotWrites are written by the Go test.
type rbdClonePlan struct {
	Pool             string          `json:"pool"`
	BaseImage        string          `json:"base_image"`
	Parent           string          `json:"parent"`
	Clone            string          `json:"clone"`
	ParentSnapshot   string          `json:"parent_snapshot"`
	CloneSnapshot    string          `json:"clone_snapshot"`
	Order            int             `json:"order"`
	Size             uint64          `json:"size"`
	Features         uint64          `json:"features"`
	CloneFormat      int             `json:"clone_format"`
	ParentPreWrites  []rbdBaseExtent `json:"parent_pre_snapshot_writes"`
	ParentPostWrites []rbdBaseExtent `json:"parent_post_snapshot_writes"`
	GoCopyupWrites   []rbdBaseExtent `json:"go_copyup_writes"`
	NativeWrites     []rbdBaseExtent `json:"native_writes"`
	GoSnapshotWrites []rbdBaseExtent `json:"go_snapshot_writes"`
}

// rbdClonePlanFor places a 384 KiB, six-object parent (64 KiB objects). At
// the parent snapshot: object 0 full; object 1 two extents with holes;
// object 2 its first half; object 3 two small extents with holes; object 4
// absent; object 5 its last 4 KiB. After the snapshot every parent object
// changes at the head (object 4 is created), so a clone read that used the
// parent head instead of the snapshot would differ everywhere. The clone
// (overlap 384 KiB) is written by Go in object 1 (a partial copy-up across a
// parent extent and a hole), natively in object 3 (librbd's own copy-up),
// and after the clone snapshot by Go in object 1 again (the OSD clones it)
// and in object 2 (a copy-up while the clone has a snapshot). Objects 0, 4
// and 5 stay unwritten in the clone until the flatten.
func rbdClonePlanFor(token string) rbdClonePlan {
	const k = 1 << 10
	psnap, csnap := "ceph-msgr-psnap", "ceph-msgr-csnap"
	if len(token) >= 8 {
		psnap += "-" + token[:8]
		csnap += "-" + token[:8]
	}
	return rbdClonePlan{Pool: "ceph-msgr-rbd-" + token, BaseImage: "ceph-msgr-image-" + token, Parent: "ceph-msgr-parent-" + token, Clone: "ceph-msgr-clone-" + token,
		ParentSnapshot: psnap, CloneSnapshot: csnap, Order: 16, Size: 384 * k,
		// RBD_FEATURE_LAYERING only and clone format 2 (child_attach on the
		// parent snapshot; no protection needed).
		Features: 1, CloneFormat: 2,
		ParentPreWrites:  []rbdBaseExtent{{0, 64 * k}, {72 * k, 16 * k}, {104 * k, 8 * k}, {128 * k, 32 * k}, {208 * k, 4 * k}, {232 * k, 8 * k}, {380 * k, 4 * k}},
		ParentPostWrites: []rbdBaseExtent{{0, 16 * k}, {80 * k, 16 * k}, {160 * k, 32 * k}, {192 * k, 4 * k}, {256 * k, 64 * k}, {376 * k, 8 * k}},
		GoCopyupWrites:   []rbdBaseExtent{{84 * k, 8 * k}},
		NativeWrites:     []rbdBaseExtent{{196 * k, 4 * k}},
		GoSnapshotWrites: []rbdBaseExtent{{108 * k, 8 * k}, {156 * k, 8 * k}}}
}

func (p rbdClonePlan) owned(token string) bool {
	return len(token) == 32 && p.Pool == "ceph-msgr-rbd-"+token && p.BaseImage == "ceph-msgr-image-"+token && p.Parent == "ceph-msgr-parent-"+token &&
		p.Clone == "ceph-msgr-clone-"+token && p.ParentSnapshot == "ceph-msgr-psnap-"+token[:8] && p.CloneSnapshot == "ceph-msgr-csnap-"+token[:8] &&
		p.Order == 16 && p.Size == 384<<10 && p.Features == 1 && p.CloneFormat == 2 && len(p.ParentPreWrites) > 0 && len(p.ParentPostWrites) > 0 &&
		len(p.GoCopyupWrites) > 0 && len(p.NativeWrites) > 0 && len(p.GoSnapshotWrites) > 0
}

// The fixed native clone driver. The fixture passes only the token-bound plan
// and a closed action; the driver re-checks every name. librbd runs without
// its cache and with error-level stderr only. The clone write and the flatten
// run in a second client that logs its Messenger traffic (debug_ms 1) and
// librbd (debug_rbd 20) to a private file; only the request and reply lines
// of data objects are kept (AsyncConnection::send_msg "-->" and
// DispatchQueue::pre_dispatch "<==" lines, cut at the message print), and
// librbd's copy-up extent maps (CopyupRequest::convert_copyup_extent_map,
// from the method name on). Read-only opens register no header
// watch. Sources: pybind/rbd/rbd.pyx and pybind/rados/rados.pyx at
// v20.2.4; independent driver, no code copied.
//
//go:embed drivers/rbd_clone.py
var rbdCloneNativePythonBody string
var rbdCloneNativePython = rbdSharedText + rbdSharedPublish + rbdSharedCall + "\n" + rbdCloneNativePythonBody

type rbdCloneParentSpec struct {
	PoolID            int64  `json:"pool_id"`
	PoolName          string `json:"pool_name"`
	PoolNamespace     string `json:"pool_namespace"`
	ImageID           string `json:"image_id"`
	ImageName         string `json:"image_name"`
	Trash             bool   `json:"trash"`
	SnapID            uint64 `json:"snap_id"`
	SnapName          string `json:"snap_name"`
	SnapNamespaceType int    `json:"snap_namespace_type"`
}

// rbdCloneImageView is librbd's view of one open image: stat, features,
// snapshots, the parent spec and overlap (null without a parent).
type rbdCloneImageView struct {
	ImageID    string              `json:"image_id"`
	Stat       *rbdBaseStat        `json:"stat"`
	Features   uint64              `json:"features"`
	OpFeatures uint64              `json:"op_features"`
	Flags      uint64              `json:"flags"`
	Snapshots  []rbdBaseSnapshot   `json:"snapshots"`
	Parent     *rbdCloneParentSpec `json:"parent"`
	Overlap    *uint64             `json:"overlap"`
}

type rbdCloneChild struct {
	Pool          string `json:"pool"`
	PoolNamespace string `json:"pool_namespace"`
	Image         string `json:"image"`
	ID            string `json:"id"`
	Trash         bool   `json:"trash"`
}

type rbdCloneObject struct {
	Index uint64             `json:"index"`
	Name  string             `json:"name"`
	Head  *rbdBaseObjectView `json:"head,omitempty"`
	Snap  *rbdBaseObjectView `json:"snap,omitempty"`
}

// rbdCloneTrace is one kept native Messenger line: a request sent to, or a
// reply received from, the OSD for a data object.
type rbdCloneTrace struct {
	Direction string `json:"direction"`
	Message   string `json:"message"`
}

// rbdCloneCopyupLine is one kept librbd copy-up extent-map line.
type rbdCloneCopyupLine struct {
	Message string `json:"message"`
}

// rbdCloneNative is one complete clone-driver output; unknown fields are
// refused.
type rbdCloneNative struct {
	rbdNativeIdentity
	Parent             string                 `json:"parent"`
	Clone              string                 `json:"clone"`
	CloneView          *rbdCloneImageView     `json:"clone_view"`
	CloneSnapshotView  *rbdCloneImageView     `json:"clone_snapshot_view,omitempty"`
	ParentView         *rbdCloneImageView     `json:"parent_view"`
	ParentSnapshotView *rbdCloneImageView     `json:"parent_snapshot_view"`
	Children           []rbdCloneChild        `json:"children"`
	CloneCalls         []rbdWriteClassCall    `json:"clone_calls"`
	CloneSnapshotCalls []rbdWriteClassCall    `json:"clone_snapshot_calls,omitempty"`
	ParentCalls        []rbdWriteClassCall    `json:"parent_calls"`
	CloneObjects       []rbdCloneObject       `json:"clone_objects"`
	ParentObjects      []rbdCloneObject       `json:"parent_objects"`
	Blobs              map[string]rbdBaseBlob `json:"blobs"`
	Writes             []rbdLockWrite         `json:"writes,omitempty"`
	Trace              []rbdCloneTrace        `json:"trace,omitempty"`
	CopyupTrace        []rbdCloneCopyupLine   `json:"copyup_trace,omitempty"`
	FlattenNS          int64                  `json:"flatten_ns,omitempty"`
}

// rbdCloneFeatureOperations is RBD_FEATURE_OPERATIONS (include/rbd/
// features.h): clone format 2 sets operation features (clone-parent,
// clone-child) on both images, which enables this feature bit next to the
// requested layering.
const rbdCloneFeatureOperations = 1 << 8

// rbdCloneNoOverlap reports librbd's overlap() of an image without a parent:
// pybind raises ImageNotFound (null) or librbd reports 0.
func rbdCloneNoOverlap(overlap *uint64) bool { return overlap == nil || *overlap == 0 }

func rbdCloneIDValid(id string) bool {
	return id != "" && len(id) <= 64 && !strings.ContainsAny(id, "./ \x00")
}

// rbdCloneViewValid checks one librbd view's structure for the plan: the
// image ID, layout, size and features. Parent and snapshots are judged by the
// caller.
func rbdCloneViewValid(v *rbdCloneImageView, plan rbdClonePlan) bool {
	if v == nil || v.Stat == nil || !rbdCloneIDValid(v.ImageID) || len(v.Snapshots) > 4 {
		return false
	}
	s := v.Stat
	return s.Size == plan.Size && s.Order == plan.Order && s.ObjectSize == 1<<plan.Order && s.Objects == plan.Size>>plan.Order && s.Prefix == "rbd_data."+v.ImageID &&
		v.Features == plan.Features|rbdCloneFeatureOperations && len(s.ParentName) <= 64
}

func rbdCloneSnapshotsAre(v *rbdCloneImageView, name string, size uint64) bool {
	return len(v.Snapshots) == 1 && v.Snapshots[0].Name == name && v.Snapshots[0].ID != 0 && v.Snapshots[0].Size == size && v.Snapshots[0].Namespace == 0
}

func rbdCloneObjectsValid(objects []rbdCloneObject, prefix string, count uint64, head, snap bool, objectSize uint64) (map[string]uint64, bool) {
	offsets := map[string]uint64{"head": 0, "snap": 0}
	if uint64(len(objects)) != count {
		return offsets, false
	}
	ok := true
	for i, o := range objects {
		ok = ok && o.Index == uint64(i) && o.Name == fmt.Sprintf("%s.%016x", prefix, i) && (o.Head != nil) == head && (o.Snap != nil) == snap
		for label, view := range map[string]*rbdBaseObjectView{"head": o.Head, "snap": o.Snap} {
			if view == nil {
				continue
			}
			ok = ok && view.Offset == offsets[label] && view.Size <= objectSize &&
				(view.Exists && view.Errno == 0 && len(view.SHA256) == 64 || !view.Exists && view.Errno == 2 && view.Size == 0 && view.SHA256 == "")
			offsets[label] += view.Size
		}
	}
	return offsets, ok
}

func rbdCloneCallsValid(calls []rbdWriteClassCall, objects map[string]string, plan [][3]string) bool {
	if len(calls) != len(plan) {
		return false
	}
	for i := range calls {
		if !rbdLockCallValid(&calls[i], objects[plan[i][0]], plan[i][1], plan[i][2]) {
			return false
		}
	}
	return true
}

func rbdCloneTraceValid(trace []rbdCloneTrace) bool {
	if len(trace) == 0 || len(trace) > rbdCloneTraceLimit {
		return false
	}
	for _, line := range trace {
		if line.Direction != "send" && line.Direction != "receive" || len(line.Message) > rbdCloneTraceWidth || !strings.HasPrefix(line.Message, "osd_op") ||
			!strings.Contains(line.Message, "rbd_data.") {
			return false
		}
	}
	return true
}

func rbdCloneCopyupTraceValid(lines []rbdCloneCopyupLine) bool {
	if len(lines) > rbdCloneCopyupLimit {
		return false
	}
	for _, line := range lines {
		if len(line.Message) > rbdCloneTraceWidth || !strings.HasPrefix(line.Message, rbdCloneCopyupPrefix) {
			return false
		}
	}
	return true
}

// decodeRBDCloneNative accepts exactly the shape of one admitted action for
// the owned plan. It checks structure only: which parent, overlap, object or
// trace state each observation must show after the Go steps is the test's
// judgment, so a Go failure is reported by the test instead of stopping the
// control loop.
func decodeRBDCloneNative(action, token string, request int64, plan rbdClonePlan, data []byte) (rbdCloneNative, error) {
	var result rbdCloneNative
	if err := decodeRBDResult("clone", data, &result); err != nil {
		return rbdCloneNative{}, err
	}
	if !result.matches(action, token, request, plan.Pool) || result.Parent != plan.Parent || result.Clone != plan.Clone {
		return rbdCloneNative{}, errors.New("native RBD clone output identity differs")
	}
	snapshot := rbdCloneHasSnapshot(action)
	c, p, ps, cs := result.CloneView, result.ParentView, result.ParentSnapshotView, result.CloneSnapshotView
	ok := rbdCloneViewValid(c, plan) && rbdCloneViewValid(p, plan) && rbdCloneViewValid(ps, plan) && c.ImageID != p.ImageID && ps.ImageID == p.ImageID &&
		p.Parent == nil && rbdCloneNoOverlap(p.Overlap) && ps.Parent == nil && rbdCloneNoOverlap(ps.Overlap) && rbdCloneSnapshotsAre(p, plan.ParentSnapshot, plan.Size) &&
		rbdCloneSnapshotsAre(ps, plan.ParentSnapshot, plan.Size) && (action == "flatten" || c.Parent != nil && c.Overlap != nil) &&
		(c.Parent == nil || c.Parent.ImageID == p.ImageID && c.Parent.SnapID == p.Snapshots[0].ID && c.Parent.SnapName == plan.ParentSnapshot && c.Parent.ImageName == plan.Parent) &&
		len(result.Children) <= 4 && (cs != nil) == snapshot
	if snapshot {
		// The clone snapshot keeps its parent link, also after a flatten
		// without deep-flatten.
		ok = ok && rbdCloneSnapshotsAre(c, plan.CloneSnapshot, plan.Size) && rbdCloneViewValid(cs, plan) && cs.ImageID == c.ImageID && rbdCloneSnapshotsAre(cs, plan.CloneSnapshot, plan.Size) &&
			cs.Parent != nil && cs.Overlap != nil && cs.Parent.ImageID == p.ImageID && cs.Parent.SnapID == p.Snapshots[0].ID
	} else {
		ok = ok && len(c.Snapshots) == 0
	}
	if !ok {
		return rbdCloneNative{}, fmt.Errorf("native RBD clone %s image views differ", action)
	}
	cloneObjects := map[string]string{"id": "rbd_id." + plan.Clone, "header": "rbd_header." + c.ImageID}
	parentObjects := map[string]string{"id": "rbd_id." + plan.Parent, "header": "rbd_header." + p.ImageID}
	ok = rbdCloneCallsValid(result.CloneCalls, cloneObjects, rbdCloneCalls) && rbdCloneCallsValid(result.ParentCalls, parentObjects, rbdCloneParentCalls) &&
		(result.CloneSnapshotCalls != nil) == snapshot
	if snapshot {
		var methods [][3]string
		for _, method := range rbdCloneSnapshotCalls {
			methods = append(methods, [3]string{"header", "rbd", method})
		}
		ok = ok && rbdCloneCallsValid(result.CloneSnapshotCalls, cloneObjects, methods)
	}
	if !ok {
		return rbdCloneNative{}, fmt.Errorf("native RBD clone %s class calls differ", action)
	}
	objectSize := uint64(1) << plan.Order
	cloneOffsets, cloneOK := rbdCloneObjectsValid(result.CloneObjects, c.Stat.Prefix, c.Stat.Objects, true, snapshot, objectSize)
	parentOffsets, parentOK := rbdCloneObjectsValid(result.ParentObjects, p.Stat.Prefix, p.Stat.Objects, false, true, objectSize)
	ok = ok && cloneOK && parentOK && len(result.Blobs) == len(rbdCloneBlobKeys(action))
	if !ok {
		return rbdCloneNative{}, fmt.Errorf("native RBD clone %s object offsets or blob count differ", action)
	}
	lengths := map[string]uint64{"clone_head": plan.Size, "clone_objects_head": cloneOffsets["head"], "clone_snap": plan.Size, "clone_objects_snap": cloneOffsets["snap"],
		"parent_head": plan.Size, "parent_snap": plan.Size, "parent_objects_snap": parentOffsets["snap"]}
	for _, key := range rbdCloneBlobKeys(action) {
		blob, present := result.Blobs[key]
		ok = ok && present && blob.Name == rbdCloneBlobName(action, key) && blob.Length <= rbdBaseBlobLimit && blob.Length == lengths[key] && len(blob.SHA256) == 64
	}
	if !ok {
		return rbdCloneNative{}, fmt.Errorf("native RBD clone %s blob names, lengths or digests differ", action)
	}
	ok = ok && (result.Trace != nil) == rbdCloneTraced(action) && (result.Trace == nil || rbdCloneTraceValid(result.Trace)) && (action == "flatten") == (result.FlattenNS > 0) && result.FlattenNS >= 0 &&
		(result.CopyupTrace == nil || rbdCloneTraced(action) && rbdCloneCopyupTraceValid(result.CopyupTrace))
	if !ok {
		return rbdCloneNative{}, fmt.Errorf("native RBD clone %s trace or flatten timing differ", action)
	}
	switch action {
	case "setup":
		ok = ok && len(result.Writes) == len(plan.ParentPreWrites)+len(plan.ParentPostWrites) &&
			rbdLockWritesValid(result.Writes[:min(len(result.Writes), len(plan.ParentPreWrites))], "parent-pre", plan.ParentPreWrites) &&
			rbdLockWritesValid(result.Writes[min(len(result.Writes), len(plan.ParentPreWrites)):], "parent-post", plan.ParentPostWrites)
	case "write":
		ok = ok && rbdLockWritesValid(result.Writes, "native", plan.NativeWrites)
	default:
		ok = ok && result.Writes == nil
	}
	if !ok {
		return rbdCloneNative{}, fmt.Errorf("native RBD clone %s write receipts differ", action)
	}
	return result, nil
}

// checkRBDCloneBlobs verifies that each published binary view of one action
// matches its receipt.
func checkRBDCloneBlobs(out, action string, blobs map[string]rbdBaseBlob) error {
	for _, key := range rbdCloneBlobKeys(action) {
		blob := blobs[key]
		name := rbdCloneBlobName(action, key)
		if err := checkNamedRBDBlob(out, "RBD clone", name, blob); err != nil {
			return err
		}
	}
	return nil
}

// rbdCloneNativeTimeout bounds one native clone action: image creation,
// writes, a snapshot or a six-object flatten, then the observation.
const rbdCloneNativeTimeout = 90 * time.Second

func (c *fixtureCluster) rbdCloneRunNative(ctx context.Context, action string, request int64) (*ceph.NativeCommandResult, rbdCloneNative, error) {
	x := c.rbdBase
	plan, err := json.Marshal(x.clonePlan)
	if err != nil {
		return nil, rbdCloneNative{}, err
	}
	argv := []string{"python3", "-c", rbdCloneNativePython, "client.rbd-base-native-" + x.token, action, x.token, strconv.FormatInt(request, 10), string(plan)}
	process, err := c.runKeyedNative(ctx, c.Container, ceph.NativeCommand{Argv: argv, Timeout: rbdCloneNativeTimeout, MaxStdout: rbdBaseJSONLimit, MaxStderr: 16 << 10, Label: "owned native RBD clone " + action}, x.native)
	if err != nil || !process.Complete() || process.ExitCode != 0 {
		return &process, rbdCloneNative{}, errors.Join(err, fmt.Errorf("native RBD clone %s did not complete (exit %d, timed out %v)", action, process.ExitCode, process.TimedOut))
	}
	native, err := decodeRBDCloneNative(action, x.token, request, x.clonePlan, bytes.TrimSpace(process.Stdout))
	return &process, native, err
}

// parseRBDCloneRequest admits <id> <ownership token> <action> where the
// action is the next one of rbdCloneActions (next is its index).
func parseRBDCloneRequest(fields []string, token string, previousID int64, next int) (int64, string, error) {
	return parseOrderedRBDRequest("clone", rbdCloneActions, fields, token, previousID, next)
}

// rbdCloneTarget names the owned state one clone action changes.
func rbdCloneTarget(plan rbdClonePlan, action string) string {
	switch action {
	case "setup":
		return plan.Parent + "@" + plan.ParentSnapshot + "," + plan.Clone
	case "write":
		return plan.Clone + ":native-write"
	case "snapshot":
		return plan.Clone + "@" + plan.CloneSnapshot
	case "flatten":
		return plan.Clone + ":flatten"
	}
	return plan.Clone
}

// rbdCloneControl runs one native action of the closed clone sequence. The
// setup, write, snapshot and flatten actions are journaled as mutations, the
// two observations as read-only actions.
func (c *fixtureCluster) rbdCloneControl(ctx context.Context, out string, fields []string) (resultErr error) {
	x := c.rbdBase
	if !c.profile.rbdBase || x == nil || x.out != out || x.setup == nil || x.native == nil || !x.plan.owned(x.token) || !x.clonePlan.owned(x.token) {
		return errors.New("invalid owned RBD clone control scope")
	}
	ctx, stop := context.WithTimeout(ctx, rbdCloneNativeTimeout+20*time.Second)
	defer stop()
	if err := lockMDSFresh(ctx, &x.mu); err != nil {
		return err
	}
	defer x.mu.Unlock()
	if x.cleanupAttempted {
		return errors.New("RBD clone control requested after cleanup began")
	}
	id, action, err := parseRBDCloneRequest(fields, x.token, x.cloneLastRequestID, x.cloneNext)
	if err != nil {
		return err
	}
	x.cloneLastRequestID = id
	x.cloneNext++
	started := time.Now()
	result := map[string]any{"source_commit": c.profile.release().Commit, "token": x.token, "request_id": id, "action": action, "plan": x.clonePlan}
	defer func() {
		result["elapsed_ms"] = time.Since(started).Milliseconds()
		result["observed_utc"] = time.Now().UTC().Format(time.RFC3339Nano)
		result["complete"] = resultErr == nil
		if resultErr != nil {
			result["error"] = resultErr.Error()
		}
		resultErr = errors.Join(resultErr, writeMDSFreshJSON(out, "rbd-clone-"+action+".json", result))
	}()
	m, err := c.rbdBaseBeginAction("native-clone-"+action, rbdCloneTarget(x.clonePlan, action), id, strings.HasPrefix(action, "observe-"))
	result["mutation"] = m
	if err != nil {
		return err
	}
	process, native, err := c.rbdCloneRunNative(ctx, action, id)
	result["native_process"] = process
	result["phase_diagnostic"] = readRBDClonePhase(out, x.token, action, id)
	if err != nil && rbdCloneTraced(action) {
		// A separate read-only process survives a fatal signal in the driver.
		// Its failure must never replace the original process/mutation outcome.
		captureCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		result["partial_trace"] = c.captureRBDCloneTrace(captureCtx, x.token, action)
		cancel()
	}
	if err == nil && native.PoolID != x.poolID {
		err = errors.New("native RBD clone action used another pool")
	}
	if err == nil {
		err = checkRBDCloneBlobs(out, action, native.Blobs)
	}
	if err != nil {
		return c.rbdBaseFinish(m, err)
	}
	result["native"] = native
	return c.rbdBaseFinish(m, nil)
}

var _ = defineRequestControl("rbd-clone", frozenControlRank(14), (*fixtureCluster).rbdCloneControl)

// saveMetadata collects these public receipts of this
// file's controls when they exist.
var _ = collectDiagnosticFiles(
	"rbd-clone-flatten.json",
	"rbd-clone-observe-copyup.json",
	"rbd-clone-observe-snapshot.json",
	"rbd-clone-results.json",
	"rbd-clone-setup.json",
	"rbd-clone-snapshot.json",
	"rbd-clone-write.json",
)
