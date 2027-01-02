package main

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// The RBD write acceptance reuses the RBD base scope (token, owned pool and
// both identities) and adds one more native librbd image to the owned pool,
// created only on the test's request. The Go test then writes to that image
// through the explicit OSD API: data objects under the image SnapContext,
// rbd class header methods, the lock class and a header notify. The closed
// control here only lets native librbd and librados create the image and
// observe it afterwards: read-only opens (no header watch) after each Go step,
// and one read-write open whose header watch receives the Go notify. Every
// native action is journaled in rbd-base-owned.json before it is issued and is
// never reissued; the image goes with the owned pool at cleanup. Image layout,
// class encodings and lock decoding stay in the test-only consumer. Native
// behavior relied upon:
// cls/rbd/cls_rbd.cc (set_size, metadata_set/get/list), cls/lock/cls_lock.cc
// and cls_lock_ops.h, librbd/ImageWatcher.cc (HeaderUpdatePayload),
// librbd/ImageState.cc (refresh_if_required), librbd/internal.cc
// (list_lockers), librbd/io/ObjectRequest.cc, pybind/rbd/rbd.pyx and
// pybind/rados/rados.pyx at v20.2.4 (LGPL-2.1 references; no code
// copied).

// rbdWriteActions is the closed, ordered action sequence of the write
// control. Each action runs at most once and only after its predecessors.
var rbdWriteActions = []string{"setup", "observe-written", "observe-resized", "observe-locked", "observe-unlocked", "watch"}

// rbdWriteBlobViews names the binary views every native write action
// publishes; the file of view v for action a is rbd-write-<a>-<v>.bin.
var rbdWriteBlobViews = map[string]string{
	"image_head":   "image-head",
	"image_snap":   "image-snap",
	"objects_head": "objects-head",
	"objects_snap": "objects-snap",
}

func rbdWriteBlobName(action, key string) string {
	return "rbd-write-" + action + "-" + rbdWriteBlobViews[key] + ".bin"
}

// rbdWriteClassCalls is the fixed native exec list of every observation:
// get_id on the id object, then rbd and lock methods on the header.
var rbdWriteClassCalls = [][2]string{
	{"rbd", "get_id"}, {"rbd", "get_size"}, {"rbd", "get_size"}, {"rbd", "get_object_prefix"}, {"rbd", "get_features"},
	{"rbd", "get_snapcontext"}, {"rbd", "metadata_list"}, {"lock", "get_info"},
}

// rbdWritePlan is the fixed recipe of the write image. GoWrites, GoResize,
// GoResizeWatched and the metadata pair are performed by the Go test; the
// native driver only creates the image (pre- and post-snapshot writes).
type rbdWritePlan struct {
	Pool            string          `json:"pool"`
	BaseImage       string          `json:"base_image"`
	Image           string          `json:"image"`
	Snapshot        string          `json:"snapshot"`
	Order           int             `json:"order"`
	Size            uint64          `json:"size"`
	Features        uint64          `json:"features"`
	PreWrites       []rbdBaseExtent `json:"pre_snapshot_writes"`
	PostWrites      []rbdBaseExtent `json:"post_snapshot_writes"`
	GoWrites        []rbdBaseExtent `json:"go_writes"`
	GoResize        uint64          `json:"go_resize"`
	GoResizeWatched uint64          `json:"go_resize_watched"`
	MetadataKey     string          `json:"metadata_key"`
	MetadataValue   string          `json:"metadata_value"`
}

// rbdWritePlanFor places a 256 KiB, four-object image: object 0 written fully
// and object 1 partly before the snapshot, object 1 rewritten after it (so it
// already has a clone), objects 2 and 3 absent. The Go writes then hit object
// 0 (no clone yet: the OSD must clone it), object 1 (already cloned), object 2
// (created) and one image extent across the boundary of objects 2 and 3.
func rbdWritePlanFor(token string) rbdWritePlan {
	const k = 1 << 10
	snapshot, key, value := "ceph-msgr-wsnap", "ceph-msgr-write", "go-written"
	if len(token) >= 8 {
		snapshot += "-" + token[:8]
		key += "." + token[:8]
		value += "-" + token[:8]
	}
	return rbdWritePlan{Pool: "ceph-msgr-rbd-" + token, BaseImage: "ceph-msgr-image-" + token, Image: "ceph-msgr-write-" + token, Snapshot: snapshot,
		Order: 16, Size: 256 * k,
		// RBD_FEATURE_LAYERING only, as the base image: no exclusive lock,
		// object map or journal, so the Go writes need no lock ownership.
		Features:   1,
		PreWrites:  []rbdBaseExtent{{0, 64 * k}, {64 * k, 16 * k}},
		PostWrites: []rbdBaseExtent{{72 * k, 8 * k}},
		GoWrites:   []rbdBaseExtent{{16 * k, 16 * k}, {64 * k, 4 * k}, {136 * k, 4 * k}, {188 * k, 8 * k}},
		GoResize:   320 * k, GoResizeWatched: 384 * k, MetadataKey: key, MetadataValue: value}
}

func (p rbdWritePlan) owned(token string) bool {
	return len(token) == 32 && p.Pool == "ceph-msgr-rbd-"+token && p.BaseImage == "ceph-msgr-image-"+token && p.Image == "ceph-msgr-write-"+token &&
		p.Snapshot == "ceph-msgr-wsnap-"+token[:8] && p.Order == 16 && p.Size == 256<<10 && p.Features == 1 && p.GoResize > p.Size && p.GoResizeWatched > p.GoResize &&
		p.MetadataKey == "ceph-msgr-write."+token[:8] && p.MetadataValue == "go-written-"+token[:8] && len(p.GoWrites) > 0
}

// sizes is the closed set of image sizes a native observation may report.
func (p rbdWritePlan) sizes() []uint64 { return []uint64{p.Size, p.GoResize, p.GoResizeWatched} }

// The fixed native write driver. The fixture passes only the token-bound plan
// and a closed action; the driver re-checks every name. librbd runs without
// its cache and with error-level stderr only. Read-only opens register no
// header watch (librbd/image/OpenRequest.cc); the watch action's read-write
// open does. Sources: pybind/rbd/rbd.pyx and pybind/rados/rados.pyx at
// v20.2.4; independent driver, no code copied.
//
//go:embed drivers/rbd_write.py
var rbdWriteNativePythonBody string
var rbdWriteNativePython = rbdSharedText + rbdSharedPublish + rbdSharedObjectViews + rbdSharedCall + rbdSharedWatchers + rbdSharedLockers + "\n" + rbdWriteNativePythonBody

type rbdWriteClassCall struct {
	Object    string `json:"object"`
	Class     string `json:"class"`
	Method    string `json:"method"`
	InputHex  string `json:"input_hex"`
	Code      int32  `json:"code"`
	OutputHex string `json:"output_hex"`
}

type rbdWriteLocker struct {
	Client  string `json:"client"`
	Cookie  string `json:"cookie"`
	Address string `json:"addr"`
}

type rbdWriteLockers struct {
	Empty     bool             `json:"empty"`
	Tag       string           `json:"tag"`
	Exclusive bool             `json:"exclusive"`
	Lockers   []rbdWriteLocker `json:"lockers"`
}

type rbdWriteMetadata struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

type rbdWritePhase struct {
	Phase      string             `json:"phase"`
	Size       uint64             `json:"size"`
	StatSize   uint64             `json:"stat_size"`
	Watchers   []rbdBaseWatcher   `json:"watchers"`
	WaitNS     int64              `json:"wait_ns,omitempty"`
	HeaderSize *rbdWriteClassCall `json:"header_size,omitempty"`
}

// rbdWriteNative is one complete write-driver output; unknown fields are
// refused.
type rbdWriteNative struct {
	rbdNativeIdentity
	rbdParentlessImage
	Image      string                 `json:"image"`
	OpFeatures uint64                 `json:"op_features"`
	Flags      uint64                 `json:"flags"`
	DataPoolID int64                  `json:"data_pool_id"`
	Snapshots  []rbdBaseSnapshot      `json:"snapshots"`
	Metadata   []rbdWriteMetadata     `json:"metadata"`
	Lockers    *rbdWriteLockers       `json:"lockers"`
	Watchers   []rbdBaseWatcher       `json:"watchers"`
	ClassCalls []rbdWriteClassCall    `json:"class_calls"`
	Writes     []rbdBaseWrite         `json:"writes,omitempty"`
	Objects    []rbdBaseObject        `json:"objects"`
	Blobs      map[string]rbdBaseBlob `json:"blobs"`
	Phases     []rbdWritePhase        `json:"phases,omitempty"`
}

func rbdWriteWatchersValid(watchers []rbdBaseWatcher) bool {
	return len(watchers) <= 16 && !slices.ContainsFunc(watchers, func(w rbdBaseWatcher) bool { return w.Address == "" || w.ID == 0 || w.Cookie == 0 })
}

// decodeRBDWriteNative accepts exactly the shape of one admitted action for
// the owned plan. It checks structure only: which size or lock state each
// observation must show after the Go steps is the test's judgment, so a Go
// failure is reported by the test instead of stopping the control loop.
func decodeRBDWriteNative(action, token string, request int64, plan rbdWritePlan, data []byte) (rbdWriteNative, error) {
	var result rbdWriteNative
	if err := decodeRBDResult("write", data, &result); err != nil {
		return rbdWriteNative{}, err
	}
	if !result.matches(action, token, request, plan.Pool) || result.Image != plan.Image {
		return rbdWriteNative{}, errors.New("native RBD write output identity differs")
	}
	s := result.Stat
	imageValid := result.validParentlessImage(plan.Image, plan.Order, plan.Features) &&
		slices.Contains(plan.sizes(), s.Size) && s.Objects == (s.Size+s.ObjectSize-1)/s.ObjectSize &&
		rbdSingleSnapshot(result.Snapshots, plan.Snapshot, plan.Size)
	if !imageValid {
		return rbdWriteNative{}, errors.New("native RBD write image differs")
	}
	observationsValid := len(result.Metadata) <= 16 && result.Lockers != nil && len(result.Lockers.Lockers) <= 16 && result.Lockers.Empty == (len(result.Lockers.Lockers) == 0) &&
		(!result.Lockers.Empty || result.Lockers.Tag == "" && !result.Lockers.Exclusive) && rbdWriteWatchersValid(result.Watchers)
	if !observationsValid {
		return rbdWriteNative{}, errors.New("native RBD write metadata, lockers or watchers differ")
	}
	callsValid := len(result.ClassCalls) == len(rbdWriteClassCalls)
	for i, call := range result.ClassCalls {
		_, inErr := hex.DecodeString(call.InputHex)
		_, outErr := hex.DecodeString(call.OutputHex)
		callsValid = callsValid && call.Class == rbdWriteClassCalls[i][0] && call.Method == rbdWriteClassCalls[i][1] && inErr == nil && outErr == nil && call.Code <= 0 && len(call.OutputHex) <= 16384 &&
			(i == 0) == (call.Object == result.IDObject) && (i == 0 || call.Object == result.HeaderObject)
	}
	if !callsValid {
		return rbdWriteNative{}, errors.New("native RBD write class calls differ")
	}
	objectsValid := len(result.Objects) == int(s.Objects)
	offsets := map[string]uint64{"head": 0, "snap": 0}
	for i, o := range result.Objects {
		objectsValid = objectsValid && o.Index == uint64(i) && o.Name == fmt.Sprintf("%s.%016x", s.Prefix, i)
		for label, view := range map[string]rbdBaseObjectView{"head": o.Head, "snap": o.Snap} {
			objectsValid = objectsValid && view.Offset == offsets[label] && view.Size <= s.ObjectSize && (view.Exists && view.Errno == 0 && len(view.SHA256) == 64 || !view.Exists && view.Errno == 2 && view.Size == 0 && view.SHA256 == "")
			offsets[label] += view.Size
		}
	}
	if !objectsValid {
		return rbdWriteNative{}, errors.New("native RBD write objects differ")
	}
	blobsValid := len(result.Blobs) == len(rbdWriteBlobViews)
	for key := range rbdWriteBlobViews {
		blob, present := result.Blobs[key]
		blobsValid = blobsValid && present && blob.Name == rbdWriteBlobName(action, key) && blob.Length <= rbdBaseBlobLimit && len(blob.SHA256) == 64
	}
	blobsValid = blobsValid && result.Blobs["image_head"].Length == s.Size && result.Blobs["image_snap"].Length == plan.Size &&
		result.Blobs["objects_head"].Length == offsets["head"] && result.Blobs["objects_snap"].Length == offsets["snap"]
	if !blobsValid {
		return rbdWriteNative{}, errors.New("native RBD write blobs differ")
	}
	switch action {
	case "setup":
		actionValid := s.Size == plan.Size && result.Phases == nil && len(result.Metadata) == 0 && result.Lockers.Empty && len(result.Watchers) == 0
		if len(result.Writes) != len(plan.PreWrites)+len(plan.PostWrites) {
			return result, errors.New("native RBD write action: unexpected setup write count")
		}
		for i, w := range result.Writes {
			want, phase := rbdBaseExtent{}, "pre"
			if i < len(plan.PreWrites) {
				want = plan.PreWrites[i]
			} else {
				want, phase = plan.PostWrites[i-len(plan.PreWrites)], "post"
			}
			actionValid = actionValid && w.Phase == phase && w.Offset == want.Offset && w.Length == want.Length && w.Written == want.Length && len(w.SHA256) == 64
		}
		if !actionValid {
			return rbdWriteNative{}, errors.New("native RBD write action differs")
		}
	case "observe-written", "observe-resized", "observe-locked", "observe-unlocked":
		if result.Writes != nil || result.Phases != nil {
			return rbdWriteNative{}, errors.New("native RBD write action differs")
		}
	case "watch":
		if result.Writes != nil {
			return rbdWriteNative{}, errors.New("native RBD write action differs")
		}
		phasesValid := len(result.Phases) == 3
		for i, label := range []string{"opened", "stale", "refreshed"} {
			if i >= len(result.Phases) {
				break
			}
			p := result.Phases[i]
			phasesValid = phasesValid && p.Phase == label && slices.Contains(plan.sizes(), p.Size) && slices.Contains(plan.sizes(), p.StatSize) && rbdWriteWatchersValid(p.Watchers) &&
				(i == 0) == (p.WaitNS == 0) && p.WaitNS >= 0 && (i == 1) == (p.HeaderSize != nil)
			if h := p.HeaderSize; h != nil {
				_, outErr := hex.DecodeString(h.OutputHex)
				phasesValid = phasesValid && h.Object == result.HeaderObject && h.Class == "rbd" && h.Method == "get_size" && h.InputHex == "feffffffffffffff" && h.Code <= 0 && outErr == nil && len(h.OutputHex) <= 64
			}
		}
		if !phasesValid {
			return rbdWriteNative{}, errors.New("native RBD write phases differ")
		}
	default:
		return rbdWriteNative{}, errors.New("native RBD write action differs")
	}
	return result, nil
}

// checkRBDWriteBlobs verifies that each published binary view of one action
// matches its receipt.
func checkRBDWriteBlobs(out, action string, blobs map[string]rbdBaseBlob) error {
	for key := range rbdWriteBlobViews {
		blob := blobs[key]
		name := rbdWriteBlobName(action, key)
		if err := checkNamedRBDBlob(out, "RBD write", name, blob); err != nil {
			return err
		}
	}
	return nil
}

func (c *fixtureCluster) rbdWriteRunNative(ctx context.Context, action string, request int64) (*ceph.NativeCommandResult, rbdWriteNative, error) {
	x := c.rbdBase
	plan, err := json.Marshal(x.writePlan)
	if err != nil {
		return nil, rbdWriteNative{}, err
	}
	timeout := 60 * time.Second
	if action == "watch" {
		// Two Go steps of at most 30 s each and the observation that follows.
		timeout = 100 * time.Second
	}
	argv := []string{"python3", "-c", rbdWriteNativePython, "client.rbd-base-native-" + x.token, action, x.token, strconv.FormatInt(request, 10), string(plan)}
	process, err := c.runKeyedNative(ctx, c.Container, ceph.NativeCommand{Argv: argv, Timeout: timeout, MaxStdout: rbdBaseJSONLimit, MaxStderr: 16 << 10, Label: "owned native RBD write " + action}, x.native)
	if err != nil || !process.Complete() || process.ExitCode != 0 {
		return &process, rbdWriteNative{}, errors.Join(err, fmt.Errorf("native RBD write %s did not complete (exit %d, timed out %v)", action, process.ExitCode, process.TimedOut))
	}
	native, err := decodeRBDWriteNative(action, x.token, request, x.writePlan, bytes.TrimSpace(process.Stdout))
	return &process, native, err
}

// parseRBDWriteRequest admits <id> <ownership token> <action> where the
// action is the next one of rbdWriteActions (next is its index).
func parseRBDWriteRequest(fields []string, token string, previousID int64, next int) (int64, string, error) {
	return parseOrderedRBDRequest("write", rbdWriteActions, fields, token, previousID, next)
}

// rbdWriteControl runs one native action of the closed write sequence. The
// setup and watch actions are journaled as mutations (image creation; a
// header watch registration), the observations as read-only actions.
func (c *fixtureCluster) rbdWriteControl(ctx context.Context, out string, fields []string) (resultErr error) {
	x := c.rbdBase
	if !c.profile.rbdBase || x == nil || x.out != out || x.setup == nil || x.native == nil || !x.plan.owned(x.token) || !x.writePlan.owned(x.token) {
		return errors.New("invalid owned RBD write control scope")
	}
	ctx, stop := context.WithTimeout(ctx, 120*time.Second)
	defer stop()
	if err := lockMDSFresh(ctx, &x.mu); err != nil {
		return err
	}
	defer x.mu.Unlock()
	if x.cleanupAttempted {
		return errors.New("RBD write control requested after cleanup began")
	}
	id, action, err := parseRBDWriteRequest(fields, x.token, x.writeLastRequestID, x.writeNext)
	if err != nil {
		return err
	}
	x.writeLastRequestID = id
	x.writeNext++
	started := time.Now()
	result := map[string]any{"source_commit": c.profile.release().Commit, "token": x.token, "request_id": id, "action": action, "plan": x.writePlan}
	defer func() {
		result["elapsed_ms"] = time.Since(started).Milliseconds()
		result["observed_utc"] = time.Now().UTC().Format(time.RFC3339Nano)
		result["complete"] = resultErr == nil
		if resultErr != nil {
			result["error"] = resultErr.Error()
		}
		resultErr = errors.Join(resultErr, writeMDSFreshJSON(out, "rbd-write-"+action+".json", result))
	}()
	target := x.writePlan.Image
	if action == "watch" {
		target += ":header-watch"
	}
	m, err := c.rbdBaseBeginAction("native-write-"+action, target, id, strings.HasPrefix(action, "observe-"))
	result["mutation"] = m
	if err != nil {
		return err
	}
	process, native, err := c.rbdWriteRunNative(ctx, action, id)
	result["native_process"] = process
	if err == nil && native.PoolID != x.poolID {
		err = errors.New("native RBD write action used another pool")
	}
	if err == nil {
		err = checkRBDWriteBlobs(out, action, native.Blobs)
	}
	if err != nil {
		return c.rbdBaseFinish(m, err)
	}
	result["native"] = native
	return c.rbdBaseFinish(m, nil)
}

var _ = defineRequestControl("rbd-write", frozenControlRank(12), (*fixtureCluster).rbdWriteControl)

// saveMetadata collects these public receipts of this
// file's controls when they exist.
var _ = collectDiagnosticFiles(
	"rbd-write-observe-locked.json",
	"rbd-write-observe-resized.json",
	"rbd-write-observe-unlocked.json",
	"rbd-write-observe-written.json",
	"rbd-write-results.json",
	"rbd-write-setup.json",
	"rbd-write-watch-state.json",
	"rbd-write-watch.json",
)
