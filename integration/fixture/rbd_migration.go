package main

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// The RBD migration acceptance reuses the RBD base scope (token, owned pool,
// both identities and the second owned pool of the group acceptance) and
// leaves every mutation to native librbd. The Go test reads the image
// directories, the trash, the image and group headers and the data objects
// with raw CLASS calls and object reads, holds a header watch where librbd
// lists watchers, and compares what it saw with native librados exec of the
// same inputs, native librbd listings and native librados reads published by
// this control. The closed sequence is
//
//   - setup: the source image s (layering, exclusive-lock, object-map and
//     fast-diff) with writes before and after one user snapshot, a group in
//     the first pool holding s, and the abort source image a with its own
//     writes;
//   - watched: a migration prepare of s while the Go client watches s's
//     header, which librbd refuses with EBUSY before any mutation;
//   - group-snapshot: a group snapshot of the group, so s holds a
//     group-namespace snapshot, then a migration prepare of s, which librbd
//     refuses with EBUSY, then the removal of the group snapshot;
//   - prepare: s migrated to the destination d in the second owned pool;
//   - execute: the migration executed while the Go client watches d's
//     header and acknowledges every notification;
//   - commit: the migration committed;
//   - abort-prepare: a migrated to the abort destination b in the second
//     owned pool;
//   - abort-watched: a migration abort while the Go client watches b's
//     header, which librbd refuses with EBUSY;
//   - abort: the migration aborted;
//   - cleanup: d removed from the group, the group, d and a removed, each
//     removal followed by a native absence read.
//
// Every native action is journaled in rbd-base-owned.json before it is
// issued and is never reissued; whatever an uncertain action leaves goes
// with the owned pools at fixture cleanup. Migration-record, trash and group
// decoding stay in the test-only consumer.
// Native behavior relied upon, at v20.2.4: librbd/api/Migration.cc
// (prepare, execute, commit and abort; the watcher refusals; the refusal of
// non-user snapshots; the source moved to the trash with source MIGRATION;
// the group membership moved to the destination and back; set_state and
// notify_update), librbd/deep_copy/SnapshotCopyRequest.cc (the destination's
// snapshots), cls/rbd/cls_rbd.cc (migration_get, set_migration and the
// MIGRATING feature, trash_get, image_group_get, group_image_list,
// get_features, get_snapcontext, snapshot_get, dir_get_id),
// cls/rbd/cls_rbd_types.cc, pybind/rbd/rbd.pyx and pybind/rados/rados.pyx
// (LGPL-2.1 references; no code copied).

// capRBDMigration admits the migration acceptance. Its test runs alone on a
// fresh RBD fixture, so the owned pools hold only the base image besides the
// migration's images.
var capRBDMigration = defineExclusiveCapability(fixtureRBD, "rbd-migration",
	"run one test alone on a fresh RBD fixture with a second owned pool and the native image migration sequence",
	"RBD=1", nil)

// rbdMigrationActions is the closed, ordered action sequence of the
// migration control. Each action runs at most once and only after its
// predecessors. rbdMigrationRefusing are the actions whose native call
// librbd must refuse.
var (
	rbdMigrationActions  = []string{"setup", "watched", "group-snapshot", "prepare", "execute", "commit", "abort-prepare", "abort-watched", "abort", "cleanup"}
	rbdMigrationRefusing = []string{"watched", "group-snapshot", "abort-watched"}
)

// rbdMigrationKeys are the image keys: the source s and its destination d,
// the abort source a and its destination b.
var rbdMigrationKeys = []string{"s", "d", "a", "b"}

// rbdMigrationPlan is the fixed recipe of the migration acceptance. Pool
// holds the group, the base image and both sources; SecondPool holds both
// destinations.
type rbdMigrationPlan struct {
	Pool             string          `json:"pool"`
	SecondPool       string          `json:"second_pool"`
	BaseImage        string          `json:"base_image"`
	Group            string          `json:"group"`
	GroupSnapshot    string          `json:"group_snapshot"`
	Snapshot         string          `json:"snapshot"`
	Source           string          `json:"source"`
	Destination      string          `json:"destination"`
	AbortSource      string          `json:"abort_source"`
	AbortDestination string          `json:"abort_destination"`
	Order            int             `json:"order"`
	Size             uint64          `json:"size"`
	Features         uint64          `json:"features"`
	ListPage         uint64          `json:"list_page"`
	PreWrites        []rbdBaseExtent `json:"pre_snapshot_writes"`
	PostWrites       []rbdBaseExtent `json:"post_snapshot_writes"`
	AbortWrites      []rbdBaseExtent `json:"abort_writes"`
}

// rbdMigrationPlanFor places two three-object images. The source s has
// object 0 and part of object 1 before its snapshot and, after it, part of
// object 0 rewritten and object 2 created; the abort source a has parts of
// objects 0 and 2.
func rbdMigrationPlanFor(token string) rbdMigrationPlan {
	const k = 1 << 10
	short := ""
	if len(token) >= 8 {
		short = "-" + token[:8]
	}
	return rbdMigrationPlan{Pool: "ceph-msgr-rbd-" + token, SecondPool: rbdGroupSecondPoolName(token), BaseImage: "ceph-msgr-image-" + token,
		Group: "ceph-msgr-mgroup-" + token, GroupSnapshot: "ceph-msgr-mgsnap" + short, Snapshot: "ceph-msgr-msnap" + short,
		Source: "ceph-msgr-msrc-" + token, Destination: "ceph-msgr-mdst-" + token, AbortSource: "ceph-msgr-masrc-" + token, AbortDestination: "ceph-msgr-madst-" + token,
		Order: 16, Size: 192 * k, Features: rbdGroupFeatures, ListPage: 16,
		PreWrites: []rbdBaseExtent{{0, 48 * k}, {80 * k, 16 * k}}, PostWrites: []rbdBaseExtent{{16 * k, 16 * k}, {128 * k, 8 * k}},
		AbortWrites: []rbdBaseExtent{{8 * k, 24 * k}, {136 * k, 32 * k}}}
}

func (p rbdMigrationPlan) owned(token string) bool {
	if len(token) != 32 {
		return false
	}
	want := rbdMigrationPlanFor(token)
	return p.Pool == want.Pool && p.SecondPool == want.SecondPool && p.BaseImage == want.BaseImage && p.Group == want.Group && p.GroupSnapshot == want.GroupSnapshot &&
		p.Snapshot == want.Snapshot && p.Source == want.Source && p.Destination == want.Destination && p.AbortSource == want.AbortSource &&
		p.AbortDestination == want.AbortDestination && p.Order == want.Order && p.Size == want.Size && p.Features == want.Features && p.ListPage == want.ListPage &&
		slices.Equal(p.PreWrites, want.PreWrites) && slices.Equal(p.PostWrites, want.PostWrites) && slices.Equal(p.AbortWrites, want.AbortWrites)
}

// image returns the name and pool of the image with key k.
func (p rbdMigrationPlan) image(k string) (name, pool string) {
	switch k {
	case "s":
		return p.Source, p.Pool
	case "d":
		return p.Destination, p.SecondPool
	case "a":
		return p.AbortSource, p.Pool
	case "b":
		return p.AbortDestination, p.SecondPool
	}
	return "", ""
}

// rbdMigrationState is the migration control's part of the RBD base scope:
// its plan, the last control request, the index of the next admitted action
// and the image IDs native outputs have reported so far (passed to later
// actions, so the driver can name the headers of images that left their
// directory).
type rbdMigrationState struct {
	plan          rbdMigrationPlan
	lastRequestID int64
	next          int
	ids           map[string]string
}

// The fixed native migration driver. The fixture passes only the token-bound
// plan, a closed action and the image IDs earlier actions reported; the
// driver re-checks every name. librbd runs without its cache and with
// error-level stderr only. Every native class call is a librados exec of a
// read method. An image's ID is its directory entry's, else its trash
// entry's, else the one passed in. Sources: pybind/rbd/rbd.pyx and
// pybind/rados/rados.pyx at v20.2.4; independent driver, no code
// copied.
//
//go:embed drivers/rbd_migration.py
var rbdMigrationNativePythonBody string
var rbdMigrationNativePython = rbdSharedText + rbdSharedPublish + rbdSharedCall + rbdSharedErrnoOf + rbdSharedLstr + "\n" + rbdMigrationNativePythonBody

type rbdMigrationWrite struct {
	Image   string `json:"image"`
	Phase   string `json:"phase"`
	Offset  uint64 `json:"offset"`
	Length  uint64 `json:"length"`
	Written uint64 `json:"written"`
	SHA256  string `json:"sha256"`
}

// rbdMigrationDataView is one image's data objects at the head or at one
// snapshot, as native librados reads them.
type rbdMigrationDataView struct {
	Label       string               `json:"label"`
	SnapID      uint64               `json:"snap_id"`
	Objects     []rbdGroupObjectView `json:"objects"`
	ObjectBytes rbdBaseBlob          `json:"object_bytes"`
}

// rbdMigrationReads is what a native librbd reader of an image found, when
// its name was in its directory: features, snapshots and the bytes at the
// head and at each snapshot, or the errno of a refused open.
type rbdMigrationReads struct {
	Errno          int                `json:"errno"`
	Features       uint64             `json:"features,omitempty"`
	OpFeatures     uint64             `json:"op_features,omitempty"`
	Snapshots      []rbdGroupSnapshot `json:"snapshots,omitempty"`
	Head           *rbdBaseBlob       `json:"head,omitempty"`
	SnapshotImages []rbdBaseBlob      `json:"snapshot_images,omitempty"`
}

type rbdMigrationTrash struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	Source string `json:"source"`
}

// rbdMigrationStatus is librbd's migration status as the Python binding
// returns it. The binding fills dest_pool_id from the source pool ID
// (pybind/rbd/rbd.pyx migration_status at v20.2.4); the test reads
// the destination pool from the migration records instead.
type rbdMigrationStatus struct {
	SourcePoolID        int64  `json:"source_pool_id"`
	SourcePoolNamespace string `json:"source_pool_namespace"`
	SourceImageName     string `json:"source_image_name"`
	SourceImageID       string `json:"source_image_id"`
	DestPoolID          int64  `json:"dest_pool_id"`
	DestPoolNamespace   string `json:"dest_pool_namespace"`
	DestImageName       string `json:"dest_image_name"`
	DestImageID         string `json:"dest_image_id"`
	State               int    `json:"state"`
	StateDescription    string `json:"state_description"`
}

// rbdMigrationImageView is one image observation.
type rbdMigrationImageView struct {
	Key           string                       `json:"key"`
	Name          string                       `json:"name"`
	Pool          string                       `json:"pool"`
	PoolID        int64                        `json:"pool_id"`
	ImageID       string                       `json:"image_id"`
	IDSource      string                       `json:"id_source"`
	DirectoryCall *rbdWriteClassCall           `json:"directory_call"`
	Status        *rbdMigrationStatus          `json:"status"`
	StatusErrno   int                          `json:"status_errno,omitempty"`
	HeaderObject  string                       `json:"header_object,omitempty"`
	HeaderErrno   int                          `json:"header_errno,omitempty"`
	TrashCall     *rbdWriteClassCall           `json:"trash_call,omitempty"`
	Trash         *rbdMigrationTrash           `json:"trash"`
	TrashErrno    int                          `json:"trash_errno,omitempty"`
	Calls         map[string]rbdWriteClassCall `json:"calls,omitempty"`
	SnapshotCalls []rbdWriteClassCall          `json:"snapshot_calls,omitempty"`
	Views         []rbdMigrationDataView       `json:"views,omitempty"`
	Reads         *rbdMigrationReads           `json:"reads"`
}

type rbdMigrationGroupView struct {
	Name          string             `json:"name"`
	ID            string             `json:"id"`
	HeaderObject  string             `json:"header_object"`
	Members       []rbdGroupMember   `json:"members"`
	Snapshots     []string           `json:"snapshots"`
	DirectoryCall *rbdWriteClassCall `json:"directory_call"`
	ImageListCall *rbdWriteClassCall `json:"image_list_call"`
}

type rbdMigrationRefusal struct {
	Errno     int   `json:"errno"`
	ElapsedNS int64 `json:"elapsed_ns"`
}

type rbdMigrationRemovedImage struct {
	Key            string `json:"key"`
	Name           string `json:"name"`
	Pool           string `json:"pool"`
	ImageID        string `json:"image_id"`
	Objects        uint64 `json:"objects"`
	HeaderErrno    int    `json:"header_errno"`
	IDErrno        int    `json:"id_errno"`
	ObjectMapErrno int    `json:"object_map_errno"`
	DataErrno      []int  `json:"data_errno"`
}

type rbdMigrationRemoval struct {
	GroupID          string                     `json:"group_id"`
	GroupHeader      string                     `json:"group_header"`
	Images           []rbdMigrationRemovedImage `json:"images"`
	MembersAfter     []rbdGroupMember           `json:"members_after"`
	GroupHeaderErrno int                        `json:"group_header_errno"`
	DirectoryCall    *rbdWriteClassCall         `json:"directory_call"`
}

// rbdMigrationNative is one complete migration-driver output; unknown
// fields are refused.
type rbdMigrationNative struct {
	rbdNativeIdentity
	SecondPoolID          int64                   `json:"second_pool_id"`
	ImagesListed          []string                `json:"images_listed"`
	GroupsListed          []string                `json:"groups_listed"`
	TrashListed           []string                `json:"trash_listed"`
	Writes                []rbdMigrationWrite     `json:"writes,omitempty"`
	Refusal               *rbdMigrationRefusal    `json:"refusal,omitempty"`
	SourceSnapshotsDuring []rbdGroupSnapshot      `json:"source_snapshots_during,omitempty"`
	Group                 *rbdMigrationGroupView  `json:"group,omitempty"`
	Images                []rbdMigrationImageView `json:"images,omitempty"`
	Removed               *rbdMigrationRemoval    `json:"removed,omitempty"`
}

// rbdMigrationHeaderMethods are the header reads of every observation of an
// existing header.
var rbdMigrationHeaderMethods = []string{"get_features", "get_snapcontext", "image_group_get", "migration_get"}

func rbdMigrationBlobValid(blob *rbdBaseBlob, name string, length uint64) bool {
	return blob != nil && blob.Name == name && blob.Length == length && len(blob.SHA256) == 64
}

// rbdMigrationImageViewValid checks the structure of one image
// observation; which records, entries and contents it must show is the
// test's judgment.
func rbdMigrationImageViewValid(action string, v rbdMigrationImageView, key string, plan rbdMigrationPlan) bool {
	name, pool := plan.image(key)
	ok := v.Key == key && v.Name == name && v.Pool == pool && v.PoolID >= 0 && rbdGroupCallValid(v.DirectoryCall, "rbd_directory", "rbd", "dir_get_id") &&
		slices.Contains([]string{"directory", "trash", "known", ""}, v.IDSource) && (v.IDSource == "") == (v.ImageID == "") &&
		(v.Status == nil || v.StatusErrno == 0) && v.StatusErrno >= 0 && v.StatusErrno < 4096
	if !ok {
		return false
	}
	if v.ImageID == "" {
		return v.HeaderObject == "" && v.TrashCall == nil && v.Trash == nil && v.TrashErrno == 0 && len(v.Calls) == 0 && len(v.SnapshotCalls) == 0 && len(v.Views) == 0 && v.Reads == nil &&
			v.DirectoryCall.Code == -2
	}
	ok = rbdGroupIDValid(v.ImageID) && v.HeaderObject == "rbd_header."+v.ImageID && (v.HeaderErrno == 0 || v.HeaderErrno == 2) &&
		rbdGroupCallValid(v.TrashCall, "rbd_trash", "rbd", "trash_get") && (v.Trash != nil) != (v.TrashErrno > 0) && v.TrashErrno < 4096 &&
		len(v.SnapshotCalls) <= 4 && len(v.Views) == len(v.SnapshotCalls)+1 && (v.Reads != nil) == (v.DirectoryCall.Code == 0)
	if v.HeaderErrno == 0 {
		ok = ok && slices.Equal(slices.Sorted(maps.Keys(v.Calls)), rbdMigrationHeaderMethods)
		for method, call := range v.Calls {
			ok = ok && rbdGroupCallValid(&call, v.HeaderObject, "rbd", method)
		}
	} else {
		ok = ok && len(v.Calls) == 0 && len(v.SnapshotCalls) == 0
	}
	for i := range v.SnapshotCalls {
		ok = ok && rbdGroupCallValid(&v.SnapshotCalls[i], v.HeaderObject, "rbd", "snapshot_get")
	}
	objects := plan.Size >> plan.Order
	for i, view := range v.Views {
		var offset uint64
		ok = ok && len(view.Objects) == int(objects) && (i == 0) == (view.Label == "head") && (i == 0) == (view.SnapID == 0) && (i == 0 || view.Label == fmt.Sprintf("s%d", view.SnapID))
		for j, o := range view.Objects {
			ok = ok && o.Index == uint64(j) && o.Offset == offset && o.Size <= 1<<plan.Order &&
				(o.Exists && o.Errno == 0 && len(o.SHA256) == 64 || !o.Exists && o.Errno == 2 && o.Size == 0 && o.SHA256 == "")
			offset += o.Size
		}
		ok = ok && rbdMigrationBlobValid(&view.ObjectBytes, "rbd-migration-"+action+"-"+key+"-"+view.Label+"-objects.bin", offset) && offset <= rbdBaseBlobLimit
	}
	if r := v.Reads; r != nil {
		if r.Errno != 0 {
			ok = ok && r.Errno > 0 && r.Errno < 4096 && r.Head == nil && r.Snapshots == nil && r.SnapshotImages == nil
		} else {
			ok = ok && rbdMigrationBlobValid(r.Head, "rbd-migration-"+action+"-"+key+"-head-image.bin", plan.Size) && len(r.Snapshots) <= 4 && len(r.SnapshotImages) == len(r.Snapshots)
			for i, s := range r.Snapshots {
				if i < len(r.SnapshotImages) {
					ok = ok && s.ID != 0 && len(s.Name) <= 512 && rbdMigrationBlobValid(&r.SnapshotImages[i], fmt.Sprintf("rbd-migration-%s-%s-s%d-image.bin", action, key, s.ID), plan.Size)
				}
			}
		}
	}
	return ok
}

// decodeRBDMigrationNative accepts exactly the shape of one admitted
// action for the owned plan. It checks structure only; the records, entries,
// refusals and contents are the test's judgment, so a mismatch is reported
// by the test instead of stopping the control loop.
func decodeRBDMigrationNative(action, token string, request int64, plan rbdMigrationPlan, data []byte) (rbdMigrationNative, error) {
	var result rbdMigrationNative
	if err := decodeRBDResult("migration", data, &result); err != nil {
		return rbdMigrationNative{}, err
	}
	if !result.matches(action, token, request, plan.Pool) || !result.distinctPool(result.SecondPoolID) {
		return rbdMigrationNative{}, errors.New("native RBD migration output identity differs")
	}
	ok := len(result.ImagesListed) <= 16 && len(result.GroupsListed) <= 16 && len(result.TrashListed) <= 16 &&
		slices.Contains(rbdMigrationRefusing, action) == (result.Refusal != nil) && (result.Refusal == nil || result.Refusal.Errno >= 0 && result.Refusal.Errno < 4096 && result.Refusal.ElapsedNS > 0) &&
		(action == "group-snapshot") == (result.SourceSnapshotsDuring != nil) && len(result.SourceSnapshotsDuring) <= 4
	if action == "setup" {
		var want []rbdMigrationWrite
		for _, w := range []struct {
			key, phase string
			extents    []rbdBaseExtent
		}{{"s", "pre", plan.PreWrites}, {"s", "post", plan.PostWrites}, {"a", "pre", plan.AbortWrites}} {
			for _, e := range w.extents {
				want = append(want, rbdMigrationWrite{Image: w.key, Phase: w.phase, Offset: e.Offset, Length: e.Length, Written: e.Length})
			}
		}
		ok = ok && len(result.Writes) == len(want)
		for i, w := range result.Writes {
			if i < len(want) {
				sum := w.SHA256
				w.SHA256 = ""
				ok = ok && w == want[i] && len(sum) == 64
			}
		}
	} else {
		ok = ok && result.Writes == nil
	}
	if action != "cleanup" {
		g := result.Group
		ok = ok && result.Removed == nil && g != nil && g.Name == plan.Group && rbdGroupIDValid(g.ID) && g.HeaderObject == "rbd_group_header."+g.ID && len(g.Members) <= 4 &&
			len(g.Snapshots) <= 4 && rbdGroupCallValid(g.DirectoryCall, "rbd_group_directory", "rbd", "dir_get_id") && rbdGroupCallValid(g.ImageListCall, g.HeaderObject, "rbd", "group_image_list") &&
			len(result.Images) == len(rbdMigrationKeys)
		for i, v := range result.Images {
			if i < len(rbdMigrationKeys) {
				ok = ok && rbdMigrationImageViewValid(action, v, rbdMigrationKeys[i], plan)
			}
		}
	} else {
		r := result.Removed
		ok = ok && result.Group == nil && result.Images == nil && r != nil && rbdGroupIDValid(r.GroupID) && r.GroupHeader == "rbd_group_header."+r.GroupID && len(r.Images) == 2 &&
			len(r.MembersAfter) <= 4 && (r.GroupHeaderErrno == 0 || r.GroupHeaderErrno == 2) && rbdGroupCallValid(r.DirectoryCall, "rbd_group_directory", "rbd", "dir_get_id")
		if r != nil {
			for i, image := range r.Images {
				if i >= 2 {
					break
				}
				key := []string{"d", "a"}[i]
				name, pool := plan.image(key)
				errnoOK := func(e int) bool { return e == 0 || e == 2 }
				ok = ok && image.Key == key && image.Name == name && image.Pool == pool && rbdGroupIDValid(image.ImageID) && image.Objects == plan.Size>>plan.Order &&
					errnoOK(image.HeaderErrno) && errnoOK(image.IDErrno) && errnoOK(image.ObjectMapErrno) && len(image.DataErrno) == int(image.Objects) &&
					!slices.ContainsFunc(image.DataErrno, func(e int) bool { return !errnoOK(e) })
			}
		}
	}
	if !ok {
		return rbdMigrationNative{}, fmt.Errorf("native RBD migration %s output shape differs", action)
	}
	return result, nil
}

// checkRBDMigrationBlobs verifies every published binary view of one
// action.
func checkRBDMigrationBlobs(out string, images []rbdMigrationImageView) error {
	for _, image := range images {
		blobs := []rbdBaseBlob{}
		for _, view := range image.Views {
			blobs = append(blobs, view.ObjectBytes)
		}
		if r := image.Reads; r != nil && r.Head != nil {
			blobs = append(append(blobs, *r.Head), r.SnapshotImages...)
		}
		for _, blob := range blobs {
			if err := checkRBDBlob(out, "RBD migration", blob.Name, blob); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *fixtureCluster) rbdMigrationRunNative(ctx context.Context, action string, request int64) (*ceph.NativeCommandResult, rbdMigrationNative, error) {
	x := c.rbdBase
	plan, err := json.Marshal(x.migration.plan)
	if err != nil {
		return nil, rbdMigrationNative{}, err
	}
	ids, err := json.Marshal(x.migration.ids)
	if err != nil {
		return nil, rbdMigrationNative{}, err
	}
	argv := []string{"python3", "-c", rbdMigrationNativePython, "client.rbd-base-native-" + x.token, action, x.token, strconv.FormatInt(request, 10), string(plan), string(ids)}
	process, err := c.runKeyedNative(ctx, c.Container, ceph.NativeCommand{Argv: argv, Timeout: 90 * time.Second, MaxStdout: rbdBaseJSONLimit, MaxStderr: 16 << 10, Label: "owned native RBD migration " + action}, x.native)
	if err != nil || !process.Complete() || process.ExitCode != 0 {
		return &process, rbdMigrationNative{}, errors.Join(err, fmt.Errorf("native RBD migration %s did not complete (exit %d, timed out %v)", action, process.ExitCode, process.TimedOut))
	}
	native, err := decodeRBDMigrationNative(action, x.token, request, x.migration.plan, bytes.TrimSpace(process.Stdout))
	return &process, native, err
}

// parseRBDMigrationRequest admits <id> <ownership token> <action> where the
// action is the next one of rbdMigrationActions (next is its index).
func parseRBDMigrationRequest(fields []string, token string, previousID int64, next int) (int64, string, error) {
	return parseOrderedRBDRequest("migration", rbdMigrationActions, fields, token, previousID, next)
}

// rbdMigrationTarget names what one action changes in the mutation journal.
func rbdMigrationTarget(plan rbdMigrationPlan, action string) string {
	src, dst := plan.Pool+"/"+plan.Source, plan.SecondPool+"/"+plan.Destination
	asrc, adst := plan.Pool+"/"+plan.AbortSource, plan.SecondPool+"/"+plan.AbortDestination
	switch action {
	case "setup":
		return src + "@" + plan.Snapshot + "," + asrc + "," + plan.Pool + "/" + plan.Group
	case "watched":
		return src + "->" + dst + ":refused"
	case "group-snapshot":
		return plan.Pool + "/" + plan.Group + "@" + plan.GroupSnapshot + "," + src + "->" + dst + ":refused"
	case "prepare", "execute", "commit":
		return src + "->" + dst + ":" + action
	case "abort-prepare":
		return asrc + "->" + adst + ":prepare"
	case "abort-watched":
		return asrc + "->" + adst + ":abort-refused"
	case "abort":
		return asrc + "->" + adst + ":abort"
	}
	return plan.Pool + "/" + plan.Group + "," + dst + "," + asrc + ":removed"
}

// rbdMigrationControl runs one native action of the closed migration
// sequence, only on a profile that admits capRBDMigration and after the
// second owned pool was created. Every action is journaled as a mutation;
// the refused actions too, since librbd may refuse after it changed
// something.
func (c *fixtureCluster) rbdMigrationControl(ctx context.Context, out string, fields []string) (resultErr error) {
	x := c.rbdBase
	if !c.profile.rbdBase || !c.profile.admits(capRBDMigration) || x == nil || x.out != out || x.setup == nil || x.native == nil || !x.plan.owned(x.token) ||
		!x.group.secondPoolIntent || x.group.secondPool == nil || x.group.secondPoolName != rbdGroupSecondPoolName(x.token) {
		return errors.New("invalid owned RBD migration control scope")
	}
	ctx, stop := context.WithTimeout(ctx, 120*time.Second)
	defer stop()
	if err := lockMDSFresh(ctx, &x.mu); err != nil {
		return err
	}
	defer x.mu.Unlock()
	if x.cleanupAttempted {
		return errors.New("RBD migration control requested after cleanup began")
	}
	if x.migration.plan.Pool == "" {
		x.migration.plan, x.migration.ids = rbdMigrationPlanFor(x.token), map[string]string{}
	}
	if !x.migration.plan.owned(x.token) {
		return errors.New("RBD migration plan is not bound to its token")
	}
	id, action, err := parseRBDMigrationRequest(fields, x.token, x.migration.lastRequestID, x.migration.next)
	if err != nil {
		return err
	}
	x.migration.lastRequestID = id
	x.migration.next++
	started := time.Now()
	result := map[string]any{"source_commit": c.profile.release().Commit, "token": x.token, "request_id": id, "action": action, "plan": x.migration.plan, "known_ids": maps.Clone(x.migration.ids)}
	defer func() {
		result["elapsed_ms"] = time.Since(started).Milliseconds()
		result["observed_utc"] = time.Now().UTC().Format(time.RFC3339Nano)
		result["complete"] = resultErr == nil
		if resultErr != nil {
			result["error"] = resultErr.Error()
		}
		resultErr = errors.Join(resultErr, writeMDSFreshJSON(out, "rbd-migration-"+action+".json", result))
	}()
	m, err := c.rbdBaseBegin("native-migration-"+action, rbdMigrationTarget(x.migration.plan, action), id)
	result["mutation"] = m
	if err != nil {
		return err
	}
	process, native, err := c.rbdMigrationRunNative(ctx, action, id)
	result["native_process"] = process
	if err == nil && (native.PoolID != x.poolID || native.SecondPoolID != x.group.secondPool.ID) {
		err = errors.New("native RBD migration action used another pool")
	}
	if err == nil {
		err = checkRBDMigrationBlobs(out, native.Images)
	}
	if err != nil {
		return c.rbdBaseFinish(m, err)
	}
	// The IDs later actions pass on: an image keeps the ID it first had.
	for _, image := range native.Images {
		if image.ImageID != "" && x.migration.ids[image.Key] == "" {
			x.migration.ids[image.Key] = image.ImageID
		}
	}
	result["native"] = native
	return c.rbdBaseFinish(m, nil)
}

var _ = defineRequestControl("rbd-migration", controlAfterRanked, (*fixtureCluster).rbdMigrationControl)

// saveMetadata collects these public receipts of this
// file's control when they exist.
var _ = collectDiagnosticFiles(
	"rbd-migration-abort-prepare.json",
	"rbd-migration-abort-watched.json",
	"rbd-migration-abort.json",
	"rbd-migration-cleanup.json",
	"rbd-migration-commit.json",
	"rbd-migration-execute.json",
	"rbd-migration-group-snapshot.json",
	"rbd-migration-prepare.json",
	"rbd-migration-results.json",
	"rbd-migration-setup.json",
	"rbd-migration-watched.json",
)
