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

// The RBD exclusive-lock acceptance reuses the RBD base scope (token, owned
// pool and both identities) and adds a third native librbd image to the owned
// pool, created only on the test's request, with the exclusive-lock,
// object-map and fast-diff features. The Go test then takes part in librbd's
// managed-lock protocol on that image through the explicit OSD API: it reads
// the native owner's lock, asks for the lock with a RequestLock notify, takes
// it in librbd's format when the native owner releases it, updates the
// object map and writes a data object while it holds the lock, and gives the
// lock back when native librbd asks for it. The closed control here only lets
// native librbd create the image, hold it open read-write through the
// protocol (one long action with proceed signals), run `rbd object-map check`
// and observe the image read-only afterwards. Every native action is
// journaled in rbd-base-owned.json before it is issued and is never reissued;
// the image goes with the owned pool at cleanup. The lock protocol, payload
// encodings and object-map decoding stay in the test-only consumer. Native
// behavior relied upon:
// librbd/ImageWatcher.cc (handle_payload for AcquiredLock, ReleasedLock and
// RequestLock), librbd/image_watcher/NotifyLockOwner.cc,
// librbd/ExclusiveLock.cc, librbd/exclusive_lock/AutomaticPolicy.cc and
// PostAcquireRequest.cc and PreReleaseRequest.cc, librbd/managed_lock
// (AcquireRequest, BreakRequest, GetLockerRequest, ReleaseRequest),
// librbd/object_map (LockRequest, UnlockRequest, UpdateRequest,
// RefreshRequest, DiffRequest), librbd/internal.cc (is_exclusive_lock_owner,
// lock_get_owners, list_lockers), librbd/operation/ObjectMapIterate.cc,
// tools/rbd/action/ObjectMap.cc, cls/rbd/cls_rbd.cc (object_map_load,
// object_map_update), common/bit_vector.hpp, pybind/rbd/rbd.pyx and
// pybind/rados/rados.pyx at v20.2.4 (LGPL-2.1 references; no code
// copied).

// rbdLockActions is the closed, ordered action sequence of the lock control.
// Each action runs at most once and only after its predecessors.
var rbdLockActions = []string{"setup", "lock", "observe-released"}

// capRBDLockOwnerLoss admits the lock-owner-loss acceptance. Its test runs
// alone on a fresh RBD fixture, and the lock control replaces the ordinary
// sequence with rbdLockOwnerLossActions.
var capRBDLockOwnerLoss = defineExclusiveCapability(fixtureRBD, "rbd-lock-owner-loss",
	"run one test alone on a fresh RBD fixture with the lock-owner-loss sequence (blocklists and a native SIGKILL)",
	"RBD=1", nil)

// rbdLockOwnerLossActions is the closed, ordered action sequence of the
// lock-owner-loss acceptance on the same image plan. After the setup, the Go
// test takes the managed lock and stops renewing its header watch without
// releasing anything. The observation of that owner is read-only. In the
// takeover a native librbd write must break the dead owner's lock (librbd
// blocklists the owner's address through the MON first), stays the owner
// until the test's proceed signal and is then killed with SIGKILL while it
// still holds the header and object-map locks. After the Go test broke that
// lock in turn, a second read-only observation follows, and the final action
// writes through a fresh native open, closes it and runs `rbd object-map
// check`. Every observation of this sequence also reads the OSDMap blocklist
// as the native identity may (`osd blocklist ls`). Native behavior relied
// upon in addition to the list above: librados/RadosClient.cc
// (blocklist_add), osd/Watch.cc (a watch is kept for its timeout after the
// last ping) and osd/PrimaryLogPG.cc (do_op refuses a blocklisted source
// address) at v20.2.4.
var rbdLockOwnerLossActions = []string{"setup", "observe-go-owner", "takeover", "observe-go-broke", "final"}

// capRBDLockPendingRequests extends rbd-lock-owner-loss to the variant in
// which the Go owner has two requests unanswered when it loses the lock: the
// lock control replaces the sequence with rbdLockOwnerLossPendingActions.
var capRBDLockPendingRequests = defineCapability("rbd-lock-pending-requests",
	"extend rbd-lock-owner-loss with the pending-request sequence and its OSDMap epoch advance",
	"+rbd-lock-owner-loss", nil)

// rbdLockOwnerLossPendingActions is the lock-owner-loss sequence with two
// more actions before the final one. The Go owner's pending requests name an
// OSDMap epoch the cluster has not reached, so the OSD holds them
// (osd/OSD.cc dispatch_session_waiting at v20.2.4). `advance-map` runs
// no native driver: the fixture raises the OSDMap epoch by toggling one flag
// of the owned pool until the epoch is rbdLockPendingEpochs higher, which
// lets the OSD answer those requests. `observe-answered` is the read-only
// observation that follows.
var rbdLockOwnerLossPendingActions = []string{"setup", "observe-go-owner", "takeover", "observe-go-broke", "advance-map", "observe-answered", "final"}

// rbdLockPendingEpochs is how far `advance-map` raises the OSDMap epoch. The
// test names an epoch that many above the one it read before sending, which
// is never above the one the fixture starts from.
const rbdLockPendingEpochs = 8

// rbdLockAdvanceFlag is the pool flag `advance-map` toggles. It suppresses
// deep scrubs of the owned pool while set, is unset when the action ends and
// starts no new PG interval.
const rbdLockAdvanceFlag = "nodeep-scrub"

// rbdLockActionsFor returns the action sequence the profile admits.
func rbdLockActionsFor(p profile) []string {
	switch {
	case p.admits(capRBDLockPendingRequests):
		return rbdLockOwnerLossPendingActions
	case p.admits(capRBDLockOwnerLoss):
		return rbdLockOwnerLossActions
	}
	return rbdLockActions
}

// rbdLockOwnerLossAction names the observations and actions that read the
// OSDMap blocklist: every native action of the two lock-owner-loss sequences
// after the setup.
func rbdLockOwnerLossAction(action string) bool {
	return slices.Contains(rbdLockOwnerLossActions[1:], action) || action == "observe-answered"
}

// rbdLockOp is one client operation an OSD reports in flight
// (`dump_ops_in_flight`): its description, the client and transaction the OSD
// attributes it to, when the OSD received it and where it waits.
type rbdLockOp struct {
	OSD         int     `json:"osd"`
	Description string  `json:"description"`
	Client      string  `json:"client"`
	Transaction uint64  `json:"tid"`
	InitiatedAt string  `json:"initiated_at"`
	Age         float64 `json:"age"`
	FlagPoint   string  `json:"flag_point"`
}

// rbdLockOpsLimit bounds the operations one advance-map receipt keeps.
const rbdLockOpsLimit = 32

// rbdLockAdvance is the receipt of the `advance-map` action: the OSDMap
// epoch before and after, the epoch after each command, the commands, and
// the client operations the OSDs held in flight before the first command and
// once none of those was left (or the wait for that ended).
type rbdLockAdvance struct {
	Pool        string      `json:"pool"`
	Flag        string      `json:"pool_flag"`
	EpochBefore uint32      `json:"epoch_before"`
	EpochTarget uint32      `json:"epoch_target"`
	EpochAfter  uint32      `json:"epoch_after"`
	Epochs      []uint32    `json:"epochs"`
	Commands    []string    `json:"commands"`
	FlagFinally bool        `json:"flag_finally"`
	OpsBefore   []rbdLockOp `json:"ops_before"`
	OpsAfter    []rbdLockOp `json:"ops_after"`
}

// rbdLockAdvanceOps reads the OSDMap epoch with the pool flag, sets or
// clears the flag, names the cluster's OSDs and lists the client operations
// in flight on one of them.
type rbdLockAdvanceOps struct {
	read     func(context.Context) (epoch uint32, flag bool, err error)
	set      func(ctx context.Context, value bool) error
	osds     func(context.Context) ([]int, error)
	inFlight func(ctx context.Context, osd int) ([]rbdLockOp, error)
	// settle is how long the action waits for the operations it first saw
	// to leave the OSDs, and pause the time between two looks.
	settle, pause time.Duration
}

// rbdLockAdvanceMap toggles the owned pool's flag until the OSDMap epoch is
// rbdLockPendingEpochs above the one it started from and the flag is clear
// again. It refuses a flag that is already set, checks the flag after every
// command and issues at most four commands per epoch it must gain.
func rbdLockAdvanceMap(ctx context.Context, pool string, ops rbdLockAdvanceOps) (rbdLockAdvance, error) {
	r := rbdLockAdvance{Pool: pool, Flag: rbdLockAdvanceFlag, Epochs: []uint32{}, Commands: []string{}, OpsBefore: []rbdLockOp{}, OpsAfter: []rbdLockOp{}}
	epoch, flag, err := ops.read(ctx)
	if err != nil {
		return r, err
	}
	// The selector owns one OSD. Every sample is that OSD's own answer: an
	// inventory that is empty, larger or names another OSD is a failure, so
	// that no sample can be empty because nothing was asked.
	osds, err := ops.osds(ctx)
	if err != nil {
		return r, err
	}
	if len(osds) != 1 {
		return r, errors.New("the lock control's OSD inventory is not exactly one OSD")
	}
	sample := func() ([]rbdLockOp, error) {
		now, err := ops.osds(ctx)
		if err != nil {
			return nil, err
		}
		if !slices.Equal(now, osds) {
			return nil, errors.New("the OSD inventory changed between two samples of the operations in flight")
		}
		got, err := ops.inFlight(ctx, osds[0])
		if err == nil && got == nil {
			err = errors.New("native OSD operations in flight unavailable")
		}
		return got, err
	}
	if r.OpsBefore, err = sample(); err != nil {
		return r, err
	}
	if flag || epoch == 0 {
		return r, errors.New("the owned pool's flag is already set, or the OSDMap epoch is unknown")
	}
	r.EpochBefore, r.EpochAfter, r.EpochTarget = epoch, epoch, epoch+rbdLockPendingEpochs
	for value, i := true, 0; i < 4*rbdLockPendingEpochs; value, i = !value, i+1 {
		r.Commands = append(r.Commands, fmt.Sprintf("osd pool set %s %s %t", pool, rbdLockAdvanceFlag, value))
		if err := ops.set(ctx, value); err != nil {
			return r, err
		}
		if epoch, flag, err = ops.read(ctx); err != nil {
			return r, err
		}
		if flag != value || epoch < r.EpochAfter {
			return r, errors.New("the owned pool's flag or the OSDMap epoch differs after the command")
		}
		r.Epochs, r.EpochAfter, r.FlagFinally = append(r.Epochs, epoch), epoch, flag
		if !value && epoch >= r.EpochTarget {
			// The OSDs answer what they held once they have the map. Look
			// until none of the operations seen at the start is left; what
			// remains at the bound is reported, not judged.
			for deadline := time.Now().Add(ops.settle); ; {
				if r.OpsAfter, err = sample(); err != nil {
					r.OpsAfter = []rbdLockOp{}
					return r, err
				}
				left := slices.ContainsFunc(r.OpsAfter, func(after rbdLockOp) bool {
					return slices.ContainsFunc(r.OpsBefore, func(before rbdLockOp) bool {
						return before.OSD == after.OSD && before.Client == after.Client && before.Transaction == after.Transaction
					})
				})
				if !left || !time.Now().Before(deadline) {
					return r, nil
				}
				select {
				case <-ctx.Done():
					return r, fmt.Errorf("lock settle at epoch %d (target %d, last operations %d): %w", r.EpochAfter, r.EpochTarget, len(r.OpsAfter), ctx.Err())
				case <-time.After(ops.pause):
				}
			}
		}
	}
	return r, fmt.Errorf("the OSDMap epoch did not reach its target (last %d, want %d)", r.EpochAfter, r.EpochTarget)
}

// decodeRBDLockOps projects one OSD's `dump_ops_in_flight` output. Only
// client operations are kept; the OSD's own work has no client. The OSD
// writes the ops array even when it holds nothing, so an absent or null
// array is not an idle OSD and is refused.
func decodeRBDLockOps(osd int, data []byte) ([]rbdLockOp, error) {
	var dump struct {
		Ops *[]struct {
			Description string  `json:"description"`
			InitiatedAt string  `json:"initiated_at"`
			Age         float64 `json:"age"`
			TypeData    struct {
				FlagPoint  string `json:"flag_point"`
				ClientInfo *struct {
					Client string `json:"client"`
					TID    uint64 `json:"tid"`
				} `json:"client_info"`
			} `json:"type_data"`
		} `json:"ops"`
		Count *int `json:"num_ops"`
	}
	if len(data) > mdsFreshJSONLimit || json.Unmarshal(data, &dump) != nil || dump.Ops == nil || dump.Count == nil || *dump.Count != len(*dump.Ops) {
		return nil, errors.New("native OSD operations in flight unavailable")
	}
	ops := []rbdLockOp{}
	for _, o := range *dump.Ops {
		if o.TypeData.ClientInfo == nil {
			continue
		}
		if len(ops) == rbdLockOpsLimit || len(o.Description) > 1024 {
			return nil, errors.New("native OSD operations in flight exceed their bound")
		}
		ops = append(ops, rbdLockOp{OSD: osd, Description: o.Description, Client: o.TypeData.ClientInfo.Client, Transaction: o.TypeData.ClientInfo.TID,
			InitiatedAt: o.InitiatedAt, Age: o.Age, FlagPoint: o.TypeData.FlagPoint})
	}
	return ops, nil
}

func (c *fixtureCluster) rbdLockAdvanceOps(pool string) rbdLockAdvanceOps {
	return rbdLockAdvanceOps{
		read: func(ctx context.Context) (uint32, bool, error) {
			data, err := c.cephCommand(ctx, "osd", "dump", "--format", "json")
			var dump struct {
				FSID  string `json:"fsid"`
				Epoch uint32 `json:"epoch"`
				Pools []struct {
					Name      string `json:"pool_name"`
					FlagNames string `json:"flags_names"`
				} `json:"pools"`
			}
			if err == nil && (len(data) > mdsFreshJSONLimit || json.Unmarshal(data, &dump) != nil || dump.FSID != c.profile.fsid) {
				err = errors.New("native OSDMap unavailable")
			}
			if err != nil {
				return 0, false, err
			}
			for _, p := range dump.Pools {
				if p.Name == pool {
					return dump.Epoch, slices.Contains(strings.Split(p.FlagNames, ","), rbdLockAdvanceFlag), nil
				}
			}
			return 0, false, errors.New("owned RBD pool missing from the native OSDMap")
		},
		set: func(ctx context.Context, value bool) error {
			_, err := c.cephCommand(ctx, "osd", "pool", "set", pool, rbdLockAdvanceFlag, strconv.FormatBool(value))
			return err
		},
		osds: func(ctx context.Context) ([]int, error) {
			osds, err := c.cluster.OSDs(ctx)
			if err != nil {
				return nil, err
			}
			ids := make([]int, 0, len(osds))
			for _, d := range osds {
				ids = append(ids, d.ID)
			}
			slices.Sort(ids)
			return ids, nil
		},
		inFlight: func(ctx context.Context, osd int) ([]rbdLockOp, error) {
			data, err := c.cephCommand(ctx, "tell", "osd."+strconv.Itoa(osd), "dump_ops_in_flight")
			if err != nil {
				return nil, err
			}
			return decodeRBDLockOps(osd, data)
		},
		settle: 20 * time.Second, pause: 200 * time.Millisecond,
	}
}

// rbdLockKilledExit is the exit status the supervisor reports for the
// takeover driver, which ends itself with SIGKILL while it owns the lock.
const rbdLockKilledExit = -9

// rbdLockExit is the exit status one action's driver must end with.
func rbdLockExit(action string) int {
	if action == "takeover" {
		return rbdLockKilledExit
	}
	return 0
}

// rbdLockReadOnly names the observations that change no owned state.
func rbdLockReadOnly(action string) bool { return strings.HasPrefix(action, "observe-") }

// rbdLockPhases is the fixed phase sequence of the lock action.
var rbdLockPhases = []string{"owner", "released", "go-owner", "reacquired", "closed"}

// rbdLockBlobViews names the binary views every native lock action
// publishes; the file of view v for action a is rbd-lock-<a>-<v>.bin.
var rbdLockBlobViews = map[string]string{
	"image_head":   "image-head",
	"objects_head": "objects-head",
}

func rbdLockBlobName(action, key string) string {
	return "rbd-lock-" + action + "-" + rbdLockBlobViews[key] + ".bin"
}

// rbdLockClassCalls is the fixed native exec list of every observation:
// get_id on the id object, rbd and lock methods on the header, then the lock
// and the object map on the head object-map object.
var rbdLockClassCalls = [][3]string{
	{"id", "rbd", "get_id"}, {"header", "rbd", "get_size"}, {"header", "rbd", "get_object_prefix"}, {"header", "rbd", "get_features"},
	{"header", "rbd", "get_snapcontext"}, {"header", "lock", "get_info"}, {"map", "lock", "get_info"}, {"map", "rbd", "object_map_load"},
}

// RBD_FEATURE_LAYERING | EXCLUSIVE_LOCK | OBJECT_MAP | FAST_DIFF.
const rbdLockFeatures = 1 | 4 | 8 | 16

// rbdLockWrongCookie is the lock cookie of the negative compound object-map
// update: librbd locks the object map with an empty cookie, so an assertion
// with this cookie never matches.
const rbdLockWrongCookie = "ceph-msgr-wrong-cookie"

// rbdLockSetIDNames are the id objects and image ids of librbd's id-object
// creation form (create(exclusive) then rbd.set_id) for the native setup
// action and for the Go test. Neither names an image: the pool directory
// does not list them, and they go with the owned pool.
func rbdLockSetIDNames(token, who string) (object, id string) {
	prefix := map[string]string{"native": "f00d", "go": "beef"}[who]
	return "rbd_id.ceph-msgr-setid-" + who + "-" + token, prefix + token[:8]
}

// rbdLockPlan is the fixed recipe of the lock image. SetupWrites are written
// by the setup action, OwnerWrites by the lock action's first native write
// (which takes the exclusive lock), GoWrites by the Go test while it holds
// the lock, and ReacquireWrites by the native write that requests the lock
// back from Go.
type rbdLockPlan struct {
	Pool            string          `json:"pool"`
	BaseImage       string          `json:"base_image"`
	WriteImage      string          `json:"write_image"`
	Image           string          `json:"image"`
	Order           int             `json:"order"`
	Size            uint64          `json:"size"`
	Features        uint64          `json:"features"`
	SetupWrites     []rbdBaseExtent `json:"setup_writes"`
	OwnerWrites     []rbdBaseExtent `json:"owner_writes"`
	GoWrites        []rbdBaseExtent `json:"go_writes"`
	ReacquireWrites []rbdBaseExtent `json:"reacquire_writes"`
}

// rbdLockPlanFor places a 320 KiB, five-object image without snapshots:
// object 0 written whole at setup, object 1 by the native owner, object 2 by
// Go while it holds the lock, object 3 by the native write that requests the
// lock back; object 4 is never written, so the object map keeps one
// nonexistent entry.
func rbdLockPlanFor(token string) rbdLockPlan {
	const k = 1 << 10
	return rbdLockPlan{Pool: "ceph-msgr-rbd-" + token, BaseImage: "ceph-msgr-image-" + token, WriteImage: "ceph-msgr-write-" + token, Image: "ceph-msgr-lock-" + token,
		Order: 16, Size: 320 * k, Features: rbdLockFeatures,
		SetupWrites:     []rbdBaseExtent{{0, 64 * k}},
		OwnerWrites:     []rbdBaseExtent{{64 * k, 16 * k}},
		GoWrites:        []rbdBaseExtent{{136 * k, 8 * k}},
		ReacquireWrites: []rbdBaseExtent{{200 * k, 8 * k}}}
}

func (p rbdLockPlan) owned(token string) bool {
	return len(token) == 32 && p.Pool == "ceph-msgr-rbd-"+token && p.BaseImage == "ceph-msgr-image-"+token && p.WriteImage == "ceph-msgr-write-"+token &&
		p.Image == "ceph-msgr-lock-"+token && p.Order == 16 && p.Size == 320<<10 && p.Features == rbdLockFeatures &&
		len(p.SetupWrites) > 0 && len(p.OwnerWrites) > 0 && len(p.GoWrites) > 0 && len(p.ReacquireWrites) > 0
}

// The fixed native lock driver. The fixture passes only the token-bound plan
// and a closed action; the driver re-checks every name. librbd runs without
// its cache and with error-level stderr only, with its default exclusive-lock
// policy (rbd_auto_exclusive_lock_until_manual_request: the automatic policy
// releases the lock to a requester). A read-write open registers librbd's
// header watch and takes the lock on the first write; read-only opens
// register no watch, take no lock and refresh the header, so lockers and
// flags of each phase come from a fresh read-only open (the read-write
// instance caches them). Sources: pybind/rbd/rbd.pyx and
// pybind/rados/rados.pyx at v20.2.4; independent driver, no code
// copied.
//
//go:embed drivers/rbd_lock.py
var rbdLockNativePythonBody string
var rbdLockNativePython = rbdSharedText + rbdSharedPublish + rbdSharedCall + rbdSharedWatchers + rbdSharedLstr + rbdSharedLockers + "\n" + rbdLockNativePythonBody

type rbdLockWrite struct {
	Phase     string `json:"phase"`
	Offset    uint64 `json:"offset"`
	Length    uint64 `json:"length"`
	Written   uint64 `json:"written"`
	SHA256    string `json:"sha256"`
	ElapsedNS int64  `json:"elapsed_ns"`
}

type rbdLockRawObject struct {
	Object string `json:"object"`
	Exists bool   `json:"exists"`
	Hex    string `json:"hex"`
}

type rbdLockDiffExtent struct {
	Offset uint64 `json:"offset"`
	Length uint64 `json:"length"`
	Exists bool   `json:"exists"`
}

type rbdLockOwner struct {
	Mode  int    `json:"mode"`
	Owner string `json:"owner"`
}

type rbdLockExtentSum struct {
	Offset uint64 `json:"offset"`
	Length uint64 `json:"length"`
	SHA256 string `json:"sha256"`
}

type rbdLockObjectView struct {
	Index uint64            `json:"index"`
	Name  string            `json:"name"`
	Head  rbdBaseObjectView `json:"head"`
}

// rbdLockPhase is one published phase of the lock action. The closed phase
// carries no read-write image view (owner, owners, watchers).
type rbdLockPhase struct {
	Phase      string              `json:"phase"`
	IsOwner    bool                `json:"is_owner"`
	Owners     []rbdLockOwner      `json:"owners"`
	Watchers   []rbdBaseWatcher    `json:"watchers"`
	Lockers    *rbdWriteLockers    `json:"lockers"`
	Flags      uint64              `json:"flags"`
	Size       uint64              `json:"size"`
	Diff       []rbdLockDiffExtent `json:"diff"`
	HeaderLock *rbdWriteClassCall  `json:"header_lock"`
	MapLock    *rbdWriteClassCall  `json:"map_lock"`
	MapRaw     *rbdLockRawObject   `json:"map_raw"`
	WaitNS     int64               `json:"wait_ns,omitempty"`
	Writes     []rbdLockWrite      `json:"writes,omitempty"`
	WriteNS    int64               `json:"write_ns,omitempty"`
	GoExtents  []rbdLockExtentSum  `json:"go_extents,omitempty"`
	CloseNS    int64               `json:"close_ns,omitempty"`
	Negative   *rbdLockCompound    `json:"negative_compound,omitempty"`
	// The takeover's acquired phase: the OSDMap blocklist before the native
	// image was opened and after its write returned.
	BlocklistBefore *[]rbdLockBlocklistEntry `json:"blocklist_before,omitempty"`
	Blocklist       *[]rbdLockBlocklistEntry `json:"blocklist,omitempty"`
}

// rbdLockBlocklistEntry is one entry of the native `osd blocklist ls`.
type rbdLockBlocklistEntry struct {
	Address string `json:"addr"`
	Until   string `json:"until"`
}

func rbdLockBlocklistValid(entries *[]rbdLockBlocklistEntry) bool {
	if entries == nil || len(*entries) > 64 {
		return false
	}
	for _, e := range *entries {
		if e.Address == "" || len(e.Address) > 128 || e.Until == "" || len(e.Until) > 64 {
			return false
		}
	}
	return true
}

// rbdLockVersioned is a raw object read with the object's user version.
type rbdLockVersioned struct {
	Object  string `json:"object"`
	Exists  bool   `json:"exists"`
	Hex     string `json:"hex"`
	Version uint64 `json:"version"`
}

// rbdLockSetID is the native setup's librbd-form id-object creation, sent
// twice, with the object after each and a native get_id.
type rbdLockSetID struct {
	Object     string             `json:"object"`
	ImageID    string             `json:"image_id"`
	InputHex   string             `json:"input_hex"`
	First      int                `json:"first"`
	FirstView  *rbdLockVersioned  `json:"first_view"`
	Second     int                `json:"second"`
	SecondView *rbdLockVersioned  `json:"second_view"`
	GetID      *rbdWriteClassCall `json:"get_id"`
}

// rbdLockSetIDGo is the read-only native observation of the Go id object.
type rbdLockSetIDGo struct {
	Object string             `json:"object"`
	View   *rbdLockVersioned  `json:"view"`
	GetID  *rbdWriteClassCall `json:"get_id"`
}

// rbdLockCompound is the owner phase's native object-map update vector with
// a non-matching lock cookie and the object map around it.
type rbdLockCompound struct {
	Object    string            `json:"object"`
	InputsHex []string          `json:"inputs_hex"`
	Code      int               `json:"code"`
	MapBefore *rbdLockRawObject `json:"map_before"`
	MapAfter  *rbdLockRawObject `json:"map_after"`
}

type rbdLockCheck struct {
	Argv       []string `json:"argv"`
	ReturnCode int      `json:"returncode"`
	Stdout     string   `json:"stdout"`
	Stderr     string   `json:"stderr"`
	ElapsedNS  int64    `json:"elapsed_ns"`
}

// rbdLockNative is one complete lock-driver output; unknown fields are
// refused.
type rbdLockNative struct {
	rbdNativeIdentity
	rbdParentlessImage
	Image      string                 `json:"image"`
	MapObject  string                 `json:"map_object"`
	OpFeatures uint64                 `json:"op_features"`
	Flags      uint64                 `json:"flags"`
	DataPoolID int64                  `json:"data_pool_id"`
	Snapshots  []rbdBaseSnapshot      `json:"snapshots"`
	Lockers    *rbdWriteLockers       `json:"lockers"`
	Watchers   []rbdBaseWatcher       `json:"watchers"`
	Diff       []rbdLockDiffExtent    `json:"diff"`
	ClassCalls []rbdWriteClassCall    `json:"class_calls"`
	MapRaw     *rbdLockRawObject      `json:"map_raw"`
	Writes     []rbdLockWrite         `json:"writes,omitempty"`
	Objects    []rbdLockObjectView    `json:"objects"`
	Blobs      map[string]rbdBaseBlob `json:"blobs"`
	Phases     []rbdLockPhase         `json:"phases,omitempty"`
	Check      *rbdLockCheck          `json:"check,omitempty"`
	SetID      *rbdLockSetID          `json:"set_id,omitempty"`
	SetIDGo    *rbdLockSetIDGo        `json:"set_id_go,omitempty"`
	// The lock-owner-loss sequence only: the OSDMap blocklist of every
	// observation, and the final owner's read of the Go extents.
	Blocklist *[]rbdLockBlocklistEntry `json:"blocklist,omitempty"`
	GoExtents []rbdLockExtentSum       `json:"go_extents,omitempty"`
}

func rbdLockCallValid(call *rbdWriteClassCall, object, class, method string) bool {
	if call == nil {
		return false
	}
	_, inErr := hex.DecodeString(call.InputHex)
	_, outErr := hex.DecodeString(call.OutputHex)
	return call.Object == object && call.Class == class && call.Method == method && inErr == nil && outErr == nil && call.Code <= 0 && len(call.OutputHex) <= 16384
}

func rbdLockRawValid(raw *rbdLockRawObject, object string) bool {
	if raw == nil {
		return false
	}
	_, err := hex.DecodeString(raw.Hex)
	return raw.Object == object && err == nil && len(raw.Hex) <= 8192 && raw.Exists == (raw.Hex != "")
}

func rbdLockVersionedValid(v *rbdLockVersioned, object string) bool {
	return v != nil && rbdLockRawValid(&rbdLockRawObject{Object: v.Object, Exists: v.Exists, Hex: v.Hex}, object) && v.Exists == (v.Version != 0)
}

func rbdLockSetIDValid(s *rbdLockSetID, token string) bool {
	if s == nil {
		return false
	}
	object, id := rbdLockSetIDNames(token, "native")
	_, err := hex.DecodeString(s.InputHex)
	return s.Object == object && s.ImageID == id && err == nil && s.First <= 0 && s.Second <= 0 &&
		rbdLockVersionedValid(s.FirstView, object) && rbdLockVersionedValid(s.SecondView, object) && rbdLockCallValid(s.GetID, object, "rbd", "get_id")
}

func rbdLockSetIDGoValid(s *rbdLockSetIDGo, token string) bool {
	object, _ := rbdLockSetIDNames(token, "go")
	return s != nil && s.Object == object && rbdLockVersionedValid(s.View, object) && rbdLockCallValid(s.GetID, object, "rbd", "get_id")
}

func rbdLockCompoundValid(c *rbdLockCompound, object string) bool {
	if c == nil || c.Object != object || len(c.InputsHex) != 2 || c.Code > 0 {
		return false
	}
	for _, input := range c.InputsHex {
		if _, err := hex.DecodeString(input); err != nil || len(input) > 512 {
			return false
		}
	}
	return rbdLockRawValid(c.MapBefore, object) && rbdLockRawValid(c.MapAfter, object)
}

func rbdLockLockersValid(l *rbdWriteLockers) bool {
	return l != nil && len(l.Lockers) <= 16 && l.Empty == (len(l.Lockers) == 0) && (!l.Empty || l.Tag == "" && !l.Exclusive)
}

func rbdLockDiffValid(extents []rbdLockDiffExtent, size uint64) bool {
	end := uint64(0)
	for _, e := range extents {
		if e.Length == 0 || e.Offset < end || e.Offset+e.Length > size {
			return false
		}
		end = e.Offset + e.Length
	}
	return len(extents) <= 64
}

func rbdLockWritesValid(writes []rbdLockWrite, phase string, plan []rbdBaseExtent) bool {
	if len(writes) != len(plan) {
		return false
	}
	for i, w := range writes {
		if w.Phase != phase || w.Offset != plan[i].Offset || w.Length != plan[i].Length || w.Written != plan[i].Length || len(w.SHA256) != 64 || w.ElapsedNS < 0 {
			return false
		}
	}
	return true
}

func rbdLockExtentSumsValid(sums []rbdLockExtentSum, plan []rbdBaseExtent) bool {
	if len(sums) != len(plan) {
		return false
	}
	for i, s := range sums {
		if s.Offset != plan[i].Offset || s.Length != plan[i].Length || len(s.SHA256) != 64 {
			return false
		}
	}
	return true
}

// decodeRBDLockNative accepts exactly the shape of one admitted action for
// the owned plan. It checks structure only: which owner, lock or object-map
// state each phase must show after the Go steps is the test's judgment, so a
// Go failure is reported by the test instead of stopping the control loop.
func decodeRBDLockNative(action, token string, request int64, plan rbdLockPlan, data []byte) (rbdLockNative, error) {
	var result rbdLockNative
	if err := decodeRBDResult("lock", data, &result); err != nil {
		return rbdLockNative{}, err
	}
	if !result.matches(action, token, request, plan.Pool) || result.Image != plan.Image {
		return rbdLockNative{}, errors.New("native RBD lock output identity differs")
	}
	if err := result.validateImage(plan); err != nil {
		return rbdLockNative{}, err
	}
	if !result.validAction(plan) {
		return rbdLockNative{}, fmt.Errorf("native RBD lock action %s differs", action)
	}
	if err := result.validatePhases(plan); err != nil {
		return rbdLockNative{}, err
	}
	return result, nil
}

func (result *rbdLockNative) validateImage(plan rbdLockPlan) error {
	s := result.Stat
	imageValid := result.validParentlessImage(plan.Image, plan.Order, plan.Features) && result.MapObject == "rbd_object_map."+result.ImageID &&
		s.Size == plan.Size && s.Objects == plan.Size>>plan.Order && len(result.Snapshots) == 0
	if !imageValid {
		return errors.New("native RBD lock image differs")
	}
	if !rbdLockLockersValid(result.Lockers) || !rbdWriteWatchersValid(result.Watchers) || !rbdLockDiffValid(result.Diff, plan.Size) || !rbdLockRawValid(result.MapRaw, result.MapObject) {
		return errors.New("native RBD lock image observations differ")
	}
	if len(result.ClassCalls) != len(rbdLockClassCalls) {
		return errors.New("native RBD lock class call count differs")
	}
	objects := map[string]string{"id": result.IDObject, "header": result.HeaderObject, "map": result.MapObject}
	for i, c := range rbdLockClassCalls {
		if !rbdLockCallValid(&result.ClassCalls[i], objects[c[0]], c[1], c[2]) {
			return fmt.Errorf("native RBD lock class call %d differs", i)
		}
	}
	if len(result.Objects) != int(s.Objects) {
		return errors.New("native RBD lock object count differs")
	}
	var offset uint64
	for i, o := range result.Objects {
		view := o.Head
		headValid := view.Exists && view.Errno == 0 && len(view.SHA256) == 64 || !view.Exists && view.Errno == 2 && view.Size == 0 && view.SHA256 == ""
		if o.Index != uint64(i) || o.Name != fmt.Sprintf("%s.%016x", s.Prefix, i) || view.Offset != offset || view.Size > s.ObjectSize ||
			!headValid {
			return fmt.Errorf("native RBD lock object %d differs", i)
		}
		offset += view.Size
	}
	if len(result.Blobs) != len(rbdLockBlobViews) {
		return errors.New("native RBD lock blob count differs")
	}
	for key := range rbdLockBlobViews {
		blob, present := result.Blobs[key]
		if !present || blob.Name != rbdLockBlobName(result.Action, key) || blob.Length > rbdBaseBlobLimit || len(blob.SHA256) != 64 {
			return fmt.Errorf("native RBD lock blob %s differs", key)
		}
	}
	if result.Blobs["image_head"].Length != s.Size || result.Blobs["objects_head"].Length != offset {
		return errors.New("native RBD lock blob lengths differ")
	}
	return nil
}

func (result *rbdLockNative) validAction(plan rbdLockPlan) bool {
	action := result.Action
	checked := func(c *rbdLockCheck) bool {
		return c != nil && c.ElapsedNS > 0 && len(c.Stdout) <= 4096 && len(c.Stderr) <= 4096 &&
			slices.Equal(c.Argv, []string{"--rbd_cache=false", "--log_to_stderr=false", "--err_to_stderr=true", "object-map", "check", "--no-progress", plan.Pool + "/" + plan.Image})
	}
	// Only the lock-owner-loss observations carry a blocklist, and only its
	// final action the owner's read of the Go extents.
	lossAction := rbdLockOwnerLossAction(action)
	if lossAction != (result.Blocklist != nil) || lossAction && !rbdLockBlocklistValid(result.Blocklist) || (action == "final") != (result.GoExtents != nil) {
		return false
	}
	switch action {
	case "setup":
		return rbdLockWritesValid(result.Writes, "setup", plan.SetupWrites) && result.Phases == nil && result.Check == nil && len(result.Watchers) == 0 &&
			rbdLockSetIDValid(result.SetID, result.Token) && result.SetIDGo == nil
	case "observe-released":
		return result.Writes == nil && result.Phases == nil && result.Check == nil && result.SetID == nil && rbdLockSetIDGoValid(result.SetIDGo, result.Token)
	case "observe-go-owner", "observe-go-broke", "observe-answered":
		return result.Writes == nil && result.Phases == nil && result.Check == nil && result.SetID == nil && result.SetIDGo == nil
	case "final":
		return rbdLockWritesValid(result.Writes, "reacquire", plan.ReacquireWrites) && result.Phases == nil && checked(result.Check) && result.SetID == nil && result.SetIDGo == nil &&
			rbdLockExtentSumsValid(result.GoExtents, plan.GoWrites)
	case "takeover":
		return result.Writes == nil && result.Check == nil && result.SetID == nil && result.SetIDGo == nil
	case "lock":
		return result.Writes == nil && result.SetID == nil && result.SetIDGo == nil && checked(result.Check)
	default:
		return false
	}
}

func (result *rbdLockNative) validatePhases(plan rbdLockPlan) error {
	var labels []string
	switch result.Action {
	case "takeover":
		labels = []string{"acquired"}
	case "lock":
		labels = rbdLockPhases
	default:
		return nil
	}
	if len(result.Phases) != len(labels) {
		return fmt.Errorf("native RBD lock %s phase count differs", result.Action)
	}
	for i, label := range labels {
		if !result.validPhase(&result.Phases[i], label, plan) {
			return fmt.Errorf("native RBD lock %s phase %s differs", result.Action, label)
		}
	}
	return nil
}

func (result *rbdLockNative) validPhase(p *rbdLockPhase, label string, plan rbdLockPlan) bool {
	if p.Phase != label || !rbdLockLockersValid(p.Lockers) || p.Size != plan.Size || !rbdLockDiffValid(p.Diff, plan.Size) ||
		!rbdLockCallValid(p.HeaderLock, result.HeaderObject, "lock", "get_info") || !rbdLockCallValid(p.MapLock, result.MapObject, "lock", "get_info") ||
		!rbdLockRawValid(p.MapRaw, result.MapObject) || !rbdWriteWatchersValid(p.Watchers) || len(p.Owners) > 1 {
		return false
	}
	if label == "acquired" {
		return p.WaitNS > 0 && p.CloseNS == 0 && p.Negative == nil &&
			rbdLockWritesValid(p.Writes, "owner", plan.OwnerWrites) && p.WriteNS > 0 && p.GoExtents == nil &&
			rbdLockBlocklistValid(p.BlocklistBefore) && rbdLockBlocklistValid(p.Blocklist)
	}
	closed := label == "closed"
	if p.BlocklistBefore != nil || p.Blocklist != nil || (label == "owner") != (p.WaitNS == 0) || p.WaitNS < 0 ||
		closed != (p.CloseNS > 0) || closed && (p.IsOwner || p.Owners != nil || p.Watchers != nil) || (label == "owner") != (p.Negative != nil) {
		return false
	}
	switch label {
	case "owner":
		return rbdLockWritesValid(p.Writes, "owner", plan.OwnerWrites) && p.WriteNS == 0 && p.GoExtents == nil && rbdLockCompoundValid(p.Negative, result.MapObject)
	case "reacquired":
		return rbdLockWritesValid(p.Writes, "reacquire", plan.ReacquireWrites) && p.WriteNS > 0 && rbdLockExtentSumsValid(p.GoExtents, plan.GoWrites)
	case "go-owner":
		return p.Writes == nil && p.WriteNS == 0 && rbdLockExtentSumsValid(p.GoExtents, plan.GoWrites)
	default:
		return p.Writes == nil && p.WriteNS == 0 && p.GoExtents == nil
	}
}

// checkRBDLockBlobs verifies that each published binary view of one action
// matches its receipt.
func checkRBDLockBlobs(out, action string, blobs map[string]rbdBaseBlob) error {
	for key := range rbdLockBlobViews {
		blob := blobs[key]
		name := rbdLockBlobName(action, key)
		if err := checkNamedRBDBlob(out, "RBD lock", name, blob); err != nil {
			return err
		}
	}
	return nil
}

// rbdLockNativeTimeout bounds one native lock action: the lock action waits
// for four Go steps of at most 30 s each, then runs the object-map check
// (at most 60 s) and the observation. The takeover's write waits until the
// dead owner's watch (30 s) is gone and its proceed wait is at most 30 s; the
// final action runs the check.
func rbdLockNativeTimeout(action string) time.Duration {
	switch action {
	case "lock":
		return 220 * time.Second
	case "takeover":
		return 150 * time.Second
	case "final":
		return 120 * time.Second
	}
	return 60 * time.Second
}

func (c *fixtureCluster) rbdLockRunNative(ctx context.Context, action string, request int64) (*ceph.NativeCommandResult, rbdLockNative, error) {
	x := c.rbdBase
	plan, err := json.Marshal(x.lockPlan)
	if err != nil {
		return nil, rbdLockNative{}, err
	}
	argv := []string{"python3", "-c", rbdLockNativePython, "client.rbd-base-native-" + x.token, action, x.token, strconv.FormatInt(request, 10), string(plan)}
	process, err := c.runKeyedNative(ctx, c.Container, ceph.NativeCommand{Argv: argv, Timeout: rbdLockNativeTimeout(action), MaxStdout: rbdBaseJSONLimit, MaxStderr: 16 << 10, Label: "owned native RBD lock " + action}, x.native)
	if err != nil || !process.Complete() || process.ExitCode != rbdLockExit(action) {
		return &process, rbdLockNative{}, errors.Join(err, fmt.Errorf("native RBD lock %s did not complete (exit %d, timed out %v)", action, process.ExitCode, process.TimedOut))
	}
	if process.ExitCode != 0 {
		// The keyed runner strips the key receipt line only from a worker
		// that exited with 0; the killed takeover driver's output still
		// starts with it. The runner has already checked that every byte
		// it wrote was delivered.
		rest, err := splitNativeKeyReceipt(process.Stdout, int(process.InputWritten))
		if err != nil {
			return &process, rbdLockNative{}, err
		}
		process.Stdout = rest
	}
	native, err := decodeRBDLockNative(action, x.token, request, x.lockPlan, bytes.TrimSpace(process.Stdout))
	return &process, native, err
}

// parseRBDLockRequest admits <id> <ownership token> <action> where the action
// is the next one of the selected sequence (next is its index).
func parseRBDLockRequest(actions, fields []string, token string, previousID int64, next int) (int64, string, error) {
	return parseOrderedRBDRequest("lock", actions, fields, token, previousID, next)
}

// rbdLockTarget names what one action touches in the owned journal.
func rbdLockTarget(plan rbdLockPlan, action string) string {
	switch action {
	case "lock", "final":
		return plan.Image + ":header-watch,exclusive-lock,object-map-check"
	case "takeover":
		return plan.Image + ":header-watch,exclusive-lock-break,osd-blocklist,killed-owner"
	case "advance-map":
		return plan.Pool + ":pool-flag-" + rbdLockAdvanceFlag + ",osdmap-epoch"
	}
	return plan.Image
}

// rbdLockControl runs one native action of the selected closed lock
// sequence. The setup, lock, takeover and final actions are journaled as
// mutations (image creation and writes; a header watch, lock traffic, writes
// and the object-map check; for the takeover also the blocklist entry librbd
// adds), the observations as read-only actions. The addresses the
// lock-owner-loss sequence saw as lock owners are kept for the cleanup, which
// removes their blocklist entries.
func (c *fixtureCluster) rbdLockControl(ctx context.Context, out string, fields []string) (resultErr error) {
	x := c.rbdBase
	if !c.profile.rbdBase || x == nil || x.out != out || x.setup == nil || x.native == nil || !x.plan.owned(x.token) || !x.lockPlan.owned(x.token) {
		return errors.New("invalid owned RBD lock control scope")
	}
	ctx, stop := context.WithTimeout(ctx, rbdLockNativeTimeout("lock")+20*time.Second)
	defer stop()
	if err := lockMDSFresh(ctx, &x.mu); err != nil {
		return err
	}
	defer x.mu.Unlock()
	if x.cleanupAttempted {
		return errors.New("RBD lock control requested after cleanup began")
	}
	id, action, err := parseRBDLockRequest(rbdLockActionsFor(c.profile), fields, x.token, x.lockLastRequestID, x.lockNext)
	if err != nil {
		return err
	}
	x.lockLastRequestID = id
	x.lockNext++
	started := time.Now()
	result := map[string]any{"source_commit": c.profile.release().Commit, "token": x.token, "request_id": id, "action": action, "plan": x.lockPlan}
	defer func() {
		result["elapsed_ms"] = time.Since(started).Milliseconds()
		result["observed_utc"] = time.Now().UTC().Format(time.RFC3339Nano)
		result["complete"] = resultErr == nil
		if resultErr != nil {
			result["error"] = resultErr.Error()
		}
		resultErr = errors.Join(resultErr, writeMDSFreshJSON(out, "rbd-lock-"+action+".json", result))
	}()
	m, err := c.rbdBaseBeginAction("native-lock-"+action, rbdLockTarget(x.lockPlan, action), id, rbdLockReadOnly(action))
	result["mutation"] = m
	if err != nil {
		return err
	}
	if action == "advance-map" {
		// No native driver: the fixture's own administrative commands.
		advance, err := rbdLockAdvanceMap(ctx, x.lockPlan.Pool, c.rbdLockAdvanceOps(x.lockPlan.Pool))
		result["advance"] = advance
		return c.rbdBaseFinish(m, err)
	}
	process, native, err := c.rbdLockRunNative(ctx, action, id)
	result["native_process"] = process
	if err == nil && native.PoolID != x.poolID {
		err = errors.New("native RBD lock action used another pool")
	}
	if err == nil {
		err = checkRBDLockBlobs(out, action, native.Blobs)
	}
	if err != nil {
		return c.rbdBaseFinish(m, err)
	}
	result["native"] = native
	x.lockOwnerAddresses = append(x.lockOwnerAddresses, rbdLockOwnerAddresses(action, native)...)
	return c.rbdBaseFinish(m, nil)
}

var _ = defineRequestControl("rbd-lock", frozenControlRank(13), (*fixtureCluster).rbdLockControl)

// rbdLockOwnerAddresses returns the lock-owner addresses one action of the
// lock-owner-loss sequence observed natively: the Go owner that is about to
// lose its watch, and the native owner that is about to be killed. Each is
// blocklisted by whoever breaks its lock.
func rbdLockOwnerAddresses(action string, native rbdLockNative) []string {
	var lockers *rbdWriteLockers
	switch action {
	case "observe-go-owner":
		lockers = native.Lockers
	case "takeover":
		if len(native.Phases) == 1 {
			lockers = native.Phases[0].Lockers
		}
	}
	var addresses []string
	if lockers != nil {
		for _, l := range lockers.Lockers {
			addresses = append(addresses, l.Address)
		}
	}
	return addresses
}

// saveMetadata collects these public receipts of this
// file's controls when they exist.
var _ = collectDiagnosticFiles(
	"rbd-lock-advance-map.json",
	"rbd-lock-final.json",
	"rbd-lock-lock.json",
	"rbd-lock-observe-answered.json",
	"rbd-lock-observe-go-broke.json",
	"rbd-lock-observe-go-owner.json",
	"rbd-lock-observe-released.json",
	"rbd-lock-owner-loss-pending-results.json",
	"rbd-lock-owner-loss-results.json",
	"rbd-lock-results.json",
	"rbd-lock-setup.json",
	"rbd-lock-state.json",
	"rbd-lock-takeover.json",
)
