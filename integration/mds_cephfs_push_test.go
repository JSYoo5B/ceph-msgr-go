package integration_test

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

type nativeMDSCephFSPushPlan struct {
	Directory     string   `json:"directory"`
	LeaseDir      string   `json:"lease_dir"`
	Victim        string   `json:"victim"`
	Renamed       string   `json:"renamed"`
	SnapDir       string   `json:"snap_dir"`
	SnapFile      string   `json:"snap_file"`
	Snapshot      string   `json:"snapshot"`
	QuotaDir      string   `json:"quota_dir"`
	QuotaFile     string   `json:"quota_file"`
	QuotaMaxBytes int64    `json:"quota_max_bytes"`
	RecallDir     string   `json:"recall_dir"`
	RecallFiles   []string `json:"recall_files"`
	MinCaps       uint64   `json:"recall_min_caps"`
	MaxCaps       uint64   `json:"recall_max_caps"`
	DropTimeout   int      `json:"cache_drop_timeout_s"`
	// Charmap directory, entry name and normalization.
	CharmapDir           string `json:"charmap_dir"`
	CharmapEntry         string `json:"charmap_entry"`
	CharmapNormalization string `json:"charmap_normalization"`
}

type nativeMDSCephFSPushOracle struct {
	nativeMDSCephFSOracle
	PushIdentity string                  `json:"push_native_identity"`
	PushCaps     map[string]string       `json:"push_native_caps"`
	PushPlan     nativeMDSCephFSPushPlan `json:"push_plan"`
	PushBaseline struct {
		AllowSnaps    bool   `json:"allow_snaps"`
		Section       string `json:"config_section"`
		DaemonMinCaps uint64 `json:"daemon_mds_min_caps_per_client"`
		DaemonMaxCaps uint64 `json:"daemon_mds_max_caps_per_client"`
	} `json:"push_baseline"`
}

type nativeMDSCephFSPushConfig struct {
	Section        string `json:"section"`
	DaemonMinCaps  uint64 `json:"daemon_mds_min_caps_per_client"`
	DaemonMaxCaps  uint64 `json:"daemon_mds_max_caps_per_client"`
	CentralMinCaps string `json:"central_mds_min_caps_per_client"`
	CentralMaxCaps string `json:"central_mds_max_caps_per_client"`
	CentralCount   int    `json:"central_entries"`
}

type nativeMDSCephFSCacheDrop struct {
	RecallReturnCode int64   `json:"client_recall_return_code"`
	RecallMessage    string  `json:"client_recall_message"`
	Recalled         int64   `json:"client_recall_recalled"`
	FlushReturnCode  int64   `json:"flush_journal_return_code"`
	FlushMessage     string  `json:"flush_journal_message"`
	Trimmed          int64   `json:"trim_cache_trimmed"`
	Duration         float64 `json:"duration_s"`
	StartedUTC       string  `json:"started_utc"`
	FinishedUTC      string  `json:"finished_utc"`
}

// mdsCephFSPushControl drives the closed fixture control for this test and
// proves the current owned incarnation in every receipt.
type mdsCephFSPushControl struct {
	dir      string
	token    string
	fresh    nativeMDSFresh
	incarn   int32
	last     int64
	goGIDs   map[uint64]bool
	receipts *[]nativeMDSCephFSReceipt
}

var mdsCephFSPushNativeActions = []string{"push-stat", "push-rename", "push-snapshot-create", "push-snapshot-remove", "push-quota-set", "push-quota-clear", "push-charmap-set"}

func (x *mdsCephFSPushControl) request(ctx context.Context, action, arg string) (nativeMDSCephFSReceipt, error) {
	ctx, stop := context.WithTimeout(ctx, 120*time.Second)
	defer stop()
	var result nativeMDSCephFSReceipt
	path := filepath.Join(x.dir, "mds-cephfs-result.json")
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return result, err
	}
	args := []string{x.token, action}
	if arg != "" {
		args = append(args, arg)
	}
	if err := testcluster.RequestControl(ctx, x.dir, "mds-cephfs", "mds-cephfs-completed", args...); err != nil {
		return result, err
	}
	if err := readMDSFreshJSON(path, &result); err != nil {
		return result, err
	}
	*x.receipts = append(*x.receipts, result)
	f := x.fresh
	if result.Source == "" || result.Source != f.MDSSource || result.Token != x.token || result.RequestID <= x.last || result.Action != action || result.FSID != f.FSID || result.FSCID != f.FSCID ||
		result.FSName != f.FSName || result.MDSGID != f.MDS.GID || result.MDSEndpoint != f.MDS.Endpoint || result.MDSNonce != f.MDS.Nonce || result.MDSIncarnation != x.incarn ||
		result.Rank != 0 || !result.IdentityChecked || !result.Complete || result.Error != "" || result.Map == nil || result.DaemonEpoch < result.Map.Epoch {
		return result, fmt.Errorf("native MDS CephFS push receipt scope or unchanged daemon identity differs: %s", result.Error)
	}
	switch {
	case action == "observe":
		if strconv.FormatUint(result.GlobalID, 10) != arg || result.Sessions == nil {
			return result, errors.New("native MDS CephFS push observation scope differs")
		}
	case slices.Contains(mdsCephFSPushNativeActions, action):
		if result.Native == nil || result.Native.NativeGlobalID == 0 || x.goGIDs[result.Native.NativeGlobalID] {
			return result, errors.New("native CephFS push oracle output missing or bound to a Go client")
		}
	case strings.HasPrefix(action, "push-recall-"):
		if result.PushConfig == nil {
			return result, errors.New("native CephFS push recall settings readback missing")
		}
	case action == "push-cache-drop":
		if result.CacheDrop == nil {
			return result, errors.New("native CephFS cache drop result missing")
		}
	}
	if action != "observe" && action != "push-stat" {
		want := "applied"
		if strings.HasSuffix(action, "-off") {
			want = "restored"
		}
		if result.Mutation == nil || result.Mutation.State != want {
			return result, fmt.Errorf("native CephFS push mutation %s did not end %s", action, want)
		}
	}
	x.last = result.RequestID
	return result, nil
}

type pushRequestEvidence struct {
	Name, Session           string
	Op                      uint32
	Transaction             uint64
	MDSMapEpoch             uint32
	FirstSafe, FlushJournal bool
	FirstResult, SafeResult int32
	FirstArrival            uint64
	SafeArrival             uint64
	FirstMicros, SafeMicros int64
	IsDentry, IsTarget      bool
	DentryName              string              `json:",omitempty"`
	Lease                   *cephmds.LeaseStat  `json:",omitempty"`
	Dir, Target             *mdsCephFSInode     `json:",omitempty"`
	Realms                  []cephmds.SnapRealm `json:",omitempty"`
	ReaddirEntries          int                 `json:",omitempty"`
	PushBefore, PushAfter   uint64
	Error                   string `json:",omitempty"`
}

// pushArrival is one push or session event an agent recorded, by arrival.
type pushArrival struct {
	Arrival uint64
	Kind    string
	Op      uint32
	Ino     uint64 `json:",omitempty"`
	Seq     uint32 `json:",omitempty"`
	Note    string `json:",omitempty"`
}

func pushArrivals(s cephfsAgentSnapshot, from int) []pushArrival {
	var out []pushArrival
	for _, r := range s.Records[min(from, len(s.Records)):] {
		if r.Arrival != 0 {
			out = append(out, pushArrival{Arrival: r.Arrival, Kind: r.Kind, Op: r.Op, Ino: r.Ino, Seq: r.Seq, Note: strings.TrimSpace(r.Caps + " " + r.Note)})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Arrival < out[j].Arrival })
	return out
}

// TestCephMDSCephFSPushIntegration accepts MDS pushes against a live Tentacle
// MDS with native oracles: a dentry lease REVOKE answered with RELEASE while a
// native rename waits for it, snapshot-realm and quota pushes provoked by
// native mksnap and quota setxattr, RECALL_STATE (Server::recall_client_state
// asks for mds_min_caps_per_client) answered by releasing capabilities, and
// FLUSHMSG acknowledged after a `cache drop` recall whose gather only the
// FLUSHMSG_ACK can end. Every agent's push count must equal the session
// PushSequence. It runs first on the shared mds-cephfs fixture and must leave
// no snapshot, quota, recall setting or session behind.
//
// The same fixture carries the read-only charmap checkpoint, since only the
// push oracle holds the "p" grant a charmap vxattr needs. The oracle marks an
// empty Go-created directory case-insensitive with NFKC normalization and
// reads the three values back through the MDS (GETVXATTR). A Go session that
// does not declare CHARMAP (bit 22) then decodes the same values from the
// directory's InodeStat (CInode::encode_inodestat adds the option without
// testing the bit), while the directory before the change and the push
// directory keep the zero-option vector. Creating an entry in the charmap
// directory without the bit answers -EPERM (Server::can_handle_charmap), and
// the native oracle finds no such entry.
//
// Not exercised: FORCE_RO, lease RENEW, cap snaps, nested snapshot realms,
// recall throttling, multiple ranks, an MDS that requires CHARMAP, the
// charmap inherited by a new subdirectory, and any name the stock client
// would transform (no CHARMAP session exists here; the opt-in is
// TestCephMDSCephFSCharmapIntegration and a leaf of
// TestCephMDSSessionsIntegration).
//
//scenario:covers CLIENT to MDS/CephFS
func TestCephMDSCephFSPushIntegration(t *testing.T) {
	sc := &pushScenario{}

	if nativeProfile().MDSCephFS != "1" {
		t.Skip("set CEPH_MSGR_TEST_MDS_CEPHFS=1 for owned native CephFS push acceptance")
	}
	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if dir == "" || !nativeProfile().freshLegacyMDS() || nativeProfile().MDSCommands == "1" || nativeProfile().MDSSessions == "1" {
		t.Fatal("CephFS push acceptance requires its owned legacy/no-HASHPSPOOL fixture")
	}
	var cancel context.CancelFunc
	sc.ctx, cancel = context.WithTimeout(context.Background(), 8*time.Minute)
	t.Cleanup(cancel)

	var fresh nativeMDSFresh
	if err := readMDSFreshJSON(filepath.Join(dir, "mds-cephfs-oracle.json"), &sc.oracle); err != nil {
		t.Fatal(err)
	}
	if err := readMDSFreshJSON(filepath.Join(dir, "mds-fresh-oracle.json"), &fresh); err != nil {
		t.Fatal(err)
	}
	startupGID := fresh.MDS.GID
	// Go runs this file before the recovery acceptance, which restarts the
	// owned daemon; the fixture publishes whichever incarnation is current.
	current, err := readMDSCephFSTarget(dir, fresh)
	if err != nil {
		t.Fatal(err)
	}
	fresh.MDS.GID, fresh.MDS.Endpoint, fresh.MDS.Nonce, fresh.MDS.State = current.MDS.GID, current.MDS.Endpoint, current.MDS.Nonce, current.MDS.State
	sc.identity, sc.keyFile = os.Getenv("CEPH_MSGR_MDS_CEPHFS_IDENTITY"), os.Getenv("CEPH_MSGR_MDS_CEPHFS_KEY_FILE")
	sc.plan = sc.oracle.PushPlan
	_, tokenErr := hex.DecodeString(sc.oracle.Token)
	fsName := fresh.FSName
	if !fresh.matchesSources(t, sc.oracle.Source) || tokenErr != nil || len(sc.oracle.Token) != 32 || sc.oracle.Token != fresh.Token || sc.oracle.FSID != os.Getenv("CEPH_MSGR_FSID") || sc.oracle.FSID != fresh.FSID ||
		sc.oracle.FSCID != fresh.FSCID || sc.oracle.FSName != fsName || sc.oracle.MDSGID != startupGID || fresh.MDS.Rank != 0 || fresh.MDS.State != "up:active" ||
		sc.identity != "client.mds-cephfs-"+sc.oracle.Token || sc.oracle.ClientIdentity != sc.identity || sc.oracle.ClientCaps["mds"] != "allow rw fsname="+fsName ||
		sc.oracle.PushIdentity != "client.mds-cephfs-push-native-"+sc.oracle.Token || sc.oracle.PushCaps["mon"] != "allow r" || sc.oracle.PushCaps["mds"] != "allow rwps fsname="+fsName || sc.oracle.PushCaps["osd"] != "" ||
		sc.plan.Directory != "ceph-msgr-cephfs-"+sc.oracle.Token+"-push" || sc.plan.LeaseDir != "lease" || sc.plan.Victim != "victim" || sc.plan.Renamed != "renamed" || sc.plan.SnapDir != "snap" ||
		sc.plan.SnapFile != "snap-file" || sc.plan.Snapshot != "ceph-msgr-snap-"+sc.oracle.Token[:8] || sc.plan.QuotaDir != "quota" || sc.plan.QuotaFile != "quota-file" || sc.plan.QuotaMaxBytes < 1<<24 ||
		sc.plan.RecallDir != "recall" || len(sc.plan.RecallFiles) != 24 || sc.plan.MinCaps != 8 || sc.plan.MaxCaps != 12 || sc.plan.DropTimeout != 10 ||
		sc.plan.CharmapDir != "charmap" || sc.plan.CharmapEntry != "Entry" || sc.plan.CharmapNormalization != "nfkc" ||
		!sc.oracle.PushBaseline.AllowSnaps || sc.oracle.PushBaseline.Section != "mds."+fresh.MDS.Name || sc.oracle.PushBaseline.DaemonMinCaps <= sc.plan.MaxCaps || sc.oracle.PushBaseline.DaemonMaxCaps <= sc.plan.MaxCaps {
		t.Fatal("owned CephFS push oracle, plan, baseline or identities differ")
	}
	sc.target = mds.Target{FilesystemID: fresh.FSCID, Rank: 0, Address: fmt.Sprintf("v2:%s/%d", fresh.MDS.Endpoint, fresh.MDS.Nonce)}

	sc.facts = map[string]any{}
	sc.pushes = map[string][2]uint64{}
	sc.caseTimes = map[string]int64{}
	sc.started = time.Now()

	sc.clientA, sc.dialsA = mdsCommandClient(t, sc.ctx, sc.identity, sc.keyFile, fresh.MDS.Endpoint, true, func(o *control.Options) { o.EnableCephFS = true })
	sc.clientB, sc.dialsB = mdsCommandClient(t, sc.ctx, sc.identity, sc.keyFile, fresh.MDS.Endpoint, true, func(o *control.Options) { o.EnableCephFS = true })
	sc.gidA, sc.gidB = sc.clientA.Snapshot().GlobalID, sc.clientB.Snapshot().GlobalID
	sc.nativeControl = &mdsCephFSPushControl{dir: dir, token: sc.oracle.Token, fresh: fresh, incarn: current.MDS.Incarnation, goGIDs: map[uint64]bool{sc.gidA: true, sc.gidB: true}, receipts: &sc.receipts}
	t.Cleanup(func() {
		snapshot := func(a *cephfsCapAgent) *cephfsAgentSnapshot {
			if a == nil {
				return nil
			}
			s := a.snapshot()
			return &s
		}
		data, err := json.Marshal(struct {
			Source       string                    `json:"source_commit"`
			Oracle       nativeMDSCephFSPushOracle `json:"oracle"`
			Target       mds.Target                `json:"target"`
			StartTarget  nativeMDSCephFSTarget     `json:"start_target"`
			GlobalIDs    [2]uint64                 `json:"global_ids_go_holder"`
			OpenA        *mdsSessionEvidence       `json:"open_go"`
			OpenB        *mdsSessionEvidence       `json:"open_holder"`
			Requests     []*pushRequestEvidence    `json:"requests"`
			AgentA       *cephfsAgentSnapshot      `json:"agent_go"`
			AgentB       *cephfsAgentSnapshot      `json:"agent_holder"`
			Facts        map[string]any            `json:"facts"`
			PushSequence map[string][2]uint64      `json:"push_sequence_after_leaf_go_holder"`
			Native       []nativeMDSCephFSReceipt  `json:"native"`
			Dials        [2][2]uint32              `json:"mds_osd_dials_go_holder"`
			CaseMillis   map[string]int64          `json:"case_ms"`
			ElapsedMilli int64                     `json:"elapsed_ms"`
		}{testcluster.ReleaseOf(t, "mds").Commit, sc.oracle, sc.target, current, [2]uint64{sc.gidA, sc.gidB}, sc.openA, sc.openB, sc.requests, snapshot(sc.agentA), snapshot(sc.agentB), sc.facts, sc.pushes, sc.receipts,
			[2][2]uint32{{sc.dialsA.MDS.Load(), sc.dialsA.OSD.Load()}, {sc.dialsB.MDS.Load(), sc.dialsB.OSD.Load()}}, sc.caseTimes, time.Since(sc.started).Milliseconds()})
		if err == nil && len(data) > 8<<20 {
			err = errors.New("MDS CephFS push evidence exceeds bound")
		}
		if err == nil {
			err = testcluster.WritePublicEvidence(filepath.Join(dir, "mds-cephfs-push-results.json"), data)
		}
		if err != nil {
			t.Error("preserve MDS CephFS push public evidence", err)
		}
	})
	// A failed leaf must not leave owned push state for the later tests in
	// this fixture: restore the recall settings and remove the snapshot and
	// quota (each fixture step is still one-shot and journaled).
	t.Cleanup(func() {
		restore := func(applied, done bool, action string) {
			if !applied || done {
				return
			}
			if _, err := sc.nativeControl.request(context.Background(), action, ""); err != nil {
				t.Error("restore owned push state after a failed leaf", action, err)
			}
		}
		restore(sc.recallOn, sc.recallOff, "push-recall-off")
		restore(sc.snapshotCreated, sc.snapshotRemoved, "push-snapshot-remove")
		restore(sc.quotaSet, sc.quotaGone, "push-quota-clear")
	})
	sc.parent = t
	leaf := func(name string, run func(t *testing.T)) bool {
		begin := time.Now()
		ok := t.Run(name, run)
		sc.caseTimes[name] = time.Since(begin).Milliseconds()
		if sc.sessionA != nil && sc.sessionB != nil {
			sc.pushes[name] = [2]uint64{sc.sessionA.Status().PushSequence, sc.sessionB.Status().PushSequence}
		}
		for _, a := range []*cephfsCapAgent{sc.agentA, sc.agentB} {
			if a != nil {
				if s := a.snapshot(); len(s.Errors) != 0 {
					t.Errorf("capability agent errors after %s: %v", name, s.Errors)
					return false
				}
			}
		}
		return ok
	}

	sc.recallInos = map[string]uint64{}

	if !leaf("open_push_sessions", sc.openPushSessions) {
		return
	}

	if !leaf("dentry_lease_revoke_released", sc.dentryLeaseRevokeReleased) {
		return
	}

	if !leaf("snapshot_realm_split_push", sc.snapshotRealmSplitPush) {
		return
	}

	if !leaf("quota_push_on_native_setxattr", sc.quotaPushOnNativeSetxattr) {
		return
	}

	sc.hasCharmap = fresh.knows(ceph.CephFSFeatureCharmap) // Reef does not
	if sc.hasCharmap && !leaf("charmap_metadata_without_the_charmap_feature", sc.charmapMetadataWithoutTheCharmapFeature) {
		return
	}

	if !leaf("recall_state_released_to_target", sc.recallStateReleasedToTarget) {
		return
	}

	if !leaf("flushmsg_acknowledged_after_cache_drop", sc.flushmsgAcknowledgedAfterCacheDrop) {
		return
	}

	t.Run("cleanup_snapshot_quota_namespace_release_close", sc.cleanupSnapshotQuotaNamespaceReleaseClose)
}

type pushScenario struct {
	ctx             context.Context
	oracle          nativeMDSCephFSPushOracle
	identity        string
	keyFile         string
	plan            nativeMDSCephFSPushPlan
	target          mds.Target
	receipts        []nativeMDSCephFSReceipt
	requests        []*pushRequestEvidence
	agentA          *cephfsCapAgent
	agentB          *cephfsCapAgent
	sessionA        *mds.Session
	sessionB        *mds.Session
	openA           *mdsSessionEvidence
	openB           *mdsSessionEvidence
	facts           map[string]any
	pushes          map[string][2]uint64
	caseTimes       map[string]int64
	started         time.Time
	gidA            uint64
	gidB            uint64
	snapshotCreated bool
	snapshotRemoved bool
	quotaSet        bool
	quotaGone       bool
	recallOn        bool
	recallOff       bool
	clientA         *control.Client
	dialsA          *mdsCommandDials
	clientB         *control.Client
	dialsB          *mdsCommandDials
	nativeControl   *mdsCephFSPushControl
	parent          *testing.T
	epoch           uint32
	pIno            uint64
	dIno            uint64
	victimIno       uint64
	sIno            uint64
	snapFileIno     uint64
	qIno            uint64
	quotaFileIno    uint64
	cIno            uint64
	rIno            uint64
	snapID          uint64
	recallInos      map[string]uint64
	hasCharmap      bool
}

func (sc *pushScenario) metadata(role string) map[string]string {
	return map[string]string{"entity_id": strings.TrimPrefix(sc.identity, "client."), "hostname": "ceph-msgr-go-" + sc.oracle.Token[:8] + "-" + role, "root": "/"}
}

func (sc *pushScenario) observe(t *testing.T, gid uint64) (nativeMDSCephFSReceipt, *nativeMDSSession) {
	t.Helper()
	r, err := sc.nativeControl.request(sc.ctx, "observe", strconv.FormatUint(gid, 10))
	if err != nil {
		t.Fatal("native observation", err)
	}
	sc.epoch = r.Map.Epoch
	return r, r.session(gid)
}

func (sc *pushScenario) native(t *testing.T, action, arg string) nativeMDSCephFSReceipt {
	t.Helper()
	r, err := sc.nativeControl.request(sc.ctx, action, arg)
	if err != nil {
		t.Fatal("native push action", action, err)
	}
	return r
}

// submit sends one request, applies its first reply to the agent and asks
// for a journal flush after an unsafe reply, as a waiting native client does.
func (sc *pushScenario) submit(t *testing.T, s *mds.Session, a *cephfsCapAgent, label, name string, request mds.Request) (mds.Reply, mds.Reply, cephmds.Trace, *cephmds.Readdir, *pushRequestEvidence) {
	t.Helper()
	request.MDSMapEpoch = sc.epoch
	e := &pushRequestEvidence{Name: name, Session: label, Op: request.Op, MDSMapEpoch: sc.epoch, PushBefore: s.Status().PushSequence}
	sc.requests = append(sc.requests, e)
	begin := time.Now()
	call, err := s.Submit(sc.ctx, request)
	if err != nil {
		e.Error = err.Error()
		t.Fatal("submit", name, err)
	}
	e.Transaction = call.Transaction()
	waitCtx, stop := context.WithTimeout(sc.ctx, 60*time.Second)
	defer stop()
	first, err := call.Wait(waitCtx)
	if err != nil {
		e.Error = err.Error()
		t.Fatal("first reply", name, err)
	}
	e.FirstMicros, e.FirstSafe, e.FirstResult, e.FirstArrival = first.Received.Sub(begin).Microseconds(), first.Safe, first.Result, first.Arrival
	e.IsDentry, e.IsTarget = first.IsDentry, first.IsTarget
	out := cephfsResponse{call: call, first: first}
	if err := out.apply(cephfsConsumer{agent: a}, name, e.Op); err != nil {
		e.Error = err.Error()
		t.Fatal(name, err)
	}
	trace := out.trace
	listing := out.listing
	e.Dir, e.Target, e.DentryName, e.Lease = summarizeInode(trace.DirInode), summarizeInode(trace.Target), trace.DentryName, trace.Lease
	if listing != nil {
		e.ReaddirEntries = len(listing.Entries)
	}
	e.Realms = out.snaps
	errSafe := out.complete(waitCtx, s, e.Op)
	safe := out.safe
	e.FlushJournal = out.flushed
	if errSafe != nil {
		e.Error = errSafe.Error()
		t.Fatal(e.Name, errSafe)
	}
	e.SafeMicros, e.SafeResult, e.SafeArrival, e.PushAfter = safe.Received.Sub(begin).Microseconds(), safe.Result, safe.Arrival, s.Status().PushSequence
	return first, safe, trace, listing, e
}

func (sc *pushScenario) mkdir(t *testing.T, s *mds.Session, a *cephfsCapAgent, label string, parent uint64, name string) uint64 {
	t.Helper()
	first, safe, trace, _, e := sc.submit(t, s, a, label, "mkdir "+name, mds.Request{Op: cephmds.OpMkdir, Flags: cephmds.RequestFlagWantDentry, Args: cephfsMkdirArgs(0o40755),
		Path: cephmds.FilePath{Ino: parent, Path: name}})
	if first.Result != 0 || safe.Result != 0 || trace.Target == nil || trace.DentryName != name || trace.DirInode == nil || trace.DirInode.Ino != parent {
		t.Fatalf("mkdir %s differs: %+v", name, e)
	}
	return trace.Target.Ino
}

// create makes a file and closes its read-write handle, as an application
// would; check_caps then drops what a closed file does not retain.
func (sc *pushScenario) create(t *testing.T, s *mds.Session, a *cephfsCapAgent, label string, parent uint64, name string) uint64 {
	t.Helper()
	first, safe, trace, _, e := sc.submit(t, s, a, label, "create "+name, mds.Request{Op: cephmds.OpCreate, Flags: cephmds.RequestFlagWantDentry,
		Args: cephfsOpenArgs(cephOpenCreate|cephOpenExclusive|cephOpenReadWrite, 0o644, 0), Path: cephmds.FilePath{Ino: parent, Path: name}})
	if first.Result != 0 || safe.Result != 0 || trace.Target == nil || trace.DentryName != name || !cephfsCreated(first.Extra, trace.Target.Ino) {
		t.Fatalf("create %s differs: %+v", name, e)
	}
	ino := trace.Target.Ino
	a.open(ino, cephFileModeRDWR)
	if _, _, err := a.close(ino, cephFileModeRDWR); err != nil {
		t.Fatal("close created file", name, err)
	}
	return ino
}

func (sc *pushScenario) waitAgent(t *testing.T, a *cephfsCapAgent, limit time.Duration, what string, done func(cephfsAgentSnapshot) bool) cephfsAgentSnapshot {
	t.Helper()
	deadline := time.Now().Add(limit)
	for {
		s := a.snapshot()
		if done(s) {
			return s
		}
		if !pollAgain(deadline, 20*time.Millisecond) {
			t.Fatalf("%s did not happen within %v", what, limit)
		}
	}
}

func (sc *pushScenario) openPushSessions(t *testing.T) {
	for _, side := range []struct {
		client  *control.Client
		role    string
		session **mds.Session
		agent   **cephfsCapAgent
		open    **mdsSessionEvidence
	}{{sc.clientA, "push", &sc.sessionA, &sc.agentA, &sc.openA}, {sc.clientB, "push-holder", &sc.sessionB, &sc.agentB, &sc.openB}} {
		conn, err := mds.Open(sc.ctx, side.client, sc.target)
		if err != nil {
			t.Fatal("open explicit MDS target", side.role, err)
		}
		if *side.session, err = conn.OpenSession(sc.ctx, mds.SessionOptions{Metadata: sc.metadata(side.role), RenewInterval: 2 * time.Second, MaxEvents: 1024}); err != nil {
			t.Fatal("open CephFS session", side.role, err)
		}
		s := *side.session
		sc.parent.Cleanup(func() {
			closing, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			_ = s.Close(closing)
		})
		*side.agent = startCephFSCapAgent(sc.ctx, s)
		e := describeMDSSession(side.role, sc.identity, s)
		e.Metadata = sc.metadata(side.role)
		*side.open = &e
		status := s.Status()
		if status.State != mds.SessionOpen || status.PushSequence != 0 || status.ReadOnly || status.Err != nil {
			t.Fatalf("Go CephFS session %s did not open cleanly: %+v", side.role, e)
		}
		for _, bit := range []uint{7, 9, 18, 19, 20} {
			if !mds.FeatureBitsetHas(status.Open.SupportedFeatures, bit) {
				t.Fatal("MDS OPEN lacks a feature this acceptance relies on", bit)
			}
		}
	}
	for _, side := range []struct {
		gid  uint64
		role string
	}{{sc.gidA, "push"}, {sc.gidB, "push-holder"}} {
		r, n := sc.observe(t, side.gid)
		if err := checkNativeCephFSSession(n, sc.identity, sc.metadata(side.role)); err != nil {
			t.Fatal(err)
		}
		if n.Caps != 0 || n.Leases != 0 || r.blocked(n.Address) {
			t.Fatal("fresh push session already holds caps or leases, or is fenced", side.role, n)
		}
		sc.facts["native_session_address_"+side.role] = n.Address
	}
	sc.pIno = sc.mkdir(t, sc.sessionA, sc.agentA, "go", 1, sc.plan.Directory)
}

func (sc *pushScenario) dentryLeaseRevokeReleased(t *testing.T) {
	const hold = 2 * time.Second
	// The holder makes the lease directory and the victim file: as the
	// only client with caps on the directory it becomes its loner and keeps
	// Fsx, so the Go client's later lookup gets no Fs on the directory and
	// the MDS issues a dentry lease instead (Locker::issue_client_lease).
	// A CREATE would not do on Reef. Its MDS keeps a lock cache of the
	// directory for every creator (Locker::create_lock_cache of v18.2.7
	// does not look at the caps), and dropping that cache for the lookup
	// takes Fsx away. MKNOD never makes one.
	sc.dIno = sc.mkdir(t, sc.sessionB, sc.agentB, "holder", sc.pIno, sc.plan.LeaseDir)
	made, madeSafe, madeTrace, _, m := sc.submit(t, sc.sessionB, sc.agentB, "holder", "mknod "+sc.plan.Victim, mds.Request{Op: cephmds.OpMknod, Flags: cephmds.RequestFlagWantDentry,
		Args: cephfsMknodArgs(0o100644, 0), Path: cephmds.FilePath{Ino: sc.dIno, Path: sc.plan.Victim}})
	if made.Result != 0 || madeSafe.Result != 0 || madeTrace.Target == nil || madeTrace.DentryName != sc.plan.Victim {
		t.Fatalf("mknod of the victim differs: %+v", m)
	}
	sc.victimIno = madeTrace.Target.Ino
	sc.agentB.open(sc.victimIno, cephFileModeRDWR)
	if _, _, err := sc.agentB.close(sc.victimIno, cephFileModeRDWR); err != nil {
		t.Fatal("close the victim", err)
	}
	holderDir, _ := sc.agentB.cap(sc.dIno)
	sc.facts["lease_holder_dir_caps"] = cephCapString(holderDir.Issued)
	first, _, trace, _, e := sc.submit(t, sc.sessionA, sc.agentA, "go", "lookup "+sc.plan.Victim, mds.Request{Op: cephmds.OpLookup, Flags: cephmds.RequestFlagWantDentry,
		Args: cephfsGetattrArgs(cephStatAll), Path: cephmds.FilePath{Ino: sc.dIno, Path: sc.plan.Victim}})
	goDir, _ := sc.agentA.cap(sc.dIno)
	sc.facts["lease_go_dir_caps"] = cephCapString(goDir.Issued)
	if first.Result != 0 || !first.Safe || !first.IsDentry || trace.Target == nil || trace.Target.Ino != sc.victimIno || trace.DentryName != sc.plan.Victim || trace.Lease == nil {
		t.Fatalf("lookup of the victim differs: %+v", e)
	}
	lease := *trace.Lease
	sc.facts["lookup_lease"] = map[string]any{"mask": lease.Mask, "duration_ms": lease.DurationMS, "seq": lease.Seq, "alternate_name_bytes": len(lease.AlternateName), "reply_arrival": first.Arrival}
	// CEPH_LEASE_VALID is 1|2; a primary dentry also carries PRIMARY_LINK (4).
	if lease.Mask&3 == 0 || lease.Seq == 0 || lease.DurationMS == 0 {
		t.Fatalf("lookup returned no dentry lease (Go dir caps %s, holder dir caps %s): %+v", cephCapString(goDir.Issued), cephCapString(holderDir.Issued), lease)
	}
	before := sc.agentA.snapshot()
	pushBefore := sc.sessionA.Status().PushSequence
	sc.agentA.holdLease(sc.plan.Victim, hold)
	requested := time.Now()
	renamed := sc.native(t, "push-rename", "")
	n := renamed.Native
	if n.Stat == nil || n.SourceStat == nil || !n.Stat.Exists || n.Stat.Ino != sc.victimIno || n.Stat.Mode != 0o100644 || n.SourceStat.Exists || n.SourceStat.Errno != 2 {
		t.Fatalf("native rename result differs: %+v %+v", n.Stat, n.SourceStat)
	}
	after := sc.waitAgent(t, sc.agentA, 10*time.Second, "lease release", func(s cephfsAgentSnapshot) bool {
		return len(s.Leases) > len(before.Leases) && s.Leases[len(s.Leases)-1].Sent
	})
	if len(after.Leases) != len(before.Leases)+1 {
		t.Fatalf("expected exactly one lease revoke, got %d", len(after.Leases)-len(before.Leases))
	}
	ev := after.Leases[len(after.Leases)-1]
	blocked := time.Duration(n.TimingsNS["renamed"])
	sc.facts["lease_revoke"] = map[string]any{"revoke": ev.Revoke, "release": ev.Release, "arrival": ev.Arrival, "pushes_before": ev.PushesBefore, "held_ms": ev.Released.Sub(ev.Received).Milliseconds(),
		"received_after_request_ms": ev.Received.Sub(requested).Milliseconds(), "native_rename_ms": blocked.Milliseconds(), "native_timings_ns": n.TimingsNS,
		"renamed_ino": n.Stat.Ino, "source_errno": n.SourceStat.Errno}
	r := ev.Revoke
	// Locker::revoke_client_leases: mask 1|CEPH_LOCK_DN, the lease's seq,
	// the directory inode and its first snap, CEPH_NOSNAP, the dentry name.
	if r.Action != cephmds.LeaseRevoke || r.Mask != 1 || r.Ino != sc.dIno || r.Seq != lease.Seq || r.Last != 0xfffffffffffffffe || r.DentryName != sc.plan.Victim ||
		ev.Release != (cephmds.Lease{Action: cephmds.LeaseRelease, Mask: r.Mask, Ino: r.Ino, First: r.First, Last: r.Last, Seq: r.Seq, DentryName: r.DentryName}) {
		t.Fatalf("lease revoke or its release differs: %+v", ev)
	}
	if ev.Error != "" || ev.Held != hold || ev.Released.Sub(ev.Received) < hold || ev.Arrival <= first.Arrival {
		t.Fatalf("lease release was not held and sent after the lookup: %+v", ev)
	}
	// The native rename waited for the held RELEASE (it started before the
	// revoke reached Go) and finished long before the 30 s lease expiry.
	if blocked < hold-50*time.Millisecond || blocked > hold+10*time.Second {
		t.Fatalf("native rename took %v around a %v held release", blocked, hold)
	}
	if sc.sessionA.Status().PushSequence <= pushBefore {
		t.Fatal("the lease revoke was not counted in the push sequence")
	}
	sc.facts["lease_leaf_arrivals_go"] = pushArrivals(after, len(before.Records))
	sc.facts["lease_leaf_arrivals_holder"] = pushArrivals(sc.agentB.snapshot(), 0)
}

func (sc *pushScenario) snapshotRealmSplitPush(t *testing.T) {
	sc.sIno = sc.mkdir(t, sc.sessionA, sc.agentA, "go", sc.pIno, sc.plan.SnapDir)
	sc.snapFileIno = sc.create(t, sc.sessionA, sc.agentA, "go", sc.sIno, sc.plan.SnapFile)
	beforeA, beforeB := sc.agentA.snapshot(), sc.agentB.snapshot()
	pushA, pushB := sc.sessionA.Status().PushSequence, sc.sessionB.Status().PushSequence
	r := sc.native(t, "push-snapshot-create", "")
	sc.snapshotCreated = true
	if r.Native.Stat == nil || !r.Native.Stat.Exists || r.Native.Stat.Mode&0o170000 != 0o040000 {
		t.Fatalf("native snapshot creation differs: %+v", r.Native.Stat)
	}
	isSplit := func(e cephfsSnapEvent) bool { return e.Op == cephmds.SnapOpSplit && e.Split == sc.sIno }
	isGlobal := func(e cephfsSnapEvent) bool { return e.Op == cephmds.SnapOpUpdate && e.Split == 3 }
	afterA := sc.waitAgent(t, sc.agentA, 10*time.Second, "snapshot split push", func(s cephfsAgentSnapshot) bool {
		return slices.ContainsFunc(s.Snaps[len(beforeA.Snaps):], isSplit) && slices.ContainsFunc(s.Snaps[len(beforeA.Snaps):], isGlobal)
	})
	afterB := sc.waitAgent(t, sc.agentB, 10*time.Second, "global realm update to the holder", func(s cephfsAgentSnapshot) bool {
		return slices.ContainsFunc(s.Snaps[len(beforeB.Snaps):], isGlobal)
	})
	events := afterA.Snaps[len(beforeA.Snaps):]
	split := events[slices.IndexFunc(events, isSplit)]
	global := events[slices.IndexFunc(events, isGlobal)]
	sc.facts["snapshot_native"] = map[string]any{"stat": r.Native.Stat, "timings_ns": r.Native.TimingsNS}
	sc.facts["snapshot_events_go"], sc.facts["snapshot_events_holder"] = events, afterB.Snaps[len(beforeB.Snaps):]
	sc.facts["snapshot_leaf_arrivals_go"] = pushArrivals(afterA, len(beforeA.Records))
	if len(split.Realms) < 2 || split.Realms[0].Ino != sc.sIno || split.Realms[0].Parent != 1 || len(split.Realms[0].Snaps) != 1 || split.Realms[len(split.Realms)-1].Ino != 1 ||
		!slices.Contains(split.SplitInos, sc.sIno) || !slices.Contains(split.SplitInos, sc.snapFileIno) || len(split.SplitRealms) != 0 || split.Error != "" {
		t.Fatalf("snapshot split push differs: %+v", split)
	}
	if !slices.Contains(split.Moved, sc.sIno) || !slices.Contains(split.Moved, sc.snapFileIno) {
		t.Fatalf("the split did not move the held caps into the new realm: %+v", split)
	}
	for _, ino := range []uint64{sc.sIno, sc.snapFileIno} {
		if c, _ := sc.agentA.cap(ino); c.Realm != sc.sIno {
			t.Fatal("cap realm was not moved to the snapshot realm", ino, c.Realm)
		}
	}
	// MDCache::send_snap_update notifies the global realm before
	// do_realm_invalidate_and_update_notify sends the split.
	if len(global.Realms) != 1 || global.Realms[0].Ino != 3 || global.Arrival >= split.Arrival {
		t.Fatalf("global realm update differs or did not precede the split: %+v / %+v", global, split)
	}
	// The snapshot directory is the snapped directory inode.
	if r.Native.Stat.Ino != sc.sIno {
		t.Fatalf("native snapshot stat names inode %d, not the directory %d", r.Native.Stat.Ino, sc.sIno)
	}
	sc.snapID = split.Realms[0].Snaps[0]
	sc.facts["snapshot_id"], sc.facts["snapshot_realm"] = sc.snapID, split.Realms[0]
	if sc.sessionA.Status().PushSequence < pushA+2 || sc.sessionB.Status().PushSequence < pushB+1 {
		t.Fatal("snapshot pushes were not counted in the push sequences")
	}
}

func (sc *pushScenario) quotaPushOnNativeSetxattr(t *testing.T) {
	sc.qIno = sc.mkdir(t, sc.sessionA, sc.agentA, "go", sc.pIno, sc.plan.QuotaDir)
	sc.quotaFileIno = sc.create(t, sc.sessionA, sc.agentA, "go", sc.qIno, sc.plan.QuotaFile)
	before := sc.agentA.snapshot()
	pushA := sc.sessionA.Status().PushSequence
	r := sc.native(t, "push-quota-set", "")
	sc.quotaSet = true
	readback, _ := hex.DecodeString(r.Native.ValueHex)
	if r.Native.Stat == nil || r.Native.Stat.Ino != sc.qIno || string(readback) != strconv.FormatInt(sc.plan.QuotaMaxBytes, 10) || r.Native.QuotaAbsent {
		t.Fatalf("native quota readback differs: %q %+v", readback, r.Native.Stat)
	}
	isSplit := func(e cephfsSnapEvent) bool { return e.Op == cephmds.SnapOpSplit && e.Split == sc.qIno }
	after := sc.waitAgent(t, sc.agentA, 10*time.Second, "quota push and quota realm split", func(s cephfsAgentSnapshot) bool {
		return slices.ContainsFunc(s.Quotas[len(before.Quotas):], func(q cephfsQuotaEvent) bool { return q.Quota.Ino == sc.qIno }) &&
			slices.ContainsFunc(s.Snaps[len(before.Snaps):], isSplit)
	})
	quotas := after.Quotas[len(before.Quotas):]
	q := quotas[slices.IndexFunc(quotas, func(q cephfsQuotaEvent) bool { return q.Quota.Ino == sc.qIno })]
	snaps := after.Snaps[len(before.Snaps):]
	split := snaps[slices.IndexFunc(snaps, isSplit)]
	sc.facts["quota_events_go"], sc.facts["quota_split_go"] = quotas, split
	sc.facts["quota_leaf_arrivals_go"] = pushArrivals(after, len(before.Records))
	sc.facts["quota_native"] = map[string]any{"readback": string(readback), "stat": r.Native.Stat}
	if q.Quota.MaxBytes != sc.plan.QuotaMaxBytes || q.Quota.MaxFiles != 0 || !q.Known || q.Quota.RBytes < 0 || q.Quota.RFiles < 0 || q.Quota.RSubdirs < 1 {
		t.Fatalf("quota push differs: %+v", q)
	}
	if c, _ := sc.agentA.cap(sc.qIno); c.Quota == nil || c.Quota.MaxBytes != sc.plan.QuotaMaxBytes {
		t.Fatal("the quota push was not applied to the cached directory")
	}
	// Setting a quota on a directory without a realm creates one: the MDS
	// broadcasts the quota while projecting the change and sends the realm
	// split after journaling it.
	if len(split.Realms) < 2 || split.Realms[0].Ino != sc.qIno || split.Realms[0].Parent != 1 || len(split.Realms[0].Snaps) != 0 || !slices.Contains(split.SplitInos, sc.qIno) ||
		!slices.Contains(split.SplitInos, sc.quotaFileIno) || split.Error != "" || q.Arrival >= split.Arrival {
		t.Fatalf("quota realm split differs or did not follow the quota push: %+v / %+v", split, q)
	}
	if sc.sessionA.Status().PushSequence < pushA+2 {
		t.Fatal("quota pushes were not counted in the push sequence")
	}
}

func (sc *pushScenario) charmapMetadataWithoutTheCharmapFeature(t *testing.T) {
	const charmapBit = 22 // CEPHFS_FEATURE_CHARMAP
	if mds.FeatureBitsetHas(mds.CephFSClientFeatures(), charmapBit) {
		t.Fatal("the CephFS profile declares CHARMAP; this leaf is the undeclared-bit checkpoint")
	}
	_, n := sc.observe(t, sc.gidA)
	if n == nil || n.ClientFeatures != nativeFeatureBits(mds.CephFSClientFeatures()) {
		t.Fatal("the MDS records a different client feature set for the Go session", n)
	}
	getattr := func(name string, ino uint64) (*cephmds.InodeStat, cephmds.OptionalMetadata) {
		t.Helper()
		first, _, trace, _, e := sc.submit(t, sc.sessionA, sc.agentA, "go", name, mds.Request{Op: cephmds.OpGetattr, Args: cephfsGetattrArgs(cephStatAll),
			Path: cephmds.FilePath{Ino: ino}})
		if first.Result != 0 || !first.Safe || trace.Target == nil || trace.Target.Ino != ino {
			t.Fatalf("%s differs: %+v", name, e)
		}
		opt, err := mds.DecodeOptionalMetadata(trace.Target.OptionalMetadata)
		if err != nil {
			t.Fatalf("%s optional metadata %x: %v", name, trace.Target.OptionalMetadata, err)
		}
		return trace.Target, opt
	}
	zero := func(name string, st *cephmds.InodeStat, opt cephmds.OptionalMetadata) {
		t.Helper()
		if string(st.OptionalMetadata) != "\x00\x00\x00\x00" || opt.Options != nil || opt.Charmap != nil {
			t.Fatalf("%s is not the zero-option control: %x %+v", name, st.OptionalMetadata, opt)
		}
	}
	sc.cIno = sc.mkdir(t, sc.sessionA, sc.agentA, "go", sc.pIno, sc.plan.CharmapDir)
	st, opt := getattr("getattr charmap dir before", sc.cIno)
	zero("charmap directory before the change", st, opt)
	r := sc.native(t, "push-charmap-set", "")
	c := r.Native.Charmap
	if r.Native.Stat == nil || r.Native.Stat.Ino != sc.cIno || c == nil || c.CaseSensitive != "0" || c.Normalization != sc.plan.CharmapNormalization || c.Encoding != "utf8" {
		t.Fatalf("native charmap readback differs: %+v %+v", c, r.Native.Stat)
	}
	st, opt = getattr("getattr charmap dir", sc.cIno)
	want := cephmds.Charmap{CaseSensitive: false, Normalization: sc.plan.CharmapNormalization, Encoding: "utf8"}
	if opt.Charmap == nil || *opt.Charmap != want || len(opt.Options) != 1 || opt.Options[0].Kind != cephmds.OptionalMetadataCharmap ||
		opt.Options[0].Version != 1 || opt.Options[0].Compat != 1 {
		t.Fatalf("Go charmap differs from the native readback %+v: %x %+v", *c, st.OptionalMetadata, opt)
	}
	sc.facts["charmap_native"], sc.facts["charmap_go"], sc.facts["charmap_optional_metadata_hex"] = c, opt.Charmap, hex.EncodeToString(st.OptionalMetadata)
	parentStat, parentOpt := getattr("getattr push dir", sc.pIno)
	zero("push directory", parentStat, parentOpt)
	// Entry creation in the charmap directory is refused to a session
	// without the bit; the same request in any other owned directory of
	// this test succeeds.
	first, safe, _, _, e := sc.submit(t, sc.sessionA, sc.agentA, "go", "mkdir in charmap dir", mds.Request{Op: cephmds.OpMkdir, Flags: cephmds.RequestFlagWantDentry,
		Args: cephfsMkdirArgs(0o40755), Path: cephmds.FilePath{Ino: sc.cIno, Path: sc.plan.CharmapEntry}})
	if first.Result != -1 || safe.Result != -1 || first.IsTarget {
		t.Fatalf("mkdir in the charmap directory was not refused with -EPERM: %+v", e)
	}
	sc.facts["charmap_mkdir_result"], sc.facts["charmap_mkdir_dentry_trace"] = first.Result, first.IsDentry
	absent := sc.native(t, "push-stat", "charmap-entry")
	if absent.Native.Stat == nil || absent.Native.Stat.Exists || absent.Native.Stat.Errno != 2 {
		t.Fatal("native stat finds the refused charmap entry", absent.Native.Stat)
	}
}

func (sc *pushScenario) recallStateReleasedToTarget(t *testing.T) {
	sc.rIno = sc.mkdir(t, sc.sessionA, sc.agentA, "go", sc.pIno, sc.plan.RecallDir)
	for _, name := range sc.plan.RecallFiles {
		sc.recallInos[name] = sc.create(t, sc.sessionA, sc.agentA, "go", sc.rIno, name)
	}
	_, n := sc.observe(t, sc.gidA)
	if n == nil {
		t.Fatal("Go session vanished")
	}
	liveBefore, nativeBefore := sc.agentA.liveCaps(), n.Caps
	sc.facts["recall_caps_before_native_agent"] = []int64{nativeBefore, int64(liveBefore)}
	if nativeBefore <= int64(sc.plan.MaxCaps) {
		t.Fatalf("Go holds %d caps, not more than the recall maximum %d", nativeBefore, sc.plan.MaxCaps)
	}
	_, nb := sc.observe(t, sc.gidB)
	if nb == nil || nb.Caps > int64(sc.plan.MinCaps) {
		t.Fatal("the holder session would also be recalled", nb)
	}
	before := sc.agentA.snapshot()
	requested := time.Now()
	on := sc.native(t, "push-recall-on", "")
	sc.recallOn = true
	configured := time.Now()
	c := on.PushConfig
	sc.facts["recall_config_on"] = c
	if c.DaemonMinCaps != sc.plan.MinCaps || c.DaemonMaxCaps != sc.plan.MaxCaps || c.CentralMinCaps != strconv.FormatUint(sc.plan.MinCaps, 10) || c.CentralMaxCaps != strconv.FormatUint(sc.plan.MaxCaps, 10) ||
		c.Section != sc.oracle.PushBaseline.Section || c.CentralCount != 2 {
		t.Fatalf("owned recall settings differ: %+v", c)
	}
	after := sc.waitAgent(t, sc.agentA, 30*time.Second, "RECALL_STATE", func(s cephfsAgentSnapshot) bool {
		return len(s.Recalls) > len(before.Recalls) && !s.Recalls[len(before.Recalls)].Sent.IsZero()
	})
	recall := after.Recalls[len(before.Recalls)]
	samples := []int64{nativeBefore}
	for range 15 {
		_, n = sc.observe(t, sc.gidA)
		if n == nil {
			t.Fatal("Go session vanished after the recall")
		}
		samples = append(samples, n.Caps)
		if n.Caps <= int64(sc.plan.MaxCaps) {
			break
		}
	}
	final := sc.agentA.snapshot()
	sc.facts["recall_event"], sc.facts["recall_native_num_caps"], sc.facts["recall_agent_live_after"] = recall, samples, sc.agentA.liveCaps()
	sc.facts["recall_events_in_leaf"] = len(final.Recalls) - len(before.Recalls)
	// The fixture returns only after it has read both values back from the
	// daemon, so the upkeep thread's recall can precede that return.
	sc.facts["recall_received_after_request_ms"], sc.facts["recall_received_before_config_return_ms"] = recall.Received.Sub(requested).Milliseconds(), configured.Sub(recall.Received).Milliseconds()
	sc.facts["recall_release_after_receipt_us"] = recall.Sent.Sub(recall.Received).Microseconds()
	sc.facts["recall_leaf_arrivals_go"] = pushArrivals(final, len(before.Records))
	// Server::recall_client_state asks for mds_min_caps_per_client while
	// the session holds fewer than mds_recall_max_caps.
	if recall.MaxCaps != uint32(sc.plan.MinCaps) || recall.Error != "" || recall.Before != liveBefore || recall.After > int(recall.MaxCaps) || len(recall.Released) != recall.Before-recall.After {
		t.Fatalf("RECALL_STATE or its trim differs: %+v", recall)
	}
	if last := samples[len(samples)-1]; last >= nativeBefore || last > int64(sc.plan.MaxCaps) {
		t.Fatalf("native num_caps did not drop to the recall maximum: %v", samples)
	}
	off := sc.native(t, "push-recall-max-off", "")
	sc.facts["recall_config_max_off"] = off.PushConfig
	if off.PushConfig.DaemonMaxCaps != sc.oracle.PushBaseline.DaemonMaxCaps || off.PushConfig.DaemonMinCaps != sc.plan.MinCaps || off.PushConfig.CentralMaxCaps != "" {
		t.Fatalf("mds_max_caps_per_client was not restored: %+v", off.PushConfig)
	}
}

func (sc *pushScenario) flushmsgAcknowledgedAfterCacheDrop(t *testing.T) {
	first, _, trace, listing, e := sc.submit(t, sc.sessionA, sc.agentA, "go", "readdir "+sc.plan.RecallDir, mds.Request{Op: cephmds.OpReaddir,
		Args: cephfsReaddirArgs(0, 1024, 0, cephReaddirReplyBitflags, 0), Path: cephmds.FilePath{Ino: sc.rIno}})
	if first.Result != 0 || listing == nil || len(listing.Entries) != len(sc.plan.RecallFiles) || trace.Target == nil || trace.Target.Ino != sc.rIno {
		t.Fatalf("readdir of the recall directory differs: %+v", e)
	}
	_, n := sc.observe(t, sc.gidA)
	if n == nil || n.Caps <= int64(sc.plan.MinCaps) {
		t.Fatal("Go does not hold more caps than the recall target before the cache drop", n)
	}
	nativeBefore, liveBefore := n.Caps, sc.agentA.liveCaps()
	before := sc.agentA.snapshot()
	drop := sc.native(t, "push-cache-drop", "").CacheDrop
	sc.facts["cache_drop"] = drop
	after := sc.waitAgent(t, sc.agentA, 20*time.Second, "RECALL_STATE and FLUSHMSG", func(s cephfsAgentSnapshot) bool {
		return len(s.Recalls) > len(before.Recalls) && len(s.Flushes) > len(before.Flushes) && !s.Flushes[len(before.Flushes)].Acked.IsZero()
	})
	recall, flush := after.Recalls[len(before.Recalls)], after.Flushes[len(before.Flushes)]
	_, n = sc.observe(t, sc.gidA)
	if n == nil {
		t.Fatal("Go session vanished after the cache drop")
	}
	sc.facts["flush_recall_event"], sc.facts["flush_event"] = recall, flush
	sc.facts["flush_native_num_caps"], sc.facts["flush_agent_live"] = []int64{nativeBefore, n.Caps}, []int{liveBefore, sc.agentA.liveCaps()}
	sc.facts["flush_leaf_arrivals_go"] = pushArrivals(after, len(before.Records))
	// Server::flush_session sends FLUSHMSG with the session's push
	// sequence; the agent counted every push that arrived before it.
	if flush.Sequence != flush.AgentPushes || flush.Error != "" || flush.Arrival <= recall.Arrival || flush.Acked.Before(recall.Sent) || flush.Sequence == 0 {
		t.Fatalf("FLUSHMSG sequence, order or acknowledgement differs: %+v after %+v", flush, recall)
	}
	if recall.MaxCaps != uint32(sc.plan.MinCaps) || recall.Error != "" || recall.After > int(recall.MaxCaps) || len(recall.Released) == 0 {
		t.Fatalf("cache drop RECALL_STATE or its trim differs: %+v", recall)
	}
	// C_Drop_Cache waits for the FLUSHMSG gather with a 1 s timer before it
	// recalls again; only finish_flush_session (our FLUSHMSG_ACK, a stale
	// session or a kill) completes the gather earlier. A run shorter than
	// that timer shows the MDS accepted the acknowledgement.
	if drop.RecallReturnCode != 0 || drop.FlushReturnCode != 0 || drop.Recalled <= 0 || drop.Duration >= 1 {
		t.Fatalf("native cache drop did not complete its recall through the acknowledged flush: %+v", drop)
	}
	if n.Caps > int64(sc.plan.MinCaps) || n.Caps >= nativeBefore {
		t.Fatalf("native num_caps did not drop to the recall target: %d -> %d", nativeBefore, n.Caps)
	}
	if sc.sessionA.Status().PushSequence < flush.Sequence {
		t.Fatal("the library push sequence is behind the MDS's")
	}
	sc.recallOff = true
	off := sc.native(t, "push-recall-off", "")
	sc.facts["recall_config_off"] = off.PushConfig
	if off.PushConfig.DaemonMinCaps != sc.oracle.PushBaseline.DaemonMinCaps || off.PushConfig.DaemonMaxCaps != sc.oracle.PushBaseline.DaemonMaxCaps || off.PushConfig.CentralCount != 0 {
		t.Fatalf("recall settings were not restored: %+v", off.PushConfig)
	}
}

func (sc *pushScenario) cleanupSnapshotQuotaNamespaceReleaseClose(t *testing.T) {
	begin := time.Now()
	defer func() {
		sc.caseTimes["cleanup_snapshot_quota_namespace_release_close"] = time.Since(begin).Milliseconds()
	}()
	before := sc.agentA.snapshot()
	sc.snapshotRemoved = true
	removed := sc.native(t, "push-snapshot-remove", "")
	if removed.Native.Stat == nil || removed.Native.Stat.Exists || removed.Native.Stat.Errno != 2 {
		t.Fatalf("native snapshot removal differs: %+v", removed.Native.Stat)
	}
	isDestroy := func(e cephfsSnapEvent) bool { return e.Op == cephmds.SnapOpDestroy && e.Split == 3 }
	isSplit := func(e cephfsSnapEvent) bool { return e.Op == cephmds.SnapOpSplit && e.Split == sc.sIno }
	after := sc.waitAgent(t, sc.agentA, 10*time.Second, "snapshot removal pushes", func(s cephfsAgentSnapshot) bool {
		return slices.ContainsFunc(s.Snaps[len(before.Snaps):], isDestroy) && slices.ContainsFunc(s.Snaps[len(before.Snaps):], isSplit)
	})
	events := after.Snaps[len(before.Snaps):]
	destroy, split := events[slices.IndexFunc(events, isDestroy)], events[slices.IndexFunc(events, isSplit)]
	sc.facts["snapshot_remove_events_go"] = events
	if len(split.Realms) == 0 || split.Realms[0].Ino != sc.sIno || len(split.Realms[0].Snaps) != 0 || len(split.SplitInos) != 0 || len(destroy.Realms) != 1 || destroy.Realms[0].Ino != 3 {
		t.Fatalf("snapshot removal pushes differ: %+v / %+v", destroy, split)
	}
	sc.facts["snapshot_removed_id_in_destroy_trace"] = slices.Contains(destroy.Realms[0].Snaps, sc.snapID)
	before = sc.agentA.snapshot()
	sc.quotaGone = true
	cleared := sc.native(t, "push-quota-clear", "")
	if cleared.Native.Stat == nil || cleared.Native.Stat.Ino != sc.qIno {
		t.Fatalf("native quota clear differs: %+v", cleared.Native)
	}
	after = sc.waitAgent(t, sc.agentA, 10*time.Second, "quota clear push", func(s cephfsAgentSnapshot) bool {
		return slices.ContainsFunc(s.Quotas[len(before.Quotas):], func(q cephfsQuotaEvent) bool { return q.Quota.Ino == sc.qIno && q.Quota.MaxBytes == 0 })
	})
	sc.facts["quota_clear_events_go"], sc.facts["quota_clear_native_absent"] = after.Quotas[len(before.Quotas):], cleared.Native.QuotaAbsent
	unlink := func(parent uint64, name string) {
		first, safe, _, _, e := sc.submit(t, sc.sessionA, sc.agentA, "go", "unlink "+name, mds.Request{Op: cephmds.OpUnlink, Path: cephmds.FilePath{Ino: parent, Path: name}})
		if first.Result != 0 || safe.Result != 0 {
			t.Fatalf("unlink %s differs: %+v", name, e)
		}
	}
	rmdir := func(parent uint64, name string) {
		first, safe, _, _, e := sc.submit(t, sc.sessionA, sc.agentA, "go", "rmdir "+name, mds.Request{Op: cephmds.OpRmdir, Path: cephmds.FilePath{Ino: parent, Path: name}})
		if first.Result != 0 || safe.Result != 0 {
			t.Fatalf("rmdir %s differs: %+v", name, e)
		}
	}
	unlink(sc.dIno, sc.plan.Renamed)
	unlink(sc.sIno, sc.plan.SnapFile)
	unlink(sc.qIno, sc.plan.QuotaFile)
	for _, name := range slices.Sorted(maps.Keys(sc.recallInos)) {
		unlink(sc.rIno, name)
	}
	directories := []string{sc.plan.LeaseDir, sc.plan.SnapDir, sc.plan.QuotaDir, sc.plan.RecallDir}
	if sc.hasCharmap {
		directories = append(directories, sc.plan.CharmapDir)
	}
	for _, name := range directories {
		rmdir(sc.pIno, name)
	}
	rmdir(1, sc.plan.Directory)
	gone := sc.native(t, "push-stat", "dir")
	if gone.Native.Stat == nil || gone.Native.Stat.Exists || gone.Native.Stat.Errno != 2 {
		t.Fatal("native stat still finds the push directory", gone.Native.Stat)
	}
	for _, side := range []struct {
		gid     uint64
		role    string
		session *mds.Session
		agent   *cephfsCapAgent
	}{{sc.gidA, "push", sc.sessionA, sc.agentA}, {sc.gidB, "push-holder", sc.sessionB, sc.agentB}} {
		_, n := sc.observe(t, side.gid)
		if err := checkNativeCephFSSession(n, sc.identity, sc.metadata(side.role)); err != nil {
			t.Fatal(err)
		}
		beforeCaps := n.Caps
		consumer := cephfsConsumer{session: side.session, agent: side.agent}
		items, barrier := consumer.release(t, sc.ctx)
		samples := []int64{beforeCaps}
		for range 8 {
			if _, n = sc.observe(t, side.gid); n == nil {
				t.Fatal("session vanished before close", side.role)
			}
			samples = append(samples, n.Caps)
			if n.Caps == 0 {
				break
			}
		}
		sc.facts["release_"+side.role] = map[string]any{"items": len(items), "barrier": barrier, "num_caps": samples}
		if samples[len(samples)-1] >= beforeCaps && beforeCaps != 0 || len(items) == 0 {
			t.Fatal("native num_caps did not drop after the release", side.role, samples, len(items))
		}
		s := consumer.close(t, sc.ctx)
		r, err := sc.nativeControl.request(sc.ctx, "observe", strconv.FormatUint(side.gid, 10))
		if err != nil {
			t.Fatal(err)
		}
		if r.session(side.gid) != nil {
			t.Fatal("closed session remains in the native session map", side.role)
		}
		var kinds []string
		for _, r := range s.Records {
			kinds = append(kinds, r.Kind)
		}
		sort.Strings(kinds)
		sc.facts["agent_record_kinds_"+side.role], sc.facts["agent_pushes_"+side.role] = slices.Compact(kinds), s.Pushes
		if status := side.session.Status(); status.PushSequence != s.Pushes {
			t.Fatal("the agent's counted pushes differ from the session push sequence", side.role, s.Pushes, status.PushSequence)
		}
	}
	if sc.dialsA.OSD.Load() != 0 || sc.dialsB.OSD.Load() != 0 || sc.dialsA.MDS.Load() != 1 || sc.dialsB.MDS.Load() != 1 {
		t.Fatal("a push client dialed an OSD or redialed the MDS", sc.dialsA.MDS.Load(), sc.dialsA.OSD.Load(), sc.dialsB.MDS.Load(), sc.dialsB.OSD.Load())
	}
}
