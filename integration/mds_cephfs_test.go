package integration_test

import (
	"bytes"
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

	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/mds"

	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

type nativeMDSCephFSPlan struct {
	Directory     string   `json:"directory"`
	GoFile        string   `json:"go_file"`
	NativeFiles   []string `json:"native_files"`
	Missing       string   `json:"missing"`
	XattrName     string   `json:"xattr_name"`
	XattrValueHex string   `json:"xattr_value_hex"`
	PayloadHex    string   `json:"payload_hex"`
}

type nativeMDSCephFSOracle struct {
	Source            string                   `json:"source_commit"`
	Token             string                   `json:"token"`
	FSID              string                   `json:"fsid"`
	FSCID             int32                    `json:"fscid"`
	FSName            string                   `json:"fs_name"`
	MDSGID            uint64                   `json:"mds_gid"`
	ClientIdentity    string                   `json:"client_identity"`
	NativeIdentity    string                   `json:"native_identity"`
	ClientCaps        map[string]string        `json:"client_caps"`
	NativeCaps        map[string]string        `json:"native_caps"`
	Plan              nativeMDSCephFSPlan      `json:"plan"`
	BaselineBlocklist []nativeMDSSessionsBlock `json:"baseline_blocklist"`
	DataPool          int64                    `json:"data_pool"`
}

type nativeMDSCephFSStat struct {
	Exists bool   `json:"exists"`
	Errno  int    `json:"errno"`
	Ino    uint64 `json:"ino"`
	Mode   uint32 `json:"mode"`
	UID    uint32 `json:"uid"`
	GID    uint32 `json:"gid"`
	NLink  uint32 `json:"nlink"`
	Size   uint64 `json:"size"`
}

type nativeMDSCephFSEntry struct {
	Name string              `json:"name"`
	DIno uint64              `json:"d_ino"`
	Stat nativeMDSCephFSStat `json:"stat"`
}

type nativeMDSCephFSOutput struct {
	Action         string                 `json:"action"`
	Path           string                 `json:"path"`
	NativeGlobalID uint64                 `json:"native_global_id"`
	Stat           *nativeMDSCephFSStat   `json:"stat"`
	SourceStat     *nativeMDSCephFSStat   `json:"source_stat"`
	QuotaAbsent    bool                   `json:"quota_absent"`
	ValueHex       string                 `json:"value_hex"`
	Created        []nativeMDSCephFSEntry `json:"created"`
	Entries        []nativeMDSCephFSEntry `json:"entries"`
	Written        int                    `json:"written"`
	TimingsNS      map[string]int64       `json:"timings_ns"`
	DataHex        string                 `json:"data_hex"`
	Statfs         *struct {
		BlockSize uint64 `json:"f_bsize"`
		Blocks    uint64 `json:"f_blocks"`
		Free      uint64 `json:"f_bfree"`
		Available uint64 `json:"f_bavail"`
		Files     uint64 `json:"f_files"`
	} `json:"statfs"`
	Flock   *nativeMDSCephFSFlockProbe `json:"flock"`
	Fcntl   *nativeMDSCephFSFcntlState `json:"fcntl"`
	Charmap *struct {
		CaseSensitive string `json:"casesensitive"`
		Normalization string `json:"normalization"`
		Encoding      string `json:"encoding"`
	} `json:"charmap"`
}

type nativeMDSCephFSFlockState struct {
	Ino     uint64 `json:"ino"`
	Size    uint64 `json:"size"`
	Version uint64 `json:"version"`
	MTime   int64  `json:"mtime"`
	DataHex string `json:"data_hex"`
}

type nativeMDSCephFSFlockProbe struct {
	Owner     uint64                    `json:"owner"`
	Errno     int                       `json:"errno"`
	Acquired  bool                      `json:"acquired"`
	Unlocked  bool                      `json:"unlocked"`
	ElapsedNS int64                     `json:"elapsed_ns"`
	Before    nativeMDSCephFSFlockState `json:"before"`
	After     nativeMDSCephFSFlockState `json:"after"`
}

type nativeMDSCephFSReceipt struct {
	Source          string                   `json:"source_commit"`
	Token           string                   `json:"token"`
	RequestID       int64                    `json:"request_id"`
	Action          string                   `json:"action"`
	Target          string                   `json:"target"`
	GlobalID        uint64                   `json:"global_id"`
	FSID            string                   `json:"fsid"`
	FSCID           int32                    `json:"fscid"`
	FSName          string                   `json:"fs_name"`
	MDSGID          uint64                   `json:"mds_gid"`
	MDSEndpoint     string                   `json:"mds_endpoint"`
	MDSNonce        uint32                   `json:"mds_nonce"`
	MDSIncarnation  int32                    `json:"mds_incarnation"`
	Rank            int32                    `json:"rank"`
	IdentityChecked bool                     `json:"identity_checked"`
	Map             *nativeMDSSessionsMap    `json:"map"`
	DaemonEpoch     uint32                   `json:"daemon_mdsmap_epoch"`
	Sessions        []nativeMDSSession       `json:"sessions"`
	Blocklist       []nativeMDSSessionsBlock `json:"blocklist"`
	Native          *nativeMDSCephFSOutput   `json:"native"`
	Process         json.RawMessage          `json:"native_process,omitempty"`
	Mutation        *struct {
		Kind           string `json:"kind"`
		RequestID      int64  `json:"request_id"`
		Target         string `json:"target"`
		State          string `json:"state"`
		NativeGlobalID uint64 `json:"native_global_id"`
		GlobalID       uint64 `json:"global_id"`
		Address        string `json:"address"`
		Until          string `json:"blocklist_until"`
		Output         string `json:"native_output"`
		Error          string `json:"error"`
	} `json:"mutation"`
	Restart       *nativeMDSCephFSRestart      `json:"restart"`
	RankStatus    *nativeMDSCephFSRankStatus   `json:"rank_status"`
	HistoricOps   []nativeMDSCephFSHistoricOp  `json:"historic_ops"`
	LockInFlight  *nativeMDSCephFSLockInFlight `json:"lock_in_flight"`
	PushConfig    *nativeMDSCephFSPushConfig   `json:"push_config"`
	CacheDrop     *nativeMDSCephFSCacheDrop    `json:"cache_drop"`
	Complete      bool                         `json:"complete"`
	Error         string                       `json:"error"`
	ElapsedMillis int64                        `json:"elapsed_ms"`
	ObservedUTC   string                       `json:"observed_utc"`
}

func (r nativeMDSCephFSReceipt) session(gid uint64) *nativeMDSSession {
	for i := range r.Sessions {
		if r.Sessions[i].ID == gid {
			return &r.Sessions[i]
		}
	}
	return nil
}

func (r nativeMDSCephFSReceipt) blocked(address string) bool {
	return slices.ContainsFunc(r.Blocklist, func(b nativeMDSSessionsBlock) bool { return !b.Range && b.Address == address })
}

type mdsCephFSControl struct {
	dir      string
	oracle   nativeMDSCephFSOracle
	fresh    nativeMDSFresh
	incarn   int32
	last     int64
	goGID    uint64
	receipts *[]nativeMDSCephFSReceipt
}

// request runs one closed native action and checks the unchanged owned
// target: FSID, FSCID, name, daemon GID, endpoint, nonce, incarnation, rank 0.
func (x *mdsCephFSControl) request(ctx context.Context, action, arg string) (nativeMDSCephFSReceipt, error) {
	ctx, stop := context.WithTimeout(ctx, 120*time.Second)
	defer stop()
	var result nativeMDSCephFSReceipt
	path := filepath.Join(x.dir, "mds-cephfs-result.json")
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return result, err
	}
	args := []string{x.oracle.Token, action}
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
	if result.Source == "" || result.Source != f.MDSSource || result.Token != x.oracle.Token || result.RequestID <= x.last || result.Action != action ||
		result.FSID != f.FSID || result.FSCID != f.FSCID || result.FSName != f.FSName || result.MDSGID != f.MDS.GID || result.MDSEndpoint != f.MDS.Endpoint || result.MDSNonce != f.MDS.Nonce ||
		result.MDSIncarnation != x.incarn || result.Rank != 0 || !result.IdentityChecked || !result.Complete || result.Error != "" || result.Map == nil || result.DaemonEpoch < result.Map.Epoch {
		return result, fmt.Errorf("native MDS CephFS receipt scope or unchanged daemon identity differs: %s", result.Error)
	}
	if action == "observe" {
		if result.GlobalID != x.goGID || result.Sessions == nil {
			return result, errors.New("native MDS CephFS observation scope differs")
		}
	} else if result.Native == nil || result.Native.NativeGlobalID == 0 || result.Native.NativeGlobalID == x.goGID {
		return result, errors.New("native MDS CephFS oracle output missing or bound to the Go client")
	}
	x.last = result.RequestID
	return result, nil
}

func (x *mdsCephFSControl) stat(ctx context.Context, target string) (nativeMDSCephFSStat, error) {
	r, err := x.request(ctx, "stat", target)
	if err != nil {
		return nativeMDSCephFSStat{}, err
	}
	if r.Native.Stat == nil {
		return nativeMDSCephFSStat{}, errors.New("native stat missing")
	}
	return *r.Native.Stat, nil
}

func checkNativeCephFSSession(n *nativeMDSSession, identity string, metadata map[string]string) error {
	return checkNativeCephFSSessionDeclaring(n, identity, metadata, mds.CephFSClientFeatures(), "0x00000000001cb7ff")
}

// checkNativeCephFSCharmapSession checks a session of the CHARMAP opt-in
// (Options.EnableCephFSCharmap): the CephFS bitset plus bit 22.
func checkNativeCephFSCharmapSession(n *nativeMDSSession, identity string, metadata map[string]string) error {
	return checkNativeCephFSSessionDeclaring(n, identity, metadata, mds.CephFSCharmapClientFeatures(), "0x00000000005cb7ff")
}

func checkNativeCephFSSessionDeclaring(n *nativeMDSSession, identity string, metadata map[string]string, features []byte, printed string) error {
	declared := nativeFeatureBits(features)
	if n == nil || n.State != "open" || n.AuthType != "client" || n.AuthID != strings.TrimPrefix(identity, "client.") || n.EntityType != "client" || n.Address == "" ||
		n.ClientFeatures != declared || n.ClientFeatures != printed || n.MetricFlags != "0x0" || !maps.Equal(n.Metadata, metadata) {
		return fmt.Errorf("native CephFS session differs from the declared client: %+v", n)
	}
	return nil
}

// nativeStatxNLink is what the pinned Client::fill_statx reports for an
// InodeStat: a linked directory (wire nlink 1) is presented as
// 2 + nsubdirs, any other inode with its wire nlink.
func nativeStatxNLink(s *cephmds.InodeStat) uint32 {
	if s.Mode&0o170000 == 0o040000 && s.NLink == 1 {
		return 2 + uint32(s.Subdirs)
	}
	return s.NLink
}

type mdsCephFSInode struct {
	Ino, Version, XattrVersion  uint64
	Mode, UID, GID, NLink       uint32
	Size, MaxSize               uint64
	Cap                         cephmds.ReplyCap
	CapString, CapWantedString  string
	Layout                      cephmds.FileLayout
	Files, Subdirs, RBytes      int64
	XattrBytes, OptionalBytes   int
	InlineVersion, ChangeAttr   uint64
	FragTree                    []cephmds.FragSplit `json:",omitempty"`
	QuotaMaxBytes, QuotaMaxFile int64
}

func summarizeInode(s *cephmds.InodeStat) *mdsCephFSInode {
	if s == nil {
		return nil
	}
	return &mdsCephFSInode{Ino: s.Ino, Version: s.Version, XattrVersion: s.XattrVersion, Mode: s.Mode, UID: s.UID, GID: s.GID, NLink: s.NLink, Size: s.Size, MaxSize: s.MaxSize,
		Cap: s.Cap, CapString: cephCapString(s.Cap.Caps), CapWantedString: cephCapString(s.Cap.Wanted), Layout: s.Layout, Files: s.Files, Subdirs: s.Subdirs, RBytes: s.RBytes,
		XattrBytes: len(s.Xattrs), OptionalBytes: len(s.OptionalMetadata), InlineVersion: s.InlineVersion, ChangeAttr: s.ChangeAttr, FragTree: s.FragTree,
		QuotaMaxBytes: s.QuotaMaxBytes, QuotaMaxFile: s.QuotaMaxFiles}
}

type mdsCephFSRequestEvidence struct {
	Name                      string
	Op                        uint32
	Transaction               uint64
	MDSMapEpoch               uint32
	FirstSafe, UnsafeSeen     bool
	FirstResult, SafeResult   int32
	ReplyMDSMapEpoch          uint32
	FirstMillis, SafeMillis   int64
	IsDentry, IsTarget        bool
	TraceBytes, ExtraBytes    int
	SnapBytes                 int
	SafeTraceBytes            int
	SafeExtraBytes            int
	ExtraHex                  string `json:",omitempty"`
	DentryName                string `json:",omitempty"`
	Lease                     *cephmds.LeaseStat
	Dir                       *mdsCephFSInode
	Target                    *mdsCephFSInode
	DirStat                   *cephmds.DirStat
	Realms                    []cephmds.SnapRealm
	PushBefore, PushAfter     uint64
	ReaddirFlags              uint16
	ReaddirEntries            []string `json:",omitempty"`
	Error                     string   `json:",omitempty"`
	ConnectionClosedAfterSend bool     `json:",omitempty"`
}

type mdsCephFSResumeEvidence struct {
	Case                   string
	ClosedAt, ResumedAt    time.Time
	ResumeMillis           int64
	ResumesBefore          uint64
	ResumesAfter           uint64
	MDSDialsBefore         uint32
	MDSDialsAfter          uint32
	StatesObserved         []string
	SessionErr             string `json:",omitempty"`
	ConnectionErr          string `json:",omitempty"`
	RequestCompletedMillis int64  `json:",omitempty"`
	RequestCompletedMicros int64  `json:",omitempty"`
	// HeldIncomingAtClose reports that MDS bytes sent after Submit were
	// already held in the relay (and discarded) when it was closed.
	HeldIncomingAtClose bool `json:",omitempty"`
}

// TestCephMDSCephFSIntegration accepts the opt-in CephFS metadata API against
// a live Tentacle MDS with a native LibCephFS oracle. One EnableMDS and
// EnableCephFS client uses the explicit target of mds-cephfs-target.json and
// never dials an OSD; every native receipt must name that target. The
// test-only cap agent (TestCephFSCapAgentHelpers) restates client/Client.cc for
// a client without data. A lossless resume, idle or with a request in flight,
// must keep the session Open at the same GlobalID and ip:port/nonce.
//
// The filelock leaves compare raw whole-file FLOCK SETFILELOCK and GETFILELOCK
// (Server::handle_client_file_setlock and readlock) with native nonblocking
// probes, a local Wait expiry followed by a grant on the same call, and an
// explicit interrupt whose original call returns -EINTR. The wire inode
// Version is not asserted, because Locker cap and max_size updates advance it;
// ChangeAttr is compared with the native statx version instead. Not verified:
// request-embedded releases, async requests, a resume inside a mutation's
// unsafe window, FCNTL locks, a native observation of waiting locks, interrupt
// after a grant and durable lock state.
//
//ceph:cluster key_type=aes connection_mode=crc runtime=host osd=1 osd_store=bluestore mds_fresh=1 mds_cephfs=1 run=^TestCephMDSCephFS(Push|Recovery)?Integration$
//ceph:cluster ip_family=6 osd=1 mds_fresh=1 mds_cephfs=1 run=^TestCephMDSCephFS(Push|Recovery)?Integration$
//scenario:covers CLIENT to MDS/CephFS
func TestCephMDSCephFSIntegration(t *testing.T) {
	sc := &cephfsScenario{}

	if nativeProfile().MDSCephFS != "1" {
		t.Skip("set CEPH_MSGR_TEST_MDS_CEPHFS=1 for owned native CephFS metadata acceptance")
	}
	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if dir == "" || !nativeProfile().freshLegacyMDS() || nativeProfile().MDSCommands == "1" || nativeProfile().MDSSessions == "1" {
		t.Fatal("MDS-only CephFS acceptance requires its owned legacy/no-HASHPSPOOL fixture")
	}
	var cancel context.CancelFunc
	sc.ctx, cancel = context.WithTimeout(context.Background(), 8*time.Minute)
	t.Cleanup(cancel)
	var oracle nativeMDSCephFSOracle

	var incarnation struct {
		MDS struct {
			Incarnation *int32 `json:"incarnation"`
		} `json:"mds"`
	}
	if err := readMDSFreshJSON(filepath.Join(dir, "mds-cephfs-oracle.json"), &oracle); err != nil {
		t.Fatal(err)
	}
	if err := readMDSFreshJSON(filepath.Join(dir, "mds-fresh-oracle.json"), &sc.fresh); err != nil {
		t.Fatal(err)
	}
	if err := readMDSFreshJSON(filepath.Join(dir, "mds-fresh-oracle.json"), &incarnation); err != nil || incarnation.MDS.Incarnation == nil {
		t.Fatal("owned MDS incarnation missing", err)
	}
	startupGID := sc.fresh.MDS.GID
	// The recovery acceptance in the same fixture restarts the owned rank-0
	// daemon; the fixture publishes the incarnation it adopted. Every native
	// receipt below proves that current incarnation instead of the startup one.
	current, err := readMDSCephFSTarget(dir, sc.fresh)
	if err != nil {
		t.Fatal(err)
	}
	sc.fresh.MDS.GID, sc.fresh.MDS.Endpoint, sc.fresh.MDS.Nonce, sc.fresh.MDS.State = current.MDS.GID, current.MDS.Endpoint, current.MDS.Nonce, current.MDS.State
	incarnation.MDS.Incarnation = &current.MDS.Incarnation
	sc.identity, sc.keyFile = os.Getenv("CEPH_MSGR_MDS_CEPHFS_IDENTITY"), os.Getenv("CEPH_MSGR_MDS_CEPHFS_KEY_FILE")
	sc.plan = oracle.Plan
	token, tokenErr := hex.DecodeString(oracle.Token)
	var xattrErr error
	sc.xattrValue, xattrErr = hex.DecodeString(sc.plan.XattrValueHex)
	var payloadErr error
	sc.payload, payloadErr = hex.DecodeString(sc.plan.PayloadHex)
	if !sc.fresh.matchesSources(t, oracle.Source) || tokenErr != nil || len(token) != 16 || oracle.Token != sc.fresh.Token || oracle.FSID != os.Getenv("CEPH_MSGR_FSID") || oracle.FSID != sc.fresh.FSID || oracle.FSCID != sc.fresh.FSCID ||
		oracle.FSName != sc.fresh.FSName || oracle.MDSGID != startupGID || sc.fresh.MDS.Rank != 0 || sc.fresh.MDS.State != "up:active" || sc.fresh.MDS.Nonce == 0 ||
		sc.identity != "client.mds-cephfs-"+oracle.Token || oracle.ClientIdentity != sc.identity || oracle.NativeIdentity != "client.mds-cephfs-native-"+oracle.Token ||
		oracle.ClientCaps["mds"] != "allow rw fsname="+sc.fresh.FSName || oracle.ClientCaps["osd"] != "" || oracle.NativeCaps["osd"] != "allow rw tag cephfs data="+sc.fresh.FSName ||
		sc.plan.Directory != "ceph-msgr-cephfs-"+oracle.Token || sc.plan.GoFile != "go-file" || !slices.Equal(sc.plan.NativeFiles, []string{"native-0", "native-1", "native-2"}) || sc.plan.Missing != "missing" ||
		sc.plan.XattrName != "user.ceph-msgr" || xattrErr != nil || len(sc.xattrValue) < 16 || !bytes.Contains(sc.xattrValue, []byte{0}) || payloadErr != nil || len(sc.payload) != 64 {
		t.Fatal("owned MDS CephFS oracle, plan or identities differ")
	}
	sc.target = mds.Target{FilesystemID: sc.fresh.FSCID, Rank: 0, Address: fmt.Sprintf("v2:%s/%d", sc.fresh.MDS.Endpoint, sc.fresh.MDS.Nonce)}
	sc.metadata = map[string]string{"entity_id": strings.TrimPrefix(sc.identity, "client."), "hostname": "ceph-msgr-go-" + oracle.Token[:8] + "-cephfs", "root": "/"}

	var receipts []nativeMDSCephFSReceipt

	sc.facts = map[string]any{}
	pushes := map[string]uint64{}
	sc.caseTimes = map[string]int64{}
	started := time.Now()
	sc.client, sc.dials = mdsCommandClient(t, sc.ctx, sc.identity, sc.keyFile, sc.fresh.MDS.Endpoint, true, func(o *control.Options) { o.EnableCephFS = true })
	sc.gid = sc.client.Snapshot().GlobalID
	sc.control = &mdsCephFSControl{dir: dir, oracle: oracle, fresh: sc.fresh, incarn: *incarnation.MDS.Incarnation, goGID: sc.gid, receipts: &receipts}
	t.Cleanup(func() {
		var snapshot *cephfsAgentSnapshot
		if sc.agent != nil {
			s := sc.agent.snapshot()
			snapshot = &s
		}
		data, err := json.Marshal(struct {
			Source          string                      `json:"source_commit"`
			Oracle          nativeMDSCephFSOracle       `json:"oracle"`
			Target          mds.Target                  `json:"target"`
			GlobalID        uint64                      `json:"global_id"`
			DeclaredCephFS  string                      `json:"declared_cephfs_client_features_hex"`
			DeclaredSession string                      `json:"mds_client_features_api_hex"`
			Open            *mdsSessionEvidence         `json:"open"`
			Requests        []*mdsCephFSRequestEvidence `json:"requests"`
			Agent           *cephfsAgentSnapshot        `json:"capability_agent"`
			Resumes         []mdsCephFSResumeEvidence   `json:"resumes"`
			Facts           map[string]any              `json:"facts"`
			PushSequence    map[string]uint64           `json:"push_sequence_after_leaf"`
			Native          []nativeMDSCephFSReceipt    `json:"native"`
			Dials           [2]uint32                   `json:"mds_osd_dials"`
			CaseMillis      map[string]int64            `json:"case_ms"`
			ElapsedMilli    int64                       `json:"elapsed_ms"`
		}{testcluster.ReleaseOf(t, "mds").Commit, oracle, sc.target, sc.gid, hex.EncodeToString(mdsproto.CephFSClientFeatures), hex.EncodeToString(mds.CephFSClientFeatures()), sc.openEvidence, sc.requests, snapshot, sc.resumes, sc.facts, pushes,
			receipts, [2]uint32{sc.dials.MDS.Load(), sc.dials.OSD.Load()}, sc.caseTimes, time.Since(started).Milliseconds()})
		if err == nil && len(data) > 8<<20 {
			err = errors.New("MDS CephFS evidence exceeds bound")
		}
		if err == nil {
			err = testcluster.WritePublicEvidence(filepath.Join(dir, "mds-cephfs-results.json"), data)
		}
		if err != nil {
			t.Error("preserve MDS CephFS public evidence", err)
		}
	})
	sc.parent = t
	leaf := func(name string, run func(t *testing.T)) bool {
		begin := time.Now()
		ok := t.Run(name, run)
		sc.caseTimes[name] = time.Since(begin).Milliseconds()
		if sc.session != nil {
			pushes[name] = sc.session.Status().PushSequence
		}
		if sc.agent != nil {
			if s := sc.agent.snapshot(); len(s.Errors) != 0 {
				t.Errorf("capability agent errors after %s: %v", name, s.Errors)
				return false
			}
		}
		return ok
	}

	sc.nativeInos = map[string]uint64{}

	if !leaf("open_cephfs_session", sc.openCephFSSession) {
		return
	}

	if !leaf("mkdir_matches_native_stat", sc.mkdirMatchesNativeStat) {
		return
	}

	if !leaf("create_reports_created_inode", sc.createReportsCreatedInode) {
		return
	}

	if !leaf("setxattr_matches_native_getxattr", sc.setxattrMatchesNativeGetxattr) {
		return
	}

	if !leaf("readdir_matches_native_listing", sc.readdirMatchesNativeListing) {
		return
	}

	// libcephfs statfs on a filesystem with one data pool sends MStatfs for
	// that pool and reports 4 MiB blocks (Client::statfs, CEPH_BLOCK_SHIFT
	// 22): the pool form of Client.Statfs is its native twin for the blocks.
	if !leaf("statfs_matches_libcephfs", sc.statfsMatchesLibcephfs) {
		return
	}

	if !leaf("lookup_existing_and_missing", sc.lookupExistingAndMissing) {
		return
	}

	if !leaf("filelock_nonblocking_native_conflict", sc.filelockNonblockingNativeConflict) {
		return
	}

	if !leaf("filelock_local_wait_timeout_then_same_call_grant", sc.filelockLocalWaitTimeoutThenSameCallGrant) {
		return
	}

	if !leaf("filelock_explicit_interrupt_returns_original_eintr", sc.filelockExplicitInterruptReturnsOriginalEintr) {
		return
	}

	if !leaf("revoke_acknowledged_before_native_write", sc.revokeAcknowledgedBeforeNativeWrite) {
		return
	}

	if !leaf("messenger_resume_keeps_session", sc.messengerResumeKeepsSession) {
		return
	}

	t.Run("cleanup_unlink_release_close", sc.cleanupUnlinkReleaseClose)
}

type cephfsScenario struct {
	ctx           context.Context
	fresh         nativeMDSFresh
	identity      string
	keyFile       string
	plan          nativeMDSCephFSPlan
	xattrValue    []byte
	payload       []byte
	target        mds.Target
	metadata      map[string]string
	requests      []*mdsCephFSRequestEvidence
	resumes       []mdsCephFSResumeEvidence
	agent         *cephfsCapAgent
	session       *mds.Session
	conn          *mds.Connection
	openEvidence  *mdsSessionEvidence
	facts         map[string]any
	caseTimes     map[string]int64
	client        *control.Client
	dials         *mdsCommandDials
	gid           uint64
	control       *mdsCephFSControl
	parent        *testing.T
	epoch         uint32
	nativeAddress string
	dirIno        uint64
	fileIno       uint64
	nativeInos    map[string]uint64
}

// submit sends one request and applies its first reply to the agent, as
// the native client inserts only the first reply's trace.
func (sc *cephfsScenario) submit(t *testing.T, name string, request mds.Request, afterSubmit func()) (mds.Reply, mds.Reply, cephmds.Trace, *cephmds.Readdir, *mdsCephFSRequestEvidence) {
	t.Helper()
	request.MDSMapEpoch = sc.epoch
	e := &mdsCephFSRequestEvidence{Name: name, Op: request.Op, MDSMapEpoch: sc.epoch, PushBefore: sc.session.Status().PushSequence}
	sc.requests = append(sc.requests, e)
	begin := time.Now()
	call, err := sc.session.Submit(sc.ctx, request)
	if err != nil {
		e.Error = err.Error()
		t.Fatal("submit", name, err)
	}
	e.Transaction = call.Transaction()
	if afterSubmit != nil {
		afterSubmit()
		e.ConnectionClosedAfterSend = true
	}
	waitCtx, stop := context.WithTimeout(sc.ctx, 60*time.Second)
	defer stop()
	first, err := call.Wait(waitCtx)
	if err != nil {
		e.Error = err.Error()
		t.Fatal("first reply", name, err)
	}
	e.FirstMillis, e.FirstSafe, e.FirstResult, e.ReplyMDSMapEpoch = time.Since(begin).Milliseconds(), first.Safe, first.Result, first.MDSMapEpoch
	e.IsDentry, e.IsTarget, e.TraceBytes, e.ExtraBytes, e.SnapBytes = first.IsDentry, first.IsTarget, len(first.Trace), len(first.Extra), len(first.SnapTrace)
	if len(first.Extra) <= 64 {
		e.ExtraHex = hex.EncodeToString(first.Extra)
	}
	out := cephfsResponse{call: call, first: first}
	if err := out.apply(cephfsConsumer{agent: sc.agent}, name, e.Op); err != nil {
		e.Error = err.Error()
		t.Fatal(name, err)
	}
	trace := out.trace
	listing := out.listing
	e.Dir, e.Target, e.DentryName, e.Lease, e.DirStat = summarizeInode(trace.DirInode), summarizeInode(trace.Target), trace.DentryName, trace.Lease, trace.Dir
	if listing != nil {
		e.ReaddirFlags = listing.Flags
		for _, entry := range listing.Entries {
			e.ReaddirEntries = append(e.ReaddirEntries, entry.Name)
		}
	}
	e.Realms = out.snaps
	errSafe := out.complete(waitCtx, nil, e.Op)
	safe := out.safe
	if errSafe != nil {
		e.Error = errSafe.Error()
		t.Fatal(e.Name, errSafe)
	}
	if !first.Safe {
		e.UnsafeSeen = true
		e.SafeTraceBytes, e.SafeExtraBytes = len(safe.Trace), len(safe.Extra)
	}
	e.SafeMillis, e.SafeResult, e.PushAfter = time.Since(begin).Milliseconds(), safe.Result, sc.session.Status().PushSequence
	return first, safe, trace, listing, e
}

func (sc *cephfsScenario) observe(t *testing.T) (nativeMDSCephFSReceipt, *nativeMDSSession) {
	t.Helper()
	r, err := sc.control.request(sc.ctx, "observe", strconv.FormatUint(sc.gid, 10))
	if err != nil {
		t.Fatal("native observation", err)
	}
	sc.epoch = r.Map.Epoch
	return r, r.session(sc.gid)
}

func (sc *cephfsScenario) openCephFSSession(t *testing.T) {
	var err error
	sc.conn, err = mds.Open(sc.ctx, sc.client, sc.target)
	if err != nil {
		t.Fatal("open explicit MDS target", err)
	}
	sc.session, err = sc.conn.OpenSession(sc.ctx, mds.SessionOptions{Metadata: sc.metadata, RenewInterval: 2 * time.Second, MaxEvents: 1024})
	if err != nil {
		t.Fatal("open CephFS session", err)
	}
	sc.parent.Cleanup(func() {
		closing, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		_ = sc.session.Close(closing)
	})
	sc.agent = startCephFSCapAgent(sc.ctx, sc.session)
	status := sc.session.Status()
	e := describeMDSSession("cephfs", sc.identity, sc.session)
	e.Metadata = sc.metadata
	sc.openEvidence = &e
	if status.State != mds.SessionOpen || status.GlobalID != sc.gid || status.Target != sc.target || status.Err != nil || status.ReadOnly || status.PushSequence != 0 ||
		!bytes.Equal(status.Open.SupportedFeatures, sc.fresh.supportedFeatures()) || !isFilesystemGrant(testcluster.ReleaseOf(t, "mds").Version, status.Open.CapAuths, sc.fresh.FSName, true) {
		t.Fatalf("Go CephFS session OPEN state differs from the read-write fsname grant: %+v", e)
	}
	for _, bit := range []uint{9, 18, 19, 20} {
		if !mds.FeatureBitsetHas(status.Open.SupportedFeatures, bit) {
			t.Fatal("MDS OPEN lacks a CephFS request feature", bit)
		}
	}
	sc.facts["mds_client_features_api"] = nativeFeatureBits(mds.CephFSClientFeatures())
	r, n := sc.observe(t)
	if err := checkNativeCephFSSession(n, sc.identity, sc.metadata); err != nil {
		t.Fatal(err)
	}
	if n.Caps != 0 || n.Leases != 0 || r.blocked(n.Address) {
		t.Fatal("fresh CephFS session already holds caps or leases, or is fenced", n.Caps, n.Leases)
	}
	sc.nativeAddress = n.Address
	sc.facts["native_session_address"] = n.Address
}

func (sc *cephfsScenario) mkdirMatchesNativeStat(t *testing.T) {
	first, safe, trace, _, e := sc.submit(t, "mkdir", mds.Request{Op: cephmds.OpMkdir, Flags: cephmds.RequestFlagWantDentry, Args: cephfsMkdirArgs(0o40755),
		Path: cephmds.FilePath{Ino: 1, Path: sc.plan.Directory}}, nil)
	if first.Result != 0 || safe.Result != 0 || !first.IsDentry || !first.IsTarget || trace.DirInode == nil || trace.DirInode.Ino != 1 || trace.DentryName != sc.plan.Directory || trace.Target == nil {
		t.Fatalf("mkdir reply differs: %+v", e)
	}
	sc.dirIno = trace.Target.Ino
	sc.facts["mkdir_unsafe_reply_first"] = e.UnsafeSeen
	sc.facts["mkdir_wire_nlink"], sc.facts["mkdir_wire_subdirs"] = trace.Target.NLink, trace.Target.Subdirs
	if len(e.Realms) == 0 || e.Realms[0].Ino != 1 {
		t.Fatal("mkdir snap trace does not start with the root realm", e.Realms)
	}
	native, err := sc.control.stat(sc.ctx, "dir")
	if err != nil {
		t.Fatal(err)
	}
	st := trace.Target
	if !native.Exists || native.Ino != st.Ino || native.Mode != st.Mode || st.Mode != 0o40755 || native.UID != st.UID || native.GID != st.GID || st.UID != 0 || st.GID != 0 || st.NLink != 1 || native.NLink != nativeStatxNLink(st) {
		t.Fatalf("native stat of the Go directory differs: native=%+v go=%+v", native, summarizeInode(st))
	}
}

func (sc *cephfsScenario) createReportsCreatedInode(t *testing.T) {
	first, safe, trace, _, e := sc.submit(t, "create", mds.Request{Op: cephmds.OpCreate, Flags: cephmds.RequestFlagWantDentry,
		Args: cephfsOpenArgs(cephOpenCreate|cephOpenExclusive|cephOpenReadWrite, 0o644, 0), Path: cephmds.FilePath{Ino: sc.dirIno, Path: sc.plan.GoFile}}, nil)
	if first.Result != 0 || safe.Result != 0 || !first.IsTarget || trace.Target == nil || trace.DirInode == nil || trace.DirInode.Ino != sc.dirIno || trace.DentryName != sc.plan.GoFile {
		t.Fatalf("create reply differs: %+v", e)
	}
	st := trace.Target
	sc.fileIno = st.Ino
	// DELEG_INO with the default mds_allow_async_dirops: the extra blob of
	// the first reply is openc_response_t, naming the created inode. Its
	// delegated ranges are recorded, not required; the grant and the bare
	// 8-byte form are covered by the completion acceptance.
	if !cephfsCreated(first.Extra, st.Ino) {
		t.Fatalf("created-inode extra differs: %x target %d", first.Extra, st.Ino)
	}
	created, _ := first.DecodeCreateExtra()
	sc.facts["create_unsafe_reply_first"], sc.facts["create_extra_hex"], sc.facts["create_extra_delegated"] = e.UnsafeSeen, hex.EncodeToString(first.Extra), created.Delegated
	if st.Mode != 0o100644 || st.UID != 0 || st.GID != 0 || st.NLink != 1 || st.Size != 0 {
		t.Fatalf("created inode attributes differ: %+v", summarizeInode(st))
	}
	sc.facts["create_reply_caps"] = cephCapString(st.Cap.Caps)
	// The created file is open read-write; close it as an application
	// would. check_caps then drops what a closed file does not retain.
	sc.agent.open(sc.fileIno, cephFileModeRDWR)
	update, sent, err := sc.agent.close(sc.fileIno, cephFileModeRDWR)
	if err != nil {
		t.Fatal("close created file", err)
	}
	sc.facts["create_close_update_sent"], sc.facts["create_close_update_caps"], sc.facts["create_close_update_wanted"] = sent, cephCapString(update.Caps), cephCapString(update.Wanted)
	native, err := sc.control.stat(sc.ctx, "go-file")
	if err != nil {
		t.Fatal(err)
	}
	if !native.Exists || native.Ino != st.Ino || native.Mode != st.Mode || native.UID != st.UID || native.GID != st.GID || native.NLink != nativeStatxNLink(st) || native.Size != st.Size {
		t.Fatalf("native stat of the Go file differs: native=%+v go=%+v", native, summarizeInode(st))
	}
}

func (sc *cephfsScenario) setxattrMatchesNativeGetxattr(t *testing.T) {
	_, safe, _, _, e := sc.submit(t, "setxattr", mds.Request{Op: cephmds.OpSetxattr, Args: cephfsSetxattrArgs(0, 0), Path: cephmds.FilePath{Ino: sc.fileIno},
		Path2: cephmds.FilePath{Path: sc.plan.XattrName}, Data: sc.xattrValue}, nil)
	if safe.Result != 0 || e.FirstResult != 0 {
		t.Fatalf("setxattr reply differs: %+v", e)
	}
	sc.facts["setxattr_unsafe_reply_first"] = e.UnsafeSeen
	native, err := sc.control.request(sc.ctx, "getxattr", "go-file")
	if err != nil {
		t.Fatal(err)
	}
	if native.Native.ValueHex != sc.plan.XattrValueHex {
		t.Fatalf("native getxattr differs: %s", native.Native.ValueHex)
	}
	first, _, trace, _, e := sc.submit(t, "getattr-xattrs", mds.Request{Op: cephmds.OpGetattr, Args: cephfsGetattrArgs(cephStatAll), Path: cephmds.FilePath{Ino: sc.fileIno}}, nil)
	if first.Result != 0 || !first.Safe || trace.Target == nil || trace.Target.Ino != sc.fileIno {
		t.Fatalf("getattr reply differs: %+v", e)
	}
	xattrs, err := mds.DecodeXattrs(trace.Target.Xattrs)
	if err != nil || !bytes.Equal(xattrs[sc.plan.XattrName], sc.xattrValue) || trace.Target.XattrVersion == 0 {
		t.Fatalf("getattr xattrs differ: %v %x version %d", err, xattrs[sc.plan.XattrName], trace.Target.XattrVersion)
	}
	names := slices.Sorted(maps.Keys(xattrs))
	sc.facts["getattr_xattr_names"], sc.facts["getattr_xattr_version"] = names, trace.Target.XattrVersion
}

func (sc *cephfsScenario) readdirMatchesNativeListing(t *testing.T) {
	created, err := sc.control.request(sc.ctx, "create-native", "")
	if err != nil {
		t.Fatal(err)
	}
	if created.Mutation == nil || created.Mutation.State != "applied" || len(created.Native.Created) != 3 {
		t.Fatal("native creation was not applied", created.Mutation)
	}
	for _, entry := range created.Native.Created {
		sc.nativeInos[entry.Name] = entry.Stat.Ino
	}
	first, _, trace, listing, e := sc.submit(t, "readdir", mds.Request{Op: cephmds.OpReaddir, Args: cephfsReaddirArgs(0, 1024, 0, cephReaddirReplyBitflags, 0),
		Path: cephmds.FilePath{Ino: sc.dirIno}}, nil)
	if first.Result != 0 || !first.Safe || listing == nil || trace.Target == nil || trace.Target.Ino != sc.dirIno {
		t.Fatalf("readdir reply differs: %+v", e)
	}
	sc.facts["readdir_flags"], sc.facts["readdir_dirstat"] = listing.Flags, listing.Dir
	if listing.Flags&cephmds.ReaddirFragEnd == 0 {
		t.Fatal("readdir did not end the only fragment", listing.Flags)
	}
	native, err := sc.control.request(sc.ctx, "list", "dir")
	if err != nil {
		t.Fatal(err)
	}
	goEntries := map[string]cephmds.InodeStat{}
	for _, entry := range listing.Entries {
		goEntries[entry.Name] = entry.Inode
	}
	want := map[string]uint64{sc.plan.GoFile: sc.fileIno}
	maps.Copy(want, sc.nativeInos)
	if len(goEntries) != 4 || len(native.Native.Entries) != 4 {
		t.Fatalf("listing sizes differ: go=%d native=%d", len(goEntries), len(native.Native.Entries))
	}
	for _, entry := range native.Native.Entries {
		st, ok := goEntries[entry.Name]
		if !ok || want[entry.Name] == 0 || st.Ino != want[entry.Name] || entry.DIno != st.Ino || entry.Stat.Ino != st.Ino || entry.Stat.Mode != st.Mode || entry.Stat.UID != st.UID || entry.Stat.GID != st.GID || entry.Stat.NLink != nativeStatxNLink(&st) {
			t.Fatalf("readdir entry differs from native listing: %s go=%+v native=%+v", entry.Name, summarizeInode(&st), entry)
		}
	}
}

func (sc *cephfsScenario) statfsMatchesLibcephfs(t *testing.T) {
	pool := sc.control.oracle.DataPool
	deadline := time.Now().Add(60 * time.Second)
	for {
		got, err := sc.client.Statfs(sc.ctx, &pool)
		if err != nil {
			t.Fatal(err)
		}
		native, err := sc.control.request(sc.ctx, "statfs", "dir")
		if err != nil {
			t.Fatal(err)
		}
		n := native.Native.Statfs
		if n == nil || n.BlockSize != 1<<22 {
			t.Fatal("native statfs missing or unexpected block size", n)
		}
		// f_files comes from the root's recursive MDS stats (rfiles +
		// rsubdirs), not from MStatfs, so only the block figures compare.
		if got.KB>>12 == n.Blocks && got.KBAvail>>12 == n.Free && got.KBAvail>>12 == n.Available {
			sc.facts["statfs"] = map[string]uint64{"kb": got.KB, "kb_avail": got.KBAvail, "objects": got.Objects, "native_blocks": n.Blocks}
			break
		}
		if !pollAgain(deadline, 2*time.Second) {
			t.Fatalf("Go pool statfs %+v never matched libcephfs %+v", got, *n)
		}
	}
}

func (sc *cephfsScenario) lookupExistingAndMissing(t *testing.T) {
	first, _, trace, _, e := sc.submit(t, "lookup", mds.Request{Op: cephmds.OpLookup, Flags: cephmds.RequestFlagWantDentry, Args: cephfsGetattrArgs(cephStatAll),
		Path: cephmds.FilePath{Ino: sc.dirIno, Path: "native-0"}}, nil)
	if first.Result != 0 || !first.Safe || trace.Target == nil || trace.Target.Ino != sc.nativeInos["native-0"] || trace.DentryName != "native-0" {
		t.Fatalf("lookup reply differs: %+v", e)
	}
	native, err := sc.control.stat(sc.ctx, "native-0")
	if err != nil {
		t.Fatal(err)
	}
	if !native.Exists || native.Ino != trace.Target.Ino || native.Mode != trace.Target.Mode || native.UID != trace.Target.UID || native.GID != trace.Target.GID || native.NLink != nativeStatxNLink(trace.Target) {
		t.Fatalf("lookup target differs from native stat: %+v %+v", native, summarizeInode(trace.Target))
	}
	missing, _, trace, _, e := sc.submit(t, "lookup-missing", mds.Request{Op: cephmds.OpLookup, Flags: cephmds.RequestFlagWantDentry, Args: cephfsGetattrArgs(cephStatAll),
		Path: cephmds.FilePath{Ino: sc.dirIno, Path: sc.plan.Missing}}, nil)
	if missing.Result != -2 || !missing.Safe || missing.IsTarget || trace.Target != nil {
		t.Fatalf("missing lookup differs: %+v", e)
	}
	sc.facts["lookup_missing_dentry_trace"] = missing.IsDentry
	absent, err := sc.control.stat(sc.ctx, "missing")
	if err != nil {
		t.Fatal(err)
	}
	if absent.Exists || absent.Errno != 2 {
		t.Fatal("native stat of the missing name differs", absent)
	}
}

func (sc *cephfsScenario) filelockNonblockingNativeConflict(t *testing.T) {
	// Only test-owned whole-file flock state is used. No blocking lock,
	// FCNTL policy or restart recovery is exercised by this leaf.
	sc.agent.open(sc.fileIno, cephFileModeRDWR)
	opened := true
	attempted := false
	var unlockCall *mds.RequestCall
	var unlockErr error
	unlockSelected := false
	unlock := func(wait context.Context) error {
		if !attempted {
			return nil
		}
		if !unlockSelected {
			unlockSelected = true
			unlockCall, unlockErr = sc.session.Submit(wait, mds.Request{Op: cephmds.OpSetFileLock, MDSMapEpoch: sc.epoch,
				Path: cephmds.FilePath{Ino: sc.fileIno}, Args: cephfsFlockArgs(cephFlockUnlock, cephFlockGoOwner)})
		}
		if unlockCall == nil {
			return unlockErr
		}
		reply, err := unlockCall.WaitSafe(wait)
		if err != nil {
			return err
		}
		if reply.Result != 0 {
			return fmt.Errorf("flock unlock returned %d", reply.Result)
		}
		if prior, ok := sc.facts["flock_unlock_replies"].([]mds.Reply); ok {
			sc.facts["flock_unlock_replies"] = append(prior, reply)
		} else {
			sc.facts["flock_unlock_replies"] = []mds.Reply{reply}
		}
		attempted = false
		return nil
	}
	t.Cleanup(func() {
		clean, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		// A lost acquire gets a new explicit unlock, never an acquire
		// replay. A previously selected unlock is only waited on again.
		if err := unlock(clean); err != nil {
			t.Error("cleanup owned flock", err)
		}
		if opened {
			if _, _, err := sc.agent.close(sc.fileIno, cephFileModeRDWR); err != nil {
				t.Error("cleanup flock open reference", err)
			}
		}
	})
	_, _, trace, _, _ := sc.submit(t, "flock-open", mds.Request{Op: cephmds.OpOpen,
		Args: cephfsOpenArgs(cephOpenReadWrite, 0, 0), Path: cephmds.FilePath{Ino: sc.fileIno}}, nil)
	if trace.Target == nil || trace.Target.Ino != sc.fileIno {
		t.Fatal("flock open did not return the owned inode")
	}
	baseline := *trace.Target
	sc.facts["flock_mds_inode_before"] = baseline
	var nativeBaseline *nativeMDSCephFSFlockState
	var nativeProbes []struct {
		Action   string
		GlobalID uint64
		Probe    nativeMDSCephFSFlockProbe
	}
	probe := func(action string, wantErrno int) {
		t.Helper()
		r, err := sc.control.request(sc.ctx, action, "go-file")
		if err != nil {
			t.Fatal("native flock probe", err)
		}
		p := r.Native.Flock
		if p != nil {
			nativeProbes = append(nativeProbes, struct {
				Action   string
				GlobalID uint64
				Probe    nativeMDSCephFSFlockProbe
			}{action, r.Native.NativeGlobalID, *p})
			sc.facts["flock_native_probes"] = nativeProbes
		}
		if p == nil || r.Mutation == nil || r.Mutation.State != "applied" || p.Owner != cephFlockNativeOwner || p.Errno != wantErrno ||
			p.Acquired != (wantErrno == 0) || p.Unlocked != p.Acquired || p.ElapsedNS <= 0 || p.Before != p.After || p.Before.Ino != sc.fileIno || p.Before.Size != 0 || p.Before.DataHex != "" {
			t.Fatal("native flock result or owned file state differs", r.Native, r.Mutation)
		}
		if nativeBaseline == nil {
			copy := p.Before
			nativeBaseline = &copy
		} else if *nativeBaseline != p.Before {
			t.Fatal("flock probes changed native bytes, size, version or second-resolution mtime", *nativeBaseline, p.Before)
		}
	}
	acquire := func(name string, kind byte) {
		t.Helper()
		attempted, unlockSelected, unlockCall, unlockErr = true, false, nil, nil
		first, safe, _, _, _ := sc.submit(t, name, mds.Request{Op: cephmds.OpSetFileLock,
			Path: cephmds.FilePath{Ino: sc.fileIno}, Args: cephfsFlockArgs(kind, cephFlockGoOwner)}, nil)
		if first.Result != 0 || safe.Result != 0 {
			t.Fatal("Go nonblocking flock acquire failed", first.Result, safe.Result)
		}
	}
	acquire("flock-exclusive", cephFlockExclusive)
	probe("flock-ex-nb", 11)
	probe("flock-sh-nb", 11)
	first, _, _, _, _ := sc.submit(t, "flock-get-conflict", mds.Request{Op: cephmds.OpGetFileLock,
		Path: cephmds.FilePath{Ino: sc.fileIno}, Args: cephfsFlockArgs(cephFlockExclusive, cephFlockGoOwner+1)}, nil)
	lock, err := cephfsDecodeFilelock(first.Extra)
	if first.Result != 0 || err != nil || lock != (cephfsFilelock{Client: sc.gid, Owner: cephFlockGoOwner, Type: cephFlockExclusive}) {
		t.Fatal("GETFILELOCK raw conflict does not identify the owned Go lock", lock, err)
	}
	sc.facts["flock_conflict"] = lock
	if err := unlock(sc.ctx); err != nil {
		t.Fatal(err)
	}
	acquire("flock-shared", cephFlockShared)
	probe("flock-sh-nb", 0)
	probe("flock-ex-nb", 11)
	if err := unlock(sc.ctx); err != nil {
		t.Fatal(err)
	}
	probe("flock-ex-nb", 0)
	_, _, after, _, _ := sc.submit(t, "flock-getattr-after", mds.Request{Op: cephmds.OpGetattr,
		Args: cephfsGetattrArgs(cephStatAll), Path: cephmds.FilePath{Ino: sc.fileIno}}, nil)
	// Save complete timestamps and counters before checking them, including
	// on failure. A summary omits the nanosecond-resolution MTime.
	sc.facts["flock_mds_inode_after"] = after.Target
	sc.facts["flock_native_unchanged"] = nativeBaseline
	// CInode::encode_inodestat sends 2*inode_version+is_projected; cap
	// max-size journal updates may advance it without a content change.
	// Native Client::fill_statx instead returns change_attr as stx_version.
	if after.Target == nil || after.Target.Ino != baseline.Ino || after.Target.Size != baseline.Size ||
		after.Target.ChangeAttr != baseline.ChangeAttr || after.Target.MTime != baseline.MTime ||
		nativeBaseline == nil || baseline.ChangeAttr != nativeBaseline.Version {
		t.Fatal("flock changed the inode size, change_attr or precise mtime", baseline, after.Target, nativeBaseline)
	}
	if _, _, err := sc.agent.close(sc.fileIno, cephFileModeRDWR); err != nil {
		t.Fatal("close flock handle", err)
	}
	opened = false
}

func (sc *cephfsScenario) filelockLocalWaitTimeoutThenSameCallGrant(t *testing.T) {
	sc.runFlockWaiter(t, false)
}

func (sc *cephfsScenario) filelockExplicitInterruptReturnsOriginalEintr(t *testing.T) {
	sc.runFlockWaiter(t, true)
}

func (sc *cephfsScenario) revokeAcknowledgedBeforeNativeWrite(t *testing.T) {
	const holdFor = 2 * time.Second
	pushBefore := sc.session.Status().PushSequence
	sc.agent.open(sc.fileIno, cephFileModeRD)
	first, _, trace, _, e := sc.submit(t, "open-read", mds.Request{Op: cephmds.OpOpen, Args: cephfsOpenArgs(cephOpenReadOnly, 0, 0), Path: cephmds.FilePath{Ino: sc.fileIno}}, nil)
	if first.Result != 0 || !first.Safe || trace.Target == nil || trace.Target.Ino != sc.fileIno {
		t.Fatalf("open reply differs: %+v", e)
	}
	opened, _ := sc.agent.cap(sc.fileIno)
	sc.facts["open_reply_cap"] = map[string]any{"caps": cephCapString(trace.Target.Cap.Caps), "wanted": cephCapString(trace.Target.Cap.Wanted), "cap_id": trace.Target.Cap.CapID,
		"seq": trace.Target.Cap.Seq, "mseq": trace.Target.Cap.MSeq, "realm": trace.Target.Cap.Realm, "flags": trace.Target.Cap.Flags, "agent_issued": cephCapString(opened.Issued)}
	if opened.Issued&cephCapFileRD == 0 {
		t.Fatal("open for read was not issued Fr", cephCapString(opened.Issued))
	}
	sc.agent.holdRevoke(sc.fileIno, holdFor)
	writer, err := sc.control.request(sc.ctx, "write", "go-file")
	if err != nil {
		t.Fatal("native writer", err)
	}
	hold := sc.agent.hold(sc.fileIno)
	sc.facts["revoke"] = map[string]any{"received": hold.Received, "acked": hold.Acked, "held_ms": hold.Acked.Sub(hold.Received).Milliseconds(), "seq": hold.RevokeSeq,
		"before": cephCapString(hold.Before), "revoke_caps": cephCapString(hold.Revoke), "ack_caps": cephCapString(hold.AckCaps), "ack_wanted": cephCapString(hold.AckWanted), "sent": hold.Sent, "error": hold.Error}
	sc.facts["writer_timings_ns"] = writer.Native.TimingsNS
	if hold.Received.IsZero() {
		t.Fatal("the MDS sent no revoke for the Go file while the native writer ran")
	}
	if !hold.Sent || hold.Error != "" || hold.Acked.Sub(hold.Received) < holdFor || hold.Before&^hold.Revoke == 0 {
		t.Fatalf("held revoke was not acknowledged with the remaining caps: %+v", hold)
	}
	if writer.Mutation == nil || writer.Mutation.State != "applied" || writer.Native.Written != len(sc.payload) || writer.Native.Stat == nil || writer.Native.Stat.Size != uint64(len(sc.payload)) {
		t.Fatal("native write did not complete", writer.Mutation, writer.Native.Written)
	}
	// The writer started before the revoke reached Go and could finish its
	// write only after the acknowledgement, so its own monotonic clock
	// must cover at least the hold.
	if blocked := time.Duration(writer.Native.TimingsNS["written"]); blocked < holdFor-50*time.Millisecond {
		t.Fatalf("native write completed %v after start, before the %v held acknowledgement", blocked, holdFor)
	}
	read, err := sc.control.request(sc.ctx, "read", "go-file")
	if err != nil {
		t.Fatal(err)
	}
	if read.Native.DataHex != sc.plan.PayloadHex || read.Native.Stat.Size != uint64(len(sc.payload)) {
		t.Fatal("independent native read differs", read.Native.DataHex)
	}
	update, sent, err := sc.agent.close(sc.fileIno, cephFileModeRD)
	if err != nil {
		t.Fatal("close read handle", err)
	}
	sc.facts["read_close_update_sent"], sc.facts["read_close_update_caps"] = sent, cephCapString(update.Caps)
	sc.facts["revoke_push_sequence"] = []uint64{pushBefore, sc.session.Status().PushSequence}
	if sc.session.Status().PushSequence <= pushBefore {
		t.Fatal("the revoke was not counted in the push sequence")
	}
	_, n := sc.observe(t)
	if err := checkNativeCephFSSession(n, sc.identity, sc.metadata); err != nil {
		t.Fatal(err)
	}
	sc.facts["num_caps_after_revoke"] = n.Caps
}

func (sc *cephfsScenario) messengerResumeKeepsSession(t *testing.T) {
	// awaitResume samples the session state from the transport close until
	// the resume counter advances; the session must never leave Open.
	awaitResume := func(t *testing.T, e mdsCephFSResumeEvidence) mdsCephFSResumeEvidence {
		t.Helper()
		deadline := time.Now().Add(30 * time.Second)
		for {
			status := sc.session.Status()
			if state := strconv.Itoa(int(status.State)); len(e.StatesObserved) == 0 || e.StatesObserved[len(e.StatesObserved)-1] != state {
				e.StatesObserved = append(e.StatesObserved, state)
			}
			if sc.conn.Resumes() > e.ResumesBefore {
				e.ResumedAt = time.Now()
				break
			}
			if status.State != mds.SessionOpen || !pollAgain(deadline, 2*time.Millisecond) {
				break
			}
		}
		e.ResumesAfter, e.MDSDialsAfter = sc.conn.Resumes(), sc.dials.MDS.Load()
		if !e.ResumedAt.IsZero() {
			e.ResumeMillis = e.ResumedAt.Sub(e.ClosedAt).Milliseconds()
		}
		if err := sc.session.Err(); err != nil {
			e.SessionErr = err.Error()
		}
		select {
		case <-sc.conn.Done():
			e.ConnectionErr = "MDS connection ended"
		default:
		}
		sc.resumes = append(sc.resumes, e)
		if e.ResumedAt.IsZero() || e.ResumesAfter != e.ResumesBefore+1 || e.MDSDialsAfter != e.MDSDialsBefore+1 || sc.session.Status().State != mds.SessionOpen || e.ConnectionErr != "" {
			t.Fatalf("Messenger session did not resume: %+v", e)
		}
		return e
	}
	idle := mdsCephFSResumeEvidence{Case: "idle", ResumesBefore: sc.conn.Resumes(), MDSDialsBefore: sc.dials.MDS.Load()}
	relay := sc.dials.latest(t)
	idle.ClosedAt = time.Now()
	_ = relay.Close()
	awaitResume(t, idle)
	first, _, trace, _, e := sc.submit(t, "lookup-after-resume", mds.Request{Op: cephmds.OpLookup, Flags: cephmds.RequestFlagWantDentry, Args: cephfsGetattrArgs(cephStatAll),
		Path: cephmds.FilePath{Ino: sc.dirIno, Path: "native-1"}}, nil)
	if first.Result != 0 || !first.Safe || trace.Target == nil || trace.Target.Ino != sc.nativeInos["native-1"] {
		t.Fatalf("lookup after resume differs: %+v", e)
	}
	// Close the transport right after Submit queued the request. The relay
	// holds every MDS byte that arrives after Submit, so no reply can be
	// delivered on the old connection: the request or its reply must be
	// carried across the resume.
	inflight := mdsCephFSResumeEvidence{Case: "in-flight request", ResumesBefore: sc.conn.Resumes(), MDSDialsBefore: sc.dials.MDS.Load()}
	relay = sc.dials.latest(t)
	relay.ArmReadPause()
	first, _, trace, _, e = sc.submit(t, "getattr-across-resume", mds.Request{Op: cephmds.OpGetattr, Args: cephfsGetattrArgs(cephStatAll), Path: cephmds.FilePath{Ino: sc.dirIno}}, func() {
		inflight.ClosedAt = time.Now()
		select {
		case <-relay.ReadBlocked:
			inflight.HeldIncomingAtClose = true
		default:
		}
		_ = relay.Close()
	})
	inflight.RequestCompletedMillis = time.Since(inflight.ClosedAt).Milliseconds()
	inflight.RequestCompletedMicros = time.Since(inflight.ClosedAt).Microseconds()
	if first.Result != 0 || !first.Safe || trace.Target == nil || trace.Target.Ino != sc.dirIno {
		t.Fatalf("getattr across resume differs: %+v", e)
	}
	awaitResume(t, inflight)
	r, n := sc.observe(t)
	if err := checkNativeCephFSSession(n, sc.identity, sc.metadata); err != nil {
		t.Fatal("Go session is not natively open after resume", err)
	}
	sc.facts["native_session_address_after_resume"] = n.Address
	if n.Address != sc.nativeAddress || r.blocked(n.Address) {
		t.Fatalf("resumed session address changed or was fenced: %s -> %s", sc.nativeAddress, n.Address)
	}
	if sc.conn.Resumes() != 2 || sc.dials.OSD.Load() != 0 {
		t.Fatal("unexpected resume or OSD dial count", sc.conn.Resumes(), sc.dials.OSD.Load())
	}
}

func (sc *cephfsScenario) cleanupUnlinkReleaseClose(t *testing.T) {
	begin := time.Now()
	defer func() { sc.caseTimes["cleanup_unlink_release_close"] = time.Since(begin).Milliseconds() }()
	for _, name := range append([]string{sc.plan.GoFile}, sc.plan.NativeFiles...) {
		_, safe, _, _, e := sc.submit(t, "unlink "+name, mds.Request{Op: cephmds.OpUnlink, Path: cephmds.FilePath{Ino: sc.dirIno, Path: name}}, nil)
		if safe.Result != 0 || e.FirstResult != 0 {
			t.Fatalf("unlink differs: %+v", e)
		}
	}
	_, safe, _, _, e := sc.submit(t, "rmdir", mds.Request{Op: cephmds.OpRmdir, Path: cephmds.FilePath{Ino: 1, Path: sc.plan.Directory}}, nil)
	if safe.Result != 0 || e.FirstResult != 0 {
		t.Fatalf("rmdir differs: %+v", e)
	}
	for _, name := range append([]string{"dir", sc.plan.GoFile}, sc.plan.NativeFiles...) {
		st, err := sc.control.stat(sc.ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		if st.Exists || st.Errno != 2 {
			t.Fatal("native stat still finds a removed entry", name, st)
		}
	}
	_, n := sc.observe(t)
	if err := checkNativeCephFSSession(n, sc.identity, sc.metadata); err != nil {
		t.Fatal(err)
	}
	before := n.Caps
	items, barrier := sc.agent.releaseAll()
	releaseCtx, stop := context.WithTimeout(sc.ctx, 10*time.Second)
	err := sc.session.ReleaseCaps(releaseCtx, items, barrier)
	stop()
	if err != nil {
		t.Fatal("release caps", err)
	}
	samples := []int64{before}
	for range 8 {
		_, n = sc.observe(t)
		if n == nil {
			t.Fatal("Go session vanished before close")
		}
		samples = append(samples, n.Caps)
		if n.Caps == 0 {
			break
		}
	}
	sc.facts["release_items"], sc.facts["release_barrier"], sc.facts["num_caps_before_after_release"] = items, barrier, samples
	if samples[len(samples)-1] >= before || len(items) == 0 {
		t.Fatal("native num_caps did not drop after the release", samples, len(items))
	}
	closing, stopClose := context.WithTimeout(sc.ctx, 15*time.Second)
	closeErr := sc.session.Close(closing)
	stopClose()
	if closeErr != nil || sc.session.Status().State != mds.SessionClosed || !errors.Is(sc.session.Err(), mds.ErrSessionClosed) {
		t.Fatal("Close was not confirmed by the MDS", closeErr, sc.session.Err())
	}
	select {
	case <-sc.agent.done:
	case <-time.After(10 * time.Second):
		t.Fatal("capability agent did not observe the session end")
	}
	r, err := sc.control.request(sc.ctx, "observe", strconv.FormatUint(sc.gid, 10))
	if err != nil {
		t.Fatal(err)
	}
	if r.session(sc.gid) != nil {
		t.Fatal("closed session remains in the native session map")
	}
	snapshot := sc.agent.snapshot()
	if len(snapshot.Errors) != 0 || snapshot.Pending != 0 || !strings.Contains(snapshot.EndError, mds.ErrSessionClosed.Error()) {
		t.Fatal("capability agent ended with errors or unapplied pushes", snapshot.Errors, snapshot.Pending, snapshot.EndError)
	}
	if sc.dials.OSD.Load() != 0 || sc.dials.MDS.Load() != uint32(1+sc.conn.Resumes()) {
		t.Fatal("client dialed an OSD or redialed the MDS outside resumes", sc.dials.MDS.Load(), sc.dials.OSD.Load(), sc.conn.Resumes())
	}
	var kinds []string
	for _, r := range snapshot.Records {
		kinds = append(kinds, r.Kind)
	}
	sort.Strings(kinds)
	sc.facts["agent_record_kinds"] = slices.Compact(kinds)
}

func writeConsumerRequestEvidence(path string, data []byte) error {
	return testcluster.WritePublicEvidence(path, data)
}
