package integration_test

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// ranksHeldFlockEvidence is the retained record of the held-lock standby
// takeover.
type ranksHeldFlockEvidence struct {
	GlobalID         uint64
	Directory, File  string
	Ino              uint64
	Lock             cephfsFilelock
	ReconnectBlobHex string
	// Calls are the SETFILELOCK calls, recorded once Submit accepted them.
	Calls []heldFlockCall
	// Requests is every request the test submitted, in order.
	Requests            []ranksHeldFlockRequest
	ProbeBefore         []nativeMDSCephFSRanksReceipt
	ProbeAfter          []nativeMDSCephFSRanksReceipt
	GetBefore           *cephfsFilelock
	GetAfter            *cephfsFilelock
	Armed, Standby      *nativeMDSCephFSRanksDaemon
	NewRank0            *nativeMDSCephFSRanksDaemon
	Adopted             *nativeMDSCephFSRanksTopology
	Rank0Lost           mds.SessionStatus
	Reconnected         mds.SessionStatus
	ReconnectCaps       []cephmds.CapReconnect
	Timeline            []ranksStatusSample
	NamespaceRemoved    bool
	SessionClosedNative bool
}

// ranksHeldFlockRequest is one submitted request.
type ranksHeldFlockRequest struct {
	Name   string
	Op     uint32
	TID    uint64
	Result int32
	Safe   bool
	Error  string `json:",omitempty"`
}

// TestCephMDSCephFSRanksHeldFlockTakeoverIntegration holds one exclusive
// whole-file FLOCK lock across a standby takeover of rank 0: the owned
// two-active-rank fixture fails exactly the proven rank-0 daemon and its
// standby, another daemon process, takes the rank over. The Go client's rank-0
// session becomes Lost and reconnects to the standby in up:reconnect with the
// lock blob on the lock file's capability, without a second SETFILELOCK.
// After adoption a native nonblocking exclusive probe (a mount with sessions
// on both ranks) is refused and GETFILELOCK names the original owner; after
// one explicit unlock the probe acquires and releases. The lock file is in
// rank 0's subtree; rank 1 holds no session of this client. Not covered: a
// lock in rank 1's subtree, a standby-replay follower's takeover and several
// clients.
//
//ceph:cluster key_type=aes connection_mode=crc runtime=host osd=1 osd_store=bluestore mds_fresh=1 mds_cephfs_ranks=1 capabilities=mds-ranks-held-flock
//ceph:cluster ip_family=6 osd=1 mds_fresh=1 mds_cephfs_ranks=1 capabilities=mds-ranks-held-flock
//scenario:covers CLIENT to MDS/CephFS
func TestCephMDSCephFSRanksHeldFlockTakeoverIntegration(t *testing.T) {
	sc := &rankLockScenario{}

	if nativeProfile().MDSCephFSRanks != "1" {
		t.Skip("set CEPH_MSGR_TEST_MDS_CEPHFS_RANKS=1 for owned held-lock standby takeover acceptance")
	}
	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if dir == "" || !nativeProfile().freshLegacyMDS() || nativeProfile().MDSCephFSRanksReplay == "1" {
		t.Fatal("held-lock standby takeover requires its owned legacy/no-HASHPSPOOL two-rank fixture")
	}
	var cancel context.CancelFunc
	sc.ctx, cancel = context.WithTimeout(context.Background(), 6*time.Minute)
	t.Cleanup(cancel)
	var oracle nativeMDSCephFSRanksOracle

	if err := readMDSFreshJSON(filepath.Join(dir, "mds-cephfs-ranks-oracle.json"), &oracle); err != nil {
		t.Fatal(err)
	}
	if err := readMDSFreshJSON(filepath.Join(dir, "mds-fresh-oracle.json"), &sc.fresh); err != nil {
		t.Fatal(err)
	}
	sc.identity, sc.keyFile = os.Getenv("CEPH_MSGR_MDS_CEPHFS_RANKS_IDENTITY"), os.Getenv("CEPH_MSGR_MDS_CEPHFS_RANKS_KEY_FILE")
	sc.plan, sc.topo = oracle.Plan, oracle.Topology
	if !sc.fresh.matchesSources(t, oracle.Source) || len(oracle.Token) != 32 || oracle.Token != sc.fresh.Token || oracle.FSID != os.Getenv("CEPH_MSGR_FSID") || oracle.FSID != sc.fresh.FSID ||
		oracle.FSCID != sc.fresh.FSCID || sc.identity != "client.mds-cephfs-ranks-"+oracle.Token || oracle.ClientIdentity != sc.identity ||
		sc.plan.Directory != "ceph-msgr-ranks-"+oracle.Token || sc.plan.Migrate != "mig" || !slices.Equal(sc.plan.MigrateFiles, []string{"file-0", "file-1", "file-2"}) || !sc.topo.stable() ||
		sc.topo.Ranks[0].GID != sc.fresh.MDS.GID || len(sc.topo.Standbys) != 1 {
		t.Fatal("owned two-rank CephFS oracle, plan, identity or topology differ")
	}
	sc.nativeControl = &mdsCephFSRanksControl{dir: dir, oracle: oracle, topology: sc.topo, shape: nativeMDSCephFSRanksShape{Ranks: 2}}
	sc.metadata = map[string]string{"entity_id": strings.TrimPrefix(sc.identity, "client."), "hostname": "ceph-msgr-go-" + oracle.Token[:8] + "-heldflock", "root": "/"}
	sc.options = mds.SessionOptions{Metadata: sc.metadata, RenewInterval: 2 * time.Second, MaxEvents: 1024}
	sc.dials = newRecoveryDials(false, sc.topo.Ranks[0].Endpoint, sc.topo.Standbys[0].Endpoint)
	sc.client = recoveryClient(t, sc.ctx, sc.identity, sc.keyFile, sc.dials, func(o *control.Options) { o.EnableMDS, o.EnableCephFS = true, true })
	sc.gid = sc.client.Snapshot().GlobalID
	sc.nativeControl.goGID = sc.gid
	sc.target = sc.plan.Migrate + "/" + sc.plan.MigrateFiles[0]
	sc.e = &ranksHeldFlockEvidence{GlobalID: sc.gid, Directory: sc.plan.Directory, File: sc.target}
	caseTimes := map[string]int64{}

	sc.realms = map[uint64]cephmds.SnapRealm{}
	sc.started = time.Now()

	t.Cleanup(func() {
		var snapshot *cephfsAgentSnapshot
		if sc.agent != nil {
			s := sc.agent.snapshot()
			snapshot = &s
		}
		data, err := json.Marshal(map[string]any{"source_commit": testcluster.ReleaseOf(t, "mds").Commit, "held_flock": sc.e, "agent": snapshot, "native": sc.nativeControl.receipts,
			"mds_dials": sc.dials.attempts(), "osd_dials": sc.dials.OSD.Load(), "case_ms": caseTimes, "elapsed_ms": time.Since(sc.started).Milliseconds()})
		if err == nil && len(data) > 8<<20 {
			err = errors.New("held-lock standby takeover evidence exceeds bound")
		}
		if err == nil {
			err = testcluster.WritePublicEvidence(filepath.Join(dir, "mds-cephfs-ranks-heldflock-results.json"), data)
		}
		if err != nil {
			t.Error("preserve held-lock standby takeover evidence", err)
		}
	})
	t.Cleanup(func() {
		if sc.session != nil {
			closing, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			_ = sc.session.Close(closing)
		}
	})

	leaf := func(name string, run func(*testing.T)) bool {
		at := time.Now()
		ok := t.Run(name, run)
		caseTimes[name] = time.Since(at).Milliseconds()
		if sc.agent != nil {
			if s := sc.agent.snapshot(); len(s.Errors) != 0 {
				t.Error("held-lock takeover cap agent", s.Errors)
				ok = false
			}
		}
		return ok
	}

	if !leaf("hold_flock_on_rank0", sc.holdFlockOnRank0) {
		return
	}

	if !leaf("standby_takeover_restores_flock", sc.standbyTakeoverRestoresFlock) {
		return
	}

	leaf("cleanup_unlink_release_close", sc.cleanupUnlinkReleaseClose)
}

type rankLockScenario struct {
	ctx           context.Context
	fresh         nativeMDSFresh
	identity      string
	keyFile       string
	plan          nativeMDSCephFSRanksPlan
	topo          nativeMDSCephFSRanksTopology
	nativeControl *mdsCephFSRanksControl
	metadata      map[string]string
	options       mds.SessionOptions
	dials         *recoveryDials
	client        *control.Client
	gid           uint64
	target        string
	e             *ranksHeldFlockEvidence
	conn          *mds.Connection
	session       *mds.Session
	agent         *cephfsCapAgent
	epoch         uint32
	dirIno        uint64
	migIno        uint64
	realms        map[uint64]cephmds.SnapRealm
	started       time.Time
	baseline      *nativeMDSCephFSFlockState
}

func (sc *rankLockScenario) native(t *testing.T, action string, args ...string) nativeMDSCephFSRanksReceipt {
	t.Helper()
	r, err := sc.nativeControl.request(sc.ctx, action, args...)
	if err != nil {
		t.Fatal("native", action, args, err)
	}
	if r.Topology != nil {
		sc.epoch = r.Topology.MDSMapEpoch
	}
	return r
}

// submit sends one request on the rank-0 session, applies its first
// reply and waits for the safe one. accepted is called once Submit
// accepted the call.
func (sc *rankLockScenario) submit(t *testing.T, name string, r mds.Request, accepted func(uint64)) (mds.Reply, cephmds.Trace) {
	t.Helper()
	r.MDSMapEpoch = sc.epoch
	out, err := (cephfsConsumer{session: sc.session, agent: sc.agent, realms: sc.realms}).request(sc.ctx, name, r, accepted)
	rec := ranksHeldFlockRequest{Name: name, Op: r.Op, TID: out.tid(), Result: out.first.Result, Safe: out.first.Safe}
	if err != nil {
		rec.Error = err.Error()
	}
	sc.e.Requests = append(sc.e.Requests, rec)
	if err != nil || rec.Result != 0 {
		t.Fatal("reply", name, rec.Result, err)
	}
	return out.first, out.trace
}

func (sc *rankLockScenario) setLock(t *testing.T, name string, kind byte) {
	t.Helper()
	sc.submit(t, name, mds.Request{Op: cephmds.OpSetFileLock, Path: cephmds.FilePath{Ino: sc.e.Ino}, Args: cephfsFlockArgs(kind, cephFlockGoOwner)}, func(tid uint64) {
		sc.e.Calls = append(sc.e.Calls, heldFlockCall{Name: name, Rule: cephLockRuleFlock, Client: sc.gid, Owner: cephFlockGoOwner, Type: kind, TID: tid, Outcome: "reply result 0"})
	})
}

func (sc *rankLockScenario) getLock(t *testing.T, name string) *cephfsFilelock {
	t.Helper()
	first, _ := sc.submit(t, name, mds.Request{Op: cephmds.OpGetFileLock, Path: cephmds.FilePath{Ino: sc.e.Ino}, Args: cephfsFlockArgs(cephFlockExclusive, cephFlockGoOwner+1)}, nil)
	got, err := cephfsDecodeFilelock(first.Extra)
	if err != nil || got != sc.e.Lock {
		t.Fatalf("GETFILELOCK (%s) does not identify the owned Go lock %+v: %+v %v", name, sc.e.Lock, got, err)
	}
	return &got
}

func (sc *rankLockScenario) probe(t *testing.T, wantErrno int, into *[]nativeMDSCephFSRanksReceipt) {
	t.Helper()
	r := sc.native(t, "flock-ex-nb", sc.target)
	*into = append(*into, r)
	if err := checkRanksHeldFlockProbe(r, sc.gid, sc.e.Ino, wantErrno, &sc.baseline); err != nil {
		t.Fatal(err)
	}
}

func (sc *rankLockScenario) holdFlockOnRank0(t *testing.T) {
	var err error
	if sc.conn, err = mds.Open(sc.ctx, sc.client, sc.topo.Ranks[0].target(sc.fresh.FSCID, 0)); err != nil {
		t.Fatal(err)
	}
	if sc.session, err = sc.conn.OpenSession(sc.ctx, sc.options); err != nil {
		t.Fatal(err)
	}
	sc.agent = startCephFSCapAgent(sc.ctx, sc.session)
	observed := sc.native(t, "observe", strconv.FormatUint(sc.gid, 10))
	if err := checkNativeCephFSSession(observed.view(0).session(sc.gid), sc.identity, sc.metadata); err != nil {
		t.Fatal(err)
	}
	_, tr := sc.submit(t, "mkdir dir", mds.Request{Op: cephmds.OpMkdir, Flags: cephmds.RequestFlagWantDentry, Args: cephfsMkdirArgs(0o40755), Path: cephmds.FilePath{Ino: 1, Path: sc.plan.Directory}}, nil)
	if tr.Target == nil {
		t.Fatal("mkdir trace missing")
	}
	sc.dirIno = tr.Target.Ino
	_, tr = sc.submit(t, "mkdir mig", mds.Request{Op: cephmds.OpMkdir, Flags: cephmds.RequestFlagWantDentry, Args: cephfsMkdirArgs(0o40755), Path: cephmds.FilePath{Ino: sc.dirIno, Path: sc.plan.Migrate}}, nil)
	if tr.Target == nil {
		t.Fatal("mkdir trace missing")
	}
	sc.migIno = tr.Target.Ino
	first, tr := sc.submit(t, "create lock file", mds.Request{Op: cephmds.OpCreate, Flags: cephmds.RequestFlagWantDentry,
		Args: cephfsOpenArgs(cephOpenCreate|cephOpenExclusive|cephOpenReadWrite, 0o644, 0), Path: cephmds.FilePath{Ino: sc.migIno, Path: sc.plan.MigrateFiles[0]}}, nil)
	if tr.Target == nil || !cephfsCreated(first.Extra, tr.Target.Ino) {
		t.Fatal("lock file create differs")
	}
	sc.e.Ino = tr.Target.Ino
	sc.agent.open(sc.e.Ino, cephFileModeRDWR)
	sc.e.Lock = cephfsFilelock{Client: sc.gid, Owner: cephFlockGoOwner, Type: cephFlockExclusive}
	sc.setLock(t, "flock-exclusive-acquire", cephFlockExclusive)
	sc.probe(t, 11, &sc.e.ProbeBefore)
	sc.e.GetBefore = sc.getLock(t, "flock get before takeover")
}

func (sc *rankLockScenario) standbyTakeoverRestoresFlock(t *testing.T) {
	armed := sc.native(t, "takeover-arm").Takeover
	sc.e.Armed, sc.e.Standby = &armed.Armed, &armed.Standby
	lost := sc.session
	if _, err := sc.nativeControl.request(sc.ctx, "takeover-fire"); err != nil {
		t.Fatal("native MDS fail", err)
	}
	fired := time.Now()
	select {
	case <-lost.Done():
	case <-time.After(45 * time.Second):
		t.Fatal("the rank-0 session did not end after its daemon failed")
	}
	sc.e.Rank0Lost = lost.Status()
	if sc.e.Rank0Lost.State != mds.SessionLost {
		t.Fatalf("rank-0 session ended %d, not Lost: %v", sc.e.Rank0Lost.State, lost.Err())
	}
	previous := sc.agent
	select {
	case <-previous.done:
	case <-time.After(10 * time.Second):
		t.Fatal("the rank-0 agent did not observe the lost session")
	}
	transition := rankTakeover{native: sc.nativeControl, armed: armed, record: rankTimeline(fired, &sc.e.Timeline)}
	sc.e.NewRank0 = transition.awaitReconnect(t, sc.ctx)
	sc.dials.allowMDS(sc.e.NewRank0.Endpoint)
	state := takeoverState(t, sc.conn, previous, sc.realms)
	caps := state.Caps
	// The held lock travels only in this caller-built record; no
	// SETFILELOCK is sent again.
	at := slices.IndexFunc(caps, func(c cephmds.CapReconnect) bool { return c.Ino == sc.e.Ino })
	if at < 0 || len(caps[at].Flock) != 0 {
		t.Fatal("the lock file has no capability to reconnect, or it already carries a lock blob")
	}
	blob := cephfsFilelockBlob(nil, []cephfsFilelock{sc.e.Lock})
	caps[at].Flock, sc.e.ReconnectBlobHex, sc.e.ReconnectCaps = blob, hex.EncodeToString(blob), caps
	reconnect := cephfsReconnect{client: sc.client, target: sc.e.NewRank0.target(sc.fresh.FSCID, 0), lost: lost, state: state, options: sc.options}
	reopened, calls, err := reconnect.open(sc.ctx, &sc.conn)
	if err != nil || len(calls) != 0 {
		t.Fatal("CephFS reconnect to the standby that took rank 0", err)
	}
	sc.session = reopened
	sc.agent = startCephFSCapAgentFrom(sc.ctx, reopened, previous)
	sc.e.Reconnected = reopened.Status()
	if sc.e.Reconnected.State != mds.SessionOpen || sc.e.Reconnected.ReconnectedFrom != sc.e.Rank0Lost.Generation || sc.e.Reconnected.GlobalID != sc.gid {
		t.Fatalf("reconnected rank-0 session differs: %+v", sc.e.Reconnected)
	}
	adopted, _ := transition.adopt(t, sc.ctx)
	sc.e.Adopted = adopted.Adopted
	after := sc.native(t, "observe", strconv.FormatUint(sc.gid, 10))
	if err := checkNativeCephFSSession(after.view(0).session(sc.gid), sc.identity, sc.metadata); err != nil {
		t.Fatal("the reconnected session is not open on the new rank-0 daemon", err)
	}
	sc.probe(t, 11, &sc.e.ProbeAfter)
	sc.e.GetAfter = sc.getLock(t, "flock get after takeover")
	sc.setLock(t, "flock-exclusive-unlock", cephFlockUnlock)
	sc.probe(t, 0, &sc.e.ProbeAfter)
	// Exactly one acquire before and one unlock after the takeover.
	if err := heldFlockCallsMatch(sc.e.Calls, []heldFlockCall{heldFlockWantCall(heldLock{Rule: cephLockRuleFlock, cephfsFilelock: sc.e.Lock}, cephLockRuleFlock, cephFlockExclusive, 0),
		heldFlockWantCall(heldLock{Rule: cephLockRuleFlock, cephfsFilelock: sc.e.Lock}, cephLockRuleFlock, cephFlockUnlock, 0)}); err != nil {
		t.Fatal(err)
	}
	var locks []uint64
	for _, r := range sc.e.Requests {
		if r.Op == cephmds.OpSetFileLock {
			locks = append(locks, r.TID)
		}
	}
	if !slices.Equal(locks, []uint64{sc.e.Calls[0].TID, sc.e.Calls[1].TID}) {
		t.Fatal("a SETFILELOCK was submitted outside the two lock calls", locks)
	}
}

func (sc *rankLockScenario) cleanupUnlinkReleaseClose(t *testing.T) {
	if _, _, err := sc.agent.close(sc.e.Ino, cephFileModeRDWR); err != nil {
		t.Fatal(err)
	}
	sc.submit(t, "unlink lock file", mds.Request{Op: cephmds.OpUnlink, Path: cephmds.FilePath{Ino: sc.migIno, Path: sc.plan.MigrateFiles[0]}}, nil)
	sc.submit(t, "rmdir mig", mds.Request{Op: cephmds.OpRmdir, Path: cephmds.FilePath{Ino: sc.dirIno, Path: sc.plan.Migrate}}, nil)
	sc.submit(t, "rmdir dir", mds.Request{Op: cephmds.OpRmdir, Path: cephmds.FilePath{Ino: 1, Path: sc.plan.Directory}}, nil)
	st := sc.native(t, "stat", "dir").Native
	if sc.e.NamespaceRemoved = st != nil && st.Stat != nil && !st.Stat.Exists && st.Stat.Errno == 2; !sc.e.NamespaceRemoved {
		t.Fatal("native stat still finds the owned directory", st)
	}
	items, barrier := sc.agent.releaseAll()
	if len(items) != 0 {
		if err := sc.session.ReleaseCaps(sc.ctx, items, barrier); err != nil {
			t.Fatal(err)
		}
	}
	cephfsConsumer{session: sc.session, agent: sc.agent}.close(t, sc.ctx)
	after := sc.native(t, "observe", strconv.FormatUint(sc.gid, 10))
	if sc.e.SessionClosedNative = after.view(0).session(sc.gid) == nil && after.view(1).session(sc.gid) == nil; !sc.e.SessionClosedNative {
		t.Fatal("the closed session remains natively")
	}
	if sc.dials.OSD.Load() != 0 {
		t.Fatal("the held-lock takeover client dialed an OSD")
	}
}

// checkRanksHeldFlockProbe checks one lock probe receipt of the two-rank
// fixture: the closed action and its mutation record, a native mount that is
// not the Go client, the wanted errno, and the unchanged empty lock file.
func checkRanksHeldFlockProbe(r nativeMDSCephFSRanksReceipt, gid, ino uint64, wantErrno int, baseline **nativeMDSCephFSFlockState) error {
	n := r.Native
	if n == nil || n.Flock == nil || r.Action != "flock-ex-nb" || n.Action != "flock-ex-nb" || n.NativeGlobalID == 0 || n.NativeGlobalID == gid ||
		n.Stat != nil || n.Entries != nil || n.Pin != nil || n.PinSet != nil {
		return fmt.Errorf("native ranks lock receipt is incomplete, of another action or from the Go client: %+v", n)
	}
	p := *n.Flock
	if r.Mutation == nil || r.Mutation.Kind != "native-flock-ex-nb" || r.Mutation.State != "applied" || r.Mutation.RequestID != r.RequestID ||
		p.Owner != cephFlockNativeOwner || p.Errno != wantErrno || p.Acquired != (wantErrno == 0) || p.Unlocked != p.Acquired || p.ElapsedNS <= 0 ||
		p.Before != p.After || p.Before.Ino != ino || p.Before.Size != 0 || p.Before.DataHex != "" {
		return fmt.Errorf("native ranks lock probe differs: want errno %d on inode %d, probe %+v mutation %+v", wantErrno, ino, p, r.Mutation)
	}
	if *baseline == nil {
		first := p.Before
		*baseline = &first
	} else if **baseline != p.Before {
		return fmt.Errorf("ranks lock probes changed the native file: %+v then %+v", **baseline, p.Before)
	}
	return nil
}

// TestCephFSRanksHeldFlockProbeChecks is a cluster-free check of the probe
// receipt refusals.
func TestCephFSRanksHeldFlockProbeChecks(t *testing.T) {
	const gid, ino = 42, 0x10000000003
	state := nativeMDSCephFSFlockState{Ino: ino, MTime: 1}
	receipt := func(errno int, edit func(*nativeMDSCephFSRanksReceipt)) nativeMDSCephFSRanksReceipt {
		r := nativeMDSCephFSRanksReceipt{RequestID: 7, Action: "flock-ex-nb", Mutation: &nativeMDSCephFSMutation{Kind: "native-flock-ex-nb", RequestID: 7, State: "applied"},
			Native: &nativeMDSCephFSRanksNative{Action: "flock-ex-nb", NativeGlobalID: 77,
				Flock: &nativeMDSCephFSFlockProbe{Owner: cephFlockNativeOwner, Errno: errno, Acquired: errno == 0, Unlocked: errno == 0, ElapsedNS: 1, Before: state, After: state}}}
		if edit != nil {
			edit(&r)
		}
		return r
	}
	var baseline *nativeMDSCephFSFlockState
	for _, errno := range []int{11, 0} {
		if err := checkRanksHeldFlockProbe(receipt(errno, nil), gid, ino, errno, &baseline); err != nil {
			t.Fatal("correct ranks probe refused", errno, err)
		}
	}
	for name, tc := range map[string]struct {
		got, want int
		edit      func(*nativeMDSCephFSRanksReceipt)
	}{
		"acquired while held":   {0, 11, nil},
		"refused after unlock":  {11, 0, nil},
		"the Go client":         {11, 11, func(r *nativeMDSCephFSRanksReceipt) { r.Native.NativeGlobalID = gid }},
		"another inode":         {11, 11, func(r *nativeMDSCephFSRanksReceipt) { r.Native.Flock.Before.Ino++; r.Native.Flock.After.Ino++ }},
		"file changed":          {11, 11, func(r *nativeMDSCephFSRanksReceipt) { r.Native.Flock.After.MTime++ }},
		"file changed between":  {11, 11, func(r *nativeMDSCephFSRanksReceipt) { r.Native.Flock.Before.Version++; r.Native.Flock.After.Version++ }},
		"uncertain process":     {11, 11, func(r *nativeMDSCephFSRanksReceipt) { r.Mutation.State = "uncertain" }},
		"no mutation":           {11, 11, func(r *nativeMDSCephFSRanksReceipt) { r.Mutation = nil }},
		"another request":       {11, 11, func(r *nativeMDSCephFSRanksReceipt) { r.Mutation.RequestID++ }},
		"stat beside the probe": {11, 11, func(r *nativeMDSCephFSRanksReceipt) { r.Native.Stat = &nativeMDSCephFSStat{} }},
		"another owner":         {11, 11, func(r *nativeMDSCephFSRanksReceipt) { r.Native.Flock.Owner = cephFlockGoOwner }},
		"not released":          {0, 0, func(r *nativeMDSCephFSRanksReceipt) { r.Native.Flock.Unlocked = false }},
		"no probe":              {11, 11, func(r *nativeMDSCephFSRanksReceipt) { r.Native.Flock = nil }},
	} {
		if checkRanksHeldFlockProbe(receipt(tc.got, tc.edit), gid, ino, tc.want, &baseline) == nil {
			t.Fatal("wrong ranks lock probe accepted:", name)
		}
	}
}
