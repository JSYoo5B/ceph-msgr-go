package integration_test

import (
	"cmp"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// ranksHop is one MClientRequestForward of a request and the resubmission it
// caused.
type ranksHop struct {
	FromRank       int32
	Transaction    uint64
	SentForward    uint32
	ForwardedTo    int32
	ForwardedCount int32
	MustResend     bool
	Arrival        uint64
	Micros         int64
	ResubmittedTID uint64
}

type replayRequestEvidence struct {
	Name           string
	Op             uint32
	Transaction    uint64
	MDSMapEpoch    uint32
	InitialRetry   uint32
	StartRank      int32
	FinalRank      int32
	Hops           []ranksHop `json:",omitempty"`
	FirstOp        uint32
	FirstSafe      bool
	FirstResult    int32
	FirstArrival   uint64
	FirstMicros    int64
	FlushRequested bool
	SafeResult     int32
	SafeArrival    uint64
	SafeMicros     int64
	DentryName     string `json:",omitempty"`
	TargetIno      uint64 `json:",omitempty"`
	TargetCapID    uint64 `json:",omitempty"`
	TargetCaps     string `json:",omitempty"`
	ExtraIno       uint64 `json:",omitempty"`
	ResubmittedBy  string `json:",omitempty"`
	Error          string `json:",omitempty"`
	submitted      time.Time
}

type replayStatusSample struct {
	AfterFireMillis int64
	FSMapEpoch      uint32
	MDSMapEpoch     uint32
	Ranks           []*nativeMDSCephFSRanksDaemon
	Followers       []nativeMDSCephFSRanksDaemon
	Standbys        []nativeMDSCephFSRanksDaemon
	Failed          []int
	ArmedPresent    bool
}

type replayMigrationEvidence struct {
	Target          string
	ToRank          int32
	Pin             *nativeMDSCephFSRanksPin
	Placement       *nativeMDSCephFSRanksPlacement
	SettledMillis   int64
	AgentCapsAfter  map[string][]cephfsCap
	MigrationEvents []cephfsMigrationEvent
}

type replayInflightEvidence struct {
	FlushArrival     uint64
	FlushSequence    uint64
	FlushReceived    time.Time
	HeldFor          time.Duration
	PinStarted       time.Time
	FlushAfterPinMs  int64
	SubmittedAfterMs []int64
	ResolvedInHold   []bool
	ReleasedAt       time.Time
	Outcomes         []string
	ForwardArrivals  []uint64
	ExportArrival    uint64
	Rank0Ops         []nativeMDSCephFSHistoricOp
	Rank1Ops         []nativeMDSCephFSHistoricOp
	Migration        *replayMigrationEvidence
	Listing          []nativeMDSCephFSEntry
}

type replayTakeoverEvidence struct {
	Armed, Follower          nativeMDSCephFSRanksDaemon
	Others                   []nativeMDSCephFSRanksDaemon
	Pause                    *nativeMDSCephFSRanksRuntime
	UnsafeAfterFlushMillis   int64
	UnsafeWindow             *mdsUnsafeWindowEvidence
	StillUnsafe              []bool
	FireStarted, FireAcked   time.Time
	FireAckMillis            int64
	LostAfterFireMillis      int64
	LostError                recoveryErrorChain
	LostGeneration           uint64
	InflightOutcome          []recoveryErrorChain
	Timeline                 []replayStatusSample
	StateFirstSeenMillis     map[string]int64
	ReconnectAfterFireMillis int64
	ReconnectMicros          int64
	ReconnectTarget          mds.Target
	ReconnectCaps            []cephmds.CapReconnect
	ReconnectRealms          []cephmds.RealmReconnect
	Reopened                 *mdsSessionEvidence
	ActiveAfterFireMillis    int64
	Adopted                  *nativeMDSCephFSRanksTopology
	AdoptPolls               int
	OldFencing               []nativeMDSSessionsBlock
	OthersStatus             [2][]mds.SessionStatus
	OthersResumes            [2][]uint64
	NativeRank0After         *nativeMDSSession
	NativeCapsBefore         []int64
	NativeCapsAfter          []int64
	Rank0Ops                 []nativeMDSCephFSHistoricOp
	Listing                  []nativeMDSCephFSEntry
	MDSDials                 []recoveryDial
}

// TestCephMDSCephFSRanksReplayIntegration extends the multi-rank acceptance to
// three active ranks and a standby-replay follower of rank 0: a mutation
// forwarded across ranks and resubmitted with its TID on each destination
// (ResubmitForwarded), Go mutations submitted while their subtree is frozen
// for export (the exporter's FLUSHMSG acknowledgement held), and the
// follower's takeover of rank 0 with ReconnectSession and the resubmission of
// requests whose journal entries never reached RADOS. Native LibCephFS, the
// MDS op trackers and counters are the oracles: destinations must print no
// RETRY= while the source prints RETRY=3 (messages/MClientRequest.h print). A
// CREATE that allocates an inode may get no unsafe reply
// (Server::early_reply). Not verified: failover mid-forward, takeover of other
// ranks and native cross-filesystem routing.
//
//ceph:cluster key_type=aes connection_mode=crc runtime=host osd=1 osd_store=bluestore mds_fresh=1 mds_cephfs_ranks=1 mds_cephfs_ranks_replay=1
//ceph:cluster ip_family=6 osd=1 mds_fresh=1 mds_cephfs_ranks=1 mds_cephfs_ranks_replay=1
//scenario:covers CLIENT to MDS/CephFS
//scenario:covers Daemon-to-daemon
func TestCephMDSCephFSRanksReplayIntegration(t *testing.T) {
	sc := &replayScenario{}

	if nativeProfile().MDSCephFSRanksReplay != "1" {
		t.Skip("set CEPH_MSGR_TEST_MDS_CEPHFS_RANKS=1 and CEPH_MSGR_TEST_MDS_CEPHFS_RANKS_REPLAY=1 for owned standby-replay CephFS acceptance")
	}
	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if dir == "" || nativeProfile().MDSCephFSRanks != "1" || !nativeProfile().freshLegacyMDS() || nativeProfile().MDSCommands == "1" ||
		nativeProfile().MDSSessions == "1" || nativeProfile().MDSCephFS == "1" {
		t.Fatal("standby-replay CephFS acceptance requires its owned three-rank fixture")
	}
	var cancel context.CancelFunc
	sc.ctx, cancel = context.WithTimeout(context.Background(), 9*time.Minute)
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
	shape := nativeMDSCephFSRanksShape{Ranks: 3}
	_, tokenErr := hex.DecodeString(oracle.Token)
	fsName := sc.fresh.FSName
	if !sc.fresh.matchesSources(t, oracle.Source) || tokenErr != nil || len(oracle.Token) != 32 || oracle.Token != sc.fresh.Token || oracle.FSID != os.Getenv("CEPH_MSGR_FSID") || oracle.FSID != sc.fresh.FSID ||
		oracle.FSCID != sc.fresh.FSCID || oracle.FSName != fsName || sc.identity != "client.mds-cephfs-ranks-"+oracle.Token || oracle.ClientIdentity != sc.identity ||
		oracle.ClientCaps["mon"] != "allow r" || oracle.ClientCaps["mds"] != "allow rw fsname="+fsName || oracle.ClientCaps["osd"] != "" || oracle.NativeCaps["mds"] != "allow rwp fsname="+fsName ||
		!oracle.Extension || oracle.Shape != shape || sc.plan.Directory != "ceph-msgr-ranks-"+oracle.Token || sc.plan.Chain != "chain/hop" ||
		!slices.Equal(sc.plan.ChainFiles, []string{"anchor", "forwarded-file", "forwarded-dir"}) || sc.plan.Inflight != "inflight" ||
		!slices.Equal(sc.plan.InflightFiles, []string{"anchor", "held-file", "held-dir"}) || sc.plan.Replayed != "replay" ||
		!slices.Equal(sc.plan.ReplayedFiles, []string{"safe-0", "safe-1", "inflight-file", "inflight-dir"}) || !sc.topo.stableAs(shape) ||
		sc.topo.Ranks[0].Name != sc.fresh.MDS.Name || sc.topo.Ranks[0].GID != sc.fresh.MDS.GID || sc.topo.Ranks[0].Endpoint != sc.fresh.MDS.Endpoint || sc.topo.Ranks[0].Nonce != sc.fresh.MDS.Nonce {
		t.Fatal("owned standby-replay CephFS oracle, plan, identity or topology differ")
	}
	sc.nativeControl = &mdsCephFSRanksControl{dir: dir, oracle: oracle, topology: sc.topo, shape: shape}
	sc.metadata = map[string]string{"entity_id": strings.TrimPrefix(sc.identity, "client."), "hostname": "ceph-msgr-go-" + oracle.Token[:8] + "-replay", "root": "/"}
	sc.options = mds.SessionOptions{Metadata: sc.metadata, RenewInterval: 2 * time.Second, MaxEvents: 1024}
	sc.dirPath = "/" + sc.plan.Directory
	sc.ranks = []int32{0, 1, 2}

	sc.chainFacts = map[string]any{}

	sc.agents = newCephFSRankedAgents()

	sc.endpoints = []string{sc.topo.Ranks[0].Endpoint, sc.topo.Ranks[1].Endpoint, sc.topo.Ranks[2].Endpoint, sc.topo.spare().Endpoint}
	sc.dials = newRecoveryDials(false, sc.endpoints...)
	sc.facts = map[string]any{}
	sc.caseTimes = map[string]int64{}
	sc.realms = map[uint64]cephmds.SnapRealm{}
	sc.started = time.Now()

	t.Cleanup(func() {
		data, err := json.Marshal(struct {
			Source        string                         `json:"source_commit"`
			Oracle        nativeMDSCephFSRanksOracle     `json:"oracle"`
			Opens         [3]*mdsSessionEvidence         `json:"open"`
			Requests      []*replayRequestEvidence       `json:"requests"`
			Migrations    []*replayMigrationEvidence     `json:"migrations"`
			Chain         map[string]any                 `json:"forward_chain"`
			Inflight      replayInflightEvidence         `json:"inflight_during_export"`
			Takeover      replayTakeoverEvidence         `json:"standby_replay_takeover"`
			Agents        map[string]cephfsAgentSnapshot `json:"capability_agents"`
			Facts         map[string]any                 `json:"facts"`
			Native        []nativeMDSCephFSRanksReceipt  `json:"native"`
			Dials         []recoveryDial                 `json:"mds_dials"`
			OSDDials      uint32                         `json:"osd_dials"`
			CaseMillis    map[string]int64               `json:"case_ms"`
			ElapsedMillis int64                          `json:"elapsed_ms"`
		}{testcluster.ReleaseOf(t, "mds").Commit, oracle, sc.opens, sc.requests, sc.migrations, sc.chainFacts, sc.inflight, sc.takeover, sc.snapshots(), sc.facts, sc.nativeControl.receipts, sc.dials.attempts(), sc.dials.OSD.Load(), sc.caseTimes,
			time.Since(sc.started).Milliseconds()})
		if err == nil && len(data) > 16<<20 {
			err = errors.New("MDS CephFS standby-replay evidence exceeds bound")
		}
		if err == nil {
			err = testcluster.WritePublicEvidence(filepath.Join(dir, "mds-cephfs-ranks-replay-results.json"), data)
		}
		if err != nil {
			t.Error("preserve MDS CephFS standby-replay public evidence", err)
		}
	})
	leaf := func(name string, run func(t *testing.T)) bool {
		begin := time.Now()
		ok := t.Run(name, run)
		sc.caseTimes[name] = time.Since(begin).Milliseconds()
		for label, s := range sc.snapshots() {
			if len(s.Errors) != 0 {
				t.Errorf("capability agent %s errors after %s: %v", label, name, s.Errors)
				return false
			}
		}
		return ok
	}

	sc.client = recoveryClient(t, sc.ctx, sc.identity, sc.keyFile, sc.dials, func(o *control.Options) {
		o.EnableMDS, o.EnableCephFS, o.EnableOSD, o.MaxMDSConnections = true, true, false, 3
	})
	snapshot := sc.client.Snapshot()
	sc.nativeControl.goGID = snapshot.GlobalID
	sc.gid, sc.cephfsNonce = snapshot.GlobalID, snapshot.AddressNonce
	if sc.gid == 0 || sc.cephfsNonce == 0 {
		t.Fatal("CephFS client lacks a GlobalID or shared nonce", snapshot)
	}
	t.Cleanup(func() {
		closing, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		for _, s := range sc.sessions {
			if s != nil {
				_ = s.Close(closing)
			}
		}
	})

	sc.inos = map[string]uint64{}

	if !leaf("open_sessions_on_three_ranks", sc.openSessionsOnThreeRanks) {
		return
	}

	if !leaf("enable_standby_replay", sc.enableStandbyReplay) {
		return
	}

	if !leaf("forward_chain_across_ranks", sc.forwardChainAcrossRanks) {
		return
	}

	if !leaf("inflight_mutation_during_export", sc.inflightMutationDuringExport) {
		return
	}

	if !leaf("standby_replay_takeover_resubmit", sc.standbyReplayTakeoverResubmit) {
		return
	}

	t.Run("cleanup_restore_pins_unlink_release_close", sc.cleanupRestorePinsUnlinkReleaseClose)
}

type replayScenario struct {
	ctx            context.Context
	fresh          nativeMDSFresh
	identity       string
	keyFile        string
	plan           nativeMDSCephFSRanksPlan
	topo           nativeMDSCephFSRanksTopology
	nativeControl  *mdsCephFSRanksControl
	metadata       map[string]string
	options        mds.SessionOptions
	dirPath        string
	ranks          []int32
	requests       []*replayRequestEvidence
	migrations     []*replayMigrationEvidence
	inflight       replayInflightEvidence
	takeover       replayTakeoverEvidence
	chainFacts     map[string]any
	opens          [3]*mdsSessionEvidence
	conns          [3]*mds.Connection
	sessions       [3]*mds.Session
	agents         *cephfsRankedAgents
	lostAgents     []*cephfsCapAgent
	endpoints      []string
	dials          *recoveryDials
	facts          map[string]any
	caseTimes      map[string]int64
	realms         map[uint64]cephmds.SnapRealm
	started        time.Time
	epoch          uint32
	client         *control.Client
	gid            uint64
	cephfsNonce    uint32
	dirIno         uint64
	chainIno       uint64
	hopIno         uint64
	chainAnchor    uint64
	inflightIno    uint64
	inflightAnchor uint64
	replayIno      uint64
	inos           map[string]uint64
}

func (sc *replayScenario) agent(rank int32) *cephfsCapAgent {
	sc.agents.mu.Lock()
	defer sc.agents.mu.Unlock()
	return sc.agents.agents[rank]
}

func (sc *replayScenario) snapshots() map[string]cephfsAgentSnapshot {
	out := map[string]cephfsAgentSnapshot{}
	for _, rank := range sc.ranks {
		if a := sc.agent(rank); a != nil {
			out[fmt.Sprintf("rank%d", rank)] = a.snapshot()
		}
	}
	for i, a := range sc.lostAgents {
		out[fmt.Sprintf("lost%d", i)] = a.snapshot()
	}
	return out
}

func (sc *replayScenario) native(t *testing.T, action string, args ...string) nativeMDSCephFSRanksReceipt {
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

func (sc *replayScenario) observe(t *testing.T) nativeMDSCephFSRanksReceipt {
	t.Helper()
	return sc.native(t, "observe", strconv.FormatUint(sc.nativeControl.goGID, 10))
}

func (sc *replayScenario) ops(t *testing.T, rank int32) []nativeMDSCephFSHistoricOp {
	t.Helper()
	return sc.native(t, "ops", strconv.Itoa(int(rank)), strconv.FormatUint(sc.nativeControl.goGID, 10)).HistoricOps
}

func (sc *replayScenario) listing(t *testing.T, target string, want map[string]uint64) []nativeMDSCephFSEntry {
	t.Helper()
	entries := sc.native(t, "list", target).Native.Entries
	got := map[string]uint64{}
	for _, e := range entries {
		got[e.Name] = e.Stat.Ino
	}
	if !maps.Equal(got, want) {
		t.Fatalf("native listing of %s differs: %v, want %v", target, got, want)
	}
	return entries
}

func (sc *replayScenario) numCaps(r nativeMDSCephFSRanksReceipt) []int64 {
	out := make([]int64, len(sc.ranks))
	for _, rank := range sc.ranks {
		if v := r.view(rank); v != nil {
			if n := v.session(sc.nativeControl.goGID); n != nil {
				out[rank] = n.Caps
			}
		}
	}
	return out
}

func (sc *replayScenario) forwards(r nativeMDSCephFSRanksReceipt) []uint64 {
	out := make([]uint64, len(sc.ranks))
	for _, rank := range sc.ranks {
		if v := r.view(rank); v != nil {
			out[rank] = v.Counters.Forward
		}
	}
	return out
}

func (sc *replayScenario) findOp(list []nativeMDSCephFSHistoricOp, tid uint64) *nativeMDSCephFSHistoricOp {
	prefix := fmt.Sprintf("client_request(client.%d:%d ", sc.nativeControl.goGID, tid)
	for i := range list {
		if strings.HasPrefix(list[i].Description, prefix) {
			return &list[i]
		}
	}
	return nil
}

// submit sends one request to a rank's session.
func (sc *replayScenario) submit(t *testing.T, rank int32, name string, request mds.Request) (*mds.RequestCall, *replayRequestEvidence) {
	t.Helper()
	request.MDSMapEpoch = sc.epoch
	e := &replayRequestEvidence{Name: name, Op: request.Op, MDSMapEpoch: sc.epoch, InitialRetry: request.Retry, StartRank: rank, FinalRank: rank, submitted: time.Now()}
	sc.requests = append(sc.requests, e)
	call, err := sc.sessions[rank].Submit(sc.ctx, request)
	if err != nil {
		e.Error = err.Error()
		t.Fatal("submit", name, err)
	}
	e.Transaction = call.Transaction()
	return call, e
}

// finish waits for a call's first reply, answering each forward as the
// native client does (Client::handle_client_request_forward): the same
// request with the same TID and the reported forward count, sent to the
// destination rank's session (ResubmitForwarded). The reply is applied to
// the answering rank's agent; an unsafe reply is followed by a journal
// flush and the safe reply.
func (sc *replayScenario) finish(t *testing.T, rank int32, call *mds.RequestCall, e *replayRequestEvidence, maxForwards int) (mds.Reply, mds.Reply, cephmds.Trace) {
	t.Helper()
	waitCtx, stop := context.WithTimeout(sc.ctx, 60*time.Second)
	defer stop()
	sent := uint32(0)
	var first mds.Reply
	for {
		var err error
		first, err = call.Wait(waitCtx)
		var forwarded *mds.RequestForwardedError
		if !errors.As(err, &forwarded) {
			if err != nil {
				e.Error = err.Error()
				t.Fatal("first reply", e.Name, err)
			}
			break
		}
		hop := ranksHop{FromRank: rank, Transaction: call.Transaction(), SentForward: sent, ForwardedTo: forwarded.DestinationMDS, ForwardedCount: forwarded.Forward, MustResend: forwarded.MustResend,
			Arrival: forwarded.Arrival, Micros: time.Since(e.submitted).Microseconds()}
		if forwarded.Transaction != call.Transaction() || len(e.Hops) >= maxForwards || forwarded.DestinationMDS < 0 || int(forwarded.DestinationMDS) >= len(sc.ranks) ||
			forwarded.DestinationMDS == rank || forwarded.Forward <= int32(sent) || !forwarded.MustResend {
			e.Hops = append(e.Hops, hop)
			e.Error = err.Error()
			t.Fatalf("unexpected forward of %s: %+v", e.Name, forwarded)
		}
		next, err := sc.sessions[forwarded.DestinationMDS].ResubmitForwarded(sc.ctx, call)
		if err != nil {
			e.Hops = append(e.Hops, hop)
			e.Error = err.Error()
			t.Fatal("resubmit forwarded", e.Name, err)
		}
		hop.ResubmittedTID = next.Transaction()
		e.Hops = append(e.Hops, hop)
		if next.Transaction() != call.Transaction() {
			t.Fatal("ResubmitForwarded changed the TID", call.Transaction(), next.Transaction())
		}
		rank, call, sent, e.FinalRank = forwarded.DestinationMDS, next, uint32(forwarded.Forward), forwarded.DestinationMDS
	}
	e.FirstMicros, e.FirstOp, e.FirstSafe, e.FirstResult, e.FirstArrival = first.Received.Sub(e.submitted).Microseconds(), first.Op, first.Safe, first.Result, first.Arrival
	out := cephfsResponse{call: call, first: first}
	consumer := cephfsConsumer{agent: sc.agent(rank)}
	if rank == 0 {
		consumer.realms = sc.realms
	}
	if err := out.apply(consumer, e.Name, e.Op); err != nil {
		e.Error = err.Error()
		t.Fatal(e.Name, err)
	}
	trace := out.trace
	e.DentryName = trace.DentryName
	if trace.Target != nil {
		e.TargetIno, e.TargetCapID, e.TargetCaps = trace.Target.Ino, trace.Target.Cap.CapID, cephCapString(trace.Target.Cap.Caps)
	}
	if ino, created := cephfsCreatedIno(first.Extra); created {
		e.ExtraIno = ino
	}
	errSafe := out.complete(waitCtx, sc.sessions[rank], e.Op)
	safe := out.safe
	e.FlushRequested = out.flushed
	if errSafe != nil {
		e.Error = errSafe.Error()
		t.Fatal(e.Name, errSafe)
	}
	e.SafeMicros, e.SafeResult, e.SafeArrival = safe.Received.Sub(e.submitted).Microseconds(), safe.Result, safe.Arrival
	return first, safe, trace
}

func (sc *replayScenario) send(t *testing.T, rank int32, name string, request mds.Request, maxForwards int) (mds.Reply, mds.Reply, cephmds.Trace, *replayRequestEvidence) {
	t.Helper()
	call, e := sc.submit(t, rank, name, request)
	first, safe, trace := sc.finish(t, rank, call, e, maxForwards)
	return first, safe, trace, e
}

func (sc *replayScenario) createRequest(path cephmds.FilePath) mds.Request {
	return mds.Request{Op: cephmds.OpCreate, Flags: cephmds.RequestFlagWantDentry, Args: cephfsOpenArgs(cephOpenCreate|cephOpenExclusive|cephOpenReadWrite, 0o644, 0), Path: path}
}

func (sc *replayScenario) mkdirRequest(path cephmds.FilePath) mds.Request {
	return mds.Request{Op: cephmds.OpMkdir, Flags: cephmds.RequestFlagWantDentry, Args: cephfsMkdirArgs(0o40755), Path: path}
}

// closeCreated closes the read-write handle a CREATE opened, as an
// application would, on the rank that answered it.
func (sc *replayScenario) closeCreated(t *testing.T, e *replayRequestEvidence) {
	t.Helper()
	a := sc.agent(e.FinalRank)
	a.open(e.TargetIno, cephFileModeRDWR)
	if _, _, err := a.close(e.TargetIno, cephFileModeRDWR); err != nil {
		t.Fatal("close created file", e.Name, err)
	}
}

func (sc *replayScenario) created(t *testing.T, first, safe mds.Reply, trace cephmds.Trace, e *replayRequestEvidence, name string) uint64 {
	t.Helper()
	if first.Result != 0 || safe.Result != 0 || trace.Target == nil || trace.DentryName != name {
		t.Fatalf("%s differs: %+v", e.Name, e)
	}
	if e.Op == cephmds.OpCreate {
		if e.ExtraIno != trace.Target.Ino {
			t.Fatalf("%s extra inode differs: %+v", e.Name, e)
		}
		sc.closeCreated(t, e)
	}
	return trace.Target.Ino
}

func (sc *replayScenario) mkdir(t *testing.T, rank int32, parent uint64, name string) uint64 {
	t.Helper()
	first, safe, trace, e := sc.send(t, rank, "mkdir "+name, sc.mkdirRequest(cephmds.FilePath{Ino: parent, Path: name}), 0)
	return sc.created(t, first, safe, trace, e, name)
}

func (sc *replayScenario) create(t *testing.T, rank int32, parent uint64, name string) uint64 {
	t.Helper()
	first, safe, trace, e := sc.send(t, rank, "create "+name, sc.createRequest(cephmds.FilePath{Ino: parent, Path: name}), 0)
	return sc.created(t, first, safe, trace, e, name)
}

// settle waits until the agents hold every listed inode's cap only on rank
// to, with no unapplied pushes.
func (sc *replayScenario) settle(t *testing.T, to int32, inos []uint64) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		done := true
		for _, ino := range inos {
			for _, rank := range sc.ranks {
				c, _ := sc.agent(rank).cap(ino)
				if rank == to {
					done = done && c.CapID != 0 && !c.Exported && !c.Released
				} else {
					done = done && c.CapID == 0
				}
			}
		}
		for _, rank := range sc.ranks {
			done = done && sc.agent(rank).snapshot().Pending == 0
		}
		if done {
			return
		}
		if !pollAgain(deadline, 20*time.Millisecond) {
			t.Fatalf("caps of %v did not settle on rank %d: %v", inos, to, sc.snapshots())
		}
	}
}

func (sc *replayScenario) migrationMarks() map[int32]int {
	marks := map[int32]int{}
	for _, rank := range sc.ranks {
		marks[rank] = len(sc.agent(rank).snapshot().Migrations)
	}
	return marks
}

func (sc *replayScenario) migrationSince(marks map[int32]int) []cephfsMigrationEvent {
	var out []cephfsMigrationEvent
	for _, rank := range sc.ranks {
		out = append(out, sc.agent(rank).snapshot().Migrations[marks[rank]:]...)
	}
	return out
}

func (sc *replayScenario) agentCaps(inos ...uint64) map[string][]cephfsCap {
	out := map[string][]cephfsCap{}
	for _, rank := range sc.ranks {
		for _, ino := range inos {
			if c, ok := sc.agent(rank).cap(ino); ok && c.CapID != 0 {
				out[fmt.Sprintf("rank%d", rank)] = append(out[fmt.Sprintf("rank%d", rank)], c)
			}
		}
	}
	return out
}

func (sc *replayScenario) migrate(t *testing.T, target string, to int32, inos []uint64) *replayMigrationEvidence {
	t.Helper()
	e := &replayMigrationEvidence{Target: target, ToRank: to}
	sc.migrations = append(sc.migrations, e)
	marks := sc.migrationMarks()
	e.Pin = sc.native(t, "pin", target, strconv.Itoa(int(to))).Pin
	placed := sc.native(t, "placement", target, strconv.Itoa(int(to)))
	e.Placement = placed.Placement
	if !placed.Placement.Converged {
		t.Fatalf("subtree %s did not converge on rank %d: %+v", target, to, placed.Views)
	}
	if s := placed.view(to).subtree(sc.dirPath + "/" + target); s == nil || !s.IsAuth || s.AuthFirst != int(to) || s.ExportPin != int(to) {
		t.Fatalf("rank %d does not report the pinned subtree %s: %+v", to, target, s)
	}
	begin := time.Now()
	sc.settle(t, to, inos)
	e.SettledMillis, e.MigrationEvents, e.AgentCapsAfter = time.Since(begin).Milliseconds(), sc.migrationSince(marks), sc.agentCaps(inos...)
	return e
}

func (sc *replayScenario) openSessionsOnThreeRanks(t *testing.T) {
	for _, rank := range sc.ranks {
		target := sc.topo.Ranks[rank].target(sc.fresh.FSCID, rank)
		var err error
		if sc.conns[rank], err = mds.Open(sc.ctx, sc.client, target); err != nil {
			t.Fatal("open explicit MDS target of rank", rank, err)
		}
		if sc.sessions[rank], err = sc.conns[rank].OpenSession(sc.ctx, sc.options); err != nil {
			t.Fatal("open CephFS session on rank", rank, err)
		}
		sc.agents.start(sc.ctx, rank, sc.sessions[rank])
		e := describeMDSSession(fmt.Sprintf("rank%d", rank), sc.identity, sc.sessions[rank])
		sc.opens[rank] = &e
		status := sc.sessions[rank].Status()
		if status.State != mds.SessionOpen || status.GlobalID != sc.gid || status.Target != target || status.PushSequence != 0 {
			t.Fatalf("rank %d session differs: %+v", rank, status)
		}
		for _, bit := range []uint{7, 9, ceph.CephFSFeatureMultiReconnect, 18, 19, 20} {
			if !mds.FeatureBitsetHas(status.Open.SupportedFeatures, bit) {
				t.Fatal("MDS OPEN lacks a feature this acceptance relies on", rank, bit)
			}
		}
	}
	r := sc.observe(t)
	addresses := map[string]bool{}
	for rank, v := range r.Views {
		n := v.session(sc.gid)
		if err := checkNativeCephFSSession(n, sc.identity, sc.metadata); err != nil {
			t.Fatal("rank", rank, err)
		}
		if n.Caps != 0 || !strings.HasSuffix(n.Address, ":0/"+strconv.FormatUint(uint64(sc.cephfsNonce), 10)) {
			t.Fatalf("rank %d native session holds caps or lacks the shared nonce: %+v", rank, n)
		}
		addresses[n.Address] = true
	}
	if len(addresses) != 1 {
		t.Fatal("the ranks see different client address instances", addresses)
	}
	sc.facts["client"] = map[string]any{"global_id": sc.gid, "cephfs_nonce": sc.cephfsNonce, "native_address": slices.Collect(maps.Keys(addresses))[0]}
	sc.facts["startup_topology"] = r.Topology
}

func (sc *replayScenario) enableStandbyReplay(t *testing.T) {
	before := sc.nativeControl.topology
	r := sc.native(t, "replay-enable")
	e := r.ReplayEnable
	follower := r.Topology.spare()
	if follower.State != "up:standby-replay" || follower.Rank != 0 || follower.GID != before.spare().GID || follower.Nonce != before.spare().Nonce {
		t.Fatal("the standby does not follow rank 0", follower)
	}
	sc.facts["standby_replay"] = map[string]any{"standby": e.Standby, "follower": e.Follower, "polls": e.Polls, "waited_ms": e.WaitedMillis, "fsmap_epoch_before": before.FSMapEpoch,
		"fsmap_epoch_after": r.Topology.FSMapEpoch, "mdsmap_epoch_after": r.Topology.MDSMapEpoch}
	after := sc.observe(t)
	for rank, v := range after.Views {
		if n := v.session(sc.gid); checkNativeCephFSSession(n, sc.identity, sc.metadata) != nil {
			t.Fatal("a session changed when standby replay was enabled", rank, n)
		}
	}
}

func (sc *replayScenario) forwardChainAcrossRanks(t *testing.T) {
	sc.dirIno = sc.mkdir(t, 0, 1, sc.plan.Directory)
	sc.chainIno = sc.mkdir(t, 0, sc.dirIno, "chain")
	sc.hopIno = sc.mkdir(t, 0, sc.chainIno, "hop")
	sc.chainAnchor = sc.create(t, 0, sc.hopIno, "anchor")
	sc.inos["chain/hop/anchor"] = sc.chainAnchor
	sc.migrate(t, "chain", 1, []uint64{sc.hopIno, sc.chainAnchor})
	sc.migrate(t, "chain/hop", 2, []uint64{sc.chainAnchor})
	before := sc.observe(t)
	// The full path from the root makes rank 0 walk to the chain's
	// dirfrag, whose authority is rank 1; rank 1 walks on to hop's
	// dirfrag, whose authority is rank 2 (MDCache::path_traverse forwards
	// to the dirfrag authority it knows).
	var chained []*replayRequestEvidence
	for _, request := range []struct {
		name string
		req  mds.Request
	}{
		{"forwarded-file", sc.createRequest(cephmds.FilePath{Ino: 1, Path: sc.plan.Directory + "/chain/hop/forwarded-file"})},
		{"forwarded-dir", sc.mkdirRequest(cephmds.FilePath{Ino: 1, Path: sc.plan.Directory + "/chain/hop/forwarded-dir"})},
	} {
		// The source's nonzero retry belongs to that rank. The explicit
		// forward API starts each destination at zero, as natively; peer
		// tests separately decode those complete wire envelopes. Here the
		// actual MDS chain and independent native final entries are checked.
		request.req.Retry = 3
		first, safe, trace, e := sc.send(t, 0, "chained "+request.name, request.req, 3)
		chained = append(chained, e)
		sc.chainFacts["requests"] = chained
		sc.inos["chain/hop/"+request.name] = sc.created(t, first, safe, trace, e, request.name)
		if e.InitialRetry != 3 || len(e.Hops) == 0 || e.FinalRank != 2 || e.Hops[len(e.Hops)-1].ForwardedTo != 2 {
			t.Fatalf("%s was not forwarded to rank 2: %+v", request.name, e)
		}
		for i, h := range e.Hops {
			if h.ForwardedCount != int32(i+1) || h.ResubmittedTID != e.Transaction {
				t.Fatalf("forward count or TID of %s hop %d differs: %+v", request.name, i, h)
			}
		}
	}
	after := sc.observe(t)
	b, a := sc.forwards(before), sc.forwards(after)
	hopsFrom := make([]uint64, len(sc.ranks))
	for _, e := range chained {
		for _, h := range e.Hops {
			hopsFrom[h.FromRank]++
		}
	}
	sc.chainFacts["forward_counters"] = map[string]any{"before": b, "after": a, "go_hops_from_rank": hopsFrom}
	for _, rank := range sc.ranks {
		if a[rank]-b[rank] != hopsFrom[rank] {
			t.Fatalf("native forward counters differ from the forwards Go received: before %v after %v hops %v", b, a, hopsFrom)
		}
	}
	perRank := map[string]any{}
	sc.chainFacts["historic_ops"] = perRank // Preserve partial evidence before any assertion fails.
	historicLists := map[string]any{}
	sc.chainFacts["historic_lists"] = historicLists
	for _, rank := range sc.ranks {
		observation := sc.native(t, "ops", strconv.Itoa(int(rank)), strconv.FormatUint(sc.nativeControl.goGID, 10))
		recordChainedForwardList(historicLists, rank, chained, observation)
		list := observation.HistoricOps
		for _, e := range chained {
			op := sc.findOp(list, e.Transaction) // Exact owned GlobalID/TID prefix.
			if err := recordChainedForwardOp(perRank, rank, sc.nativeControl.goGID, sc.plan.Directory, e, op); err != nil {
				t.Fatal(err)
			}
		}
	}
	sc.chainFacts["historic_ops"] = perRank
	sc.chainFacts["listing"] = sc.listing(t, "chain/hop", map[string]uint64{"anchor": sc.chainAnchor, "forwarded-file": sc.inos["chain/hop/forwarded-file"],
		"forwarded-dir": sc.inos["chain/hop/forwarded-dir"]})
	sc.chainFacts["requests"] = chained
}

func (e *replayRequestEvidence) checkFrozen(resolved bool, flush uint64) error {
	if resolved {
		return errors.New("request resolved during the FLUSHMSG hold")
	}
	if len(e.Hops) == 0 || e.Hops[0].Arrival <= flush {
		return errors.New("missing forward after the exporter's FLUSHMSG")
	}
	if e.FinalRank != 1 {
		return fmt.Errorf("request finished on rank %d instead of the importer", e.FinalRank)
	}
	return nil
}

func TestCephFSFrozenMutationEvidence(t *testing.T) {
	for _, tc := range []struct {
		resolved bool
		arrival  uint64
		rank     int32
		want     string
	}{
		{true, 3, 1, "resolved during"},
		{false, 0, 0, "missing forward"},
		{false, 2, 1, "missing forward"},
		{false, 3, 0, "instead of the importer"},
		{false, 3, 1, ""},
	} {
		e := replayRequestEvidence{FinalRank: tc.rank}
		if tc.arrival != 0 {
			e.Hops = []ranksHop{{Arrival: tc.arrival}}
		}
		err := e.checkFrozen(tc.resolved, 2)
		if (err == nil) != (tc.want == "") || err != nil && !strings.Contains(err.Error(), tc.want) {
			t.Fatal(tc, err)
		}
	}
}

func (sc *replayScenario) inflightMutationDuringExport(t *testing.T) {
	sc.inflightIno = sc.mkdir(t, 0, sc.dirIno, "inflight")
	sc.inflightAnchor = sc.create(t, 0, sc.inflightIno, "anchor")
	sc.inos["inflight/anchor"] = sc.inflightAnchor
	before := sc.observe(t)
	marks := sc.migrationMarks()
	flushMark := len(sc.agent(0).snapshot().Flushes)
	received, release := sc.agent(0).holdNextFlush(20 * time.Second)
	defer release()
	type pinResult struct {
		r   nativeMDSCephFSRanksReceipt
		err error
	}
	pinned := make(chan pinResult, 1)
	sc.inflight.PinStarted = time.Now()
	go func() {
		r, err := sc.nativeControl.request(sc.ctx, "pin", "inflight", "1")
		pinned <- pinResult{r, err}
	}()
	select {
	case <-received:
	case <-time.After(45 * time.Second):
		t.Fatal("the exporter's FLUSHMSG did not reach rank 0's session")
	}
	f := sc.agent(0).snapshot().Flushes[flushMark]
	sc.inflight.FlushArrival, sc.inflight.FlushSequence, sc.inflight.FlushReceived = f.Arrival, f.Sequence, f.Received
	sc.inflight.FlushAfterPinMs = f.Received.Sub(sc.inflight.PinStarted).Milliseconds()
	// The subtree is frozen now (Migrator::export_frozen flushes the
	// client sessions after the freeze) and the export waits for this
	// session's acknowledgement.
	type held struct {
		call *mds.RequestCall
		e    *replayRequestEvidence
		name string
	}
	var calls []held
	for _, h := range []struct {
		name string
		req  mds.Request
	}{
		{"held-file", sc.createRequest(cephmds.FilePath{Ino: sc.inflightIno, Path: "held-file"})},
		{"held-dir", sc.mkdirRequest(cephmds.FilePath{Ino: sc.inflightIno, Path: "held-dir"})},
	} {
		call, e := sc.submit(t, 0, "frozen "+h.name, h.req)
		sc.inflight.SubmittedAfterMs = append(sc.inflight.SubmittedAfterMs, time.Since(f.Received).Milliseconds())
		calls = append(calls, held{call, e, h.name})
	}
	// Neither call may resolve for the entire observation interval while
	// the exporter's FLUSHMSG acknowledgement remains withheld.
	time.Sleep(500 * time.Millisecond)
	probe, stop := context.WithCancel(sc.ctx)
	stop()
	for _, h := range calls {
		_, err := h.call.Wait(probe)
		sc.inflight.ResolvedInHold = append(sc.inflight.ResolvedInHold, !errors.Is(err, context.Canceled))
	}
	sc.inflight.ReleasedAt = time.Now()
	release()
	var pin pinResult
	select {
	case pin = <-pinned:
	case <-time.After(110 * time.Second):
		t.Fatal("native pin did not finish")
	}
	if pin.err != nil || pin.r.Pin == nil || pin.r.Pin.State != "applied" {
		t.Fatal("native pin of the in-flight directory failed", pin.err, pin.r.Pin)
	}
	e := &replayMigrationEvidence{Target: "inflight", ToRank: 1, Pin: pin.r.Pin}
	placed := sc.native(t, "placement", "inflight", "1")
	e.Placement = placed.Placement
	if !placed.Placement.Converged {
		t.Fatal("the in-flight directory did not converge on rank 1", placed.Views)
	}
	for i, h := range calls {
		first, safe, trace := sc.finish(t, 0, h.call, h.e, 2)
		sc.inos["inflight/"+h.name] = sc.created(t, first, safe, trace, h.e, h.name)
		outcome := fmt.Sprintf("answered by rank %d after %d forward(s)", h.e.FinalRank, len(h.e.Hops))
		sc.inflight.Outcomes = append(sc.inflight.Outcomes, outcome)
		if err := h.e.checkFrozen(sc.inflight.ResolvedInHold[i], f.Arrival); err != nil {
			t.Fatalf("%s: %v: %+v", h.name, err, h.e)
		}
		sc.inflight.ForwardArrivals = append(sc.inflight.ForwardArrivals, h.e.Hops[0].Arrival)
	}
	sc.settle(t, 1, []uint64{sc.inflightAnchor})
	e.MigrationEvents, e.AgentCapsAfter = sc.migrationSince(marks), sc.agentCaps(sc.inflightAnchor)
	for _, m := range e.MigrationEvents {
		if m.Op == cephmds.CapOpExport && m.Ino == sc.inflightAnchor && m.Rank == 0 {
			sc.inflight.ExportArrival = m.Arrival
			if m.Arrival <= f.Arrival {
				t.Fatal("EXPORT arrived before the held FLUSHMSG", m, f)
			}
		}
	}
	sc.inflight.Migration = e
	sc.migrations = append(sc.migrations, e)
	after := sc.observe(t)
	sc.facts["inflight_counters"] = map[string]any{"forward_before": sc.forwards(before), "forward_after": sc.forwards(after), "num_caps_before": sc.numCaps(before), "num_caps_after": sc.numCaps(after)}
	f = sc.agent(0).snapshot().Flushes[flushMark]
	sc.inflight.HeldFor = f.HeldFor
	if f.Error != "" || f.Acked.Before(sc.inflight.ReleasedAt) || f.Sequence != f.AgentPushes {
		t.Fatal("held FLUSHMSG acknowledgement differs", f)
	}
	sc.inflight.Rank0Ops, sc.inflight.Rank1Ops = sc.ops(t, 0), sc.ops(t, 1)
	for _, h := range calls {
		sc.facts["inflight_op_rank0_"+h.name], sc.facts["inflight_op_rank1_"+h.name] = sc.findOp(sc.inflight.Rank0Ops, h.e.Transaction), sc.findOp(sc.inflight.Rank1Ops, h.e.Transaction)
	}
	sc.inflight.Listing = sc.listing(t, "inflight", map[string]uint64{"anchor": sc.inflightAnchor, "held-file": sc.inos["inflight/held-file"], "held-dir": sc.inos["inflight/held-dir"]})
}

func (sc *replayScenario) standbyReplayTakeoverResubmit(t *testing.T) {
	sc.replayIno = sc.mkdir(t, 0, sc.dirIno, "replay")
	for _, name := range []string{"safe-0", "safe-1"} {
		sc.inos["replay/"+name] = sc.create(t, 0, sc.replayIno, name)
	}
	pause := sc.native(t, "log-pause")
	sc.takeover.Pause = pause.Runtime
	// Requests answered unsafe while rank 0's journal is paused: their
	// journal entries never reach RADOS, so the follower cannot replay them.
	type pending struct {
		call  *mds.RequestCall
		e     *replayRequestEvidence
		name  string
		ino   uint64
		first mds.Reply
	}
	var held []*pending
	for _, h := range []struct {
		name string
		req  mds.Request
	}{
		{"inflight-file", sc.createRequest(cephmds.FilePath{Ino: sc.replayIno, Path: "inflight-file"})},
		{"inflight-dir", sc.mkdirRequest(cephmds.FilePath{Ino: sc.replayIno, Path: "inflight-dir"})},
	} {
		call, e := sc.submit(t, 0, "paused "+h.name, h.req)
		waitCtx, stop := context.WithTimeout(sc.ctx, 30*time.Second)
		first, err := call.Wait(waitCtx)
		stop()
		if err != nil || first.Safe || first.Result != 0 {
			t.Fatalf("%s was not answered unsafe while the journal was paused: %v %+v", h.name, err, first)
		}
		e.FirstMicros, e.FirstOp, e.FirstSafe, e.FirstResult, e.FirstArrival = first.Received.Sub(e.submitted).Microseconds(), first.Op, first.Safe, first.Result, first.Arrival
		trace, _, err := sc.agent(0).applyReply(e.Name, first)
		if err != nil || trace.Target == nil || trace.DentryName != h.name {
			t.Fatal("unsafe reply trace differs", h.name, err)
		}
		e.TargetIno, e.DentryName = trace.Target.Ino, trace.DentryName
		p := &pending{call, e, h.name, trace.Target.Ino, first}
		if h.name == "inflight-file" {
			if !cephfsCreated(first.Extra, p.ino) {
				t.Fatal("unsafe create extra differs", first.Extra)
			}
			e.ExtraIno = p.ino
			sc.closeCreated(t, e)
		}
		held = append(held, p)
	}
	if err := sc.sessions[0].FlushJournal(sc.ctx); err != nil {
		t.Fatal(err)
	}
	flushed := time.Now()
	// The MDS side of the window (ceph-testcontainers-go v0.3.0 unsafe
	// receipt): two dump_ops_in_flight samples of rank 0, at least 3 s
	// apart and from the same daemon GID, hold both held requests after
	// early_replied, at the journal submission and not journal_committed.
	sampleInFlight := func(t *testing.T) mdsUnsafeWindowSample {
		t.Helper()
		sent := time.Now()
		r := sc.native(t, "ops-in-flight", "0", strconv.FormatUint(sc.nativeControl.goGID, 10))
		return mdsUnsafeWindowSample{MDSGID: r.OpsDaemon.GID, SentAt: sent, ReturnedAt: time.Now(), Ops: r.InFlightOps}
	}
	wantHeld := map[uint64]string{}
	for _, p := range held {
		wantHeld[p.e.Transaction] = mdsRequestUnsafe
	}
	window, err := awaitMDSUnsafeWindow(t, sampleInFlight, sc.nativeControl.goGID, wantHeld)
	sc.takeover.UnsafeWindow = &window
	if err != nil {
		t.Fatal(err)
	}
	if window.Second.MDSGID != sc.nativeControl.topology.Ranks[0].GID {
		t.Fatalf("the unsafe window was sampled on MDS %d, not rank 0's %d", window.Second.MDSGID, sc.nativeControl.topology.Ranks[0].GID)
	}
	sc.takeover.UnsafeAfterFlushMillis = time.Since(flushed).Milliseconds()
	probe, stop := context.WithCancel(sc.ctx)
	stop()
	for _, p := range held {
		_, err := p.call.WaitSafe(probe)
		still := errors.Is(err, context.Canceled)
		sc.takeover.StillUnsafe = append(sc.takeover.StillUnsafe, still)
		if !still {
			t.Fatal("a request became safe while the journal was paused", p.name, err)
		}
	}
	before := sc.observe(t)
	sc.takeover.NativeCapsBefore = sc.numCaps(before)
	for _, rank := range []int32{1, 2} {
		sc.takeover.OthersStatus[0] = append(sc.takeover.OthersStatus[0], sc.sessions[rank].Status())
		sc.takeover.OthersResumes[0] = append(sc.takeover.OthersResumes[0], sc.conns[rank].Resumes())
	}
	armed := sc.native(t, "takeover-arm").Takeover
	sc.takeover.Armed, sc.takeover.Follower, sc.takeover.Others = armed.Armed, armed.Standby, armed.Others
	if !armed.Follow || armed.Standby.State != "up:standby-replay" {
		t.Fatal("the armed spare is not the standby-replay follower", armed.Standby)
	}
	lost, lostConn := sc.sessions[0], sc.conns[0]
	lostSeen := make(chan time.Time, 1)
	go func() {
		<-lost.Done()
		lostSeen <- time.Now()
	}()
	sc.takeover.FireStarted = time.Now()
	afterFire := func(at time.Time) int64 { return at.Sub(sc.takeover.FireStarted).Milliseconds() }
	if _, err := sc.nativeControl.request(sc.ctx, "takeover-fire"); err != nil {
		t.Fatal("native MDS fail", err)
	}
	sc.takeover.FireAcked = time.Now()
	sc.takeover.FireAckMillis = afterFire(sc.takeover.FireAcked)
	var lostAt time.Time
	select {
	case lostAt = <-lostSeen:
	case <-time.After(45 * time.Second):
		t.Fatal("the rank-0 session did not end after its daemon failed")
	}
	status := lost.Status()
	sc.takeover.LostAfterFireMillis, sc.takeover.LostError, sc.takeover.LostGeneration = afterFire(lostAt), describeRecoveryError(lost.Err()), status.Generation
	if status.State != mds.SessionLost {
		t.Fatalf("rank-0 session ended %d, not Lost: %v", status.State, lost.Err())
	}
	for _, p := range held {
		_, err := p.call.WaitSafe(probe)
		sc.takeover.InflightOutcome = append(sc.takeover.InflightOutcome, describeRecoveryError(err))
		var unknown *messenger.OutcomeUnknownError
		if !errors.As(err, &unknown) {
			t.Fatal("paused request did not end with an unknown outcome", p.name, err)
		}
	}
	previous := sc.agent(0)
	select {
	case <-previous.done:
	case <-time.After(10 * time.Second):
		t.Fatal("rank-0 agent did not observe the lost session")
	}
	sc.lostAgents = append(sc.lostAgents, previous)
	sc.takeover.StateFirstSeenMillis = map[string]int64{}
	record := func(r0 *nativeMDSCephFSRanksDaemon, s nativeMDSCephFSRanksStatus) {
		at := afterFire(time.Now())
		sc.takeover.Timeline = append(sc.takeover.Timeline, replayStatusSample{AfterFireMillis: at, FSMapEpoch: s.Topology.FSMapEpoch, MDSMapEpoch: s.Topology.MDSMapEpoch,
			Ranks: s.Topology.Ranks, Followers: s.Topology.Followers, Standbys: s.Topology.Standbys, Failed: s.Topology.Failed, ArmedPresent: s.ArmedPresent})
		if r0 != nil && r0.GID == armed.Standby.GID {
			if _, seen := sc.takeover.StateFirstSeenMillis[r0.State]; !seen {
				sc.takeover.StateFirstSeenMillis[r0.State] = at
			}
		}
		for _, f := range s.Topology.Followers {
			if _, seen := sc.takeover.StateFirstSeenMillis["follower:"+f.Name]; !seen {
				sc.takeover.StateFirstSeenMillis["follower:"+f.Name] = at
			}
		}
	}
	transition := rankTakeover{native: sc.nativeControl, armed: armed, record: record}
	newRank0 := transition.awaitReconnect(t, sc.ctx)
	sc.takeover.ReconnectTarget = newRank0.target(sc.fresh.FSCID, 0)
	state := takeoverState(t, lostConn, previous, sc.realms)
	sc.takeover.ReconnectCaps, sc.takeover.ReconnectRealms = state.Caps, state.Realms
	resubmit := []*mds.RequestCall{held[0].call, held[1].call}
	state.Resubmit = resubmit
	reconnectStarted := time.Now()
	sc.takeover.ReconnectAfterFireMillis = afterFire(reconnectStarted)
	reconnect := cephfsReconnect{client: sc.client, target: sc.takeover.ReconnectTarget, lost: lost, state: state, options: sc.options}
	session, calls, err := reconnect.open(sc.ctx, &sc.conns[0])
	sc.takeover.ReconnectMicros = time.Since(reconnectStarted).Microseconds()
	if err != nil {
		t.Fatal("CephFS reconnect to the follower", err)
	}
	sc.sessions[0] = session
	sc.agents.startFrom(sc.ctx, 0, session, previous)
	reopened := describeMDSSession("rank0-reconnected", sc.identity, session)
	sc.takeover.Reopened = &reopened
	st := session.Status()
	if st.State != mds.SessionOpen || st.ReconnectedFrom != sc.takeover.LostGeneration || st.GlobalID != sc.gid || len(calls) != len(resubmit) {
		t.Fatalf("reconnected rank-0 session differs: %+v", st)
	}
	for i, call := range calls {
		p := held[i]
		e := &replayRequestEvidence{Name: "resubmitted " + p.name, Op: p.e.Op, Transaction: call.Transaction(), StartRank: 0, FinalRank: 0, ResubmittedBy: "ReconnectSession", submitted: reconnectStarted}
		sc.requests = append(sc.requests, e)
		if call.Transaction() != p.call.Transaction() {
			t.Fatal("resubmitted call changed its TID")
		}
		first, safe, trace := sc.finish(t, 0, call, e, 0)
		// A REPLAY request is answered without a trace
		// (Server::reply_client_request); a CREATE's extra still names
		// its inode. The native listing below checks every inode.
		ino := e.ExtraIno
		if trace.Target != nil {
			ino = trace.Target.Ino
		}
		sc.facts["replayed_reply_"+p.name] = map[string]any{"traceless": !first.IsDentry && !first.IsTarget, "extra_ino": e.ExtraIno, "op": first.Op, "safe_first": first.Safe}
		if first.Result != 0 || safe.Result != 0 || ino != 0 && ino != p.ino {
			t.Fatalf("resubmitted %s did not complete with the unsafe reply's inode %d: %+v", p.name, p.ino, e)
		}
		sc.inos["replay/"+p.name] = p.ino
	}
	adopted, active := transition.adopt(t, sc.ctx)
	sc.takeover.ActiveAfterFireMillis = afterFire(active)
	sc.takeover.Adopted, sc.takeover.OldFencing = adopted.Adopted, adopted.OldFencing
	sc.takeover.AdoptPolls = adopted.AdoptPolls
	after := sc.observe(t)
	sc.takeover.NativeCapsAfter = sc.numCaps(after)
	sc.takeover.NativeRank0After = after.view(0).session(sc.gid)
	if err := checkNativeCephFSSession(sc.takeover.NativeRank0After, sc.identity, sc.metadata); err != nil || sc.takeover.NativeRank0After.Address != before.view(0).session(sc.gid).Address {
		t.Fatal("the reconnected session is not open on the new rank-0 daemon at the same address", err, sc.takeover.NativeRank0After)
	}
	for i, rank := range []int32{1, 2} {
		sc.takeover.OthersStatus[1] = append(sc.takeover.OthersStatus[1], sc.sessions[rank].Status())
		sc.takeover.OthersResumes[1] = append(sc.takeover.OthersResumes[1], sc.conns[rank].Resumes())
		b, a := sc.takeover.OthersStatus[0][i], sc.takeover.OthersStatus[1][i]
		if a.State != mds.SessionOpen || a.Generation != b.Generation || sc.takeover.OthersResumes[1][i] != sc.takeover.OthersResumes[0][i] ||
			sc.takeover.NativeCapsAfter[rank] != sc.takeover.NativeCapsBefore[rank] {
			t.Fatalf("rank %d was affected by the rank-0 takeover: %+v %+v", rank, b, a)
		}
	}
	sc.takeover.Rank0Ops = sc.ops(t, 0)
	for _, p := range held {
		op := sc.findOp(sc.takeover.Rank0Ops, p.call.Transaction())
		sc.facts["replayed_op_"+p.name] = op
		if op == nil || !strings.Contains(op.Description, "REPLAY") {
			t.Fatal("the new rank-0 daemon did not execute the resubmitted request with REPLAY", p.name, op)
		}
	}
	first, _, trace, _ := sc.send(t, 0, "getattr "+sc.plan.Directory+" after takeover", mds.Request{Op: cephmds.OpGetattr, Args: cephfsGetattrArgs(cephStatAll),
		Path: cephmds.FilePath{Ino: sc.dirIno}}, 0)
	if first.Result != 0 || trace.Target == nil || trace.Target.Ino != sc.dirIno {
		t.Fatal("getattr on the new rank-0 daemon differs")
	}
	sc.takeover.Listing = sc.listing(t, "replay", map[string]uint64{"safe-0": sc.inos["replay/safe-0"], "safe-1": sc.inos["replay/safe-1"], "inflight-file": sc.inos["replay/inflight-file"],
		"inflight-dir": sc.inos["replay/inflight-dir"]})
	sc.takeover.MDSDials = sc.dials.attempts()
}

func (sc *replayScenario) cleanupRestorePinsUnlinkReleaseClose(t *testing.T) {
	begin := time.Now()
	defer func() { sc.caseTimes["cleanup_restore_pins_unlink_release_close"] = time.Since(begin).Milliseconds() }()
	for _, target := range []string{"chain/hop", "chain", "inflight"} {
		r := sc.native(t, "pin-restore", target)
		sc.facts["pin_restore_"+target] = r.Pin
		if r.Pin.Value != "-1" {
			t.Fatal("pin baseline of", target, "is not -1:", r.Pin)
		}
	}
	remove := func(rank int32, parent uint64, name string, op uint32) {
		first, safe, _, e := sc.send(t, rank, "remove "+name, mds.Request{Op: op, Path: cephmds.FilePath{Ino: parent, Path: name}}, 3)
		if first.Result != 0 || safe.Result != 0 {
			t.Fatalf("remove %s differs: %+v", name, e)
		}
	}
	unlink, rmdir := cephmds.OpUnlink, cephmds.OpRmdir
	remove(2, sc.hopIno, "anchor", unlink)
	remove(2, sc.hopIno, "forwarded-file", unlink)
	remove(2, sc.hopIno, "forwarded-dir", rmdir)
	remove(1, sc.chainIno, "hop", rmdir)
	remove(0, sc.dirIno, "chain", rmdir)
	remove(1, sc.inflightIno, "anchor", unlink)
	remove(1, sc.inflightIno, "held-file", unlink)
	remove(1, sc.inflightIno, "held-dir", rmdir)
	remove(0, sc.dirIno, "inflight", rmdir)
	for _, name := range []string{"safe-0", "safe-1", "inflight-file"} {
		remove(0, sc.replayIno, name, unlink)
	}
	remove(0, sc.replayIno, "inflight-dir", rmdir)
	remove(0, sc.dirIno, "replay", rmdir)
	remove(0, 1, sc.plan.Directory, rmdir)
	st := sc.native(t, "stat", "dir").Native.Stat
	if st.Exists || st.Errno != 2 {
		t.Fatal("native stat still finds the owned directory", st)
	}
	before := sc.numCaps(sc.observe(t))
	for _, rank := range sc.ranks {
		cephfsConsumer{session: sc.sessions[rank], agent: sc.agent(rank)}.release(t, sc.ctx)
	}
	samples := waitForRankReleases(t, sc.ctx, sc.gid, sc.ranks, before[:], sc.observe)
	sc.facts["num_caps_before_after_release"] = samples
	if last := samples[len(samples)-1]; slices.Max(last) != 0 {
		t.Fatal("native num_caps did not reach zero after the release", samples)
	}
	for _, rank := range sc.ranks {
		cephfsConsumer{session: sc.sessions[rank], agent: sc.agent(rank)}.close(t, sc.ctx)
	}
	r := sc.observe(t)
	for rank := range r.Views {
		if r.Views[rank].session(sc.gid) != nil {
			t.Fatal("closed session remains in the native session map of rank", rank)
		}
	}
	if sc.dials.OSD.Load() != 0 {
		t.Fatal("the client dialed an OSD")
	}
	var kinds []string
	for _, s := range sc.snapshots() {
		for _, rec := range s.Records {
			kinds = append(kinds, rec.Kind)
		}
	}
	slices.SortFunc(kinds, cmp.Compare[string])
	sc.facts["agent_record_kinds"] = slices.Compact(kinds)
}

// Preserve the entire bounded owned list, expected IDs and retention scope
// before checking any entry; nil matches cannot erase what was observed.
func recordChainedForwardList(lists map[string]any, rank int32, requests []*replayRequestEvidence, observed nativeMDSCephFSRanksReceipt) {
	tids := make([]uint64, len(requests))
	for i, e := range requests {
		tids[i] = e.Transaction
	}
	lists[fmt.Sprintf("rank%d", rank)] = map[string]any{"expected_tids": tids, "owned_ops": observed.HistoricOps, "coverage": observed.HistoryCoverage,
		"daemon": observed.OpsDaemon, "observed_utc": observed.ObservedUTC}
}

// Record before validation so a failing rank/TID retains both its missing or
// malformed entry and every earlier rank's proof in the public result.
func recordChainedForwardOp(perRank map[string]any, rank int32, gid uint64, directory string, e *replayRequestEvidence, op *nativeMDSCephFSHistoricOp) error {
	perRank[fmt.Sprintf("rank%d/%s", rank, e.Name)] = op
	visited := rank == e.StartRank || rank == e.FinalRank || slices.ContainsFunc(e.Hops, func(h ranksHop) bool { return h.FromRank == rank || h.ForwardedTo == rank })
	if !visited {
		return nil
	}
	operation := "create"
	if e.Op == cephmds.OpMkdir {
		operation = "mkdir"
	}
	path := "/" + directory + "/chain/hop/" + strings.TrimPrefix(e.Name, "chained ") + " "
	prefix := fmt.Sprintf("client_request(client.%d:%d ", gid, e.Transaction)
	if op == nil || !strings.HasPrefix(op.Description, prefix) || !strings.Contains(op.Description, " "+operation+" ") || !strings.Contains(op.Description, path) || strings.Contains(op.Description, "REPLAY") {
		return fmt.Errorf("native rank %d lacks this original forwarded operation: %+v", rank, op)
	}
	// Pinned MClientRequest.h emits RETRY iff ext_num_retry is nonzero.
	// The parsed native destination must therefore show no RETRY field.
	if rank == e.StartRank && !strings.Contains(op.Description, " RETRY=3 ") || rank != e.StartRank && strings.Contains(op.Description, " RETRY=") {
		return fmt.Errorf("native retry counter was not reset on rank %d: %+v", rank, op)
	}
	return nil
}

func TestChainedForwardFailureRetainsPartialNativeEvidence(t *testing.T) {
	e := &replayRequestEvidence{Name: "chained forwarded-dir", Op: cephmds.OpMkdir, Transaction: 6, InitialRetry: 3, StartRank: 0, FinalRank: 2,
		Hops: []ranksHop{{FromRank: 0, ForwardedTo: 1}, {FromRank: 1, ForwardedTo: 2}}}
	perRank := map[string]any{}
	facts := map[string]any{"historic_ops": perRank, "requests": []*replayRequestEvidence{e}}
	lists := map[string]any{}
	facts["historic_lists"] = lists
	other := nativeMDSCephFSHistoricOp{Description: "client_request(client.7:5 create /earlier)"}
	recordChainedForwardList(lists, 1, []*replayRequestEvidence{e}, nativeMDSCephFSRanksReceipt{HistoricOps: []nativeMDSCephFSHistoricOp{other},
		HistoryCoverage: &nativeMDSCephFSRanksHistoryCoverage{Size: 256, Duration: 600, TotalOps: 25}})
	source := &nativeMDSCephFSHistoricOp{Description: "client_request(client.7:6 mkdir #0x1/owned/chain/hop/forwarded-dir stamp RETRY=3 caller)"}
	if err := recordChainedForwardOp(perRank, 0, 7, "owned", e, source); err != nil {
		t.Fatal(err)
	}
	if err := recordChainedForwardOp(perRank, 1, 7, "owned", e, nil); err == nil {
		t.Fatal("missing native operation accepted")
	}
	data, err := json.Marshal(facts)
	if err != nil || !strings.Contains(string(data), `"rank1/chained forwarded-dir":null`) || !strings.Contains(string(data), source.Description) || !strings.Contains(string(data), `"Transaction":6`) || !strings.Contains(string(data), `"expected_tids":[6]`) || !strings.Contains(string(data), other.Description) || !strings.Contains(string(data), `"TotalOps":25`) {
		t.Fatal("partial failure evidence was not serializable", string(data), err)
	}
	for _, description := range []string{
		"client_request(client.70:6 mkdir #0x1/owned/chain/hop/forwarded-dir stamp FWD=1 caller)",
		"client_request(client.7:60 mkdir #0x1/owned/chain/hop/forwarded-dir stamp FWD=1 caller)",
		"client_request(client.7:6 mkdir #0x1/owned/chain/hop/other stamp FWD=1 caller)",
		"client_request(client.7:6 mkdir #0x1/owned/chain/hop/forwarded-dir stamp FWD=1 RETRY=3 caller)",
		"client_request(client.7:6 mkdir #0x1/owned/chain/hop/forwarded-dir stamp FWD=1 REPLAY caller)",
	} {
		if err := recordChainedForwardOp(perRank, 1, 7, "owned", e, &nativeMDSCephFSHistoricOp{Description: description}); err == nil {
			t.Fatal("malformed native proof accepted", description)
		}
	}
	destination := &nativeMDSCephFSHistoricOp{Description: "client_request(client.7:6 mkdir #0x1/owned/chain/hop/forwarded-dir stamp FWD=1 caller)"}
	if err := recordChainedForwardOp(perRank, 1, 7, "owned", e, destination); err != nil {
		t.Fatal(err)
	}
}
