package integration_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"io"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/cephmsgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cephx"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

type nativeMDSCephFSRecoveryPlan struct {
	Directory        string   `json:"directory"`
	FlushPlain       []string `json:"flush_plain"`
	FlushRequested   []string `json:"flush_requested"`
	Fenced           string   `json:"fenced"`
	Held             string   `json:"held"`
	Boundary         string   `json:"boundary"`
	Replayed         string   `json:"replayed"`
	Unanswered       string   `json:"unanswered"`
	FencedPayloadHex string   `json:"fenced_payload_hex"`
}

type nativeMDSCephFSRecoveryOracle struct {
	nativeMDSCephFSOracle
	RecoveryIdentity string                      `json:"recovery_identity"`
	RecoveryCaps     map[string]string           `json:"recovery_caps"`
	RecoveryPlan     nativeMDSCephFSRecoveryPlan `json:"recovery_plan"`
	DataPool         int64                       `json:"data_pool"`
	DataPoolName     string                      `json:"data_pool_name"`
}

// nativeMDSCephFSDaemon is one MDS daemon incarnation as the fixture reports it.
type nativeMDSCephFSDaemon struct {
	Name        string `json:"name"`
	GID         uint64 `json:"gid"`
	Rank        int32  `json:"rank"`
	State       string `json:"state"`
	Incarnation int32  `json:"incarnation"`
	Endpoint    string `json:"endpoint"`
	Nonce       uint32 `json:"nonce"`
}

type nativeMDSCephFSTarget struct {
	Source  string                `json:"source_commit"`
	Token   string                `json:"token"`
	FSID    string                `json:"fsid"`
	FSCID   int32                 `json:"fscid"`
	FSName  string                `json:"fs_name"`
	MDS     nativeMDSCephFSDaemon `json:"mds"`
	Adopted int                   `json:"adopted_restarts"`
}

// readMDSCephFSTarget reads the owned rank-0 incarnation the fixture currently
// proves: the startup daemon, or the incarnation it adopted after the owned
// restart (same daemon name, new GID and nonce).
func readMDSCephFSTarget(dir string, fresh nativeMDSFresh) (nativeMDSCephFSTarget, error) {
	var target nativeMDSCephFSTarget
	if err := readMDSFreshJSON(filepath.Join(dir, "mds-cephfs-target.json"), &target); err != nil {
		return target, err
	}
	m := target.MDS
	if target.Source != mdsFreshSource || target.Token != fresh.Token || target.FSID != fresh.FSID || target.FSCID != fresh.FSCID || target.FSName != fresh.FSName ||
		m.Name != fresh.MDS.Name || m.Rank != 0 || m.State != "up:active" || m.GID == 0 || m.Nonce == 0 || m.Endpoint == "" || target.Adopted < 0 || target.Adopted > 1 ||
		target.Adopted == 0 && (m.GID != fresh.MDS.GID || m.Nonce != fresh.MDS.Nonce || m.Endpoint != fresh.MDS.Endpoint) ||
		target.Adopted == 1 && (m.GID == fresh.MDS.GID || m.Nonce == fresh.MDS.Nonce) {
		return target, errors.New("owned current MDS target differs from the fresh daemon")
	}
	return target, nil
}

type nativeMDSCephFSRestart struct {
	State          string                   `json:"state"`
	ArmRequestID   int64                    `json:"arm_request_id"`
	FireRequestID  int64                    `json:"fire_request_id"`
	AdoptRequestID int64                    `json:"adopt_request_id"`
	Armed          nativeMDSCephFSDaemon    `json:"armed"`
	ArmedAddresses []string                 `json:"armed_blocklist_addresses"`
	Output         string                   `json:"native_output"`
	Error          string                   `json:"error"`
	FireStartedUTC string                   `json:"fire_started_utc"`
	FiredUTC       string                   `json:"fired_utc"`
	Adopted        *nativeMDSCephFSDaemon   `json:"adopted"`
	AdoptedUTC     string                   `json:"adopted_utc"`
	OldFencing     []nativeMDSSessionsBlock `json:"old_incarnation_blocklist"`
	Pause          *nativeMDSCephFSPause    `json:"journal_pause"`
	Boundary       *nativeMDSCephFSBoundary `json:"boundary_op"`
}

// nativeMDSCephFSPause is the fixture's record of the runtime mds_log_pause on
// the armed incarnation (see mds_cephfs_recovery.go in the fixture).
type nativeMDSCephFSPause struct {
	State           string `json:"state"`
	RequestID       int64  `json:"request_id"`
	ScrubBefore     string `json:"scrub_status_before"`
	SetOutput       string `json:"set_output"`
	BarrierOutput   string `json:"barrier_output"`
	Readback        string `json:"readback"`
	AppliedUTC      string `json:"applied_utc"`
	ResumeRequestID int64  `json:"resume_request_id"`
	ResumeReadback  string `json:"resume_readback"`
	ResumedUTC      string `json:"resumed_utc"`
	ResumedBy       string `json:"resumed_by"`
	DiscardedUTC    string `json:"discarded_utc"`
	AdoptedReadback string `json:"adopted_readback"`
	Error           string `json:"error"`
}

// nativeMDSCephFSBoundary is one op-tracker read of the request the pause holds.
type nativeMDSCephFSBoundary struct {
	RequestID  int64                      `json:"request_id"`
	GlobalID   uint64                     `json:"global_id"`
	TID        uint64                     `json:"tid"`
	CheckedUTC string                     `json:"checked_utc"`
	InFlight   bool                       `json:"in_flight"`
	Held       bool                       `json:"held"`
	Op         *nativeMDSCephFSHistoricOp `json:"op"`
}

type nativeMDSCephFSHistoricOp struct {
	Description string   `json:"description"`
	InitiatedAt string   `json:"initiated_at"`
	Duration    float64  `json:"duration"`
	FlagPoint   string   `json:"flag_point"`
	Result      *int64   `json:"result"`
	Events      []string `json:"events"`
}

type nativeMDSCephFSRankStatus struct {
	FSMapEpoch     uint32                   `json:"fsmap_epoch"`
	MDSMapEpoch    uint32                   `json:"mdsmap_epoch"`
	Failed         []int                    `json:"failed"`
	Rank0          *nativeMDSCephFSDaemon   `json:"rank0"`
	Daemons        []nativeMDSCephFSDaemon  `json:"daemons"`
	Standbys       []nativeMDSCephFSDaemon  `json:"owned_standbys"`
	ArmedPresent   bool                     `json:"armed_gid_present"`
	ArmedBlocklist []nativeMDSSessionsBlock `json:"armed_blocklist"`
}

// mdsCephFSRecoveryControl drives the closed fixture control for this test.
// One request is outstanding at a time; the fixture slot is single-entry.
type mdsCephFSRecoveryControl struct {
	mu       sync.Mutex
	dir      string
	token    string
	fresh    nativeMDSFresh
	mds      nativeMDSCephFSDaemon
	last     int64
	goGIDs   map[uint64]bool
	receipts []nativeMDSCephFSReceipt
}

func (x *mdsCephFSRecoveryControl) request(ctx context.Context, action, arg string) (nativeMDSCephFSReceipt, error) {
	x.mu.Lock()
	defer x.mu.Unlock()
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
	x.receipts = append(x.receipts, result)
	f := x.fresh
	if result.Source != mdsFreshSource || result.Token != x.token || result.RequestID <= x.last || result.Action != action || result.FSID != f.FSID || result.FSCID != f.FSCID ||
		result.FSName != f.FSName || result.Rank != 0 || !result.Complete || result.Error != "" {
		return result, fmt.Errorf("native MDS CephFS recovery receipt scope differs: %s", result.Error)
	}
	x.last = result.RequestID
	expected := x.mds
	if action == "restart-adopt" {
		r := result.Restart
		if r == nil || r.State != "adopted" || r.Adopted == nil || r.Armed.GID != x.mds.GID || r.Pause != nil && (r.Pause.State != "discarded" && r.Pause.State != "resumed" || r.Pause.AdoptedReadback != "false") {
			return result, errors.New("native MDS restart adoption receipt differs")
		}
		a := *r.Adopted
		if a.Name != x.mds.Name || a.GID == x.mds.GID || a.Nonce == x.mds.Nonce || a.Nonce == 0 || a.Rank != 0 || a.State != "up:active" || a.Incarnation == x.mds.Incarnation {
			return result, errors.New("adopted MDS incarnation is not a new incarnation of the owned daemon")
		}
		expected = a
	}
	if result.MDSGID != expected.GID || result.MDSEndpoint != expected.Endpoint || result.MDSNonce != expected.Nonce || result.MDSIncarnation != expected.Incarnation {
		return result, errors.New("native MDS CephFS recovery receipt names a different MDS incarnation")
	}
	switch action {
	case "restart-fire", "restart-status":
		if result.Restart == nil || result.Restart.Armed.GID != x.mds.GID || action == "restart-status" && result.RankStatus == nil {
			return result, errors.New("native MDS restart receipt is incomplete")
		}
	default:
		if !result.IdentityChecked || result.Map == nil || result.DaemonEpoch < result.Map.Epoch {
			return result, errors.New("native MDS CephFS recovery receipt lacks its identity proof")
		}
	}
	switch action {
	case "observe":
		if strconv.FormatUint(result.GlobalID, 10) != arg || result.Sessions == nil {
			return result, errors.New("native MDS CephFS observation scope differs")
		}
	case "evict":
		m := result.Mutation
		if m == nil || m.Kind != "eviction" || m.State != "evicted" || m.Until == "" || m.Address == "" || strconv.FormatUint(m.GlobalID, 10) != arg {
			return result, errors.New("native MDS CephFS eviction receipt differs")
		}
	case "restart-arm":
		if result.Restart == nil || result.Restart.State != "armed" || result.Restart.Armed.GID != x.mds.GID || result.Restart.Armed.Nonce != x.mds.Nonce || len(result.Restart.ArmedAddresses) == 0 {
			return result, errors.New("native MDS restart arm receipt differs")
		}
	case "restart-pause":
		r := result.Restart
		if r == nil || r.State != "armed" || r.Armed.GID != x.mds.GID || r.Pause == nil || r.Pause.State != "applied" || r.Pause.Readback != "true" || r.Pause.ScrubBefore != "no active scrubs running" {
			return result, errors.New("native MDS journal pause receipt differs")
		}
	case "restart-inflight":
		r := result.Restart
		if r == nil || r.State != "armed" || r.Armed.GID != x.mds.GID || r.Pause == nil || r.Pause.State != "applied" || r.Boundary == nil ||
			arg != fmt.Sprintf("%d:%d", r.Boundary.GlobalID, r.Boundary.TID) || r.Boundary.InFlight != (r.Boundary.Op != nil) {
			return result, errors.New("native MDS in-flight receipt differs")
		}
	case "restart-resume":
		r := result.Restart
		if r == nil || r.State != "armed" || r.Armed.GID != x.mds.GID || r.Pause == nil || r.Pause.State != "resumed" || r.Pause.ResumeReadback != "false" {
			return result, errors.New("native MDS journal resume receipt differs")
		}
	case "recovery-ops":
		if strconv.FormatUint(result.GlobalID, 10) != arg {
			return result, errors.New("native MDS historic ops scope differs")
		}
	case "lock-inflight":
		if f := result.LockInFlight; f == nil || arg != fmt.Sprintf("%d:%d", f.GlobalID, f.TID) {
			return result, errors.New("native MDS in-flight lock receipt scope differs")
		}
	case "recovery-stat", "recovery-list", "recovery-write", "flock-ex-nb", "flock-sh-nb":
		if result.Native == nil || result.Native.NativeGlobalID == 0 || x.goGIDs[result.Native.NativeGlobalID] {
			return result, errors.New("native CephFS recovery oracle output missing or bound to a Go client")
		}
	}
	x.mds = expected
	return result, nil
}

func (x *mdsCephFSRecoveryControl) stat(ctx context.Context, target string) (nativeMDSCephFSStat, error) {
	r, err := x.request(ctx, "recovery-stat", target)
	if err != nil {
		return nativeMDSCephFSStat{}, err
	}
	if r.Native.Stat == nil {
		return nativeMDSCephFSStat{}, errors.New("native recovery stat missing")
	}
	return *r.Native.Stat, nil
}

// recoveryDial is one dial of an MDS endpoint by a recovery client.
type recoveryDial struct {
	At      time.Time
	Address string
	HeldFor time.Duration `json:",omitempty"`
	Err     string        `json:",omitempty"`
}

// recoveryDials relays and records MDS dials of one client, optionally
// holding the next one (a test-only control of the client's own dial path),
// and admits or refuses OSD dials.
type recoveryDials struct {
	osd      bool
	MDS, OSD atomic.Uint32
	mu       sync.Mutex
	mds      map[string]bool
	relays   []*testcluster.StreamRelay
	log      []recoveryDial
	hold     chan struct{}
	holding  chan struct{}
}

func newRecoveryDials(osd bool, endpoints ...string) *recoveryDials {
	d := &recoveryDials{osd: osd, mds: map[string]bool{}}
	for _, e := range endpoints {
		d.mds[e] = true
	}
	return d
}

func (d *recoveryDials) allowMDS(endpoint string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.mds[endpoint] = true
}

// armHold makes the next MDS dial wait until release is called (bounded to
// 10 s). holding closes when that dial starts waiting.
func (d *recoveryDials) armHold() (holding <-chan struct{}, release func()) {
	d.mu.Lock()
	defer d.mu.Unlock()
	hold, signal := make(chan struct{}), make(chan struct{})
	d.hold, d.holding = hold, signal
	var once sync.Once
	return signal, func() { once.Do(func() { close(hold) }) }
}

func (d *recoveryDials) attempts() []recoveryDial {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.log)
}

// recoveryClient dials one client of the owned recovery identity. MDS
// endpoints pass through counted, closable relays; OSD dials are admitted only
// when the client is meant to reach an OSD. A setup failure ends the test.
func recoveryClient(t *testing.T, ctx context.Context, identity, keyPath string, dials *recoveryDials, configure func(*control.Options)) *control.Client {
	t.Helper()
	c, release, err := dialRecoveryClient(ctx, integrationOptions(t), identity, keyPath, dials, configure)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(release)
	return c
}

// dialRecoveryClient is recoveryClient for callers that must keep running
// after a setup failure (the reconciliation of a failed restart leaf): a
// credential or MON authentication error is returned, never raised through
// the test. release closes the client and its MDS relays.
func dialRecoveryClient(ctx context.Context, options control.Options, identity, keyPath string, dials *recoveryDials, configure func(*control.Options)) (*control.Client, func(), error) {
	encoded, err := os.ReadFile(keyPath)
	if err != nil {
		return nil, nil, fmt.Errorf("read recovery credential: %w", err)
	}
	private, err := cephx.ParseKey(strings.TrimSpace(string(encoded)))
	want, profileErr := mdsFreshExpectedKeyType(os.Getenv("CEPH_MSGR_TEST_KEY_TYPE"))
	if err != nil || profileErr != nil || private.Type() != want {
		return nil, nil, errors.New("recovery credential does not match selected key profile")
	}
	if options.Key, err = ceph.ParseKey(strings.TrimSpace(string(encoded))); err != nil {
		return nil, nil, fmt.Errorf("parse recovery credential: %w", err)
	}
	options.Identity, options.MaxMDSConnections = identity, 1
	options.EnableMDSMaps = false
	options.KeepaliveInterval, options.KeepaliveTimeout = time.Hour, 2*time.Hour
	options.ConnectTimeout = 5 * time.Second
	options.MaxFrameSize = 1 << 20
	configure(&options)
	dial := options.DialContext
	options.DialContext = func(call context.Context, network, address string) (net.Conn, error) {
		_, role, _ := testcluster.SplitPeer(address)
		if strings.HasPrefix(role, "osd.") {
			dials.OSD.Add(1)
			if !dials.osd {
				return nil, errors.New("this recovery client must not dial an OSD")
			}
			return dial(call, network, address)
		}
		dials.mu.Lock()
		isMDS := dials.mds[address]
		hold, holding := dials.hold, dials.holding
		if isMDS {
			dials.hold, dials.holding = nil, nil
		}
		dials.mu.Unlock()
		if !isMDS {
			return dial(call, network, address)
		}
		dials.MDS.Add(1)
		record := recoveryDial{At: time.Now(), Address: address}
		if hold != nil {
			close(holding)
			select {
			case <-hold:
			case <-call.Done():
			case <-time.After(10 * time.Second):
			}
			record.HeldFor = time.Since(record.At)
		}
		remote, err := dial(call, network, address)
		dials.mu.Lock()
		defer dials.mu.Unlock()
		if err != nil {
			record.Err = err.Error()
			dials.log = append(dials.log, record)
			return nil, err
		}
		relay := testcluster.NewStreamRelay(remote)
		dials.relays = append(dials.relays, relay)
		dials.log = append(dials.log, record)
		return relay, nil
	}
	c, err := control.Dial(ctx, options)
	if err != nil {
		return nil, nil, fmt.Errorf("authenticate recovery client: %w", err)
	}
	return c, func() {
		c.Close()
		dials.mu.Lock()
		defer dials.mu.Unlock()
		for _, relay := range dials.relays {
			relay.Close()
			relay.Wait()
		}
	}, nil
}

// recoveryPlacement is the caller-side placement of one data object, read
// from the MON's `osd map` (test-only interpretation of native JSON).
type recoveryPlacement struct {
	Epoch   uint32  `json:"epoch"`
	PoolID  int64   `json:"pool_id"`
	Object  string  `json:"objname"`
	RawPGID string  `json:"raw_pgid"`
	PGID    string  `json:"pgid"`
	Up      []int32 `json:"up"`
	Acting  []int32 `json:"acting"`
	Primary int32   `json:"acting_primary"`
	Hash    uint32  `json:"-"`
}

func recoveryObjectPlacement(ctx context.Context, c *control.Client, pool, object string) (recoveryPlacement, error) {
	var p recoveryPlacement
	command, _ := json.Marshal(map[string]string{"prefix": "osd map", "pool": pool, "object": object, "format": "json"})
	result, err := c.MonCommand(ctx, ceph.Command{JSON: command})
	if err != nil {
		return p, err
	}
	if err := json.Unmarshal(result.Data, &p); err != nil || p.Epoch == 0 || p.Object != object || len(p.Acting) == 0 {
		return p, fmt.Errorf("native osd map output differs: %s", result.Data)
	}
	_, seed, ok := strings.Cut(p.RawPGID, ".")
	hash, err := strconv.ParseUint(seed, 16, 32)
	if !ok || err != nil || p.RawPGID != fmt.Sprintf("%d.%s", p.PoolID, seed) {
		return p, fmt.Errorf("native raw PG differs: %s", p.RawPGID)
	}
	p.Hash = uint32(hash)
	return p, nil
}

type recoveryRequestEvidence struct {
	Name                 string
	Session              string
	Op                   uint32
	Transaction          uint64
	MDSMapEpoch          uint32
	FirstSafe            bool
	FirstResult          int32
	FirstArrival         uint64
	FirstMicros          int64
	FlushRequested       bool
	FlushAfterMicros     int64 `json:",omitempty"`
	SafeResult           int32
	SafeArrival          uint64
	SafeMicros           int64
	UnsafeToSafeMicros   int64
	IsDentry, IsTarget   bool
	ExtraHex             string `json:",omitempty"`
	TargetIno            uint64 `json:",omitempty"`
	TargetCaps           string `json:",omitempty"`
	SafeTraceBytes       int
	SafeExtraHex         string `json:",omitempty"`
	ResubmittedFrom      uint64 `json:",omitempty"`
	Error                string `json:",omitempty"`
	submitted, firstSeen time.Time
}

type recoveryErrorChain struct {
	Error                     string
	SessionReset              bool
	EOF                       bool
	ConnectionRefused         bool
	ResumeDeadline            bool
	OutcomeUnknown            bool
	MDSSessionClosed          bool
	MDSSessionReconnectDenied bool
}

func describeRecoveryError(err error) recoveryErrorChain {
	if err == nil {
		return recoveryErrorChain{}
	}
	var unknown *messenger.OutcomeUnknownError
	return recoveryErrorChain{Error: err.Error(), SessionReset: errors.Is(err, messenger.ErrSessionReset), EOF: errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF),
		ConnectionRefused: errors.Is(err, syscall.ECONNREFUSED) || strings.Contains(err.Error(), "connection refused"), ResumeDeadline: errors.Is(err, context.DeadlineExceeded),
		OutcomeUnknown: errors.As(err, &unknown), MDSSessionClosed: errors.Is(err, cephmsgr.ErrMDSSessionClosed), MDSSessionReconnectDenied: errors.Is(err, cephmsgr.ErrMDSSessionReconnectDenied)}
}

type recoveryRestartEvidence struct {
	ArmedGID, AdoptedGID                 uint64
	ArmedNonce, AdoptedNonce             uint32
	ArmedIncarnation, AdoptedIncarnation int32
	ArmedEndpoint, AdoptedEndpoint       string
	TickSyncedByUnsafeSafe               bool
	HeldCreateUnsafeToSafeMicros         int64
	ReplayedUnsafeAfterTickMicros        int64
	FireStarted, FireAcked               time.Time
	FireState, FireError                 string
	FireAckMicros                        int64
	RedialHeldAt                         time.Time
	RedialAfterFireMicros                int64
	UnansweredSubmitError                string `json:",omitempty"`
	UnansweredSubmittedAfterFireMicros   int64
	LostAt                               time.Time
	LostAfterFireMicros                  int64
	LostAfterRedialMicros                int64
	ResumeError                          recoveryErrorChain
	ResumesBeforeLost                    uint64
	ConnectionDone                       bool
	MDSDials                             []recoveryDial
	ReplayedBeforeLost                   recoveryErrorChain
	ReplayedFirstStillUnsafe             bool
	UnansweredBeforeLost                 recoveryErrorChain
	StatusTimeline                       []recoveryStatusSample
	ReconnectStateSeen                   string
	ReconnectStarted                     time.Time
	ReconnectAfterFireMicros             int64
	ReconnectAfterLostMicros             int64
	ReconnectMicros                      int64
	ReconnectError                       recoveryErrorChain
	ReconnectCaps                        []cephmsgr.MDSCapReconnect
	ReconnectRealms                      []cephmsgr.MDSRealmReconnect
	Reopened                             *mdsSessionEvidence
	ReconnectedFrom                      uint64
	LostGeneration                       uint64
	ActiveAfterFireMicros                int64
	OldIncarnationFencing                []nativeMDSSessionsBlock
	ReplayedHistoricOp                   *nativeMDSCephFSHistoricOp
	UnansweredHistoricOp                 *nativeMDSCephFSHistoricOp
	HistoricOps                          []nativeMDSCephFSHistoricOp
	ReplayObservation                    *recoveryReplayObservation `json:",omitempty"`
	ReplayExecutedByNewIncarnation       bool
	NativeSessionAfter                   *nativeMDSSession
	ReplayedIno, UnansweredIno           uint64
	ReplayedNativeIno, UnansweredNative  uint64
	// Phase is the last milestone the restart leaf reached.
	Phase string
	// The fault boundary: the replayed create's fresh parent, the journal
	// pause of the armed incarnation, the create's TID and the incarnation
	// that answered it unsafe, the forced journal flush sent after that reply
	// and the op-tracker read that found the create still held.
	BoundaryDirIno                   uint64
	Pause                            *nativeMDSCephFSPause
	ReplayedTID                      uint64
	ReplayedUnsafeMDS                nativeMDSCephFSDaemon
	ForcedFlushAfterUnsafeMicros     int64
	BoundaryOp                       *nativeMDSCephFSBoundary
	BoundaryCheckedAfterUnsafeMicros int64
	Reconcile                        *recoveryReconcileEvidence `json:",omitempty"`
}

// recoveryReconcileEvidence records the bounded reconciliation after the
// restart leaf failed. FailedAfterPhase names where the original failure
// happened; that failure stays the test result.
type recoveryReconcileEvidence struct {
	FailedAfterPhase  string
	Started           time.Time
	Millis            int64
	FireOutcome       string
	Resumed           *nativeMDSCephFSPause  `json:",omitempty"`
	StatusTimeline    []recoveryStatusSample `json:",omitempty"`
	Adopted           *nativeMDSCephFSDaemon `json:",omitempty"`
	CleanupSession    string                 `json:",omitempty"`
	FreshGlobalID     uint64                 `json:",omitempty"`
	Removals          []recoveryRemoval      `json:",omitempty"`
	SessionClosed     bool
	RecoveryDirAbsent bool
	PlanDirAbsent     bool
	// OwnedSessionsChecked reports that the native session listing was read;
	// OwnedSessionsLeft is meaningful only then.
	OwnedSessionsChecked bool
	OwnedSessionsLeft    []uint64                 `json:",omitempty"`
	Blocklist            []nativeMDSSessionsBlock `json:",omitempty"`
	Errors               []string                 `json:",omitempty"`
	// Completed is a positive statement: every terminal check ran and held
	// and no step failed. See finish.
	Completed bool
}

// failf records one reconciliation error and reports it. report adds to the
// test result (t.Errorf); it never replaces the failure of the restart leaf.
func (r *recoveryReconcileEvidence) failf(report func(string), format string, args ...any) {
	message := fmt.Sprintf(format, args...)
	r.Errors = append(r.Errors, message)
	report(message)
}

// finish closes the receipt and must be deferred. Completed requires the
// terminal verification itself: the cleanup session closed, both owned
// directories natively absent and the native session listing read without an
// owned session. The absence of recorded errors is not enough, because a
// reconciliation can stop without recording one (a helper that ends the
// goroutine through t.Fatal runs the deferred finish with no error). Such a
// stop is recorded here as an error.
func (r *recoveryReconcileEvidence) finish(report func(string)) {
	r.Millis = time.Since(r.Started).Milliseconds()
	verified := r.SessionClosed && r.RecoveryDirAbsent && r.PlanDirAbsent && r.OwnedSessionsChecked && len(r.OwnedSessionsLeft) == 0
	if !verified && len(r.Errors) == 0 {
		r.failf(report, "reconciliation stopped before its terminal verification (session closed %t, recovery directory absent %t, plan directory absent %t, owned sessions checked %t)",
			r.SessionClosed, r.RecoveryDirAbsent, r.PlanDirAbsent, r.OwnedSessionsChecked)
	}
	r.Completed = verified && len(r.Errors) == 0
}

// recoveryReplayObservation is what one op tracker read of the adopted
// incarnation shows about the replayed create. It is an observation of that
// read only: the tracker keeps a bounded history, so a request that is absent
// or carries no REPLAY flag says nothing about which incarnation journaled it.
type recoveryReplayObservation struct {
	GlobalID, TID uint64
	// SessionOpsReturned counts the client requests of this session in the
	// read, after the fixture's reduction to that session.
	SessionOpsReturned int
	Tracked            bool
	ReplayFlag         bool
	Op                 *nativeMDSCephFSHistoricOp `json:",omitempty"`
}

func observeRecoveryReplay(ops []nativeMDSCephFSHistoricOp, gid, tid uint64) recoveryReplayObservation {
	o := recoveryReplayObservation{GlobalID: gid, TID: tid, SessionOpsReturned: len(ops)}
	prefix := fmt.Sprintf("client_request(client.%d:%d ", gid, tid)
	for i := range ops {
		if strings.HasPrefix(ops[i].Description, prefix) {
			o.Tracked, o.Op = true, &ops[i]
			o.ReplayFlag = strings.Contains(ops[i].Description, " REPLAY")
			break
		}
	}
	return o
}

// failure is empty when the read shows the REPLAY execution. Otherwise it
// states what was read and the bounds of that read. It names no cause: the
// read cannot tell an execution that left the history from a request answered
// without one.
func (o recoveryReplayObservation) failure() string {
	if o.Tracked && o.ReplayFlag {
		return ""
	}
	seen := fmt.Sprintf("none of the %d client requests of session %d it returned has TID %d", o.SessionOpsReturned, o.GlobalID, o.TID)
	if o.Tracked {
		seen = fmt.Sprintf("it returned the request without the REPLAY flag: %q", o.Op.Description)
	}
	return "no REPLAY execution of the replayed create was observed on the adopted incarnation: one dump_historic_ops read right after adoption was made and " + seen +
		". The read is bounded by the daemon's op history (mds_op_history_size and mds_op_history_duration; 20 completed operations and 600 s by default at " + mdsFreshSource +
		") and by the fixture's reduction to at most 64 client requests of this session. It does not show how the request was answered, nor whether any incarnation had journaled it before the restart"
}

// recoveryRemoval is one unlink or rmdir of the reconciliation; ENOENT means
// the entry was never created or already gone.
type recoveryRemoval struct {
	Op          string
	Parent      uint64
	Name        string
	Transaction uint64 `json:",omitempty"`
	Result      int32
	Absent      bool
	Error       string `json:",omitempty"`
}

type recoveryStatusSample struct {
	AfterFireMillis int64
	FSMapEpoch      uint32
	Rank0           *nativeMDSCephFSDaemon
	Failed          []int
	ArmedPresent    bool
	ArmedBlocklist  []nativeMDSSessionsBlock
}

type recoveryFencingEvidence struct {
	ClientGlobalID, ReaderGlobalID uint64
	AddressNonce, ReaderNonce      uint32
	NativeSessionAddress           string
	ClientIP                       string
	FencedIno                      uint64
	Object                         string
	Placement, PlacementAfter      recoveryPlacement
	OSDAddress                     string
	ReadBefore                     recoveryOSDResult
	EvictionMutation               any
	NewBlocklist                   []nativeMDSSessionsBlock
	SessionState                   cephmsgr.MDSSessionState
	SessionError                   recoveryErrorChain
	LostAfterEvictMillis           int64
	EvictAckMillis                 int64
	MDSResumes                     uint64
	MDSDials                       []recoveryDial
	ReadAfter                      recoveryOSDResult
	ReaderRead                     recoveryOSDResult
	OSDDials                       [2]uint32
}

type recoveryOSDResult struct {
	Code        int32
	Error       string `json:",omitempty"`
	OSDErrCode  int32  `json:",omitempty"`
	Transaction uint64
	GlobalID    uint64
	MapEpoch    uint32
	PGPool      uint64
	PGSeed      uint32
	Operations  []int32
	DataBytes   int
	DataEqual   bool
	StatSize    uint64
	Micros      int64
}

func recoveryOSDRead(ctx context.Context, o *cephmsgr.OSDConnection, request cephmsgr.OSDRequest, payload []byte) recoveryOSDResult {
	begin := time.Now()
	ctx, stop := context.WithTimeout(ctx, 30*time.Second)
	defer stop()
	reply, err := o.Request(ctx, request)
	r := recoveryOSDResult{Code: reply.Code, Transaction: reply.Transaction, GlobalID: reply.GlobalID, MapEpoch: reply.MapEpoch, PGPool: reply.PG.Pool, PGSeed: reply.PG.Seed, Micros: time.Since(begin).Microseconds()}
	if err != nil {
		r.Error = err.Error()
		var osdErr *cephmsgr.OSDError
		if errors.As(err, &osdErr) {
			r.OSDErrCode = osdErr.Code
		}
	}
	for _, op := range reply.Operations {
		r.Operations = append(r.Operations, op.Result)
	}
	if err == nil && len(reply.Operations) == 2 {
		if len(reply.Operations[0].Data) == 16 {
			r.StatSize = binary.LittleEndian.Uint64(reply.Operations[0].Data[:8])
		}
		r.DataBytes, r.DataEqual = len(reply.Operations[1].Data), bytes.Equal(reply.Operations[1].Data, payload)
	}
	return r
}

// TestCephMDSCephFSRecoveryIntegration accepts journal flush, fencing through
// the client's one shared address nonce, and CephFS reconnect with request
// resubmission after a restart of the owned rank-0 MDS daemon, against live
// Tentacle daemons with native oracles. An eviction must blocklist exactly
// <ip>:0/<AddressNonce> and fail the fenced client's OSD read with -108, while
// a reader with another nonce on the same IP still reads. After the restart
// the session ends Lost through RESET; ReconnectSession resubmits an
// unsafe-replied call as REPLAY and an unsent one with retry 1, and sends one
// caller-chosen head UPDATE before MClientReconnect. That UPDATE is first sent
// after Lost: it is neither a retransmission of an earlier flush nor native
// early-kick selection.
//
// One whole-file FLOCK crosses the restart in the caller's
// MDSCapReconnect.Flock blob (Client::_encode_filelocks layout) without a
// second SETFILELOCK; there is no restart-without-blob control.
// runCephFSRecovery is the recipe and heldFlockRecipe its lock-set parameter.
// Not exercised: reconnect denial or a missed window, standby or multiple
// ranks, non-root realms, waiting locks and crash durability.
//
//scenario:covers Messenger/CephX
//scenario:covers CLIENT to MDS/CephFS
//fixture:isolated pauses the MDS journal, fails the owned rank-0 MDS and evicts a session (blocklist entry); no restore proof
func TestCephMDSCephFSRecoveryIntegration(t *testing.T) {
	runCephFSRecovery(t, exclusiveHeldFlock)
}

func runCephFSRecovery(t *testing.T, recipe heldFlockRecipe) {
	if os.Getenv("CEPH_MSGR_TEST_MDS_CEPHFS") != "1" {
		t.Skip("set CEPH_MSGR_TEST_MDS_CEPHFS=1 for owned native CephFS recovery acceptance")
	}
	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if dir == "" || os.Getenv("CEPH_MSGR_TEST_MDS_FRESH") != "1" || os.Getenv("CEPH_MSGR_TEST_MDS_COMMANDS") == "1" || os.Getenv("CEPH_MSGR_TEST_MDS_SESSIONS") == "1" || os.Getenv("CEPH_MSGR_TEST_OSD_PROFILE") != "legacy-v6" {
		t.Fatal("CephFS recovery acceptance requires its owned legacy/no-HASHPSPOOL fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 7*time.Minute)
	t.Cleanup(cancel)
	var oracle nativeMDSCephFSRecoveryOracle
	var fresh nativeMDSFresh
	if err := readMDSFreshJSON(filepath.Join(dir, "mds-cephfs-oracle.json"), &oracle); err != nil {
		t.Fatal(err)
	}
	if err := readMDSFreshJSON(filepath.Join(dir, "mds-fresh-oracle.json"), &fresh); err != nil {
		t.Fatal(err)
	}
	current, err := readMDSCephFSTarget(dir, fresh)
	if err != nil {
		t.Fatal(err)
	}
	if current.Adopted != 0 {
		t.Fatal("the owned MDS was already restarted; this acceptance performs the only restart")
	}
	identity, keyFile := os.Getenv("CEPH_MSGR_MDS_CEPHFS_RECOVERY_IDENTITY"), os.Getenv("CEPH_MSGR_MDS_CEPHFS_RECOVERY_KEY_FILE")
	plan := oracle.RecoveryPlan
	payload, payloadErr := hex.DecodeString(plan.FencedPayloadHex)
	_, tokenErr := hex.DecodeString(oracle.Token)
	fsName := fresh.FSName
	if oracle.Source != mdsFreshSource || tokenErr != nil || len(oracle.Token) != 32 || oracle.Token != fresh.Token || oracle.FSID != os.Getenv("CEPH_MSGR_FSID") || oracle.FSID != fresh.FSID ||
		oracle.FSCID != fresh.FSCID || oracle.FSName != fsName || oracle.MDSGID != fresh.MDS.GID || fresh.MDS.Rank != 0 || fresh.MDS.State != "up:active" ||
		identity != "client.mds-cephfs-recovery-"+oracle.Token || oracle.RecoveryIdentity != identity ||
		oracle.RecoveryCaps["mon"] != "allow r" || oracle.RecoveryCaps["mds"] != "allow rw fsname="+fsName || oracle.RecoveryCaps["osd"] != "allow r tag cephfs data="+fsName ||
		plan.Directory != "ceph-msgr-cephfs-"+oracle.Token+"-recovery" || !slices.Equal(plan.FlushPlain, []string{"flush-plain-0", "flush-plain-1", "flush-plain-2"}) ||
		!slices.Equal(plan.FlushRequested, []string{"flush-requested-0", "flush-requested-1", "flush-requested-2"}) || plan.Fenced != "fenced" || plan.Held != "held" ||
		plan.Boundary != "boundary" || plan.Replayed != "replayed" || plan.Unanswered != "unanswered" || payloadErr != nil || len(payload) != 5000 || oracle.DataPoolName != fsName+"-data" || oracle.DataPool < 0 {
		t.Fatal("owned CephFS recovery oracle, plan or identity differ")
	}
	mdsTarget := cephmsgr.MDSTarget{FilesystemID: fresh.FSCID, Rank: 0, Address: fmt.Sprintf("v2:%s/%d", current.MDS.Endpoint, current.MDS.Nonce)}
	nativeControl := &mdsCephFSRecoveryControl{dir: dir, token: oracle.Token, fresh: fresh, mds: current.MDS, goGIDs: map[uint64]bool{}}
	metadata := func(role string) map[string]string {
		return map[string]string{"entity_id": strings.TrimPrefix(identity, "client."), "hostname": "ceph-msgr-go-" + oracle.Token[:8] + "-" + role, "root": "/"}
	}

	var (
		requests  []*recoveryRequestEvidence
		flushes   []*recoveryRequestEvidence
		fencing   recoveryFencingEvidence
		restart   recoveryRestartEvidence
		agentR    *cephfsCapAgent
		agentR2   *cephfsCapAgent
		agentF    *cephfsCapAgent
		dialsR    *recoveryDials
		sessionR  *cephmsgr.MDSSession
		active    *cephmsgr.MDSSession
		connR     *cephmsgr.MDSConnection
		openR     *mdsSessionEvidence
		facts     = map[string]any{}
		caseTimes = map[string]int64{}
		realms    = map[uint64]cephmsgr.MDSSnapRealm{}
		started   = time.Now()
	)
	// A cell's second client session and waiting acquire
	// (mds_cephfs_heldlock_cells_test.go).
	var (
		clientS             *control.Client
		connS               *cephmsgr.MDSConnection
		sessionS, sessionS2 *cephmsgr.MDSSession
		agentS, agentS2     *cephfsCapAgent
		dialsS              *recoveryDials
		gidS                uint64
		waiterCall          *cephmsgr.MDSRequestCall
		waiterLock          heldLock
	)
	outer := t
	t.Cleanup(func() {
		snapshot := func(a *cephfsCapAgent) *cephfsAgentSnapshot {
			if a == nil {
				return nil
			}
			s := a.snapshot()
			return &s
		}
		var dialLog []recoveryDial
		if dialsR != nil {
			dialLog = dialsR.attempts()
		}
		data, err := json.Marshal(struct {
			Source       string                     `json:"source_commit"`
			Oracle       any                        `json:"oracle"`
			StartTarget  nativeMDSCephFSTarget      `json:"start_target"`
			Requests     []*recoveryRequestEvidence `json:"requests"`
			Flushes      []*recoveryRequestEvidence `json:"journal_flush"`
			Fencing      recoveryFencingEvidence    `json:"fencing"`
			Restart      recoveryRestartEvidence    `json:"restart"`
			Open         *mdsSessionEvidence        `json:"open"`
			AgentBefore  *cephfsAgentSnapshot       `json:"agent_before_restart"`
			AgentAfter   *cephfsAgentSnapshot       `json:"agent_after_reconnect"`
			AgentFenced  *cephfsAgentSnapshot       `json:"agent_fenced"`
			Dials        []recoveryDial             `json:"restart_client_mds_dials"`
			Facts        map[string]any             `json:"facts"`
			Native       []nativeMDSCephFSReceipt   `json:"native"`
			CaseMillis   map[string]int64           `json:"case_ms"`
			ElapsedMilli int64                      `json:"elapsed_ms"`
		}{mdsFreshSource, oracle, current, requests, flushes, fencing, restart, openR, snapshot(agentR), snapshot(agentR2), snapshot(agentF), dialLog, facts, nativeControl.receipts, caseTimes,
			time.Since(started).Milliseconds()})
		if err == nil && len(data) > 8<<20 {
			err = errors.New("MDS CephFS recovery evidence exceeds bound")
		}
		if err == nil {
			err = testcluster.WritePublicEvidence(filepath.Join(dir, recipe.Results), data)
		}
		if err != nil {
			t.Error("preserve MDS CephFS recovery public evidence", err)
		}
	})
	leaf := func(name string, run func(t *testing.T)) bool {
		begin := time.Now()
		ok := t.Run(name, run)
		caseTimes[name] = time.Since(begin).Milliseconds()
		for _, a := range []*cephfsCapAgent{agentR, agentR2, agentF, agentS, agentS2} {
			if a != nil {
				if s := a.snapshot(); len(s.Errors) != 0 {
					t.Errorf("capability agent errors after %s: %v", name, s.Errors)
					return false
				}
			}
		}
		return ok
	}
	var epoch uint32
	observe := func(t *testing.T, gid uint64) (nativeMDSCephFSReceipt, *nativeMDSSession) {
		t.Helper()
		r, err := nativeControl.request(ctx, "observe", strconv.FormatUint(gid, 10))
		if err != nil {
			t.Fatal("native observation", err)
		}
		epoch = r.Map.Epoch
		return r, r.session(gid)
	}
	// submitFirstHooked sends one request and applies its first reply to the
	// agent. accepted receives the TID as soon as Submit accepted the call,
	// before the reply is awaited; settled receives the outcome of that wait.
	submitFirstHooked := func(t *testing.T, s *cephmsgr.MDSSession, a *cephfsCapAgent, label, name string, request cephmsgr.MDSRequest,
		accepted func(uint64), settled func(cephmsgr.MDSReply, error)) (*cephmsgr.MDSRequestCall, cephmsgr.MDSReply, cephmsgr.MDSTrace, *recoveryRequestEvidence) {
		t.Helper()
		request.MDSMapEpoch = epoch
		e := &recoveryRequestEvidence{Name: name, Session: label, Op: request.Op, MDSMapEpoch: epoch, submitted: time.Now()}
		requests = append(requests, e)
		call, err := s.Submit(ctx, request)
		if err != nil {
			e.Error = err.Error()
			t.Fatal("submit", name, err)
		}
		e.Transaction = call.Transaction()
		waitCtx, stop := context.WithTimeout(ctx, 60*time.Second)
		defer stop()
		first, err := awaitAcceptedMDSCall(waitCtx, call, accepted, settled)
		if err != nil {
			e.Error = err.Error()
			t.Fatal("first reply", name, err)
		}
		e.firstSeen = first.Received
		e.FirstMicros, e.FirstSafe, e.FirstResult, e.FirstArrival = first.Received.Sub(e.submitted).Microseconds(), first.Safe, first.Result, first.Arrival
		e.IsDentry, e.IsTarget, e.ExtraHex = first.IsDentry, first.IsTarget, hex.EncodeToString(first.Extra)
		trace, _, err := a.applyReply(name, first)
		if err != nil {
			e.Error = err.Error()
			t.Fatal("decode reply trace", name, err)
		}
		if trace.Target != nil {
			e.TargetIno, e.TargetCaps = trace.Target.Ino, cephCapString(trace.Target.Cap.Caps)
		}
		snaps, err := first.DecodeSnapTrace()
		if err != nil {
			e.Error = err.Error()
			t.Fatal("decode snap trace", name, err)
		}
		for _, r := range snaps {
			realms[r.Ino] = r
		}
		return call, first, trace, e
	}
	submitFirst := func(t *testing.T, s *cephmsgr.MDSSession, a *cephfsCapAgent, label, name string, request cephmsgr.MDSRequest) (*cephmsgr.MDSRequestCall, cephmsgr.MDSReply, cephmsgr.MDSTrace, *recoveryRequestEvidence) {
		t.Helper()
		return submitFirstHooked(t, s, a, label, name, request, nil, nil)
	}
	// waitSafe waits for the safe reply; flush sends REQUEST_FLUSH_MDLOG right
	// after an unsafe first reply.
	waitSafe := func(t *testing.T, s *cephmsgr.MDSSession, call *cephmsgr.MDSRequestCall, first cephmsgr.MDSReply, e *recoveryRequestEvidence, flush bool) cephmsgr.MDSReply {
		t.Helper()
		safe := first
		if !first.Safe {
			if flush {
				if err := s.FlushJournal(ctx); err != nil {
					t.Fatal("flush journal", e.Name, err)
				}
				e.FlushRequested, e.FlushAfterMicros = true, time.Since(first.Received).Microseconds()
			}
			waitCtx, stop := context.WithTimeout(ctx, 60*time.Second)
			defer stop()
			var err error
			if safe, err = call.WaitSafe(waitCtx); err != nil {
				e.Error = err.Error()
				t.Fatal("safe reply", e.Name, err)
			}
			e.UnsafeToSafeMicros = safe.Received.Sub(first.Received).Microseconds()
		}
		e.SafeMicros, e.SafeResult, e.SafeArrival, e.SafeTraceBytes, e.SafeExtraHex = safe.Received.Sub(e.submitted).Microseconds(), safe.Result, safe.Arrival, len(safe.Trace), hex.EncodeToString(safe.Extra)
		if !safe.Safe || safe.Transaction != call.Transaction() || safe.Op != first.Op {
			t.Fatal("safe reply identity differs", e.Name)
		}
		return safe
	}
	create := func(dirIno uint64, name string) cephmsgr.MDSRequest {
		return cephmsgr.MDSRequest{Op: cephmsgr.MDSOpCreate, Flags: cephmsgr.MDSRequestFlagWantDentry, Args: cephfsOpenArgs(cephOpenCreate|cephOpenExclusive|cephOpenReadWrite, 0o644, 0),
			Path: cephmsgr.MDSFilePath{Ino: dirIno, Path: name}}
	}
	createdIno := func(t *testing.T, name string, first cephmsgr.MDSReply, trace cephmsgr.MDSTrace) uint64 {
		t.Helper()
		if first.Result != 0 || trace.Target == nil || !cephfsCreated(first.Extra, trace.Target.Ino) || trace.DentryName != name {
			t.Fatalf("create %s reply differs: result %d extra %x", name, first.Result, first.Extra)
		}
		return trace.Target.Ino
	}
	var clientR *control.Client
	var gidR uint64
	var nonceR uint32
	var addressR string
	var dirIno, boundaryIno uint64
	inos := map[string]uint64{}
	// The held-FLOCK composition uses the plan directory and go-file of the
	// ordinary metadata acceptance: the closed native probes admit only that
	// path. They are removed again before the cleanup leaf ends, so the
	// ordinary acceptance that follows in this fixture still creates them.
	hf := heldFlockEvidence{Recipe: recipe.Name}
	var heldNativeBaseline *nativeMDSCephFSFlockState
	var heldDirIno uint64
	facts["held_flock"] = &hf
	cell := &heldLockCellEvidence{BlobOmitted: recipe.NoBlob}
	if recipe.hasSecond() || recipe.Waiter != nil || recipe.DirtySize != 0 || recipe.NoBlob {
		hf.Cell = cell
	}
	// heldLockGets sends one GETFILELOCK per rule of the recipe (FCNTL before
	// FLOCK) with the whole-file exclusive test lock and checks each answer
	// against the locks still held (heldLockGetCheck). It returns every
	// answer it decoded.
	heldLockGets := func(t *testing.T, s *cephmsgr.MDSSession, a *cephfsCapAgent, label, when string, held []heldLock) ([]cephfsFilelock, error) {
		t.Helper()
		var got []cephfsFilelock
		for _, rule := range recipe.rules() {
			prefix := "flock"
			if rule == cephLockRuleFcntl {
				prefix = "fcntl"
			}
			call, first, _, _ := submitFirst(t, s, a, label, prefix+"-get-"+when, cephmsgr.MDSRequest{Op: cephmsgr.MDSOpGetFileLock,
				Path: cephmsgr.MDSFilePath{Ino: hf.Ino}, Args: heldLockGetTest(rule)})
			lock, err := cephfsDecodeFilelock(first.Extra)
			if first.Result != 0 || err != nil {
				return got, fmt.Errorf("%s GETFILELOCK (tid %d) result %d: %v", prefix, call.Transaction(), first.Result, err)
			}
			got = append(got, lock)
			if err := heldLockGetCheck(rule, lock, held, gidR); err != nil {
				return got, fmt.Errorf("%s GETFILELOCK (tid %d): %w", prefix, call.Transaction(), err)
			}
		}
		return got, nil
	}

	// The restart client outlives every leaf: its cleanup belongs to the test.
	dialsR = newRecoveryDials(false, current.MDS.Endpoint)
	// The reconciliation of a failed restart leaf dials its own client from
	// these options and reports a setup failure in its receipt.
	baseOptions := integrationOptions(t)
	clientR = recoveryClient(t, ctx, identity, keyFile, dialsR, func(o *control.Options) { o.EnableMDS, o.EnableCephFS, o.EnableOSD = true, true, false })

	// openSecond opens the second client session of a two-client cell and the
	// lock file through it. The client outlives the leaf.
	openSecond := func(t *testing.T) {
		t.Helper()
		dialsS = newRecoveryDials(false, current.MDS.Endpoint)
		client, release, err := dialRecoveryClient(ctx, baseOptions, identity, keyFile, dialsS, func(o *control.Options) { o.EnableMDS, o.EnableCephFS, o.EnableOSD = true, true, false })
		if err != nil {
			t.Fatal("dial the second client", err)
		}
		outer.Cleanup(release)
		clientS, gidS = client, client.Snapshot().GlobalID
		nativeControl.goGIDs[gidS] = true
		cell.SecondGlobalID = gidS
		if gidS == 0 || gidS == gidR || client.Snapshot().AddressNonce == 0 || client.Snapshot().AddressNonce == nonceR {
			t.Fatal("the second client lacks its own GlobalID or shared nonce", client.Snapshot())
		}
		if connS, err = cephmsgr.OpenMDS(ctx, clientS, mdsTarget); err != nil {
			t.Fatal("open the second client's MDS", err)
		}
		if sessionS, err = connS.OpenSession(ctx, cephmsgr.MDSSessionOptions{Metadata: metadata("second"), RenewInterval: 2 * time.Second, MaxEvents: 1024}); err != nil {
			t.Fatal("open the second client's CephFS session", err)
		}
		outer.Cleanup(func() {
			closing, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			if sessionS2 != nil {
				sessionS2.Close(closing)
			} else {
				sessionS.Close(closing)
			}
		})
		agentS = startCephFSCapAgent(ctx, sessionS)
		_, n := observe(t, gidS)
		if err := checkNativeCephFSSession(n, identity, metadata("second")); err != nil {
			t.Fatal(err)
		}
		agentS.open(hf.Ino, cephFileModeRDWR)
		_, opened, _, oe := submitFirst(t, sessionS, agentS, "second", "second-open", cephmsgr.MDSRequest{Op: cephmsgr.MDSOpOpen, Args: cephfsOpenArgs(cephOpenReadWrite, 0, 0),
			Path: cephmsgr.MDSFilePath{Ino: hf.Ino}})
		if opened.Result != 0 || !opened.Safe {
			t.Fatalf("second client open differs: %+v", oe)
		}
	}
	// inflightCheck reads the waiting acquire from the current rank-0
	// daemon's op tracker: waiting, or no longer tracked.
	inflightCheck := func(t *testing.T, when string, waiting bool) {
		t.Helper()
		r, err := nativeControl.request(ctx, "lock-inflight", fmt.Sprintf("%d:%d", gidR, cell.WaiterTID))
		cell.InFlight = append(cell.InFlight, heldLockInFlightRead{When: when, Receipt: r.LockInFlight})
		if err != nil {
			t.Fatal("native in-flight lock read", when, err)
		}
		if err := checkHeldLockInFlight(r, gidR, cell.WaiterTID, nativeControl.mds.GID, waiting); err != nil {
			t.Fatal(when, err)
		}
	}
	// waiterPending requires the waiting acquire to stay unanswered over a
	// bounded local wait and to wait natively.
	waiterPending := func(t *testing.T, when string) {
		t.Helper()
		local, stop := context.WithTimeout(ctx, 1500*time.Millisecond)
		_, err := waiterCall.Wait(local)
		stop()
		cell.WaiterLocalWaits = append(cell.WaiterLocalWaits, when+": "+fmt.Sprint(err))
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("the waiting acquire did not keep waiting %s: %v", when, err)
		}
		inflightCheck(t, when, true)
	}
	// settleWaiter records the outcome of the waiting acquire's reply on its
	// accepted call.
	settleWaiter := func(reply cephmsgr.MDSReply, err error) {
		for i := range hf.Calls {
			if c := &hf.Calls[i]; c.TID == cell.WaiterTID && c.Rule == waiterLock.Rule && c.Type == waiterLock.Type && c.Client == gidR {
				c.Outcome = "reply result " + strconv.FormatInt(int64(reply.Result), 10)
				if err != nil {
					c.Outcome = "wait error: " + err.Error()
				}
			}
		}
	}
	// awaitWaiter waits for the waiting acquire's (resubmitted) reply.
	awaitWaiter := func(t *testing.T) cephmsgr.MDSReply {
		t.Helper()
		wait, stop := context.WithTimeout(ctx, 15*time.Second)
		reply, err := waiterCall.Wait(wait)
		stop()
		settleWaiter(reply, err)
		if err != nil || reply.Transaction != cell.WaiterTID || reply.Op != cephmsgr.MDSOpSetFileLock {
			t.Fatal("the waiting acquire's reply differs", reply.Transaction, err)
		}
		if _, _, err := agentR2.applyReply("waiter-acquire", reply); err != nil {
			t.Fatal(err)
		}
		return reply
	}
	// submitWaiter submits the blocking acquire behind the held locks.
	submitWaiter := func(t *testing.T) {
		t.Helper()
		w := recipe.Waiter
		waiterLock = w.Lock.held(gidR, gidS)
		name := "waiter-acquire"
		request := cephmsgr.MDSRequest{Op: cephmsgr.MDSOpSetFileLock, MDSMapEpoch: epoch, Path: cephmsgr.MDSFilePath{Ino: hf.Ino}, Args: w.args(waiterLock)}
		e := &recoveryRequestEvidence{Name: name, Session: "restart", Op: request.Op, MDSMapEpoch: epoch, submitted: time.Now()}
		requests = append(requests, e)
		call, err := sessionR.Submit(ctx, request)
		if err != nil {
			e.Error = err.Error()
			t.Fatal("submit the waiting acquire", err)
		}
		e.Transaction = call.Transaction()
		hf.acceptFlock(name, waiterLock, waiterLock.Type)(call.Transaction())
		waiterCall, cell.WaiterTID = call, call.Transaction()
		waiterPending(t, "before-restart")
	}

	if !leaf("open_recovery_session", func(t *testing.T) {
		snapshot := clientR.Snapshot()
		gidR, nonceR = snapshot.GlobalID, snapshot.AddressNonce
		nativeControl.goGIDs[gidR] = true
		if gidR == 0 || nonceR == 0 {
			t.Fatal("CephFS client lacks a GlobalID or shared nonce", snapshot)
		}
		var err error
		if connR, err = cephmsgr.OpenMDS(ctx, clientR, mdsTarget); err != nil {
			t.Fatal("open explicit MDS target", err)
		}
		if sessionR, err = connR.OpenSession(ctx, cephmsgr.MDSSessionOptions{Metadata: metadata("recovery"), RenewInterval: 2 * time.Second, MaxEvents: 1024}); err != nil {
			t.Fatal("open CephFS session", err)
		}
		active = sessionR
		agentR = startCephFSCapAgent(ctx, sessionR)
		e := describeMDSSession("recovery", identity, sessionR)
		openR = &e
		status := sessionR.Status()
		for _, bit := range []uint{7, 9, ceph.CephFSFeatureMultiReconnect, 18, 19, 20} {
			if !cephmsgr.MDSFeatureBitsetHas(status.Open.SupportedFeatures, bit) {
				t.Fatal("MDS OPEN lacks a feature this acceptance relies on", bit)
			}
		}
		_, n := observe(t, gidR)
		if err := checkNativeCephFSSession(n, identity, metadata("recovery")); err != nil {
			t.Fatal(err)
		}
		addressR = n.Address
		if !strings.HasSuffix(n.Address, ":0/"+strconv.FormatUint(uint64(nonceR), 10)) || n.Caps != 0 {
			t.Fatalf("native session address %s does not carry the shared nonce %d", n.Address, nonceR)
		}
		facts["restart_client"] = map[string]any{"global_id": gidR, "cephfs_nonce": nonceR, "native_address": n.Address}
	}) {
		return
	}
	t.Cleanup(func() {
		// The active session after a reconnect is the one to close.
		closing, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if active != nil {
			active.Close(closing)
		}
	})

	if !leaf("journal_flush_unsafe_to_safe", func(t *testing.T) {
		call, first, trace, e := submitFirst(t, sessionR, agentR, "restart", "mkdir", cephmsgr.MDSRequest{Op: cephmsgr.MDSOpMkdir, Flags: cephmsgr.MDSRequestFlagWantDentry,
			Args: cephfsMkdirArgs(0o40755), Path: cephmsgr.MDSFilePath{Ino: 1, Path: plan.Directory}})
		waitSafe(t, sessionR, call, first, e, true)
		if first.Result != 0 || trace.Target == nil || trace.DentryName != plan.Directory {
			t.Fatalf("mkdir reply differs: %+v", e)
		}
		dirIno = trace.Target.Ino
		for i := range plan.FlushPlain {
			for _, flush := range []bool{false, true} {
				name := plan.FlushPlain[i]
				if flush {
					name = plan.FlushRequested[i]
				}
				call, first, trace, e := submitFirst(t, sessionR, agentR, "restart", name, create(dirIno, name))
				ino := createdIno(t, name, first, trace)
				safe := waitSafe(t, sessionR, call, first, e, flush)
				if safe.Result != 0 {
					t.Fatalf("create %s safe result %d", name, safe.Result)
				}
				inos[name] = ino
				flushes = append(flushes, e)
				// The create opened the file read-write; close it after the
				// measurement, as an application would.
				agentR.open(ino, cephFileModeRDWR)
				if _, _, err := agentR.close(ino, cephFileModeRDWR); err != nil {
					t.Fatal("close created file", err)
				}
			}
		}
		summary := map[string][]int64{}
		for _, e := range flushes {
			key := "plain_unsafe_to_safe_us"
			if e.FlushRequested {
				key = "flush_unsafe_to_safe_us"
			}
			if e.FirstSafe {
				key = strings.Replace(key, "unsafe_to_safe", "safe_first", 1)
			}
			summary[key] = append(summary[key], e.UnsafeToSafeMicros)
		}
		facts["journal_flush"] = summary
		listing, err := nativeControl.request(ctx, "recovery-list", "")
		if err != nil {
			t.Fatal(err)
		}
		got := map[string]uint64{}
		for _, entry := range listing.Native.Entries {
			got[entry.Name] = entry.Stat.Ino
		}
		if len(got) != len(inos) {
			t.Fatalf("native listing differs: %v vs %v", got, inos)
		}
		for name, ino := range inos {
			if got[name] != ino {
				t.Fatalf("native listing ino of %s differs: %d vs %d", name, got[name], ino)
			}
		}
	}) {
		return
	}

	if !leaf("eviction_fences_shared_nonce", func(t *testing.T) {
		write, err := nativeControl.request(ctx, "recovery-write", "")
		if err != nil {
			t.Fatal(err)
		}
		st := write.Native.Stat
		if write.Mutation == nil || write.Mutation.State != "applied" || st == nil || !st.Exists || st.Size != uint64(len(payload)) || write.Native.Written != len(payload) {
			t.Fatal("native fenced-file write did not complete", write.Mutation, write.Native)
		}
		fencing.FencedIno = st.Ino
		inos[plan.Fenced] = st.Ino
		fencing.Object = fmt.Sprintf("%x.%08x", st.Ino, 0)
		dialsF := newRecoveryDials(true, current.MDS.Endpoint)
		clientF := recoveryClient(t, ctx, identity, keyFile, dialsF, func(o *control.Options) { o.EnableMDS, o.EnableCephFS, o.EnableOSD = true, true, true })
		snapshot := clientF.Snapshot()
		fencing.ClientGlobalID, fencing.AddressNonce = snapshot.GlobalID, snapshot.AddressNonce
		nativeControl.goGIDs[snapshot.GlobalID] = true
		if snapshot.AddressNonce == 0 || snapshot.AddressNonce == nonceR || snapshot.OSDTicket.Expires.IsZero() {
			t.Fatal("fenced client lacks its own shared nonce or OSD ticket", snapshot)
		}
		connF, err := cephmsgr.OpenMDS(ctx, clientF, mdsTarget)
		if err != nil {
			t.Fatal("open fenced client's MDS", err)
		}
		sessionF, err := connF.OpenSession(ctx, cephmsgr.MDSSessionOptions{Metadata: metadata("fenced"), RenewInterval: 2 * time.Second, MaxEvents: 1024})
		if err != nil {
			t.Fatal("open fenced client's CephFS session", err)
		}
		agentF = startCephFSCapAgent(ctx, sessionF)
		_, n := observe(t, fencing.ClientGlobalID)
		if err := checkNativeCephFSSession(n, identity, metadata("fenced")); err != nil {
			t.Fatal(err)
		}
		suffix := ":0/" + strconv.FormatUint(uint64(fencing.AddressNonce), 10)
		fencing.NativeSessionAddress = n.Address
		if !strings.HasSuffix(n.Address, suffix) {
			t.Fatalf("fenced session address %s lacks the shared nonce", n.Address)
		}
		fencing.ClientIP = strings.TrimSuffix(n.Address, suffix)
		if fencing.Placement, err = recoveryObjectPlacement(ctx, clientF, oracle.DataPoolName, fencing.Object); err != nil {
			t.Fatal(err)
		}
		if fencing.Placement.PoolID != oracle.DataPool {
			t.Fatal("data object placement names another pool", fencing.Placement)
		}
		fencing.OSDAddress = osdDumpAddresses(t, ctx, clientF)[fencing.Placement.Primary]
		osd, err := cephmsgr.OpenOSD(ctx, clientF, cephmsgr.OSDTarget{ID: fencing.Placement.Primary, Address: fencing.OSDAddress})
		if err != nil {
			t.Fatal("open primary OSD from the CephFS client", err)
		}
		request := func(p recoveryPlacement) cephmsgr.OSDRequest {
			return cephmsgr.OSDRequest{MapEpoch: p.Epoch, Object: cephmsgr.OSDObject{Pool: oracle.DataPool, Name: fencing.Object, Hash: p.Hash},
				Operations: []cephmsgr.OSDOperation{{Code: cephmsgr.OSDStat}, {Code: cephmsgr.OSDRead, Length: uint64(len(payload))}}}
		}
		fencing.ReadBefore = recoveryOSDRead(ctx, osd, request(fencing.Placement), payload)
		if r := fencing.ReadBefore; r.Error != "" || r.Code != 0 || !r.DataEqual || r.StatSize != uint64(len(payload)) || r.GlobalID != fencing.ClientGlobalID {
			t.Fatalf("data object read before eviction differs from the native write: %+v", r)
		}
		lostSeen := make(chan time.Time, 1)
		go func() {
			<-sessionF.Done()
			lostSeen <- time.Now()
		}()
		evictedAt := time.Now()
		evicted, err := nativeControl.request(ctx, "evict", strconv.FormatUint(fencing.ClientGlobalID, 10))
		if err != nil {
			t.Fatal(err)
		}
		acked := time.Now()
		fencing.EvictionMutation = evicted.Mutation
		if evicted.Mutation.Address != n.Address || evicted.session(fencing.ClientGlobalID) != nil {
			t.Fatal("eviction receipt names another address or the session remains", evicted.Mutation)
		}
		for _, entry := range evicted.Blocklist {
			if !slices.ContainsFunc(oracle.BaselineBlocklist, func(b nativeMDSSessionsBlock) bool { return b.Address == entry.Address && b.Range == entry.Range }) {
				fencing.NewBlocklist = append(fencing.NewBlocklist, entry)
			}
		}
		if len(fencing.NewBlocklist) != 1 || fencing.NewBlocklist[0].Range || fencing.NewBlocklist[0].Address != fencing.ClientIP+suffix || fencing.NewBlocklist[0].Until != evicted.Mutation.Until {
			t.Fatalf("native blocklist does not contain exactly the evicted address instance: %+v", fencing.NewBlocklist)
		}
		var lostAt time.Time
		select {
		case lostAt = <-lostSeen:
		case <-time.After(40 * time.Second):
			t.Fatal("evicted CephFS session did not end")
		}
		status := sessionF.Status()
		fencing.SessionState, fencing.SessionError, fencing.MDSResumes = status.State, describeRecoveryError(sessionF.Err()), connF.Resumes()
		fencing.LostAfterEvictMillis, fencing.EvictAckMillis = lostAt.Sub(evictedAt).Milliseconds(), acked.Sub(evictedAt).Milliseconds()
		fencing.MDSDials = dialsF.attempts()
		if status.State != cephmsgr.MDSSessionLost {
			t.Fatalf("evicted session ended %d, not Lost: %v", status.State, sessionF.Err())
		}
		if fencing.PlacementAfter, err = recoveryObjectPlacement(ctx, clientF, oracle.DataPoolName, fencing.Object); err != nil {
			t.Fatal(err)
		}
		// The request names an OSDMap epoch that includes the blocklist entry,
		// so the OSD evaluates it with that map.
		fencing.ReadAfter = recoveryOSDRead(ctx, osd, request(fencing.PlacementAfter), payload)
		if r := fencing.ReadAfter; r.Error == "" || r.DataBytes != 0 || r.OSDErrCode != 0 && r.OSDErrCode != -108 {
			t.Fatalf("fenced address instance still read object data or failed differently: %+v", r)
		}
		dialsP := newRecoveryDials(true)
		reader := recoveryClient(t, ctx, identity, keyFile, dialsP, func(o *control.Options) { o.EnableMDS, o.EnableCephFS, o.EnableOSD = false, false, true })
		fencing.ReaderGlobalID, fencing.ReaderNonce = reader.Snapshot().GlobalID, reader.Snapshot().AddressNonce
		nativeControl.goGIDs[fencing.ReaderGlobalID] = true
		readerOSD, err := cephmsgr.OpenOSD(ctx, reader, cephmsgr.OSDTarget{ID: fencing.PlacementAfter.Primary, Address: fencing.OSDAddress})
		if err != nil {
			t.Fatal("open primary OSD from the separate client", err)
		}
		fencing.ReaderRead = recoveryOSDRead(ctx, readerOSD, request(fencing.PlacementAfter), payload)
		if r := fencing.ReaderRead; r.Error != "" || r.Code != 0 || !r.DataEqual || r.GlobalID != fencing.ReaderGlobalID {
			t.Fatalf("a separate client could not read the object: %+v", r)
		}
		fencing.OSDDials = [2]uint32{dialsF.OSD.Load(), dialsP.OSD.Load()}
		if err := errors.Join(reader.Close(), clientF.Close()); err != nil {
			t.Fatal(err)
		}
		_, n = observe(t, gidR)
		if err := checkNativeCephFSSession(n, identity, metadata("recovery")); err != nil || n.Address != addressR {
			t.Fatal("restart client session changed during the eviction", err)
		}
	}) {
		return
	}

	if !leaf("held_flock_acquired_before_restart", func(t *testing.T) {
		hf.Directory, hf.File, hf.GlobalID, hf.AddressNonce, hf.NativeAddress = oracle.Plan.Directory, oracle.Plan.GoFile, gidR, nonceR, addressR
		hf.MDSBefore = nativeControl.mds
		call, first, trace, e := submitFirst(t, sessionR, agentR, "restart", "mkdir flock directory", cephmsgr.MDSRequest{Op: cephmsgr.MDSOpMkdir, Flags: cephmsgr.MDSRequestFlagWantDentry,
			Args: cephfsMkdirArgs(0o40755), Path: cephmsgr.MDSFilePath{Ino: 1, Path: oracle.Plan.Directory}})
		waitSafe(t, sessionR, call, first, e, true)
		if first.Result != 0 || trace.Target == nil || trace.DentryName != oracle.Plan.Directory {
			t.Fatalf("flock directory mkdir reply differs: %+v", e)
		}
		heldDirIno = trace.Target.Ino
		call, first, trace, e = submitFirst(t, sessionR, agentR, "restart", "create flock file", create(heldDirIno, oracle.Plan.GoFile))
		hf.Ino = createdIno(t, oracle.Plan.GoFile, first, trace)
		if safe := waitSafe(t, sessionR, call, first, e, true); safe.Result != 0 {
			t.Fatalf("flock file create safe result %d", safe.Result)
		}
		// As in the ordinary metadata acceptance, close the create's handle and
		// give the file a nonzero change_attr with one xattr (the closed native
		// probe requires a nonzero version), observe it natively, then reopen
		// it. The new handle stays open for the whole lock lifetime and is
		// closed only after the explicit unlock.
		agentR.open(hf.Ino, cephFileModeRDWR)
		if _, _, err := agentR.close(hf.Ino, cephFileModeRDWR); err != nil {
			t.Fatal("close the created flock file", err)
		}
		xattrValue, err := hex.DecodeString(oracle.Plan.XattrValueHex)
		if err != nil || len(xattrValue) == 0 {
			t.Fatal("plan xattr value is not usable", err)
		}
		call, first, _, e = submitFirst(t, sessionR, agentR, "restart", "flock-file-setxattr", cephmsgr.MDSRequest{Op: cephmsgr.MDSOpSetxattr, Args: cephfsSetxattrArgs(0, 0),
			Path: cephmsgr.MDSFilePath{Ino: hf.Ino}, Path2: cephmsgr.MDSFilePath{Path: oracle.Plan.XattrName}, Data: xattrValue})
		if safe := waitSafe(t, sessionR, call, first, e, true); first.Result != 0 || safe.Result != 0 {
			t.Fatalf("flock file setxattr failed: %d %d", first.Result, safe.Result)
		}
		nativeXattr, err := nativeControl.request(ctx, "getxattr", "go-file")
		if err != nil || nativeXattr.Native == nil || nativeXattr.Native.ValueHex != oracle.Plan.XattrValueHex || nativeControl.goGIDs[nativeXattr.Native.NativeGlobalID] {
			t.Fatal("native getxattr does not return the xattr just set by Go", err)
		}
		agentR.open(hf.Ino, cephFileModeRDWR)
		_, opened, _, oe := submitFirst(t, sessionR, agentR, "restart", "flock-open", cephmsgr.MDSRequest{Op: cephmsgr.MDSOpOpen, Args: cephfsOpenArgs(cephOpenReadWrite, 0, 0),
			Path: cephmsgr.MDSFilePath{Ino: hf.Ino}})
		if opened.Result != 0 || !opened.Safe {
			t.Fatalf("flock file open differs: %+v", oe)
		}
		if recipe.hasSecond() {
			openSecond(t)
		}
		// Each SETFILELOCK is recorded once Submit accepted it. The reconnect
		// blobs carry exactly the locks the steps leave, in recipe order.
		for i, st := range recipe.steps() {
			l := st.Lock.held(gidR, gidS)
			kind := l.Type
			if st.Unlock {
				kind = cephFlockUnlock
			}
			name := recipe.stepName(i)
			s, a, label := sessionR, agentR, "restart"
			if st.Lock.Second {
				s, a, label = sessionS, agentS, "second"
			}
			call, first, _, e := submitFirstHooked(t, s, a, label, name, cephmsgr.MDSRequest{Op: cephmsgr.MDSOpSetFileLock,
				Path: cephmsgr.MDSFilePath{Ino: hf.Ino}, Args: l.args(kind)}, hf.acceptFlock(name, l, kind), hf.settleFlock)
			safe := waitSafe(t, s, call, first, e, false)
			if first.Result != 0 || safe.Result != 0 {
				t.Fatalf("Go %s failed: %d %d", name, first.Result, safe.Result)
			}
		}
		hf.Locks = recipe.locksFor(gidR, gidS)
		if recipe.Waiter != nil {
			submitWaiter(t)
		}
		err = heldFlockObserve(ctx, nativeControl, recipe.probesFor(hf.Locks, 0), hf.Ino, &heldNativeBaseline, &hf.ProbeBefore)
		hf.NativeBefore = heldNativeBaseline
		if err != nil {
			t.Fatal("native nonblocking probes do not see the Go locks", err)
		}
		if hf.GetBefore, err = heldLockGets(t, sessionR, agentR, "restart", "before-restart", hf.Locks); err != nil {
			t.Fatal("GETFILELOCK before restart does not identify the first held Go lock of each rule:", err)
		}
	}) {
		return
	}

	// reconcileRestart runs once, after the restart leaf failed, under its own
	// bounded context (the test context may be spent). It lifts the journal
	// pause of a restart that was never fired, or waits until the issued
	// restart's new incarnation is up:active and adopts it; it then removes
	// the owned namespace through a session of that current incarnation and
	// checks natively that the namespace and every owned session are gone.
	// It never removes a blocklist entry: the fencing of a still-mapped
	// incarnation stays, and the fixture cleanup removes only entries it can
	// attribute. The leaf's own failure stays the result; reconciliation
	// errors are added to it, never substituted for it.
	reconcileRestart := func(t *testing.T, fireDone <-chan struct{}) {
		rc, stop := context.WithTimeout(context.Background(), 4*time.Minute)
		defer stop()
		r := &recoveryReconcileEvidence{FailedAfterPhase: restart.Phase, Started: time.Now()}
		restart.Reconcile = r
		report := func(message string) {
			t.Errorf("reconcile after the restart leaf failed in phase %q: %s", r.FailedAfterPhase, message)
		}
		failf := func(format string, args ...any) { r.failf(report, format, args...) }
		defer r.finish(report)
		if fireDone != nil {
			select {
			case <-fireDone:
			case <-rc.Done():
				failf("the issued restart-fire request did not return")
				return
			}
		}
		r.FireOutcome = restart.FireState
		switch {
		case fireDone == nil || restart.FireState == "armed":
			// Never fired: the armed incarnation still serves, so only a
			// journal pause has to be lifted before the namespace removal.
			if p := restart.Pause; p != nil && p.State == "applied" {
				resumed, err := nativeControl.request(rc, "restart-resume", "")
				if err != nil {
					failf("lift the journal pause: %v", err)
					return
				}
				r.Resumed = resumed.Restart.Pause
			}
		case restart.AdoptedGID != 0:
			// Already adopted: only the namespace and sessions remain.
		case restart.FireState == "applied" || restart.FireState == "uncertain":
			// Stop resuming toward the failed incarnation, then confirm the
			// active new incarnation before any other action.
			connR.Close()
			for {
				status, err := nativeControl.request(rc, "restart-status", "")
				if err != nil {
					failf("read the restart status: %v", err)
					return
				}
				s := status.RankStatus
				r.StatusTimeline = append(r.StatusTimeline, recoveryStatusSample{AfterFireMillis: time.Since(restart.FireStarted).Milliseconds(), FSMapEpoch: s.FSMapEpoch, Rank0: s.Rank0,
					Failed: s.Failed, ArmedPresent: s.ArmedPresent, ArmedBlocklist: s.ArmedBlocklist})
				if s.Rank0 != nil && s.Rank0.GID != restart.ArmedGID && s.Rank0.Name == current.MDS.Name && s.Rank0.State == "up:active" && !s.ArmedPresent {
					break
				}
				select {
				case <-rc.Done():
					failf("the new incarnation did not become active; the armed incarnation's fencing is kept")
					return
				case <-time.After(time.Second):
				}
			}
			adopted, err := nativeControl.request(rc, "restart-adopt", "")
			if err != nil {
				failf("adopt the new incarnation: %v", err)
				return
			}
			r.Adopted = adopted.Restart.Adopted
			restart.Pause = adopted.Restart.Pause
		default:
			failf("the restart fire outcome is unknown (%q: %s); the fixture refuses every other action", restart.FireState, restart.FireError)
			return
		}
		// A session of the current incarnation removes the owned entries.
		session, agent := active, agentR
		if active != nil && active != sessionR {
			agent = agentR2
		}
		if session == nil || session.Status().State != cephmsgr.MDSSessionOpen {
			r.CleanupSession = "fresh"
			dials := newRecoveryDials(false, nativeControl.mds.Endpoint)
			// A setup failure is an error of this receipt, not a t.Fatal: the
			// remaining terminal checks are then not run and finish records
			// the reconciliation as incomplete.
			client, release, err := dialRecoveryClient(rc, baseOptions, identity, keyFile, dials, func(o *control.Options) { o.EnableMDS, o.EnableCephFS, o.EnableOSD = true, true, false })
			if err != nil {
				failf("set up a fresh cleanup client: %v", err)
				return
			}
			defer release()
			r.FreshGlobalID = client.Snapshot().GlobalID
			nativeControl.goGIDs[r.FreshGlobalID] = true
			conn, err := cephmsgr.OpenMDS(rc, client, cephmsgr.MDSTarget{FilesystemID: fresh.FSCID, Rank: 0, Address: fmt.Sprintf("v2:%s/%d", nativeControl.mds.Endpoint, nativeControl.mds.Nonce)})
			if err != nil {
				failf("open the current incarnation: %v", err)
				return
			}
			if session, err = conn.OpenSession(rc, cephmsgr.MDSSessionOptions{Metadata: metadata("reconcile"), RenewInterval: 2 * time.Second, MaxEvents: 1024}); err != nil {
				failf("open a cleanup session: %v", err)
				return
			}
			agent = startCephFSCapAgent(rc, session)
		} else {
			r.CleanupSession = "active"
		}
		remove := func(op uint32, parent uint64, name string) {
			removal := recoveryRemoval{Op: "unlink", Parent: parent, Name: name}
			if op == cephmsgr.MDSOpRmdir {
				removal.Op = "rmdir"
			}
			defer func() { r.Removals = append(r.Removals, removal) }()
			if parent == 0 {
				// The parent directory was never created.
				removal.Absent = true
				return
			}
			call, err := session.Submit(rc, cephmsgr.MDSRequest{Op: op, Path: cephmsgr.MDSFilePath{Ino: parent, Path: name}})
			if err != nil {
				removal.Error = err.Error()
				failf("%s %s: %v", removal.Op, name, err)
				return
			}
			removal.Transaction = call.Transaction()
			wait, stopWait := context.WithTimeout(rc, 30*time.Second)
			defer stopWait()
			first, err := call.Wait(wait)
			if err == nil {
				_, _, err = agent.applyReply(name, first)
			}
			if err != nil {
				removal.Error = err.Error()
				failf("%s %s: %v", removal.Op, name, err)
				return
			}
			removal.Result = first.Result
			switch {
			case first.Result == -cephENOENT:
				removal.Absent = true
				return
			case first.Result != 0:
				failf("%s %s returned %d", removal.Op, name, first.Result)
				return
			}
			if !first.Safe {
				if err := session.FlushJournal(wait); err != nil {
					removal.Error = err.Error()
					failf("flush the journal after %s %s: %v", removal.Op, name, err)
					return
				}
				if safe, err := call.WaitSafe(wait); err != nil || safe.Result != 0 {
					removal.Error = fmt.Sprint(err)
					failf("%s %s was not made safe: %v", removal.Op, name, err)
					return
				}
			}
			removal.Absent = true
		}
		remove(cephmsgr.MDSOpUnlink, boundaryIno, plan.Replayed)
		remove(cephmsgr.MDSOpRmdir, dirIno, plan.Boundary)
		for _, name := range slices.Concat(plan.FlushPlain, plan.FlushRequested, []string{plan.Fenced, plan.Held, plan.Unanswered}) {
			remove(cephmsgr.MDSOpUnlink, dirIno, name)
		}
		if dirIno != 0 {
			remove(cephmsgr.MDSOpRmdir, 1, plan.Directory)
		}
		if heldDirIno != 0 {
			remove(cephmsgr.MDSOpUnlink, heldDirIno, hf.File)
			remove(cephmsgr.MDSOpRmdir, 1, hf.Directory)
		}
		items, barrier := agent.releaseAll()
		if err := session.ReleaseCaps(rc, items, barrier); err != nil {
			failf("release caps: %v", err)
		}
		closing, stopClose := context.WithTimeout(rc, 15*time.Second)
		err := session.Close(closing)
		stopClose()
		if r.SessionClosed = err == nil && session.Status().State == cephmsgr.MDSSessionClosed; !r.SessionClosed {
			failf("close the cleanup session: %v", err)
		}
		// Native readback of the namespace and of every owned session.
		if st, err := nativeControl.stat(rc, "dir"); err != nil {
			failf("native stat of the recovery directory: %v", err)
		} else if r.RecoveryDirAbsent = !st.Exists && st.Errno == 2; !r.RecoveryDirAbsent {
			failf("the recovery directory remains natively: %+v", st)
		}
		if st, err := nativeControl.request(rc, "stat", "dir"); err != nil || st.Native == nil || st.Native.Stat == nil {
			failf("native stat of the metadata plan directory: %v", err)
		} else if r.PlanDirAbsent = !st.Native.Stat.Exists && st.Native.Stat.Errno == 2; !r.PlanDirAbsent {
			failf("the metadata plan directory remains natively: %+v", st.Native.Stat)
		}
		observed, err := nativeControl.request(rc, "observe", strconv.FormatUint(gidR, 10))
		if err != nil {
			failf("native session listing: %v", err)
			return
		}
		r.Blocklist, r.OwnedSessionsChecked = observed.Blocklist, true
		for _, gid := range []uint64{gidR, r.FreshGlobalID} {
			if gid != 0 && observed.session(gid) != nil {
				r.OwnedSessionsLeft = append(r.OwnedSessionsLeft, gid)
			}
		}
		if len(r.OwnedSessionsLeft) != 0 {
			failf("owned sessions remain natively: %v", r.OwnedSessionsLeft)
		}
	}

	if !leaf("mds_restart_reconnect_replay", func(t *testing.T) {
		armed, err := nativeControl.request(ctx, "restart-arm", "")
		if err != nil {
			t.Fatal(err)
		}
		a := armed.Restart.Armed
		restart.ArmedGID, restart.ArmedNonce, restart.ArmedIncarnation, restart.ArmedEndpoint = a.GID, a.Nonce, a.Incarnation, a.Endpoint
		restart.Phase = "armed"
		// From here a failure can leave a journal pause, an issued restart or
		// owned namespace entries behind; reconcile them after this leaf.
		var fireDone chan struct{}
		t.Cleanup(func() {
			if t.Failed() {
				reconcileRestart(t, fireDone)
			}
		})
		// The held file: create it and wait for the safe reply without asking
		// for a journal flush, so the safe reply marks a journal tick.
		call, first, trace, e := submitFirst(t, sessionR, agentR, "restart", plan.Held, create(dirIno, plan.Held))
		heldIno := createdIno(t, plan.Held, first, trace)
		safe := waitSafe(t, sessionR, call, first, e, false)
		inos[plan.Held] = heldIno
		restart.TickSyncedByUnsafeSafe, restart.HeldCreateUnsafeToSafeMicros = !first.Safe, e.UnsafeToSafeMicros
		tick := safe.Received
		agentR.open(heldIno, cephFileModeRDWR)
		// Hold both handles across the restart. A caller-owned pending size
		// flush will extend this empty file sparsely, without object writes.
		agentR.open(heldIno, cephFileModeRD)
		_, opened, _, oe := submitFirst(t, sessionR, agentR, "restart", "open "+plan.Held, cephmsgr.MDSRequest{Op: cephmsgr.MDSOpOpen, Args: cephfsOpenArgs(cephOpenReadOnly, 0, 0),
			Path: cephmsgr.MDSFilePath{Ino: heldIno}})
		if opened.Result != 0 || !opened.Safe {
			t.Fatalf("open for read differs: %+v", oe)
		}
		if c, _ := agentR.cap(heldIno); c.Issued&cephCapFileRD == 0 {
			t.Fatal("held file was not issued Fr", cephCapString(c.Issued))
		}
		restart.Phase = "held"
		// The replayed create gets a fresh parent. A create wrlocks its parent's
		// filelock and nestlock; the recovery directory's are dirtied by every
		// create above and nudged by Locker::scatter_tick, whose writebehind is
		// journaled and keeps the lock unstable until that entry commits. A
		// fresh directory carries no aged dirty scatter state, so no writebehind
		// can hold its locks while the journal is paused.
		call, first, trace, e = submitFirst(t, sessionR, agentR, "restart", "mkdir "+plan.Boundary, cephmsgr.MDSRequest{Op: cephmsgr.MDSOpMkdir, Flags: cephmsgr.MDSRequestFlagWantDentry,
			Args: cephfsMkdirArgs(0o40755), Path: cephmsgr.MDSFilePath{Ino: dirIno, Path: plan.Boundary}})
		waitSafe(t, sessionR, call, first, e, true)
		if first.Result != 0 || trace.Target == nil || trace.DentryName != plan.Boundary {
			t.Fatalf("boundary directory mkdir reply differs: %+v", e)
		}
		boundaryIno = trace.Target.Ino
		inos[plan.Boundary], restart.BoundaryDirIno = boundaryIno, boundaryIno
		restart.Phase = "boundary-directory"
		// The fault boundary: the armed incarnation's journal submitter stops
		// appending entries. The fixture confirms that the daemon applied it.
		paused, err := nativeControl.request(ctx, "restart-pause", "")
		if err != nil {
			t.Fatal("pause the armed incarnation's journal", err)
		}
		restart.Pause = paused.Restart.Pause
		restart.Phase = "paused"
		// The mutation to replay, qualified by a positive unsafe reply from the
		// armed incarnation.
		callA, firstA, traceA, eA := submitFirst(t, sessionR, agentR, "restart", plan.Replayed, create(boundaryIno, plan.Replayed))
		restart.ReplayedIno = createdIno(t, plan.Replayed, firstA, traceA)
		restart.ReplayedTID, restart.ReplayedUnsafeMDS = callA.Transaction(), nativeControl.mds
		restart.ReplayedUnsafeAfterTickMicros = firstA.Received.Sub(tick).Microseconds()
		if firstA.Safe {
			t.Fatalf("the replayed create was answered safe at once: %+v", eA)
		}
		restart.Phase = "replayed-unsafe"
		// Force the window the race used to lose: ask for a journal flush now.
		// On a running submitter this makes a create safe within milliseconds
		// (journal_flush_unsafe_to_safe); while paused it only queues a flush
		// marker behind the held entry.
		if err := sessionR.FlushJournal(ctx); err != nil {
			t.Fatal("request a journal flush inside the boundary", err)
		}
		restart.ForcedFlushAfterUnsafeMicros = time.Since(firstA.Received).Microseconds()
		inflight, err := nativeControl.request(ctx, "restart-inflight", fmt.Sprintf("%d:%d", gidR, callA.Transaction()))
		if err != nil {
			t.Fatal("read the armed incarnation's op tracker", err)
		}
		restart.BoundaryOp, restart.BoundaryCheckedAfterUnsafeMicros = inflight.Restart.Boundary, time.Since(firstA.Received).Microseconds()
		if b := restart.BoundaryOp; !b.Held || b.Op == nil || !strings.Contains(b.Op.Description, " create ") {
			t.Fatal("the replayed create is not held uncommitted on the armed incarnation after a forced journal flush", restart.BoundaryOp)
		}
		probe, stopProbe := context.WithCancel(ctx)
		stopProbe()
		if _, err := callA.WaitSafe(probe); err == nil {
			t.Fatal("the replayed create became safe on the paused incarnation")
		}
		restart.Phase = "boundary-held"
		holding, release := dialsR.armHold()
		defer release()
		lostSeen := make(chan time.Time, 1)
		go func(s *cephmsgr.MDSSession) {
			<-s.Done()
			lostSeen <- time.Now()
		}(sessionR)
		fireDone = make(chan struct{})
		var fireErr error
		restart.FireStarted, restart.Phase = time.Now(), "fired"
		go func() {
			defer close(fireDone)
			var fired nativeMDSCephFSReceipt
			fired, fireErr = nativeControl.request(ctx, "restart-fire", "")
			restart.FireAcked = time.Now()
			if fired.Restart != nil {
				restart.FireState = fired.Restart.State
			}
			if fireErr != nil {
				restart.FireError = fireErr.Error()
			}
		}()
		afterFire := func(at time.Time) int64 { return at.Sub(restart.FireStarted).Microseconds() }
		// The first redial after the transport fault is held while a request
		// that never reaches any MDS is submitted.
		var callB *cephmsgr.MDSRequestCall
		select {
		case <-holding:
			restart.RedialHeldAt = time.Now()
			restart.RedialAfterFireMicros = afterFire(restart.RedialHeldAt)
			probe, stop := context.WithCancel(ctx)
			stop()
			if _, err := callA.WaitSafe(probe); err == nil {
				t.Fatal("the replayed create became safe before the MDS failed although the armed incarnation's journal was paused")
			}
			eB := &recoveryRequestEvidence{Name: plan.Unanswered, Session: "restart", Op: cephmsgr.MDSOpCreate, MDSMapEpoch: epoch, submitted: time.Now()}
			requests = append(requests, eB)
			requestB := create(dirIno, plan.Unanswered)
			requestB.MDSMapEpoch = epoch
			callB, err = sessionR.Submit(ctx, requestB)
			restart.UnansweredSubmittedAfterFireMicros = afterFire(time.Now())
			if err != nil {
				restart.UnansweredSubmitError, eB.Error = err.Error(), err.Error()
			} else {
				eB.Transaction = callB.Transaction()
			}
			release()
		case <-sessionR.Done():
			t.Fatal("session ended before any redial", sessionR.Err())
		case <-time.After(30 * time.Second):
			t.Fatal("the transport did not fault after the MDS fail")
		}
		<-fireDone
		restart.FireAckMicros = afterFire(restart.FireAcked)
		if fireErr != nil {
			t.Fatal("native MDS fail", fireErr)
		}
		select {
		case restart.LostAt = <-lostSeen:
		case <-time.After(45 * time.Second):
			t.Fatal("the session did not end after the MDS restart")
		}
		restart.Phase = "lost"
		lost := sessionR
		lostStatus := lost.Status()
		restart.LostAfterFireMicros, restart.LostAfterRedialMicros = afterFire(restart.LostAt), restart.LostAt.Sub(restart.RedialHeldAt).Microseconds()
		restart.ResumeError, restart.ResumesBeforeLost, restart.LostGeneration = describeRecoveryError(lost.Err()), connR.Resumes(), lostStatus.Generation
		select {
		case <-connR.Done():
			restart.ConnectionDone = true
		default:
		}
		restart.MDSDials = dialsR.attempts()
		probe, stop := context.WithCancel(ctx)
		stop()
		_, errA := callA.WaitSafe(probe)
		restart.ReplayedBeforeLost = describeRecoveryError(errA)
		if first, err := callA.Wait(probe); err == nil && !first.Safe {
			restart.ReplayedFirstStillUnsafe = true
		}
		if callB != nil {
			_, errB := callB.Wait(probe)
			restart.UnansweredBeforeLost = describeRecoveryError(errB)
		}
		if lostStatus.State != cephmsgr.MDSSessionLost || !restart.ReplayedBeforeLost.OutcomeUnknown || !restart.ReplayedFirstStillUnsafe {
			t.Fatalf("session or replay candidate did not end with an unknown outcome: %+v", restart)
		}
		select {
		case <-agentR.done:
		case <-time.After(10 * time.Second):
			t.Fatal("capability agent did not observe the lost session")
		}
		if sessionS != nil {
			select {
			case <-sessionS.Done():
			case <-time.After(45 * time.Second):
				t.Fatal("the second client's session did not end after the MDS restart")
			}
			if sessionS.Status().State != cephmsgr.MDSSessionLost {
				t.Fatal("the second client's session did not end Lost", sessionS.Status(), sessionS.Err())
			}
			select {
			case <-agentS.done:
			case <-time.After(10 * time.Second):
				t.Fatal("the second capability agent did not observe the lost session")
			}
		}
		// Native: wait for the new incarnation in up:reconnect.
		var newRank *nativeMDSCephFSDaemon
		deadline := time.Now().Add(60 * time.Second)
		for newRank == nil {
			r, err := nativeControl.request(ctx, "restart-status", "")
			if err != nil {
				t.Fatal(err)
			}
			s := r.RankStatus
			restart.StatusTimeline = append(restart.StatusTimeline, recoveryStatusSample{AfterFireMillis: time.Since(restart.FireStarted).Milliseconds(), FSMapEpoch: s.FSMapEpoch, Rank0: s.Rank0,
				Failed: s.Failed, ArmedPresent: s.ArmedPresent, ArmedBlocklist: s.ArmedBlocklist})
			if s.Rank0 != nil && s.Rank0.GID != restart.ArmedGID && s.Rank0.Name == a.Name && s.Rank0.Nonce != 0 && s.Rank0.State != "up:replay" {
				newRank = s.Rank0
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("the restarted MDS did not reach its reconnect phase", s)
			}
			time.Sleep(100 * time.Millisecond)
		}
		restart.ReconnectStateSeen, restart.Phase = newRank.State, "reconnect-phase"
		if newRank.Nonce == restart.ArmedNonce || newRank.State != "up:reconnect" {
			t.Fatal("the restarted MDS is not a new incarnation waiting in up:reconnect", newRank)
		}
		dialsR.allowMDS(newRank.Endpoint)
		newTarget := cephmsgr.MDSTarget{FilesystemID: fresh.FSCID, Rank: 0, Address: fmt.Sprintf("v2:%s/%d", newRank.Endpoint, newRank.Nonce)}
		if err := connR.Close(); err != nil {
			t.Fatal(err)
		}
		caps, realmState, err := agentR.reconnectState(realms)
		if err != nil {
			t.Fatal(err)
		}
		// The held locks are carried only by this explicit, caller-selected
		// reconnect record. SETFILELOCK is not submitted again. The
		// counterfactual cell sends the record without the blob.
		heldCap := slices.IndexFunc(caps, func(c cephmsgr.MDSCapReconnect) bool { return c.Ino == hf.Ino })
		if heldCap < 0 || len(caps[heldCap].Flock) != 0 {
			t.Fatal("the held-lock inode has no capability to reconnect, or already carries a lock blob")
		}
		if !recipe.NoBlob {
			heldBlob := heldLockBlob(heldLocksOfSession(hf.Locks, recipe, false))
			caps[heldCap].Flock, hf.ReconnectBlobHex = heldBlob, hex.EncodeToString(heldBlob)
		}
		// Stage an explicit pending UPDATE while the old session is Lost.
		// Its first send precedes MClientReconnect; it is not a retry.
		agentR.mu.Lock()
		held := agentR.caps[heldIno]
		if held == nil || held.Issued&cephCapFileWR == 0 || held.MaxSize < 4096 {
			agentR.mu.Unlock()
			t.Fatal("held file lacks the write capability for the pending flush")
		}
		heldRealm, ok := realms[held.Realm]
		if !ok {
			agentR.mu.Unlock()
			t.Fatal("held file lacks its snap realm context")
		}
		held.Size = 4096
		agentR.flushTID++
		flushTID := agentR.flushTID
		agentR.flushing[flushTID] = heldIno
		pendingFlush := cephmsgr.MDSCaps{Op: cephmsgr.MDSCapOpUpdate, Ino: held.Ino, CapID: held.CapID,
			Caps: held.Implemented, Wanted: held.fileWanted() | held.Wanted, Dirty: cephCapFileWR,
			UID: held.UID, GID: held.GID, Mode: held.Mode, NLink: held.NLink,
			Size: held.Size, MaxSize: held.MaxSize, TruncateSize: held.TruncateSize, TruncateSeq: held.TruncateSeq,
			MTime: held.MTime, ATime: held.ATime, CTime: held.CTime, TimeWarpSeq: held.TimeWarpSeq,
			InlineVersion: held.InlineVersion, BTime: held.BTime, ChangeAttr: held.ChangeAttr,
			OldestFlushTID: agentR.oldestFlushTIDLocked(), SnapFollows: heldRealm.Seq, OSDEpochBarrier: agentR.barrier,
			CallerUID: ^uint32(0), CallerGID: ^uint32(0), Files: -1, Subdirs: -1}
		pending := []cephmsgr.MDSReconnectCapFlush{{Caps: pendingFlush, FlushTID: flushTID}}
		if recipe.DirtySize != 0 {
			// The dirty cell: the lock inode itself carries a size-only flush.
			lc := agentR.caps[hf.Ino]
			if lc == nil || lc.Issued&cephCapFileWR == 0 || lc.MaxSize < recipe.DirtySize {
				agentR.mu.Unlock()
				t.Fatal("the lock inode lacks the write capability for its pending flush", lc)
			}
			lockRealm, ok := realms[lc.Realm]
			if !ok {
				agentR.mu.Unlock()
				t.Fatal("the lock inode lacks its snap realm context")
			}
			lc.Size = recipe.DirtySize
			agentR.flushTID++
			cell.DirtyFlushTID = agentR.flushTID
			agentR.flushing[cell.DirtyFlushTID] = hf.Ino
			dirty := cephmsgr.MDSCaps{Op: cephmsgr.MDSCapOpUpdate, Ino: lc.Ino, CapID: lc.CapID,
				Caps: lc.Implemented, Wanted: lc.fileWanted() | lc.Wanted, Dirty: cephCapFileWR,
				UID: lc.UID, GID: lc.GID, Mode: lc.Mode, NLink: lc.NLink,
				Size: lc.Size, MaxSize: lc.MaxSize, TruncateSize: lc.TruncateSize, TruncateSeq: lc.TruncateSeq,
				MTime: lc.MTime, ATime: lc.ATime, CTime: lc.CTime, TimeWarpSeq: lc.TimeWarpSeq,
				InlineVersion: lc.InlineVersion, BTime: lc.BTime, ChangeAttr: lc.ChangeAttr,
				OldestFlushTID: agentR.oldestFlushTIDLocked(), SnapFollows: lockRealm.Seq, OSDEpochBarrier: agentR.barrier,
				CallerUID: ^uint32(0), CallerGID: ^uint32(0), Files: -1, Subdirs: -1}
			pending = append(pending, cephmsgr.MDSReconnectCapFlush{Caps: dirty, FlushTID: cell.DirtyFlushTID})
		}
		agentR.mu.Unlock()
		flushEvidence := map[string]any{"message": pendingFlush, "flush_tid": flushTID, "sparse_metadata_only": true}
		facts["pre_reconnect_cap_flush"] = flushEvidence
		restart.ReconnectCaps, restart.ReconnectRealms = caps, realmState
		restart.ReconnectStarted = time.Now()
		restart.ReconnectAfterFireMicros, restart.ReconnectAfterLostMicros = afterFire(restart.ReconnectStarted), restart.ReconnectStarted.Sub(restart.LostAt).Microseconds()
		connR2, err := cephmsgr.OpenMDS(ctx, clientR, newTarget)
		if err != nil {
			t.Fatal("open the new MDS incarnation", err)
		}
		resubmit := []*cephmsgr.MDSRequestCall{callA}
		if callB != nil {
			resubmit = append(resubmit, callB)
		}
		// The waiting acquire has no reply: it is resubmitted after the
		// creates, with its original TID, and waits again.
		creates := len(resubmit)
		if waiterCall != nil {
			resubmit = append(resubmit, waiterCall)
		}
		reconnectCtx, stopReconnect := context.WithTimeout(ctx, 30*time.Second)
		sessionR2, calls, err := connR2.ReconnectSession(reconnectCtx, lost, cephmsgr.MDSReconnectState{Caps: caps, Realms: realmState, Resubmit: resubmit,
			PendingCapFlushes: pending},
			cephmsgr.MDSSessionOptions{Metadata: metadata("recovery"), RenewInterval: 2 * time.Second, MaxEvents: 1024})
		stopReconnect()
		restart.ReconnectMicros = time.Since(restart.ReconnectStarted).Microseconds()
		restart.ReconnectError = describeRecoveryError(err)
		if err != nil {
			t.Fatal("CephFS reconnect to the new incarnation", err)
		}
		active, restart.Phase = sessionR2, "reconnected"
		agentR2 = startCephFSCapAgentFrom(ctx, sessionR2, agentR)
		if sessionS != nil {
			// The second client reconnects right after the first: the new
			// incarnation stays in up:reconnect until every session of its
			// map reconnected, so no reply of the first client's
			// resubmissions arrives before.
			dialsS.allowMDS(newRank.Endpoint)
			if err := connS.Close(); err != nil {
				t.Fatal(err)
			}
			capsS, realmsS, err := agentS.reconnectState(realms)
			if err != nil {
				t.Fatal(err)
			}
			at := slices.IndexFunc(capsS, func(c cephmsgr.MDSCapReconnect) bool { return c.Ino == hf.Ino })
			if at < 0 || len(capsS[at].Flock) != 0 {
				t.Fatal("the second client has no capability of the lock inode to reconnect, or it already carries a lock blob")
			}
			blob := heldLockBlob(heldLocksOfSession(hf.Locks, recipe, true))
			capsS[at].Flock, cell.SecondBlobHex = blob, hex.EncodeToString(blob)
			connS2, err := cephmsgr.OpenMDS(ctx, clientS, newTarget)
			if err != nil {
				t.Fatal("open the new MDS incarnation from the second client", err)
			}
			reconnecting, stop := context.WithTimeout(ctx, 30*time.Second)
			s2, callsS, err := connS2.ReconnectSession(reconnecting, sessionS, cephmsgr.MDSReconnectState{Caps: capsS, Realms: realmsS},
				cephmsgr.MDSSessionOptions{Metadata: metadata("second"), RenewInterval: 2 * time.Second, MaxEvents: 1024})
			stop()
			if err != nil || len(callsS) != 0 || s2.Status().State != cephmsgr.MDSSessionOpen || s2.Status().GlobalID != gidS {
				t.Fatal("the second client's reconnect to the new incarnation differs", err)
			}
			sessionS2 = s2
			agentS2 = startCephFSCapAgentFrom(ctx, s2, agentS)
		}
		reopened := describeMDSSession("reconnected", identity, sessionR2)
		restart.Reopened = &reopened
		status := sessionR2.Status()
		restart.ReconnectedFrom = status.ReconnectedFrom
		if status.State != cephmsgr.MDSSessionOpen || status.ReconnectedFrom != restart.LostGeneration || status.GlobalID != gidR || len(calls) != len(resubmit) {
			t.Fatalf("reconnected session differs: %+v", status)
		}
		// The resubmitted calls keep their TIDs.
		for i, call := range calls[:creates] {
			name := plan.Replayed
			if i == 1 {
				name = plan.Unanswered
			}
			e := &recoveryRequestEvidence{Name: name + " resubmitted", Session: "reconnected", Op: cephmsgr.MDSOpCreate, Transaction: call.Transaction(), ResubmittedFrom: resubmit[i].Transaction(), submitted: restart.ReconnectStarted}
			requests = append(requests, e)
			if call.Transaction() != resubmit[i].Transaction() {
				t.Fatal("resubmitted call changed its TID", call.Transaction(), resubmit[i].Transaction())
			}
			waitCtx, stop := context.WithTimeout(ctx, 60*time.Second)
			first, err := call.Wait(waitCtx)
			stop()
			if err != nil {
				e.Error = err.Error()
				t.Fatal("first reply of a resubmitted call", name, err)
			}
			e.FirstMicros, e.FirstSafe, e.FirstResult, e.FirstArrival = first.Received.Sub(e.submitted).Microseconds(), first.Safe, first.Result, first.Arrival
			e.IsDentry, e.IsTarget, e.ExtraHex = first.IsDentry, first.IsTarget, hex.EncodeToString(first.Extra)
			if first.IsDentry || first.IsTarget {
				trace, _, err := agentR2.applyReply(name, first)
				if err != nil {
					t.Fatal(err)
				}
				if trace.Target != nil {
					e.TargetIno, e.TargetCaps = trace.Target.Ino, cephCapString(trace.Target.Cap.Caps)
				}
			}
			safe := waitSafe(t, sessionR2, call, first, e, true)
			ino, created := cephfsCreatedIno(first.Extra)
			if first.Result != 0 || safe.Result != 0 || !created {
				t.Fatalf("resubmitted %s did not complete: %+v", name, e)
			}
			if i == 0 {
				if ino != restart.ReplayedIno {
					t.Fatalf("replayed create reported ino %d, unsafe reply reported %d", ino, restart.ReplayedIno)
				}
			} else {
				restart.UnansweredIno = ino
				inos[name] = ino
			}
		}
		facts["resubmitted_replies"] = requests[len(requests)-creates:]
		if waiterCall != nil {
			waiterCall = calls[creates]
			requests = append(requests, &recoveryRequestEvidence{Name: "waiter-acquire resubmitted", Session: "reconnected", Op: cephmsgr.MDSOpSetFileLock,
				Transaction: waiterCall.Transaction(), ResubmittedFrom: cell.WaiterTID, submitted: restart.ReconnectStarted})
			if waiterCall.Transaction() != cell.WaiterTID {
				t.Fatal("the resubmitted waiting acquire changed its TID", waiterCall.Transaction(), cell.WaiterTID)
			}
		}
		// The new incarnation becomes active once reconnect, rejoin and client
		// replay finish; then the fixture adopts it.
		deadline = time.Now().Add(60 * time.Second)
		for {
			r, err := nativeControl.request(ctx, "restart-status", "")
			if err != nil {
				t.Fatal(err)
			}
			s := r.RankStatus
			restart.StatusTimeline = append(restart.StatusTimeline, recoveryStatusSample{AfterFireMillis: time.Since(restart.FireStarted).Milliseconds(), FSMapEpoch: s.FSMapEpoch, Rank0: s.Rank0,
				Failed: s.Failed, ArmedPresent: s.ArmedPresent, ArmedBlocklist: s.ArmedBlocklist})
			if s.Rank0 != nil && s.Rank0.GID == newRank.GID && s.Rank0.State == "up:active" {
				restart.ActiveAfterFireMicros, restart.Phase = afterFire(time.Now()), "active"
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("the restarted MDS did not become active", s)
			}
			time.Sleep(250 * time.Millisecond)
		}
		adopted, err := nativeControl.request(ctx, "restart-adopt", "")
		if err != nil {
			t.Fatal(err)
		}
		ad := adopted.Restart.Adopted
		restart.AdoptedGID, restart.AdoptedNonce, restart.AdoptedIncarnation, restart.AdoptedEndpoint = ad.GID, ad.Nonce, ad.Incarnation, ad.Endpoint
		restart.OldIncarnationFencing, restart.Pause, restart.Phase = adopted.Restart.OldFencing, adopted.Restart.Pause, "adopted"
		if ad.GID != newRank.GID || ad.Nonce != newRank.Nonce || ad.Endpoint != newRank.Endpoint {
			t.Fatal("adopted incarnation differs from the one reconnected", ad, newRank)
		}
		// The new incarnation's op tracker shows whether it executed the
		// replayed create (an MDRequest with REPLAY) or answered it from the
		// session's completed-request record (no MDRequest at all). It is read
		// first, before native oracles add their own requests to the history.
		ops, err := nativeControl.request(ctx, "recovery-ops", strconv.FormatUint(gidR, 10))
		if err != nil {
			t.Fatal(err)
		}
		restart.HistoricOps = ops.HistoricOps
		find := func(tid uint64) *nativeMDSCephFSHistoricOp {
			prefix := fmt.Sprintf("client_request(client.%d:%d ", gidR, tid)
			for i := range ops.HistoricOps {
				if strings.HasPrefix(ops.HistoricOps[i].Description, prefix) {
					return &ops.HistoricOps[i]
				}
			}
			return nil
		}
		ackDeadline := time.Now().Add(30 * time.Second)
		for {
			snapshot := agentR2.snapshot()
			if ack := slices.IndexFunc(snapshot.FlushAcks, func(a cephfsFlushAck) bool { return a.Transaction == flushTID }); ack >= 0 {
				a := snapshot.FlushAcks[ack]
				if a.Caps.Ino != heldIno || a.Caps.Dirty != pendingFlush.Dirty {
					t.Fatal("pre-reconnect flush ACK changed inode or dirty mask", a)
				}
				flushEvidence["ack"] = a
				break
			}
			if len(snapshot.Errors) != 0 || time.Now().After(ackDeadline) {
				t.Fatal("pre-reconnect flush did not receive its original TID ACK", snapshot.Errors)
			}
			time.Sleep(20 * time.Millisecond)
		}
		if cell.DirtyFlushTID != 0 {
			for {
				snapshot := agentR2.snapshot()
				if ack := slices.IndexFunc(snapshot.FlushAcks, func(a cephfsFlushAck) bool { return a.Transaction == cell.DirtyFlushTID }); ack >= 0 {
					a := snapshot.FlushAcks[ack]
					if a.Caps.Ino != hf.Ino || a.Caps.Dirty != cephCapFileWR {
						t.Fatal("the lock inode's flush ACK changed inode or dirty mask", a)
					}
					cell.DirtyFlushAck = a
					break
				}
				if len(snapshot.Errors) != 0 || time.Now().After(ackDeadline) {
					t.Fatal("the lock inode's pending flush did not receive its original TID ACK", snapshot.Errors)
				}
				time.Sleep(20 * time.Millisecond)
			}
		}
		heldStat, err := nativeControl.stat(ctx, plan.Held)
		if err != nil || !heldStat.Exists || heldStat.Ino != heldIno || heldStat.Size != pendingFlush.Size {
			t.Fatal("native stat did not observe the pre-reconnect size flush", heldStat, err)
		}
		flushEvidence["native_stat"] = heldStat
		for _, address := range adopted.Restart.ArmedAddresses {
			if !slices.ContainsFunc(adopted.Restart.OldFencing, func(b nativeMDSSessionsBlock) bool { return b.Address == address && !b.Range }) {
				t.Fatal("the failed incarnation's address is not blocklisted", address, adopted.Restart.OldFencing)
			}
		}
		hf.MDSAfter = *ad
		// One bounded snapshot: an absent TID may also have aged out of it.
		// The waiting acquire is still in flight (it is checked through the
		// in-flight read), and a second client's TIDs are not this session's.
		acquireInOps := slices.ContainsFunc(hf.Calls, func(c heldFlockCall) bool {
			return c.Type != cephFlockUnlock && c.Client == gidR && c.TID != cell.WaiterTID && find(c.TID) != nil
		})
		hf.AcquireTIDInHistoricOps = &acquireInOps
		if acquireInOps {
			t.Fatal("the new incarnation's historic-ops snapshot holds a client request for an original SETFILELOCK TID", hf.Calls)
		}
		replay := observeRecoveryReplay(ops.HistoricOps, gidR, callA.Transaction())
		restart.ReplayObservation, restart.ReplayedHistoricOp = &replay, replay.Op
		restart.ReplayExecutedByNewIncarnation = replay.Tracked && replay.ReplayFlag
		if callB != nil {
			restart.UnansweredHistoricOp = find(callB.Transaction())
			if restart.UnansweredHistoricOp == nil {
				t.Fatal("the new incarnation's op tracker lacks the resubmitted unanswered create", ops.HistoricOps)
			}
		}
		// The acceptance requires the positive observation that the adopted
		// incarnation executed the replayed create with REPLAY. Its absence
		// fails the test as an unobserved execution within the bounds of this
		// one read; it is not evidence of what an earlier incarnation did.
		if message := replay.failure(); message != "" {
			t.Fatal(message)
		}
		_, n := observe(t, gidR)
		if err := checkNativeCephFSSession(n, identity, metadata("recovery")); err != nil {
			t.Fatal("reconnected session is not natively open", err)
		}
		restart.NativeSessionAfter = n
		if n.Address != addressR || n.Caps <= 0 {
			t.Fatalf("reconnected session changed address or holds no caps: %+v", n)
		}
		replayed, err := nativeControl.stat(ctx, plan.Replayed)
		if err != nil {
			t.Fatal(err)
		}
		restart.ReplayedNativeIno = replayed.Ino
		if !replayed.Exists || replayed.Ino != restart.ReplayedIno || replayed.Mode != 0o100644 || replayed.NLink != 1 {
			t.Fatalf("replayed file differs natively: %+v (ino %d)", replayed, restart.ReplayedIno)
		}
		if callB != nil {
			unanswered, err := nativeControl.stat(ctx, plan.Unanswered)
			if err != nil {
				t.Fatal(err)
			}
			restart.UnansweredNative = unanswered.Ino
			if !unanswered.Exists || unanswered.Ino != restart.UnansweredIno {
				t.Fatalf("resubmitted unanswered create differs natively: %+v", unanswered)
			}
		}
		listing, err := nativeControl.request(ctx, "recovery-list", "")
		if err != nil {
			t.Fatal(err)
		}
		names := map[string]uint64{}
		for _, entry := range listing.Native.Entries {
			names[entry.Name] = entry.Stat.Ino
		}
		if len(names) != len(inos) {
			t.Fatalf("native listing after replay differs: %v vs %v", names, inos)
		}
		for name, ino := range inos {
			if names[name] != ino {
				t.Fatalf("native listing entry %s differs: %d vs %d", name, names[name], ino)
			}
		}
		// The restored lock: a native nonblocking probe conflicts with it and
		// the Go GETFILELOCK names the original owner and GlobalID, with the
		// same client identity and a different MDS incarnation.
		if hf.MDSAfter.GID == hf.MDSBefore.GID || hf.MDSAfter.Nonce == hf.MDSBefore.Nonce || hf.MDSAfter.Rank != hf.MDSBefore.Rank || hf.MDSAfter.Rank != 0 {
			t.Fatal("held-lock recovery did not cross to a new rank-0 MDS incarnation", hf.MDSBefore, hf.MDSAfter)
		}
		// still is the lock state the new incarnation must hold: the restored
		// locks, none without the blob, and a granted waiter once granted.
		still := slices.Clone(hf.Locks)
		if recipe.NoBlob {
			still = nil
		}
		if recipe.DirtySize != 0 {
			// The flushed size changed the file; the next probe fixes the
			// baseline the later ones must keep.
			heldNativeBaseline = nil
		}
		observeHeld := func(t *testing.T, what string, afterTID uint64) {
			t.Helper()
			start := len(hf.ProbeAfter)
			err := heldFlockObserve(ctx, nativeControl, recipe.probesFor(still, recipe.DirtySize), hf.Ino, &heldNativeBaseline, &hf.ProbeAfter)
			for j := start; j < len(hf.ProbeAfter); j++ {
				hf.ProbeAfter[j].AfterUnlockTID = afterTID
			}
			if err != nil {
				t.Fatalf("native probes %s with %d Go locks held differ: %v", what, len(still), err)
			}
		}
		observeHeld(t, "after the restart", 0)
		if hf.GetAfter, err = heldLockGets(t, sessionR2, agentR2, "reconnected", "after-restart", still); err != nil {
			t.Fatal("GETFILELOCK after restart does not identify the first original Go lock of each rule:", err)
		}
		if w := recipe.Waiter; w != nil {
			waiterPending(t, "after-restart")
			if w.Interrupt {
				// Client::_interrupt_filelock: the waiter's own arguments with
				// the *_INTR rule and type unlock.
				intr := waiterLock
				intr.Rule += 2
				name := "waiter-interrupt"
				call, first, _, e := submitFirstHooked(t, sessionR2, agentR2, "reconnected", name, cephmsgr.MDSRequest{Op: cephmsgr.MDSOpSetFileLock,
					Path: cephmsgr.MDSFilePath{Ino: hf.Ino}, Args: w.interruptArgs(waiterLock)}, hf.acceptFlock(name, intr, cephFlockUnlock), hf.settleFlock)
				cell.InterruptTID = call.Transaction()
				if safe := waitSafe(t, sessionR2, call, first, e, false); first.Result != 0 || safe.Result != 0 {
					t.Fatalf("the interrupt of the waiting acquire failed: %d %d", first.Result, safe.Result)
				}
				if reply := awaitWaiter(t); reply.Result != -cephEINTR {
					t.Fatal("the interrupted waiting acquire did not answer -EINTR", reply.Result)
				}
				inflightCheck(t, "after-interrupt", false)
				observeHeld(t, "after the interrupt", call.Transaction())
				if _, err := heldLockGets(t, sessionR2, agentR2, "reconnected", "after-interrupt", still); err != nil {
					t.Fatal("GETFILELOCK after the interrupt does not identify the held lock:", err)
				}
			}
		}
		// One explicit unlock per held lock, in order, through the session
		// that holds it. After each one the probes and GETFILELOCK must match
		// the locks still held. The last unlock wakes a waiting acquire,
		// which is probed only once the MDS granted it.
		granted := recipe.Waiter != nil && !recipe.Waiter.Interrupt
		for i, l := range hf.Locks {
			name := recipe.callName("unlock", i)
			s, a, label := sessionR2, agentR2, "reconnected"
			if recipe.Locks[i].Second {
				s, a, label = sessionS2, agentS2, "second-reconnected"
			}
			unlockCall, unlockFirst, _, unlockE := submitFirstHooked(t, s, a, label, name, cephmsgr.MDSRequest{Op: cephmsgr.MDSOpSetFileLock,
				Path: cephmsgr.MDSFilePath{Ino: hf.Ino}, Args: l.args(cephFlockUnlock)}, hf.acceptFlock(name, l, cephFlockUnlock), hf.settleFlock)
			if unlockSafe := waitSafe(t, s, unlockCall, unlockFirst, unlockE, false); unlockFirst.Result != 0 || unlockSafe.Result != 0 {
				t.Fatalf("explicit %s after restart failed: %d %d", name, unlockFirst.Result, unlockSafe.Result)
			}
			still = slices.DeleteFunc(still, func(h heldLock) bool { return h == l })
			if granted && i == len(hf.Locks)-1 {
				if reply := awaitWaiter(t); reply.Result != 0 {
					t.Fatal("the waiting acquire was not granted after the last unlock", reply.Result)
				}
				inflightCheck(t, "after-grant", false)
				still = append(still, waiterLock)
			}
			observeHeld(t, "after "+name, unlockCall.Transaction())
			if len(still) != 0 {
				holders, err := heldLockGets(t, sessionR2, agentR2, "reconnected", "after-"+name, still)
				hf.GetBetween = append(hf.GetBetween, holders)
				if err != nil {
					t.Fatalf("GETFILELOCK after %s does not identify the first still-held Go lock of each rule: %v", name, err)
				}
			}
		}
		if granted {
			name := "waiter-unlock"
			call, first, _, e := submitFirstHooked(t, sessionR2, agentR2, "reconnected", name, cephmsgr.MDSRequest{Op: cephmsgr.MDSOpSetFileLock,
				Path: cephmsgr.MDSFilePath{Ino: hf.Ino}, Args: waiterLock.args(cephFlockUnlock)}, hf.acceptFlock(name, waiterLock, cephFlockUnlock), hf.settleFlock)
			if safe := waitSafe(t, sessionR2, call, first, e, false); first.Result != 0 || safe.Result != 0 {
				t.Fatalf("the granted waiter's unlock failed: %d %d", first.Result, safe.Result)
			}
			still = nil
			observeHeld(t, "after the waiter's unlock", call.Transaction())
		}
		if err := heldFlockCallsMatch(hf.Calls, recipe.expectedCalls(gidR, gidS)); err != nil || hf.SetFileLockSubmissions != len(hf.Calls) {
			t.Fatal("application SETFILELOCK submissions differ from the recipe's exact sequence", err, hf.Calls)
		}
		// The hooks record only the expected call sites; the common ledger
		// holds every request the recipe submitted.
		if err := heldFlockLedgerMatches(requests, hf.Calls); err != nil {
			t.Fatal("a SETFILELOCK was submitted outside the held-lock calls:", err)
		}
		if err := heldLockResubmissions(requests, cell.WaiterTID); err != nil {
			t.Fatal(err)
		}
		if sessionS2 != nil {
			if _, _, err := agentS2.close(hf.Ino, cephFileModeRDWR); err != nil {
				t.Fatal("close the second client's lock handle", err)
			}
			items, barrier := agentS2.releaseAll()
			releasing, stop := context.WithTimeout(ctx, 10*time.Second)
			err := sessionS2.ReleaseCaps(releasing, items, barrier)
			stop()
			if err != nil {
				t.Fatal("release the second client's caps", err)
			}
			closing, stopClose := context.WithTimeout(ctx, 15*time.Second)
			err = sessionS2.Close(closing)
			stopClose()
			if err != nil || sessionS2.Status().State != cephmsgr.MDSSessionClosed {
				t.Fatal("the second client's Close was not confirmed", err)
			}
			if r, err := nativeControl.request(ctx, "observe", strconv.FormatUint(gidS, 10)); err != nil || r.session(gidS) != nil {
				t.Fatal("the second client's session remains natively", err)
			}
		}
		if _, _, err := agentR2.close(hf.Ino, cephFileModeRDWR); err != nil {
			t.Fatal("close held-lock handle", err)
		}
		if _, _, err := agentR2.close(heldIno, cephFileModeRD); err != nil {
			t.Fatal("close held handle", err)
		}
		if _, _, err := agentR2.close(heldIno, cephFileModeRDWR); err != nil {
			t.Fatal("close held write handle", err)
		}
		restart.Phase = "verified"
	}) {
		return
	}

	t.Run("cleanup_unlink_release_close", func(t *testing.T) {
		begin := time.Now()
		defer func() { caseTimes["cleanup_unlink_release_close"] = time.Since(begin).Milliseconds() }()
		call, first, _, e := submitFirst(t, active, agentR2, "reconnected", "unlink "+hf.File, cephmsgr.MDSRequest{Op: cephmsgr.MDSOpUnlink, Path: cephmsgr.MDSFilePath{Ino: heldDirIno, Path: hf.File}})
		if safe := waitSafe(t, active, call, first, e, true); safe.Result != 0 || first.Result != 0 {
			t.Fatalf("flock file unlink differs: %+v", e)
		}
		call, first, _, e = submitFirst(t, active, agentR2, "reconnected", "rmdir "+hf.Directory, cephmsgr.MDSRequest{Op: cephmsgr.MDSOpRmdir, Path: cephmsgr.MDSFilePath{Ino: 1, Path: hf.Directory}})
		if safe := waitSafe(t, active, call, first, e, true); safe.Result != 0 || first.Result != 0 {
			t.Fatalf("flock directory rmdir differs: %+v", e)
		}
		call, first, _, e = submitFirst(t, active, agentR2, "reconnected", "unlink "+plan.Replayed, cephmsgr.MDSRequest{Op: cephmsgr.MDSOpUnlink, Path: cephmsgr.MDSFilePath{Ino: boundaryIno, Path: plan.Replayed}})
		if safe := waitSafe(t, active, call, first, e, true); safe.Result != 0 || first.Result != 0 {
			t.Fatalf("unlink differs: %+v", e)
		}
		call, first, _, e = submitFirst(t, active, agentR2, "reconnected", "rmdir "+plan.Boundary, cephmsgr.MDSRequest{Op: cephmsgr.MDSOpRmdir, Path: cephmsgr.MDSFilePath{Ino: dirIno, Path: plan.Boundary}})
		if safe := waitSafe(t, active, call, first, e, true); safe.Result != 0 || first.Result != 0 {
			t.Fatalf("boundary directory rmdir differs: %+v", e)
		}
		for _, name := range slices.Sorted(maps.Keys(inos)) {
			if name == plan.Boundary {
				continue
			}
			call, first, _, e := submitFirst(t, active, agentR2, "reconnected", "unlink "+name, cephmsgr.MDSRequest{Op: cephmsgr.MDSOpUnlink, Path: cephmsgr.MDSFilePath{Ino: dirIno, Path: name}})
			if safe := waitSafe(t, active, call, first, e, true); safe.Result != 0 || first.Result != 0 {
				t.Fatalf("unlink differs: %+v", e)
			}
		}
		call, first, _, e = submitFirst(t, active, agentR2, "reconnected", "rmdir", cephmsgr.MDSRequest{Op: cephmsgr.MDSOpRmdir, Path: cephmsgr.MDSFilePath{Ino: 1, Path: plan.Directory}})
		if safe := waitSafe(t, active, call, first, e, true); safe.Result != 0 || first.Result != 0 {
			t.Fatalf("rmdir differs: %+v", e)
		}
		st, err := nativeControl.stat(ctx, "dir")
		if err != nil {
			t.Fatal(err)
		}
		if st.Exists || st.Errno != 2 {
			t.Fatal("native stat still finds the recovery directory", st)
		}
		_, n := observe(t, gidR)
		if n == nil {
			t.Fatal("reconnected session vanished before close")
		}
		before := n.Caps
		items, barrier := agentR2.releaseAll()
		releaseCtx, stop := context.WithTimeout(ctx, 10*time.Second)
		err = active.ReleaseCaps(releaseCtx, items, barrier)
		stop()
		if err != nil {
			t.Fatal("release caps", err)
		}
		samples := []int64{before}
		for range 8 {
			if _, n = observe(t, gidR); n == nil {
				t.Fatal("reconnected session vanished before close")
			}
			samples = append(samples, n.Caps)
			if n.Caps == 0 {
				break
			}
		}
		facts["release_items"], facts["num_caps_before_after_release"] = items, samples
		if samples[len(samples)-1] >= before || len(items) == 0 {
			t.Fatal("native num_caps did not drop after the release", samples)
		}
		closing, stopClose := context.WithTimeout(ctx, 15*time.Second)
		closeErr := active.Close(closing)
		stopClose()
		if closeErr != nil || active.Status().State != cephmsgr.MDSSessionClosed {
			t.Fatal("Close was not confirmed by the MDS", closeErr, active.Err())
		}
		select {
		case <-agentR2.done:
		case <-time.After(10 * time.Second):
			t.Fatal("capability agent did not observe the session end")
		}
		r, err := nativeControl.request(ctx, "observe", strconv.FormatUint(gidR, 10))
		if err != nil {
			t.Fatal(err)
		}
		if r.session(gidR) != nil {
			t.Fatal("closed session remains in the native session map")
		}
		var kinds []string
		for _, rec := range agentR2.snapshot().Records {
			kinds = append(kinds, rec.Kind)
		}
		sort.Strings(kinds)
		facts["reconnected_agent_record_kinds"] = slices.Compact(kinds)
		facts["restart_client_dials"] = [2]uint32{dialsR.MDS.Load(), dialsR.OSD.Load()}
		if dialsR.OSD.Load() != 0 {
			t.Fatal("restart client dialed an OSD")
		}
	})
}
