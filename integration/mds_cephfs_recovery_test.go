package integration_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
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

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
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
// restart or promotion of the recorded standby.
func readMDSCephFSTarget(dir string, fresh nativeMDSFresh) (nativeMDSCephFSTarget, error) {
	var target nativeMDSCephFSTarget
	if err := readMDSFreshJSON(filepath.Join(dir, "mds-cephfs-target.json"), &target); err != nil {
		return target, err
	}
	m := target.MDS
	source := fresh.MDSSource
	if target.Adopted == 1 {
		source = fresh.receiptSource("restart-adopt")
	}
	if target.Source != source || target.Token != fresh.Token || target.FSID != fresh.FSID || target.FSCID != fresh.FSCID || target.FSName != fresh.FSName ||
		m.Rank != 0 || m.State != "up:active" || m.GID == 0 || m.Nonce == 0 || m.Endpoint == "" || target.Adopted < 0 || target.Adopted > 1 ||
		target.Adopted == 0 && (m.Name != fresh.MDS.Name || m.GID != fresh.MDS.GID || m.Nonce != fresh.MDS.Nonce || m.Endpoint != fresh.MDS.Endpoint) ||
		target.Adopted == 1 && (!fresh.successor(fresh.MDS.Name, m.Name, m.GID) || m.GID == fresh.MDS.GID || m.Nonce == fresh.MDS.Nonce) {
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
// the armed incarnation (fixtureCluster.mdsCephFSSetJournalPause).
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
	if result.Source == "" || result.Source != f.receiptSource(action) || result.Token != x.token || result.RequestID <= x.last || result.Action != action || result.FSID != f.FSID || result.FSCID != f.FSCID ||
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
		if !f.successor(x.mds.Name, a.Name, a.GID) || a.GID == x.mds.GID || a.Nonce == x.mds.Nonce || a.Nonce == 0 || a.Rank != 0 || a.State != "up:active" || a.Incarnation == x.mds.Incarnation {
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
	x.fresh.MDSSource = result.Source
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

func newRecoveryDials(withOSD bool, endpoints ...string) *recoveryDials {
	d := &recoveryDials{osd: withOSD, mds: map[string]bool{}}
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
	want, profileErr := mdsFreshExpectedKeyType(nativeProfile().KeyType)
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
		_ = c.Close()
		dials.mu.Lock()
		defer dials.mu.Unlock()
		for _, relay := range dials.relays {
			_ = relay.Close()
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
		OutcomeUnknown: errors.As(err, &unknown), MDSSessionClosed: errors.Is(err, mds.ErrSessionClosed), MDSSessionReconnectDenied: errors.Is(err, mds.ErrSessionReconnectDenied)}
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
	ReconnectCaps                        []cephmds.CapReconnect
	ReconnectRealms                      []cephmds.RealmReconnect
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
		". The read is bounded by the daemon's op history (mds_op_history_size and mds_op_history_duration; 20 completed operations and 600 s by default at v20.2.4" +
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
	SessionState                   mds.SessionState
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

func (r recoveryOSDResult) fenced() bool {
	return r.Error != "" && r.OSDErrCode == cephEBLOCKLISTED && r.DataBytes == 0
}

func recoveryOSDRead(ctx context.Context, o *osd.Connection, request osd.Request, payload []byte) recoveryOSDResult {
	begin := time.Now()
	ctx, stop := context.WithTimeout(ctx, 30*time.Second)
	defer stop()
	reply, err := o.Request(ctx, request)
	r := recoveryOSDResult{Code: reply.Code, Transaction: reply.Transaction, GlobalID: reply.GlobalID, MapEpoch: reply.MapEpoch, PGPool: reply.PG.Pool, PGSeed: reply.PG.Seed, Micros: time.Since(begin).Microseconds()}
	if err != nil {
		r.Error = err.Error()
		var osdErr *osd.Error
		if errors.As(err, &osdErr) {
			r.OSDErrCode = osdErr.Code
		}
	}
	for _, op := range reply.Operations {
		r.Operations = append(r.Operations, op.Result)
	}
	if err != nil {
		for _, op := range reply.Operations {
			r.DataBytes += len(op.Data)
		}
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
// mds.CapReconnect.Flock blob (Client::_encode_filelocks layout) without a
// second SETFILELOCK; there is no restart-without-blob control.
// runCephFSRecovery is the recipe and heldFlockRecipe its lock-set parameter.
// Mixed cases promote the recorded standby and check fscrypt after reconnect.
// Not exercised: reconnect denial or a missed window, multiple
// ranks, non-root realms, waiting locks and crash durability.
//
//scenario:covers Messenger/CephX
//mixed:cluster ceph=18.2.7 peers_ceph=17.2.8 key_type=aes connection_mode=crc osd=1 osd_store=bluestore mds_fresh=1 mds_cephfs=1 capabilities=mds-metadata-failover
//mixed:cluster ceph=18.2.7 peers_ceph=17.2.8 mds_ceph=18.2.7 key_type=aes connection_mode=crc osd=1 osd_store=bluestore mds_fresh=1 mds_cephfs=1 capabilities=mds-metadata-failover
//mixed:cluster ceph=21.2.2 peers_ceph=19.2.8 key_type=aes connection_mode=crc osd=1 osd_store=bluestore mds_fresh=1 mds_cephfs=1 capabilities=mds-metadata-failover
//scenario:covers CLIENT to MDS/CephFS
func TestCephMDSCephFSRecoveryIntegration(t *testing.T) {
	runCephFSRecovery(t, exclusiveHeldFlock)
}

func runCephFSRecovery(t *testing.T, recipe heldFlockRecipe) {
	sc := &recoveryScenario{recipe: recipe}

	if nativeProfile().MDSCephFS != "1" {
		t.Skip("set CEPH_MSGR_TEST_MDS_CEPHFS=1 for owned native CephFS recovery acceptance")
	}
	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if dir == "" || !nativeProfile().freshLegacyMDS() || nativeProfile().MDSCommands == "1" || nativeProfile().MDSSessions == "1" {
		t.Fatal("CephFS recovery acceptance requires its owned legacy/no-HASHPSPOOL fixture")
	}
	var cancel context.CancelFunc
	sc.ctx, cancel = context.WithTimeout(context.Background(), 7*time.Minute)
	t.Cleanup(cancel)

	if err := readMDSFreshJSON(filepath.Join(dir, "mds-cephfs-oracle.json"), &sc.oracle); err != nil {
		t.Fatal(err)
	}
	if err := readMDSFreshJSON(filepath.Join(dir, "mds-fresh-oracle.json"), &sc.fresh); err != nil {
		t.Fatal(err)
	}
	var err error
	sc.current, err = readMDSCephFSTarget(dir, sc.fresh)
	if err != nil {
		t.Fatal(err)
	}
	if sc.current.Adopted != 0 {
		t.Fatal("the owned MDS was already restarted; this acceptance performs the only restart")
	}
	sc.identity, sc.keyFile = os.Getenv("CEPH_MSGR_MDS_CEPHFS_RECOVERY_IDENTITY"), os.Getenv("CEPH_MSGR_MDS_CEPHFS_RECOVERY_KEY_FILE")
	sc.plan = sc.oracle.RecoveryPlan
	var payloadErr error
	sc.payload, payloadErr = hex.DecodeString(sc.plan.FencedPayloadHex)
	_, tokenErr := hex.DecodeString(sc.oracle.Token)
	fsName := sc.fresh.FSName
	if !sc.fresh.matchesSources(t, sc.oracle.Source) || tokenErr != nil || len(sc.oracle.Token) != 32 || sc.oracle.Token != sc.fresh.Token || sc.oracle.FSID != os.Getenv("CEPH_MSGR_FSID") || sc.oracle.FSID != sc.fresh.FSID ||
		sc.oracle.FSCID != sc.fresh.FSCID || sc.oracle.FSName != fsName || sc.oracle.MDSGID != sc.fresh.MDS.GID || sc.fresh.MDS.Rank != 0 || sc.fresh.MDS.State != "up:active" ||
		sc.identity != "client.mds-cephfs-recovery-"+sc.oracle.Token || sc.oracle.RecoveryIdentity != sc.identity ||
		sc.oracle.RecoveryCaps["mon"] != "allow r" || sc.oracle.RecoveryCaps["mds"] != "allow rw fsname="+fsName || sc.oracle.RecoveryCaps["osd"] != "allow r tag cephfs data="+fsName ||
		sc.plan.Directory != "ceph-msgr-cephfs-"+sc.oracle.Token+"-recovery" || !slices.Equal(sc.plan.FlushPlain, []string{"flush-plain-0", "flush-plain-1", "flush-plain-2"}) ||
		!slices.Equal(sc.plan.FlushRequested, []string{"flush-requested-0", "flush-requested-1", "flush-requested-2"}) || sc.plan.Fenced != "fenced" || sc.plan.Held != "held" ||
		sc.plan.Boundary != "boundary" || sc.plan.Replayed != "replayed" || sc.plan.Unanswered != "unanswered" || payloadErr != nil || len(sc.payload) != 5000 || sc.oracle.DataPoolName != fsName+"-data" || sc.oracle.DataPool < 0 {
		t.Fatal("owned CephFS recovery oracle, plan or identity differ")
	}
	sc.mdsTarget = mds.Target{FilesystemID: sc.fresh.FSCID, Rank: 0, Address: fmt.Sprintf("v2:%s/%d", sc.current.MDS.Endpoint, sc.current.MDS.Nonce)}
	sc.nativeControl = &mdsCephFSRecoveryControl{dir: dir, token: sc.oracle.Token, fresh: sc.fresh, mds: sc.current.MDS, goGIDs: map[uint64]bool{}}

	sc.facts = map[string]any{}
	sc.caseTimes = map[string]int64{}
	sc.realms = map[uint64]cephmds.SnapRealm{}
	sc.started = time.Now()

	// A cell's second client session and waiting acquire.

	sc.outer = t
	t.Cleanup(func() {
		snapshot := func(a *cephfsCapAgent) *cephfsAgentSnapshot {
			if a == nil {
				return nil
			}
			s := a.snapshot()
			return &s
		}
		var dialLog []recoveryDial
		if sc.dialsR != nil {
			dialLog = sc.dialsR.attempts()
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
		}{sc.oracle.Source, sc.oracle, sc.current, sc.requests, sc.flushes, sc.fencing, sc.restart, sc.openR, snapshot(sc.agentR), snapshot(sc.agentR2), snapshot(sc.agentF), dialLog, sc.facts, sc.nativeControl.receipts, sc.caseTimes,
			time.Since(sc.started).Milliseconds()})
		if err == nil && len(data) > 8<<20 {
			err = errors.New("MDS CephFS recovery evidence exceeds bound")
		}
		if err == nil {
			err = testcluster.WritePublicEvidence(filepath.Join(dir, sc.recipe.Results), data)
		}
		if err != nil {
			t.Error("preserve MDS CephFS recovery public evidence", err)
		}
	})
	leaf := func(name string, run func(t *testing.T)) bool {
		begin := time.Now()
		ok := t.Run(name, run)
		sc.caseTimes[name] = time.Since(begin).Milliseconds()
		for _, a := range []*cephfsCapAgent{sc.agentR, sc.agentR2, sc.agentF, sc.agentS, sc.agentS2} {
			if a != nil {
				if s := a.snapshot(); len(s.Errors) != 0 {
					t.Errorf("capability agent errors after %s: %v", name, s.Errors)
					return false
				}
			}
		}
		return ok
	}

	sc.inos = map[string]uint64{}
	// The held-FLOCK composition uses the plan directory and go-file of the
	// ordinary metadata acceptance: the closed native probes admit only that
	// path. They are removed again before the cleanup leaf ends, so the
	// ordinary acceptance that follows in this fixture still creates them.
	sc.hf = heldFlockEvidence{Recipe: sc.recipe.Name}

	sc.facts["held_flock"] = &sc.hf
	sc.cell = &heldLockCellEvidence{BlobOmitted: sc.recipe.NoBlob}
	if sc.recipe.hasSecond() || sc.recipe.Waiter != nil || sc.recipe.DirtySize != 0 || sc.recipe.NoBlob {
		sc.hf.Cell = sc.cell
	}

	// The restart client outlives every leaf: its cleanup belongs to the test.
	sc.dialsR = newRecoveryDials(false, sc.current.MDS.Endpoint)
	// The reconciliation of a failed restart leaf dials its own client from
	// these options and reports a setup failure in its receipt.
	sc.baseOptions = integrationOptions(t)
	sc.clientR = recoveryClient(t, sc.ctx, sc.identity, sc.keyFile, sc.dialsR, func(o *control.Options) { o.EnableMDS, o.EnableCephFS, o.EnableOSD = true, true, false })

	if !leaf("open_recovery_session", sc.openRecoverySession) {
		return
	}
	t.Cleanup(func() {
		// The active session after a reconnect is the one to close.
		closing, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if sc.active != nil {
			_ = sc.active.Close(closing)
		}
	})

	if !leaf("journal_flush_unsafe_to_safe", sc.journalFlushUnsafeToSafe) {
		return
	}

	if !leaf("eviction_fences_shared_nonce", sc.evictionFencesSharedNonce) {
		return
	}

	if !leaf("held_flock_acquired_before_restart", sc.heldFlockAcquiredBeforeRestart) {
		return
	}

	if !leaf("mds_restart_reconnect_replay", sc.mdsRestartReconnectReplay) {
		return
	}

	t.Run("cleanup_unlink_release_close", sc.cleanupUnlinkReleaseClose)
}

type recoveryScenario struct {
	recipe             heldFlockRecipe
	ctx                context.Context
	oracle             nativeMDSCephFSRecoveryOracle
	fresh              nativeMDSFresh
	current            nativeMDSCephFSTarget
	identity           string
	keyFile            string
	plan               nativeMDSCephFSRecoveryPlan
	payload            []byte
	mdsTarget          mds.Target
	nativeControl      *mdsCephFSRecoveryControl
	requests           []*recoveryRequestEvidence
	flushes            []*recoveryRequestEvidence
	fencing            recoveryFencingEvidence
	restart            recoveryRestartEvidence
	agentR             *cephfsCapAgent
	agentR2            *cephfsCapAgent
	agentF             *cephfsCapAgent
	dialsR             *recoveryDials
	sessionR           *mds.Session
	active             *mds.Session
	connR              *mds.Connection
	openR              *mdsSessionEvidence
	facts              map[string]any
	caseTimes          map[string]int64
	realms             map[uint64]cephmds.SnapRealm
	started            time.Time
	clientS            *control.Client
	connS              *mds.Connection
	sessionS           *mds.Session
	sessionS2          *mds.Session
	agentS             *cephfsCapAgent
	agentS2            *cephfsCapAgent
	dialsS             *recoveryDials
	gidS               uint64
	waiterCall         *mds.RequestCall
	waiterLock         heldLock
	outer              *testing.T
	epoch              uint32
	clientR            *control.Client
	gidR               uint64
	nonceR             uint32
	addressR           string
	dirIno             uint64
	boundaryIno        uint64
	inos               map[string]uint64
	hf                 heldFlockEvidence
	heldNativeBaseline *nativeMDSCephFSFlockState
	heldDirIno         uint64
	cell               *heldLockCellEvidence
	baseOptions        control.Options
}

func (sc *recoveryScenario) metadata(role string) map[string]string {
	return map[string]string{"entity_id": strings.TrimPrefix(sc.identity, "client."), "hostname": "ceph-msgr-go-" + sc.oracle.Token[:8] + "-" + role, "root": "/"}
}

func (sc *recoveryScenario) observe(t *testing.T, gid uint64) (nativeMDSCephFSReceipt, *nativeMDSSession) {
	t.Helper()
	r, err := sc.nativeControl.request(sc.ctx, "observe", strconv.FormatUint(gid, 10))
	if err != nil {
		t.Fatal("native observation", err)
	}
	sc.epoch = r.Map.Epoch
	return r, r.session(gid)
}

// submitFirstHooked sends one request and applies its first reply to the
// agent. accepted receives the TID as soon as Submit accepted the call,
// before the reply is awaited; settled receives the outcome of that wait.
func (sc *recoveryScenario) submitFirstHooked(t *testing.T, s *mds.Session, a *cephfsCapAgent, label, name string, request mds.Request,
	accepted func(uint64), settled func(mds.Reply, error)) (*mds.RequestCall, mds.Reply, cephmds.Trace, *recoveryRequestEvidence) {
	t.Helper()
	request.MDSMapEpoch = sc.epoch
	e := &recoveryRequestEvidence{Name: name, Session: label, Op: request.Op, MDSMapEpoch: sc.epoch, submitted: time.Now()}
	sc.requests = append(sc.requests, e)
	call, err := s.Submit(sc.ctx, request)
	if err != nil {
		e.Error = err.Error()
		t.Fatal("submit", name, err)
	}
	e.Transaction = call.Transaction()
	waitCtx, stop := context.WithTimeout(sc.ctx, 60*time.Second)
	defer stop()
	first, err := awaitAcceptedMDSCall(waitCtx, call, accepted, settled)
	if err != nil {
		e.Error = err.Error()
		t.Fatal("first reply", name, err)
	}
	e.firstSeen = first.Received
	e.FirstMicros, e.FirstSafe, e.FirstResult, e.FirstArrival = first.Received.Sub(e.submitted).Microseconds(), first.Safe, first.Result, first.Arrival
	e.IsDentry, e.IsTarget, e.ExtraHex = first.IsDentry, first.IsTarget, hex.EncodeToString(first.Extra)
	out := cephfsResponse{call: call, first: first}
	if err := out.apply(cephfsConsumer{agent: a, realms: sc.realms}, name, e.Op); err != nil {
		e.Error = err.Error()
		t.Fatal(name, err)
	}
	trace := out.trace
	if trace.Target != nil {
		e.TargetIno, e.TargetCaps = trace.Target.Ino, cephCapString(trace.Target.Cap.Caps)
	}
	return call, first, trace, e
}

func (sc *recoveryScenario) submitFirst(t *testing.T, s *mds.Session, a *cephfsCapAgent, label, name string, request mds.Request) (*mds.RequestCall, mds.Reply, cephmds.Trace, *recoveryRequestEvidence) {
	t.Helper()
	return sc.submitFirstHooked(t, s, a, label, name, request, nil, nil)
}

// waitSafe waits for the safe reply; flush sends REQUEST_FLUSH_MDLOG right
// after an unsafe first reply.
func (sc *recoveryScenario) waitSafe(t *testing.T, s *mds.Session, call *mds.RequestCall, first mds.Reply, e *recoveryRequestEvidence, flush bool) mds.Reply {
	t.Helper()
	safe := first
	if !first.Safe {
		if flush {
			if err := s.FlushJournal(sc.ctx); err != nil {
				t.Fatal("flush journal", e.Name, err)
			}
			e.FlushRequested, e.FlushAfterMicros = true, time.Since(first.Received).Microseconds()
		}
		waitCtx, stop := context.WithTimeout(sc.ctx, 60*time.Second)
		defer stop()
		var err error
		if safe, err = call.WaitSafe(waitCtx); err != nil {
			e.Error = err.Error()
			t.Fatal("safe reply", e.Name, err)
		}
		e.UnsafeToSafeMicros = safe.Received.Sub(first.Received).Microseconds()
	}
	e.SafeMicros, e.SafeResult, e.SafeArrival, e.SafeTraceBytes, e.SafeExtraHex = safe.Received.Sub(e.submitted).Microseconds(), safe.Result, safe.Arrival, len(safe.Trace), hex.EncodeToString(safe.Extra)
	out := cephfsResponse{call: call, first: first, safe: safe}
	if err := out.checkSafe(e.Op); err != nil {
		e.Error = err.Error()
		t.Fatal(e.Name, err)
	}
	return safe
}

func (sc *recoveryScenario) create(dirIno uint64, name string) mds.Request {
	return mds.Request{Op: cephmds.OpCreate, Flags: cephmds.RequestFlagWantDentry, Args: cephfsOpenArgs(cephOpenCreate|cephOpenExclusive|cephOpenReadWrite, 0o644, 0),
		Path: cephmds.FilePath{Ino: dirIno, Path: name}}
}

func (sc *recoveryScenario) createdIno(t *testing.T, name string, first mds.Reply, trace cephmds.Trace) uint64 {
	t.Helper()
	if first.Result != 0 || trace.Target == nil || !cephfsCreated(first.Extra, trace.Target.Ino) || trace.DentryName != name {
		t.Fatalf("create %s reply differs: result %d extra %x", name, first.Result, first.Extra)
	}
	return trace.Target.Ino
}

// heldLockGets sends one GETFILELOCK per rule of the recipe (FCNTL before
// FLOCK) with the whole-file exclusive test lock and checks each answer
// against the locks still held (heldLockGetCheck). It returns every
// answer it decoded.
func (sc *recoveryScenario) heldLockGets(t *testing.T, s *mds.Session, a *cephfsCapAgent, label, when string, held []heldLock) ([]cephfsFilelock, error) {
	t.Helper()
	var got []cephfsFilelock
	for _, rule := range sc.recipe.rules() {
		prefix := "flock"
		if rule == cephLockRuleFcntl {
			prefix = "fcntl"
		}
		call, first, _, _ := sc.submitFirst(t, s, a, label, prefix+"-get-"+when, mds.Request{Op: cephmds.OpGetFileLock,
			Path: cephmds.FilePath{Ino: sc.hf.Ino}, Args: heldLockGetTest(rule)})
		lock, err := cephfsDecodeFilelock(first.Extra)
		if first.Result != 0 || err != nil {
			return got, fmt.Errorf("%s GETFILELOCK (tid %d) result %d: %v", prefix, call.Transaction(), first.Result, err)
		}
		got = append(got, lock)
		if err := heldLockGetCheck(rule, lock, held, sc.gidR); err != nil {
			return got, fmt.Errorf("%s GETFILELOCK (tid %d): %w", prefix, call.Transaction(), err)
		}
	}
	return got, nil
}

// openSecond opens the second client session of a two-client cell and the
// lock file through it. The client outlives the leaf.
func (sc *recoveryScenario) openSecond(t *testing.T) {
	t.Helper()
	sc.dialsS = newRecoveryDials(false, sc.current.MDS.Endpoint)
	client, release, err := dialRecoveryClient(sc.ctx, sc.baseOptions, sc.identity, sc.keyFile, sc.dialsS, func(o *control.Options) { o.EnableMDS, o.EnableCephFS, o.EnableOSD = true, true, false })
	if err != nil {
		t.Fatal("dial the second client", err)
	}
	sc.outer.Cleanup(release)
	sc.clientS, sc.gidS = client, client.Snapshot().GlobalID
	sc.nativeControl.goGIDs[sc.gidS] = true
	sc.cell.SecondGlobalID = sc.gidS
	if sc.gidS == 0 || sc.gidS == sc.gidR || client.Snapshot().AddressNonce == 0 || client.Snapshot().AddressNonce == sc.nonceR {
		t.Fatal("the second client lacks its own GlobalID or shared nonce", client.Snapshot())
	}
	if sc.connS, err = mds.Open(sc.ctx, sc.clientS, sc.mdsTarget); err != nil {
		t.Fatal("open the second client's MDS", err)
	}
	if sc.sessionS, err = sc.connS.OpenSession(sc.ctx, mds.SessionOptions{Metadata: sc.metadata("second"), RenewInterval: 2 * time.Second, MaxEvents: 1024}); err != nil {
		t.Fatal("open the second client's CephFS session", err)
	}
	sc.outer.Cleanup(func() {
		closing, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if sc.sessionS2 != nil {
			_ = sc.sessionS2.Close(closing)
		} else {
			_ = sc.sessionS.Close(closing)
		}
	})
	sc.agentS = startCephFSCapAgent(sc.ctx, sc.sessionS)
	_, n := sc.observe(t, sc.gidS)
	if err := checkNativeCephFSSession(n, sc.identity, sc.metadata("second")); err != nil {
		t.Fatal(err)
	}
	sc.agentS.open(sc.hf.Ino, cephFileModeRDWR)
	_, opened, _, oe := sc.submitFirst(t, sc.sessionS, sc.agentS, "second", "second-open", mds.Request{Op: cephmds.OpOpen, Args: cephfsOpenArgs(cephOpenReadWrite, 0, 0),
		Path: cephmds.FilePath{Ino: sc.hf.Ino}})
	if opened.Result != 0 || !opened.Safe {
		t.Fatalf("second client open differs: %+v", oe)
	}
}

// inflightCheck reads the waiting acquire from the current rank-0
// daemon's op tracker: waiting, or no longer tracked.
func (sc *recoveryScenario) inflightCheck(t *testing.T, when string, waiting bool) {
	t.Helper()
	r, err := sc.nativeControl.request(sc.ctx, "lock-inflight", fmt.Sprintf("%d:%d", sc.gidR, sc.cell.WaiterTID))
	sc.cell.InFlight = append(sc.cell.InFlight, heldLockInFlightRead{When: when, Receipt: r.LockInFlight})
	if err != nil {
		t.Fatal("native in-flight lock read", when, err)
	}
	if err := checkHeldLockInFlight(r, sc.gidR, sc.cell.WaiterTID, sc.nativeControl.mds.GID, waiting); err != nil {
		t.Fatal(when, err)
	}
}

// waiterPending requires the waiting acquire to stay unanswered over a
// bounded local wait and to wait natively.
func (sc *recoveryScenario) waiterPending(t *testing.T, when string) {
	t.Helper()
	local, stop := context.WithTimeout(sc.ctx, 1500*time.Millisecond)
	_, err := sc.waiterCall.Wait(local)
	stop()
	sc.cell.WaiterLocalWaits = append(sc.cell.WaiterLocalWaits, when+": "+fmt.Sprint(err))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the waiting acquire did not keep waiting %s: %v", when, err)
	}
	sc.inflightCheck(t, when, true)
}

// settleWaiter records the outcome of the waiting acquire's reply on its
// accepted call.
func (sc *recoveryScenario) settleWaiter(reply mds.Reply, err error) {
	for i := range sc.hf.Calls {
		if c := &sc.hf.Calls[i]; c.TID == sc.cell.WaiterTID && c.Rule == sc.waiterLock.Rule && c.Type == sc.waiterLock.Type && c.Client == sc.gidR {
			c.Outcome = "reply result " + strconv.FormatInt(int64(reply.Result), 10)
			if err != nil {
				c.Outcome = "wait error: " + err.Error()
			}
		}
	}
}

// awaitWaiter waits for the waiting acquire's (resubmitted) reply.
func (sc *recoveryScenario) awaitWaiter(t *testing.T) mds.Reply {
	t.Helper()
	wait, stop := context.WithTimeout(sc.ctx, 15*time.Second)
	reply, err := sc.waiterCall.Wait(wait)
	stop()
	sc.settleWaiter(reply, err)
	if err != nil || reply.Transaction != sc.cell.WaiterTID || reply.Op != cephmds.OpSetFileLock {
		t.Fatal("the waiting acquire's reply differs", reply.Transaction, err)
	}
	if _, _, err := sc.agentR2.applyReply("waiter-acquire", reply); err != nil {
		t.Fatal(err)
	}
	return reply
}

// submitWaiter submits the blocking acquire behind the held locks.
func (sc *recoveryScenario) submitWaiter(t *testing.T) {
	t.Helper()
	w := sc.recipe.Waiter
	sc.waiterLock = w.Lock.held(sc.gidR, sc.gidS)
	name := "waiter-acquire"
	request := mds.Request{Op: cephmds.OpSetFileLock, MDSMapEpoch: sc.epoch, Path: cephmds.FilePath{Ino: sc.hf.Ino}, Args: w.args(sc.waiterLock)}
	e := &recoveryRequestEvidence{Name: name, Session: "restart", Op: request.Op, MDSMapEpoch: sc.epoch, submitted: time.Now()}
	sc.requests = append(sc.requests, e)
	call, err := sc.sessionR.Submit(sc.ctx, request)
	if err != nil {
		e.Error = err.Error()
		t.Fatal("submit the waiting acquire", err)
	}
	e.Transaction = call.Transaction()
	sc.hf.acceptFlock(name, sc.waiterLock, sc.waiterLock.Type)(call.Transaction())
	sc.waiterCall, sc.cell.WaiterTID = call, call.Transaction()
	sc.waiterPending(t, "before-restart")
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
func (sc *recoveryScenario) reconcileRestart(t *testing.T, fireDone <-chan struct{}) {
	rc, stop := context.WithTimeout(context.Background(), 4*time.Minute)
	defer stop()
	r := &recoveryReconcileEvidence{FailedAfterPhase: sc.restart.Phase, Started: time.Now()}
	sc.restart.Reconcile = r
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
	r.FireOutcome = sc.restart.FireState
	switch {
	case fireDone == nil || sc.restart.FireState == "armed":
		// Never fired: the armed incarnation still serves, so only a
		// journal pause has to be lifted before the namespace removal.
		if p := sc.restart.Pause; p != nil && p.State == "applied" {
			resumed, err := sc.nativeControl.request(rc, "restart-resume", "")
			if err != nil {
				failf("lift the journal pause: %v", err)
				return
			}
			r.Resumed = resumed.Restart.Pause
		}
	case sc.restart.AdoptedGID != 0:
		// Already adopted: only the namespace and sessions remain.
	case sc.restart.FireState == "applied" || sc.restart.FireState == "uncertain":
		// Stop resuming toward the failed incarnation, then confirm the
		// active new incarnation before any other action.
		_ = sc.connR.Close()
		for {
			status, err := sc.nativeControl.request(rc, "restart-status", "")
			if err != nil {
				failf("read the restart status: %v", err)
				return
			}
			s := status.RankStatus
			r.StatusTimeline = append(r.StatusTimeline, recoveryStatusSample{AfterFireMillis: time.Since(sc.restart.FireStarted).Milliseconds(), FSMapEpoch: s.FSMapEpoch, Rank0: s.Rank0,
				Failed: s.Failed, ArmedPresent: s.ArmedPresent, ArmedBlocklist: s.ArmedBlocklist})
			if s.Rank0 != nil && s.Rank0.GID != sc.restart.ArmedGID && sc.fresh.successor(sc.current.MDS.Name, s.Rank0.Name, s.Rank0.GID) && s.Rank0.State == "up:active" && !s.ArmedPresent {
				break
			}
			select {
			case <-rc.Done():
				failf("the new incarnation did not become active; the armed incarnation's fencing is kept")
				return
			case <-time.After(time.Second):
			}
		}
		adopted, err := sc.nativeControl.request(rc, "restart-adopt", "")
		if err != nil {
			failf("adopt the new incarnation: %v", err)
			return
		}
		r.Adopted = adopted.Restart.Adopted
		sc.restart.Pause = adopted.Restart.Pause
	default:
		failf("the restart fire outcome is unknown (%q: %s); the fixture refuses every other action", sc.restart.FireState, sc.restart.FireError)
		return
	}
	// A session of the current incarnation removes the owned entries.
	session, agent := sc.active, sc.agentR
	if sc.active != nil && sc.active != sc.sessionR {
		agent = sc.agentR2
	}
	if session == nil || session.Status().State != mds.SessionOpen {
		r.CleanupSession = "fresh"
		dials := newRecoveryDials(false, sc.nativeControl.mds.Endpoint)
		// A setup failure is an error of this receipt, not a t.Fatal: the
		// remaining terminal checks are then not run and finish records
		// the reconciliation as incomplete.
		client, release, err := dialRecoveryClient(rc, sc.baseOptions, sc.identity, sc.keyFile, dials, func(o *control.Options) { o.EnableMDS, o.EnableCephFS, o.EnableOSD = true, true, false })
		if err != nil {
			failf("set up a fresh cleanup client: %v", err)
			return
		}
		defer release()
		r.FreshGlobalID = client.Snapshot().GlobalID
		sc.nativeControl.goGIDs[r.FreshGlobalID] = true
		conn, err := mds.Open(rc, client, mds.Target{FilesystemID: sc.fresh.FSCID, Rank: 0, Address: fmt.Sprintf("v2:%s/%d", sc.nativeControl.mds.Endpoint, sc.nativeControl.mds.Nonce)})
		if err != nil {
			failf("open the current incarnation: %v", err)
			return
		}
		if session, err = conn.OpenSession(rc, mds.SessionOptions{Metadata: sc.metadata("reconcile"), RenewInterval: 2 * time.Second, MaxEvents: 1024}); err != nil {
			failf("open a cleanup session: %v", err)
			return
		}
		agent = startCephFSCapAgent(rc, session)
	} else {
		r.CleanupSession = "active"
	}
	remove := func(op uint32, parent uint64, name string) {
		removal := recoveryRemoval{Op: "unlink", Parent: parent, Name: name}
		if op == cephmds.OpRmdir {
			removal.Op = "rmdir"
		}
		defer func() { r.Removals = append(r.Removals, removal) }()
		if parent == 0 {
			// The parent directory was never created.
			removal.Absent = true
			return
		}
		call, err := session.Submit(rc, mds.Request{Op: op, Path: cephmds.FilePath{Ino: parent, Path: name}})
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
	remove(cephmds.OpUnlink, sc.boundaryIno, sc.plan.Replayed)
	remove(cephmds.OpRmdir, sc.dirIno, sc.plan.Boundary)
	for _, name := range slices.Concat(sc.plan.FlushPlain, sc.plan.FlushRequested, []string{sc.plan.Fenced, sc.plan.Held, sc.plan.Unanswered}) {
		remove(cephmds.OpUnlink, sc.dirIno, name)
	}
	if sc.dirIno != 0 {
		remove(cephmds.OpRmdir, 1, sc.plan.Directory)
	}
	if sc.heldDirIno != 0 {
		remove(cephmds.OpUnlink, sc.heldDirIno, sc.hf.File)
		remove(cephmds.OpRmdir, 1, sc.hf.Directory)
	}
	items, barrier := agent.releaseAll()
	if err := session.ReleaseCaps(rc, items, barrier); err != nil {
		failf("release caps: %v", err)
	}
	closing, stopClose := context.WithTimeout(rc, 15*time.Second)
	err := session.Close(closing)
	stopClose()
	if r.SessionClosed = err == nil && session.Status().State == mds.SessionClosed; !r.SessionClosed {
		failf("close the cleanup session: %v", err)
	}
	// Native readback of the namespace and of every owned session.
	if st, err := sc.nativeControl.stat(rc, "dir"); err != nil {
		failf("native stat of the recovery directory: %v", err)
	} else if r.RecoveryDirAbsent = !st.Exists && st.Errno == 2; !r.RecoveryDirAbsent {
		failf("the recovery directory remains natively: %+v", st)
	}
	if st, err := sc.nativeControl.request(rc, "stat", "dir"); err != nil || st.Native == nil || st.Native.Stat == nil {
		failf("native stat of the metadata plan directory: %v", err)
	} else if r.PlanDirAbsent = !st.Native.Stat.Exists && st.Native.Stat.Errno == 2; !r.PlanDirAbsent {
		failf("the metadata plan directory remains natively: %+v", st.Native.Stat)
	}
	observed, err := sc.nativeControl.request(rc, "observe", strconv.FormatUint(sc.gidR, 10))
	if err != nil {
		failf("native session listing: %v", err)
		return
	}
	r.Blocklist, r.OwnedSessionsChecked = observed.Blocklist, true
	for _, gid := range []uint64{sc.gidR, r.FreshGlobalID} {
		if gid != 0 && observed.session(gid) != nil {
			r.OwnedSessionsLeft = append(r.OwnedSessionsLeft, gid)
		}
	}
	if len(r.OwnedSessionsLeft) != 0 {
		failf("owned sessions remain natively: %v", r.OwnedSessionsLeft)
	}
}

func (sc *recoveryScenario) openRecoverySession(t *testing.T) {
	snapshot := sc.clientR.Snapshot()
	sc.gidR, sc.nonceR = snapshot.GlobalID, snapshot.AddressNonce
	sc.nativeControl.goGIDs[sc.gidR] = true
	if sc.gidR == 0 || sc.nonceR == 0 {
		t.Fatal("CephFS client lacks a GlobalID or shared nonce", snapshot)
	}
	var err error
	if sc.connR, err = mds.Open(sc.ctx, sc.clientR, sc.mdsTarget); err != nil {
		t.Fatal("open explicit MDS target", err)
	}
	if sc.sessionR, err = sc.connR.OpenSession(sc.ctx, mds.SessionOptions{Metadata: sc.metadata("recovery"), RenewInterval: 2 * time.Second, MaxEvents: 1024}); err != nil {
		t.Fatal("open CephFS session", err)
	}
	sc.active = sc.sessionR
	sc.agentR = startCephFSCapAgent(sc.ctx, sc.sessionR)
	e := describeMDSSession("recovery", sc.identity, sc.sessionR)
	sc.openR = &e
	status := sc.sessionR.Status()
	for _, bit := range []uint{7, 9, ceph.CephFSFeatureMultiReconnect, 18, 19, 20} {
		if !mds.FeatureBitsetHas(status.Open.SupportedFeatures, bit) {
			t.Fatal("MDS OPEN lacks a feature this acceptance relies on", bit)
		}
	}
	_, n := sc.observe(t, sc.gidR)
	if err := checkNativeCephFSSession(n, sc.identity, sc.metadata("recovery")); err != nil {
		t.Fatal(err)
	}
	sc.addressR = n.Address
	if !strings.HasSuffix(n.Address, ":0/"+strconv.FormatUint(uint64(sc.nonceR), 10)) || n.Caps != 0 {
		t.Fatalf("native session address %s does not carry the shared nonce %d", n.Address, sc.nonceR)
	}
	sc.facts["restart_client"] = map[string]any{"global_id": sc.gidR, "cephfs_nonce": sc.nonceR, "native_address": n.Address}
}

func (sc *recoveryScenario) journalFlushUnsafeToSafe(t *testing.T) {
	call, first, trace, e := sc.submitFirst(t, sc.sessionR, sc.agentR, "restart", "mkdir", mds.Request{Op: cephmds.OpMkdir, Flags: cephmds.RequestFlagWantDentry,
		Args: cephfsMkdirArgs(0o40755), Path: cephmds.FilePath{Ino: 1, Path: sc.plan.Directory}})
	sc.waitSafe(t, sc.sessionR, call, first, e, true)
	if first.Result != 0 || trace.Target == nil || trace.DentryName != sc.plan.Directory {
		t.Fatalf("mkdir reply differs: %+v", e)
	}
	sc.dirIno = trace.Target.Ino
	for i := range sc.plan.FlushPlain {
		for _, flush := range []bool{false, true} {
			name := sc.plan.FlushPlain[i]
			if flush {
				name = sc.plan.FlushRequested[i]
			}
			call, first, trace, e := sc.submitFirst(t, sc.sessionR, sc.agentR, "restart", name, sc.create(sc.dirIno, name))
			ino := sc.createdIno(t, name, first, trace)
			safe := sc.waitSafe(t, sc.sessionR, call, first, e, flush)
			if safe.Result != 0 {
				t.Fatalf("create %s safe result %d", name, safe.Result)
			}
			sc.inos[name] = ino
			sc.flushes = append(sc.flushes, e)
			// The create opened the file read-write; close it after the
			// measurement, as an application would.
			sc.agentR.open(ino, cephFileModeRDWR)
			if _, _, err := sc.agentR.close(ino, cephFileModeRDWR); err != nil {
				t.Fatal("close created file", err)
			}
		}
	}
	summary := map[string][]int64{}
	for _, e := range sc.flushes {
		key := "plain_unsafe_to_safe_us"
		if e.FlushRequested {
			key = "flush_unsafe_to_safe_us"
		}
		if e.FirstSafe {
			key = strings.Replace(key, "unsafe_to_safe", "safe_first", 1)
		}
		summary[key] = append(summary[key], e.UnsafeToSafeMicros)
	}
	sc.facts["journal_flush"] = summary
	listing, err := sc.nativeControl.request(sc.ctx, "recovery-list", "")
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]uint64{}
	for _, entry := range listing.Native.Entries {
		got[entry.Name] = entry.Stat.Ino
	}
	if len(got) != len(sc.inos) {
		t.Fatalf("native listing differs: %v vs %v", got, sc.inos)
	}
	for name, ino := range sc.inos {
		if got[name] != ino {
			t.Fatalf("native listing ino of %s differs: %d vs %d", name, got[name], ino)
		}
	}
}

func (sc *recoveryScenario) evictionFencesSharedNonce(t *testing.T) {
	write, err := sc.nativeControl.request(sc.ctx, "recovery-write", "")
	if err != nil {
		t.Fatal(err)
	}
	st := write.Native.Stat
	if write.Mutation == nil || write.Mutation.State != "applied" || st == nil || !st.Exists || st.Size != uint64(len(sc.payload)) || write.Native.Written != len(sc.payload) {
		t.Fatal("native fenced-file write did not complete", write.Mutation, write.Native)
	}
	sc.fencing.FencedIno = st.Ino
	sc.inos[sc.plan.Fenced] = st.Ino
	sc.fencing.Object = fmt.Sprintf("%x.%08x", st.Ino, 0)
	dialsF := newRecoveryDials(true, sc.current.MDS.Endpoint)
	clientF := recoveryClient(t, sc.ctx, sc.identity, sc.keyFile, dialsF, func(o *control.Options) { o.EnableMDS, o.EnableCephFS, o.EnableOSD = true, true, true })
	snapshot := clientF.Snapshot()
	sc.fencing.ClientGlobalID, sc.fencing.AddressNonce = snapshot.GlobalID, snapshot.AddressNonce
	sc.nativeControl.goGIDs[snapshot.GlobalID] = true
	if snapshot.AddressNonce == 0 || snapshot.AddressNonce == sc.nonceR || snapshot.OSDTicket.Expires.IsZero() {
		t.Fatal("fenced client lacks its own shared nonce or OSD ticket", snapshot)
	}
	connF, err := mds.Open(sc.ctx, clientF, sc.mdsTarget)
	if err != nil {
		t.Fatal("open fenced client's MDS", err)
	}
	sessionF, err := connF.OpenSession(sc.ctx, mds.SessionOptions{Metadata: sc.metadata("fenced"), RenewInterval: 2 * time.Second, MaxEvents: 1024})
	if err != nil {
		t.Fatal("open fenced client's CephFS session", err)
	}
	sc.agentF = startCephFSCapAgent(sc.ctx, sessionF)
	_, n := sc.observe(t, sc.fencing.ClientGlobalID)
	if err := checkNativeCephFSSession(n, sc.identity, sc.metadata("fenced")); err != nil {
		t.Fatal(err)
	}
	suffix := ":0/" + strconv.FormatUint(uint64(sc.fencing.AddressNonce), 10)
	sc.fencing.NativeSessionAddress = n.Address
	if !strings.HasSuffix(n.Address, suffix) {
		t.Fatalf("fenced session address %s lacks the shared nonce", n.Address)
	}
	sc.fencing.ClientIP = strings.TrimSuffix(n.Address, suffix)
	if sc.fencing.Placement, err = recoveryObjectPlacement(sc.ctx, clientF, sc.oracle.DataPoolName, sc.fencing.Object); err != nil {
		t.Fatal(err)
	}
	if sc.fencing.Placement.PoolID != sc.oracle.DataPool {
		t.Fatal("data object placement names another pool", sc.fencing.Placement)
	}
	sc.fencing.OSDAddress = osdDumpAddresses(t, sc.ctx, clientF)[sc.fencing.Placement.Primary]
	primary, err := osd.Open(sc.ctx, clientF, osd.Target{ID: sc.fencing.Placement.Primary, Address: sc.fencing.OSDAddress})
	if err != nil {
		t.Fatal("open primary OSD from the CephFS client", err)
	}
	request := func(p recoveryPlacement) osd.Request {
		return osd.Request{MapEpoch: p.Epoch, Object: osd.Object{Pool: sc.oracle.DataPool, Name: sc.fencing.Object, Hash: p.Hash},
			Operations: []osd.Operation{{Code: osd.Stat}, {Code: osd.Read, Length: uint64(len(sc.payload))}}}
	}
	sc.fencing.ReadBefore = recoveryOSDRead(sc.ctx, primary, request(sc.fencing.Placement), sc.payload)
	if r := sc.fencing.ReadBefore; r.Error != "" || r.Code != 0 || !r.DataEqual || r.StatSize != uint64(len(sc.payload)) || r.GlobalID != sc.fencing.ClientGlobalID {
		t.Fatalf("data object read before eviction differs from the native write: %+v", r)
	}
	lostSeen := make(chan time.Time, 1)
	go func() {
		<-sessionF.Done()
		lostSeen <- time.Now()
	}()
	evictedAt := time.Now()
	evicted, err := sc.nativeControl.request(sc.ctx, "evict", strconv.FormatUint(sc.fencing.ClientGlobalID, 10))
	if err != nil {
		t.Fatal(err)
	}
	acked := time.Now()
	sc.fencing.EvictionMutation = evicted.Mutation
	if evicted.Mutation.Address != n.Address || evicted.session(sc.fencing.ClientGlobalID) != nil {
		t.Fatal("eviction receipt names another address or the session remains", evicted.Mutation)
	}
	for _, entry := range evicted.Blocklist {
		if !slices.ContainsFunc(sc.oracle.BaselineBlocklist, func(b nativeMDSSessionsBlock) bool { return b.Address == entry.Address && b.Range == entry.Range }) {
			sc.fencing.NewBlocklist = append(sc.fencing.NewBlocklist, entry)
		}
	}
	if len(sc.fencing.NewBlocklist) != 1 || sc.fencing.NewBlocklist[0].Range || sc.fencing.NewBlocklist[0].Address != sc.fencing.ClientIP+suffix || sc.fencing.NewBlocklist[0].Until != evicted.Mutation.Until {
		t.Fatalf("native blocklist does not contain exactly the evicted address instance: %+v", sc.fencing.NewBlocklist)
	}
	var lostAt time.Time
	select {
	case lostAt = <-lostSeen:
	case <-time.After(40 * time.Second):
		t.Fatal("evicted CephFS session did not end")
	}
	status := sessionF.Status()
	sc.fencing.SessionState, sc.fencing.SessionError, sc.fencing.MDSResumes = status.State, describeRecoveryError(sessionF.Err()), connF.Resumes()
	sc.fencing.LostAfterEvictMillis, sc.fencing.EvictAckMillis = lostAt.Sub(evictedAt).Milliseconds(), acked.Sub(evictedAt).Milliseconds()
	sc.fencing.MDSDials = dialsF.attempts()
	if status.State != mds.SessionLost {
		t.Fatalf("evicted session ended %d, not Lost: %v", status.State, sessionF.Err())
	}
	if sc.fencing.PlacementAfter, err = recoveryObjectPlacement(sc.ctx, clientF, sc.oracle.DataPoolName, sc.fencing.Object); err != nil {
		t.Fatal(err)
	}
	// The request names an OSDMap epoch that includes the blocklist entry,
	// so the OSD evaluates it with that map.
	sc.fencing.ReadAfter = recoveryOSDRead(sc.ctx, primary, request(sc.fencing.PlacementAfter), sc.payload)
	if r := sc.fencing.ReadAfter; !r.fenced() {
		t.Fatalf("fenced address instance still read object data or failed differently: %+v", r)
	}
	dialsP := newRecoveryDials(true)
	reader := recoveryClient(t, sc.ctx, sc.identity, sc.keyFile, dialsP, func(o *control.Options) { o.EnableMDS, o.EnableCephFS, o.EnableOSD = false, false, true })
	sc.fencing.ReaderGlobalID, sc.fencing.ReaderNonce = reader.Snapshot().GlobalID, reader.Snapshot().AddressNonce
	sc.nativeControl.goGIDs[sc.fencing.ReaderGlobalID] = true
	readerOSD, err := osd.Open(sc.ctx, reader, osd.Target{ID: sc.fencing.PlacementAfter.Primary, Address: sc.fencing.OSDAddress})
	if err != nil {
		t.Fatal("open primary OSD from the separate client", err)
	}
	sc.fencing.ReaderRead = recoveryOSDRead(sc.ctx, readerOSD, request(sc.fencing.PlacementAfter), sc.payload)
	if r := sc.fencing.ReaderRead; r.Error != "" || r.Code != 0 || !r.DataEqual || r.GlobalID != sc.fencing.ReaderGlobalID {
		t.Fatalf("a separate client could not read the object: %+v", r)
	}
	sc.fencing.OSDDials = [2]uint32{dialsF.OSD.Load(), dialsP.OSD.Load()}
	if err := errors.Join(reader.Close(), clientF.Close()); err != nil {
		t.Fatal(err)
	}
	_, n = sc.observe(t, sc.gidR)
	if err := checkNativeCephFSSession(n, sc.identity, sc.metadata("recovery")); err != nil || n.Address != sc.addressR {
		t.Fatal("restart client session changed during the eviction", err)
	}
}

func (sc *recoveryScenario) heldFlockAcquiredBeforeRestart(t *testing.T) {
	sc.hf.Directory, sc.hf.File, sc.hf.GlobalID, sc.hf.AddressNonce, sc.hf.NativeAddress = sc.oracle.Plan.Directory, sc.oracle.Plan.GoFile, sc.gidR, sc.nonceR, sc.addressR
	sc.hf.MDSBefore = sc.nativeControl.mds
	call, first, trace, e := sc.submitFirst(t, sc.sessionR, sc.agentR, "restart", "mkdir flock directory", mds.Request{Op: cephmds.OpMkdir, Flags: cephmds.RequestFlagWantDentry,
		Args: cephfsMkdirArgs(0o40755), Path: cephmds.FilePath{Ino: 1, Path: sc.oracle.Plan.Directory}})
	sc.waitSafe(t, sc.sessionR, call, first, e, true)
	if first.Result != 0 || trace.Target == nil || trace.DentryName != sc.oracle.Plan.Directory {
		t.Fatalf("flock directory mkdir reply differs: %+v", e)
	}
	sc.heldDirIno = trace.Target.Ino
	call, first, trace, e = sc.submitFirst(t, sc.sessionR, sc.agentR, "restart", "create flock file", sc.create(sc.heldDirIno, sc.oracle.Plan.GoFile))
	sc.hf.Ino = sc.createdIno(t, sc.oracle.Plan.GoFile, first, trace)
	if safe := sc.waitSafe(t, sc.sessionR, call, first, e, true); safe.Result != 0 {
		t.Fatalf("flock file create safe result %d", safe.Result)
	}
	// As in the ordinary metadata acceptance, close the create's handle and
	// give the file a nonzero change_attr with one xattr (the closed native
	// probe requires a nonzero version), observe it natively, then reopen
	// it. The new handle stays open for the whole lock lifetime and is
	// closed only after the explicit unlock.
	sc.agentR.open(sc.hf.Ino, cephFileModeRDWR)
	if _, _, err := sc.agentR.close(sc.hf.Ino, cephFileModeRDWR); err != nil {
		t.Fatal("close the created flock file", err)
	}
	xattrValue, err := hex.DecodeString(sc.oracle.Plan.XattrValueHex)
	if err != nil || len(xattrValue) == 0 {
		t.Fatal("plan xattr value is not usable", err)
	}
	call, first, _, e = sc.submitFirst(t, sc.sessionR, sc.agentR, "restart", "flock-file-setxattr", mds.Request{Op: cephmds.OpSetxattr, Args: cephfsSetxattrArgs(0, 0),
		Path: cephmds.FilePath{Ino: sc.hf.Ino}, Path2: cephmds.FilePath{Path: sc.oracle.Plan.XattrName}, Data: xattrValue})
	if safe := sc.waitSafe(t, sc.sessionR, call, first, e, true); first.Result != 0 || safe.Result != 0 {
		t.Fatalf("flock file setxattr failed: %d %d", first.Result, safe.Result)
	}
	nativeXattr, err := sc.nativeControl.request(sc.ctx, "getxattr", "go-file")
	if err != nil || nativeXattr.Native == nil || nativeXattr.Native.ValueHex != sc.oracle.Plan.XattrValueHex || sc.nativeControl.goGIDs[nativeXattr.Native.NativeGlobalID] {
		t.Fatal("native getxattr does not return the xattr just set by Go", err)
	}
	sc.agentR.open(sc.hf.Ino, cephFileModeRDWR)
	_, opened, _, oe := sc.submitFirst(t, sc.sessionR, sc.agentR, "restart", "flock-open", mds.Request{Op: cephmds.OpOpen, Args: cephfsOpenArgs(cephOpenReadWrite, 0, 0),
		Path: cephmds.FilePath{Ino: sc.hf.Ino}})
	if opened.Result != 0 || !opened.Safe {
		t.Fatalf("flock file open differs: %+v", oe)
	}
	if sc.recipe.hasSecond() {
		sc.openSecond(t)
	}
	// Each SETFILELOCK is recorded once Submit accepted it. The reconnect
	// blobs carry exactly the locks the steps leave, in recipe order.
	for i, st := range sc.recipe.steps() {
		l := st.Lock.held(sc.gidR, sc.gidS)
		kind := l.Type
		if st.Unlock {
			kind = cephFlockUnlock
		}
		name := sc.recipe.stepName(i)
		s, a, label := sc.sessionR, sc.agentR, "restart"
		if st.Lock.Second {
			s, a, label = sc.sessionS, sc.agentS, "second"
		}
		call, first, _, e := sc.submitFirstHooked(t, s, a, label, name, mds.Request{Op: cephmds.OpSetFileLock,
			Path: cephmds.FilePath{Ino: sc.hf.Ino}, Args: l.args(kind)}, sc.hf.acceptFlock(name, l, kind), sc.hf.settleFlock)
		safe := sc.waitSafe(t, s, call, first, e, false)
		if first.Result != 0 || safe.Result != 0 {
			t.Fatalf("Go %s failed: %d %d", name, first.Result, safe.Result)
		}
	}
	sc.hf.Locks = sc.recipe.locksFor(sc.gidR, sc.gidS)
	if sc.recipe.Waiter != nil {
		sc.submitWaiter(t)
	}
	err = heldFlockObserve(sc.ctx, sc.nativeControl, sc.recipe.probesFor(sc.hf.Locks, 0), sc.hf.Ino, &sc.heldNativeBaseline, &sc.hf.ProbeBefore)
	sc.hf.NativeBefore = sc.heldNativeBaseline
	if err != nil {
		t.Fatal("native nonblocking probes do not see the Go locks", err)
	}
	if sc.hf.GetBefore, err = sc.heldLockGets(t, sc.sessionR, sc.agentR, "restart", "before-restart", sc.hf.Locks); err != nil {
		t.Fatal("GETFILELOCK before restart does not identify the first held Go lock of each rule:", err)
	}
}

func (sc *recoveryScenario) mdsRestartReconnectReplay(t *testing.T) {
	armed, err := sc.nativeControl.request(sc.ctx, "restart-arm", "")
	if err != nil {
		t.Fatal(err)
	}
	a := armed.Restart.Armed
	sc.restart.ArmedGID, sc.restart.ArmedNonce, sc.restart.ArmedIncarnation, sc.restart.ArmedEndpoint = a.GID, a.Nonce, a.Incarnation, a.Endpoint
	sc.restart.Phase = "armed"
	// From here a failure can leave a journal pause, an issued restart or
	// owned namespace entries behind; reconcile them after this leaf.
	var fireDone chan struct{}
	t.Cleanup(func() {
		if t.Failed() {
			sc.reconcileRestart(t, fireDone)
		}
	})
	var (
		heldIno   uint64
		callA     *mds.RequestCall
		firstA    mds.Reply
		traceA    cephmds.Trace
		eA        *recoveryRequestEvidence
		probe     context.Context
		stopProbe context.CancelFunc
	)
	mdsPhase(t, "hold_unsafe_create", func() {
		// The held file: create it and wait for the safe reply without asking
		// for a journal flush, so the safe reply marks a journal tick.
		call, first, trace, e := sc.submitFirst(t, sc.sessionR, sc.agentR, "restart", sc.plan.Held, sc.create(sc.dirIno, sc.plan.Held))
		heldIno = sc.createdIno(t, sc.plan.Held, first, trace)
		safe := sc.waitSafe(t, sc.sessionR, call, first, e, false)
		sc.inos[sc.plan.Held] = heldIno
		sc.restart.TickSyncedByUnsafeSafe, sc.restart.HeldCreateUnsafeToSafeMicros = !first.Safe, e.UnsafeToSafeMicros
		tick := safe.Received
		sc.agentR.open(heldIno, cephFileModeRDWR)
		// Hold both handles across the restart. A caller-owned pending size
		// flush will extend this empty file sparsely, without object writes.
		sc.agentR.open(heldIno, cephFileModeRD)
		_, opened, _, oe := sc.submitFirst(t, sc.sessionR, sc.agentR, "restart", "open "+sc.plan.Held, mds.Request{Op: cephmds.OpOpen, Args: cephfsOpenArgs(cephOpenReadOnly, 0, 0),
			Path: cephmds.FilePath{Ino: heldIno}})
		if opened.Result != 0 || !opened.Safe {
			t.Fatalf("open for read differs: %+v", oe)
		}
		if c, _ := sc.agentR.cap(heldIno); c.Issued&cephCapFileRD == 0 {
			t.Fatal("held file was not issued Fr", cephCapString(c.Issued))
		}
		sc.restart.Phase = "held"
		// The replayed create gets a fresh parent. A create wrlocks its parent's
		// filelock and nestlock; the recovery directory's are dirtied by every
		// create above and nudged by Locker::scatter_tick, whose writebehind is
		// journaled and keeps the lock unstable until that entry commits. A
		// fresh directory carries no aged dirty scatter state, so no writebehind
		// can hold its locks while the journal is paused.
		call, first, trace, e = sc.submitFirst(t, sc.sessionR, sc.agentR, "restart", "mkdir "+sc.plan.Boundary, mds.Request{Op: cephmds.OpMkdir, Flags: cephmds.RequestFlagWantDentry,
			Args: cephfsMkdirArgs(0o40755), Path: cephmds.FilePath{Ino: sc.dirIno, Path: sc.plan.Boundary}})
		sc.waitSafe(t, sc.sessionR, call, first, e, true)
		if first.Result != 0 || trace.Target == nil || trace.DentryName != sc.plan.Boundary {
			t.Fatalf("boundary directory mkdir reply differs: %+v", e)
		}
		sc.boundaryIno = trace.Target.Ino
		sc.inos[sc.plan.Boundary], sc.restart.BoundaryDirIno = sc.boundaryIno, sc.boundaryIno
		sc.restart.Phase = "boundary-directory"
		// The fault boundary: the armed incarnation's journal submitter stops
		// appending entries. The fixture confirms that the daemon applied it.
		paused, err := sc.nativeControl.request(sc.ctx, "restart-pause", "")
		if err != nil {
			t.Fatal("pause the armed incarnation's journal", err)
		}
		sc.restart.Pause = paused.Restart.Pause
		sc.restart.Phase = "paused"
		// The mutation to replay, qualified by a positive unsafe reply from the
		// armed incarnation.
		callA, firstA, traceA, eA = sc.submitFirst(t, sc.sessionR, sc.agentR, "restart", sc.plan.Replayed, sc.create(sc.boundaryIno, sc.plan.Replayed))
		sc.restart.ReplayedIno = sc.createdIno(t, sc.plan.Replayed, firstA, traceA)
		sc.restart.ReplayedTID, sc.restart.ReplayedUnsafeMDS = callA.Transaction(), sc.nativeControl.mds
		sc.restart.ReplayedUnsafeAfterTickMicros = firstA.Received.Sub(tick).Microseconds()
		if firstA.Safe {
			t.Fatalf("the replayed create was answered safe at once: %+v", eA)
		}
		sc.restart.Phase = "replayed-unsafe"
		// Force the window the race used to lose: ask for a journal flush now.
		// On a running submitter this makes a create safe within milliseconds
		// (journal_flush_unsafe_to_safe); while paused it only queues a flush
		// marker behind the held entry.
		if err := sc.sessionR.FlushJournal(sc.ctx); err != nil {
			t.Fatal("request a journal flush inside the boundary", err)
		}
		sc.restart.ForcedFlushAfterUnsafeMicros = time.Since(firstA.Received).Microseconds()
		inflight, err := sc.nativeControl.request(sc.ctx, "restart-inflight", fmt.Sprintf("%d:%d", sc.gidR, callA.Transaction()))
		if err != nil {
			t.Fatal("read the armed incarnation's op tracker", err)
		}
		sc.restart.BoundaryOp, sc.restart.BoundaryCheckedAfterUnsafeMicros = inflight.Restart.Boundary, time.Since(firstA.Received).Microseconds()
		if b := sc.restart.BoundaryOp; !b.Held || b.Op == nil || !strings.Contains(b.Op.Description, " create ") {
			t.Fatal("the replayed create is not held uncommitted on the armed incarnation after a forced journal flush", sc.restart.BoundaryOp)
		}
		probe, stopProbe = context.WithCancel(sc.ctx)
		stopProbe()
		if _, err := callA.WaitSafe(probe); err == nil {
			t.Fatal("the replayed create became safe on the paused incarnation")
		}
		sc.restart.Phase = "boundary-held"
	})
	var (
		afterFire func(at time.Time) int64
		callB     *mds.RequestCall
		lost      *mds.Session
	)
	mdsPhase(t, "restart_and_lose_sessions", func() {
		holding, release := sc.dialsR.armHold()
		defer release()
		lostSeen := make(chan time.Time, 1)
		go func(s *mds.Session) {
			<-s.Done()
			lostSeen <- time.Now()
		}(sc.sessionR)
		fireDone = make(chan struct{})
		var fireErr error
		sc.restart.FireStarted, sc.restart.Phase = time.Now(), "fired"
		go func() {
			defer close(fireDone)
			var fired nativeMDSCephFSReceipt
			fired, fireErr = sc.nativeControl.request(sc.ctx, "restart-fire", "")
			sc.restart.FireAcked = time.Now()
			if fired.Restart != nil {
				sc.restart.FireState = fired.Restart.State
			}
			if fireErr != nil {
				sc.restart.FireError = fireErr.Error()
			}
		}()
		afterFire = func(at time.Time) int64 { return at.Sub(sc.restart.FireStarted).Microseconds() }
		// The first redial after the transport fault is held while a request
		// that never reaches any MDS is submitted.

		select {
		case <-holding:
			sc.restart.RedialHeldAt = time.Now()
			sc.restart.RedialAfterFireMicros = afterFire(sc.restart.RedialHeldAt)
			probe, stop := context.WithCancel(sc.ctx)
			stop()
			if _, err := callA.WaitSafe(probe); err == nil {
				t.Fatal("the replayed create became safe before the MDS failed although the armed incarnation's journal was paused")
			}
			eB := &recoveryRequestEvidence{Name: sc.plan.Unanswered, Session: "restart", Op: cephmds.OpCreate, MDSMapEpoch: sc.epoch, submitted: time.Now()}
			sc.requests = append(sc.requests, eB)
			requestB := sc.create(sc.dirIno, sc.plan.Unanswered)
			requestB.MDSMapEpoch = sc.epoch
			callB, err = sc.sessionR.Submit(sc.ctx, requestB)
			sc.restart.UnansweredSubmittedAfterFireMicros = afterFire(time.Now())
			if err != nil {
				sc.restart.UnansweredSubmitError, eB.Error = err.Error(), err.Error()
			} else {
				eB.Transaction = callB.Transaction()
			}
			release()
		case <-sc.sessionR.Done():
			t.Fatal("session ended before any redial", sc.sessionR.Err())
		case <-time.After(30 * time.Second):
			t.Fatal("the transport did not fault after the MDS fail")
		}
		<-fireDone
		sc.restart.FireAckMicros = afterFire(sc.restart.FireAcked)
		if fireErr != nil {
			t.Fatal("native MDS fail", fireErr)
		}
		select {
		case sc.restart.LostAt = <-lostSeen:
		case <-time.After(45 * time.Second):
			t.Fatal("the session did not end after the MDS restart")
		}
		sc.restart.Phase = "lost"
		lost = sc.sessionR
		lostStatus := lost.Status()
		sc.restart.LostAfterFireMicros, sc.restart.LostAfterRedialMicros = afterFire(sc.restart.LostAt), sc.restart.LostAt.Sub(sc.restart.RedialHeldAt).Microseconds()
		sc.restart.ResumeError, sc.restart.ResumesBeforeLost, sc.restart.LostGeneration = describeRecoveryError(lost.Err()), sc.connR.Resumes(), lostStatus.Generation
		select {
		case <-sc.connR.Done():
			sc.restart.ConnectionDone = true
		default:
		}
		sc.restart.MDSDials = sc.dialsR.attempts()
		probe, stop := context.WithCancel(sc.ctx)
		stop()
		_, errA := callA.WaitSafe(probe)
		sc.restart.ReplayedBeforeLost = describeRecoveryError(errA)
		if first, err := callA.Wait(probe); err == nil && !first.Safe {
			sc.restart.ReplayedFirstStillUnsafe = true
		}
		if callB != nil {
			_, errB := callB.Wait(probe)
			sc.restart.UnansweredBeforeLost = describeRecoveryError(errB)
		}
		if lostStatus.State != mds.SessionLost || !sc.restart.ReplayedBeforeLost.OutcomeUnknown || !sc.restart.ReplayedFirstStillUnsafe {
			t.Fatalf("session or replay candidate did not end with an unknown outcome: %+v", sc.restart)
		}
		select {
		case <-sc.agentR.done:
		case <-time.After(10 * time.Second):
			t.Fatal("capability agent did not observe the lost session")
		}
		if sc.sessionS != nil {
			select {
			case <-sc.sessionS.Done():
			case <-time.After(45 * time.Second):
				t.Fatal("the second client's session did not end after the MDS restart")
			}
			if sc.sessionS.Status().State != mds.SessionLost {
				t.Fatal("the second client's session did not end Lost", sc.sessionS.Status(), sc.sessionS.Err())
			}
			select {
			case <-sc.agentS.done:
			case <-time.After(10 * time.Second):
				t.Fatal("the second capability agent did not observe the lost session")
			}
		}
	})
	var (
		newRank       *nativeMDSCephFSDaemon
		deadline      time.Time
		flushTID      uint64
		pendingFlush  cephmds.Caps
		flushEvidence map[string]any
		resubmit      []*mds.RequestCall
		creates       int
		sessionR2     *mds.Session
		calls         []*mds.RequestCall
	)
	mdsPhase(t, "reconnect_pending_state", func() {
		// Native: wait for the new incarnation in up:reconnect.

		deadline = time.Now().Add(60 * time.Second)
		for newRank == nil {
			r, err := sc.nativeControl.request(sc.ctx, "restart-status", "")
			if err != nil {
				t.Fatal(err)
			}
			s := r.RankStatus
			sc.restart.StatusTimeline = append(sc.restart.StatusTimeline, recoveryStatusSample{AfterFireMillis: time.Since(sc.restart.FireStarted).Milliseconds(), FSMapEpoch: s.FSMapEpoch, Rank0: s.Rank0,
				Failed: s.Failed, ArmedPresent: s.ArmedPresent, ArmedBlocklist: s.ArmedBlocklist})
			if s.Rank0 != nil && s.Rank0.GID != sc.restart.ArmedGID && sc.fresh.successor(a.Name, s.Rank0.Name, s.Rank0.GID) && s.Rank0.Nonce != 0 && s.Rank0.State != "up:replay" {
				newRank = s.Rank0
				break
			}
			if !pollAgain(deadline, 100*time.Millisecond) {
				t.Fatal("the restarted MDS did not reach its reconnect phase", s)
			}
		}
		sc.restart.ReconnectStateSeen, sc.restart.Phase = newRank.State, "reconnect-phase"
		if newRank.Nonce == sc.restart.ArmedNonce || newRank.State != "up:reconnect" {
			t.Fatal("the restarted MDS is not a new incarnation waiting in up:reconnect", newRank)
		}
		sc.dialsR.allowMDS(newRank.Endpoint)
		newTarget := mds.Target{FilesystemID: sc.fresh.FSCID, Rank: 0, Address: fmt.Sprintf("v2:%s/%d", newRank.Endpoint, newRank.Nonce)}
		if err := sc.connR.Close(); err != nil {
			t.Fatal(err)
		}
		caps, realmState, err := sc.agentR.reconnectState(sc.realms)
		if err != nil {
			t.Fatal(err)
		}
		// The held locks are carried only by this explicit, caller-selected
		// reconnect record. SETFILELOCK is not submitted again. The
		// counterfactual cell sends the record without the blob.
		heldCap := slices.IndexFunc(caps, func(c cephmds.CapReconnect) bool { return c.Ino == sc.hf.Ino })
		if heldCap < 0 || len(caps[heldCap].Flock) != 0 {
			t.Fatal("the held-lock inode has no capability to reconnect, or already carries a lock blob")
		}
		if !sc.recipe.NoBlob {
			heldBlob := heldLockBlob(heldLocksOfSession(sc.hf.Locks, sc.recipe, false))
			caps[heldCap].Flock, sc.hf.ReconnectBlobHex = heldBlob, hex.EncodeToString(heldBlob)
		}
		// Stage an explicit pending UPDATE while the old session is Lost.
		// Its first send precedes MClientReconnect; it is not a retry.
		sc.agentR.mu.Lock()
		held := sc.agentR.caps[heldIno]
		if held == nil || held.Issued&cephCapFileWR == 0 || held.MaxSize < 4096 {
			sc.agentR.mu.Unlock()
			t.Fatal("held file lacks the write capability for the pending flush")
		}
		heldRealm, ok := sc.realms[held.Realm]
		if !ok {
			sc.agentR.mu.Unlock()
			t.Fatal("held file lacks its snap realm context")
		}
		held.Size = 4096
		sc.agentR.flushTID++
		flushTID = sc.agentR.flushTID
		sc.agentR.flushing[flushTID] = heldIno
		pendingFlush = cephmds.Caps{Op: cephmds.CapOpUpdate, Ino: held.Ino, CapID: held.CapID,
			Caps: held.Implemented, Wanted: held.fileWanted() | held.Wanted, Dirty: cephCapFileWR,
			UID: held.UID, GID: held.GID, Mode: held.Mode, NLink: held.NLink,
			Size: held.Size, MaxSize: held.MaxSize, TruncateSize: held.TruncateSize, TruncateSeq: held.TruncateSeq,
			MTime: held.MTime, ATime: held.ATime, CTime: held.CTime, TimeWarpSeq: held.TimeWarpSeq,
			InlineVersion: held.InlineVersion, BTime: held.BTime, ChangeAttr: held.ChangeAttr,
			OldestFlushTID: sc.agentR.oldestFlushTIDLocked(), SnapFollows: heldRealm.Seq, OSDEpochBarrier: sc.agentR.barrier,
			CallerUID: ^uint32(0), CallerGID: ^uint32(0), Files: -1, Subdirs: -1}
		pending := []mds.ReconnectCapFlush{{Caps: pendingFlush, FlushTID: flushTID}}
		if sc.recipe.DirtySize != 0 {
			// The dirty cell: the lock inode itself carries a size-only flush.
			lc := sc.agentR.caps[sc.hf.Ino]
			if lc == nil || lc.Issued&cephCapFileWR == 0 || lc.MaxSize < sc.recipe.DirtySize {
				sc.agentR.mu.Unlock()
				t.Fatal("the lock inode lacks the write capability for its pending flush", lc)
			}
			lockRealm, ok := sc.realms[lc.Realm]
			if !ok {
				sc.agentR.mu.Unlock()
				t.Fatal("the lock inode lacks its snap realm context")
			}
			lc.Size = sc.recipe.DirtySize
			sc.agentR.flushTID++
			sc.cell.DirtyFlushTID = sc.agentR.flushTID
			sc.agentR.flushing[sc.cell.DirtyFlushTID] = sc.hf.Ino
			dirty := cephmds.Caps{Op: cephmds.CapOpUpdate, Ino: lc.Ino, CapID: lc.CapID,
				Caps: lc.Implemented, Wanted: lc.fileWanted() | lc.Wanted, Dirty: cephCapFileWR,
				UID: lc.UID, GID: lc.GID, Mode: lc.Mode, NLink: lc.NLink,
				Size: lc.Size, MaxSize: lc.MaxSize, TruncateSize: lc.TruncateSize, TruncateSeq: lc.TruncateSeq,
				MTime: lc.MTime, ATime: lc.ATime, CTime: lc.CTime, TimeWarpSeq: lc.TimeWarpSeq,
				InlineVersion: lc.InlineVersion, BTime: lc.BTime, ChangeAttr: lc.ChangeAttr,
				OldestFlushTID: sc.agentR.oldestFlushTIDLocked(), SnapFollows: lockRealm.Seq, OSDEpochBarrier: sc.agentR.barrier,
				CallerUID: ^uint32(0), CallerGID: ^uint32(0), Files: -1, Subdirs: -1}
			pending = append(pending, mds.ReconnectCapFlush{Caps: dirty, FlushTID: sc.cell.DirtyFlushTID})
		}
		sc.agentR.mu.Unlock()
		flushEvidence = map[string]any{"message": pendingFlush, "flush_tid": flushTID, "sparse_metadata_only": true}
		sc.facts["pre_reconnect_cap_flush"] = flushEvidence
		sc.restart.ReconnectCaps, sc.restart.ReconnectRealms = caps, realmState
		sc.restart.ReconnectStarted = time.Now()
		sc.restart.ReconnectAfterFireMicros, sc.restart.ReconnectAfterLostMicros = afterFire(sc.restart.ReconnectStarted), sc.restart.ReconnectStarted.Sub(sc.restart.LostAt).Microseconds()
		connR2, err := mds.Open(sc.ctx, sc.clientR, newTarget)
		if err != nil {
			t.Fatal("open the new MDS incarnation", err)
		}
		resubmit = []*mds.RequestCall{callA}
		if callB != nil {
			resubmit = append(resubmit, callB)
		}
		// The waiting acquire has no reply: it is resubmitted after the
		// creates, with its original TID, and waits again.
		creates = len(resubmit)
		if sc.waiterCall != nil {
			resubmit = append(resubmit, sc.waiterCall)
		}
		reconnectCtx, stopReconnect := context.WithTimeout(sc.ctx, 30*time.Second)
		sessionR2, calls, err = connR2.ReconnectSession(reconnectCtx, lost, mds.ReconnectState{Caps: caps, Realms: realmState, Resubmit: resubmit,
			PendingCapFlushes: pending},
			mds.SessionOptions{Metadata: sc.metadata("recovery"), RenewInterval: 2 * time.Second, MaxEvents: 1024})
		stopReconnect()
		sc.restart.ReconnectMicros = time.Since(sc.restart.ReconnectStarted).Microseconds()
		sc.restart.ReconnectError = describeRecoveryError(err)
		if err != nil {
			t.Fatal("CephFS reconnect to the new incarnation", err)
		}
		sc.active, sc.restart.Phase = sessionR2, "reconnected"
		sc.agentR2 = startCephFSCapAgentFrom(sc.ctx, sessionR2, sc.agentR)
		if sc.sessionS != nil {
			// The second client reconnects right after the first: the new
			// incarnation stays in up:reconnect until every session of its
			// map reconnected, so no reply of the first client's
			// resubmissions arrives before.
			sc.dialsS.allowMDS(newRank.Endpoint)
			if err := sc.connS.Close(); err != nil {
				t.Fatal(err)
			}
			capsS, realmsS, err := sc.agentS.reconnectState(sc.realms)
			if err != nil {
				t.Fatal(err)
			}
			at := slices.IndexFunc(capsS, func(c cephmds.CapReconnect) bool { return c.Ino == sc.hf.Ino })
			if at < 0 || len(capsS[at].Flock) != 0 {
				t.Fatal("the second client has no capability of the lock inode to reconnect, or it already carries a lock blob")
			}
			blob := heldLockBlob(heldLocksOfSession(sc.hf.Locks, sc.recipe, true))
			capsS[at].Flock, sc.cell.SecondBlobHex = blob, hex.EncodeToString(blob)
			connS2, err := mds.Open(sc.ctx, sc.clientS, newTarget)
			if err != nil {
				t.Fatal("open the new MDS incarnation from the second client", err)
			}
			reconnecting, stop := context.WithTimeout(sc.ctx, 30*time.Second)
			s2, callsS, err := connS2.ReconnectSession(reconnecting, sc.sessionS, mds.ReconnectState{Caps: capsS, Realms: realmsS},
				mds.SessionOptions{Metadata: sc.metadata("second"), RenewInterval: 2 * time.Second, MaxEvents: 1024})
			stop()
			if err != nil || len(callsS) != 0 || s2.Status().State != mds.SessionOpen || s2.Status().GlobalID != sc.gidS {
				t.Fatal("the second client's reconnect to the new incarnation differs", err)
			}
			sc.sessionS2 = s2
			sc.agentS2 = startCephFSCapAgentFrom(sc.ctx, s2, sc.agentS)
		}
		reopened := describeMDSSession("reconnected", sc.identity, sessionR2)
		sc.restart.Reopened = &reopened
		status := sessionR2.Status()
		sc.restart.ReconnectedFrom = status.ReconnectedFrom
		if status.State != mds.SessionOpen || status.ReconnectedFrom != sc.restart.LostGeneration || status.GlobalID != sc.gidR || len(calls) != len(resubmit) {
			t.Fatalf("reconnected session differs: %+v", status)
		}
	})
	mdsPhase(t, "verify_resubmissions", func() {
		// The resubmitted calls keep their TIDs.
		for i, call := range calls[:creates] {
			name := sc.plan.Replayed
			if i == 1 {
				name = sc.plan.Unanswered
			}
			e := &recoveryRequestEvidence{Name: name + " resubmitted", Session: "reconnected", Op: cephmds.OpCreate, Transaction: call.Transaction(), ResubmittedFrom: resubmit[i].Transaction(), submitted: sc.restart.ReconnectStarted}
			sc.requests = append(sc.requests, e)
			if call.Transaction() != resubmit[i].Transaction() {
				t.Fatal("resubmitted call changed its TID", call.Transaction(), resubmit[i].Transaction())
			}
			waitCtx, stop := context.WithTimeout(sc.ctx, 60*time.Second)
			first, err := call.Wait(waitCtx)
			stop()
			if err != nil {
				e.Error = err.Error()
				t.Fatal("first reply of a resubmitted call", name, err)
			}
			e.FirstMicros, e.FirstSafe, e.FirstResult, e.FirstArrival = first.Received.Sub(e.submitted).Microseconds(), first.Safe, first.Result, first.Arrival
			e.IsDentry, e.IsTarget, e.ExtraHex = first.IsDentry, first.IsTarget, hex.EncodeToString(first.Extra)
			if first.IsDentry || first.IsTarget {
				trace, _, err := sc.agentR2.applyReply(name, first)
				if err != nil {
					t.Fatal(err)
				}
				if trace.Target != nil {
					e.TargetIno, e.TargetCaps = trace.Target.Ino, cephCapString(trace.Target.Cap.Caps)
				}
			}
			safe := sc.waitSafe(t, sessionR2, call, first, e, true)
			ino, created := cephfsCreatedIno(first.Extra)
			if first.Result != 0 || safe.Result != 0 || !created {
				t.Fatalf("resubmitted %s did not complete: %+v", name, e)
			}
			if i == 0 {
				if ino != sc.restart.ReplayedIno {
					t.Fatalf("replayed create reported ino %d, unsafe reply reported %d", ino, sc.restart.ReplayedIno)
				}
			} else {
				sc.restart.UnansweredIno = ino
				sc.inos[name] = ino
			}
		}
		sc.facts["resubmitted_replies"] = sc.requests[len(sc.requests)-creates:]
		if sc.waiterCall != nil {
			sc.waiterCall = calls[creates]
			sc.requests = append(sc.requests, &recoveryRequestEvidence{Name: "waiter-acquire resubmitted", Session: "reconnected", Op: cephmds.OpSetFileLock,
				Transaction: sc.waiterCall.Transaction(), ResubmittedFrom: sc.cell.WaiterTID, submitted: sc.restart.ReconnectStarted})
			if sc.waiterCall.Transaction() != sc.cell.WaiterTID {
				t.Fatal("the resubmitted waiting acquire changed its TID", sc.waiterCall.Transaction(), sc.cell.WaiterTID)
			}
		}
	})
	var (
		adopted nativeMDSCephFSReceipt
		ad      *nativeMDSCephFSDaemon
	)
	mdsPhase(t, "adopt_active_rank", func() {
		// The new incarnation becomes active once reconnect, rejoin and client
		// replay finish; then the fixture adopts it.
		deadline = time.Now().Add(60 * time.Second)
		for {
			r, err := sc.nativeControl.request(sc.ctx, "restart-status", "")
			if err != nil {
				t.Fatal(err)
			}
			s := r.RankStatus
			sc.restart.StatusTimeline = append(sc.restart.StatusTimeline, recoveryStatusSample{AfterFireMillis: time.Since(sc.restart.FireStarted).Milliseconds(), FSMapEpoch: s.FSMapEpoch, Rank0: s.Rank0,
				Failed: s.Failed, ArmedPresent: s.ArmedPresent, ArmedBlocklist: s.ArmedBlocklist})
			if s.Rank0 != nil && s.Rank0.GID == newRank.GID && s.Rank0.State == "up:active" {
				sc.restart.ActiveAfterFireMicros, sc.restart.Phase = afterFire(time.Now()), "active"
				break
			}
			if !pollAgain(deadline, 250*time.Millisecond) {
				t.Fatal("the restarted MDS did not become active", s)
			}
		}
		adopted, err = sc.nativeControl.request(sc.ctx, "restart-adopt", "")
		if err != nil {
			t.Fatal(err)
		}
		ad = adopted.Restart.Adopted
		sc.restart.AdoptedGID, sc.restart.AdoptedNonce, sc.restart.AdoptedIncarnation, sc.restart.AdoptedEndpoint = ad.GID, ad.Nonce, ad.Incarnation, ad.Endpoint
		sc.restart.OldIncarnationFencing, sc.restart.Pause, sc.restart.Phase = adopted.Restart.OldFencing, adopted.Restart.Pause, "adopted"
		if ad.GID != newRank.GID || ad.Nonce != newRank.Nonce || ad.Endpoint != newRank.Endpoint {
			t.Fatal("adopted incarnation differs from the one reconnected", ad, newRank)
		}
	})
	mdsPhase(t, "verify_replay_and_namespace", func() {
		// The new incarnation's op tracker shows whether it executed the
		// replayed create (an MDRequest with REPLAY) or answered it from the
		// session's completed-request record (no MDRequest at all). It is read
		// first, before native oracles add their own requests to the history.
		ops, err := sc.nativeControl.request(sc.ctx, "recovery-ops", strconv.FormatUint(sc.gidR, 10))
		if err != nil {
			t.Fatal(err)
		}
		sc.restart.HistoricOps = ops.HistoricOps
		find := func(tid uint64) *nativeMDSCephFSHistoricOp {
			prefix := fmt.Sprintf("client_request(client.%d:%d ", sc.gidR, tid)
			for i := range ops.HistoricOps {
				if strings.HasPrefix(ops.HistoricOps[i].Description, prefix) {
					return &ops.HistoricOps[i]
				}
			}
			return nil
		}
		ackDeadline := time.Now().Add(30 * time.Second)
		for {
			snapshot := sc.agentR2.snapshot()
			if ack := slices.IndexFunc(snapshot.FlushAcks, func(a cephfsFlushAck) bool { return a.Transaction == flushTID }); ack >= 0 {
				a := snapshot.FlushAcks[ack]
				if a.Caps.Ino != heldIno || a.Caps.Dirty != pendingFlush.Dirty {
					t.Fatal("pre-reconnect flush ACK changed inode or dirty mask", a)
				}
				if sc.fresh.StandbyName != "" && (a.Caps.SubvolumeID != nil) != (testcluster.ReleaseOf(t, "mds."+ad.Name).Number >= 21) {
					t.Fatal("flush ACK has the wrong capability layout for the new MDS", a.Caps.SubvolumeID)
				}
				flushEvidence["ack"] = a
				break
			}
			if len(snapshot.Errors) != 0 || !pollAgain(ackDeadline, 20*time.Millisecond) {
				t.Fatal("pre-reconnect flush did not receive its original TID ACK", snapshot.Errors)
			}
		}
		if sc.cell.DirtyFlushTID != 0 {
			for {
				snapshot := sc.agentR2.snapshot()
				if ack := slices.IndexFunc(snapshot.FlushAcks, func(a cephfsFlushAck) bool { return a.Transaction == sc.cell.DirtyFlushTID }); ack >= 0 {
					a := snapshot.FlushAcks[ack]
					if a.Caps.Ino != sc.hf.Ino || a.Caps.Dirty != cephCapFileWR {
						t.Fatal("the lock inode's flush ACK changed inode or dirty mask", a)
					}
					sc.cell.DirtyFlushAck = a
					break
				}
				if len(snapshot.Errors) != 0 || !pollAgain(ackDeadline, 20*time.Millisecond) {
					t.Fatal("the lock inode's pending flush did not receive its original TID ACK", snapshot.Errors)
				}
			}
		}
		heldStat, err := sc.nativeControl.stat(sc.ctx, sc.plan.Held)
		if err != nil || !heldStat.Exists || heldStat.Ino != heldIno || heldStat.Size != pendingFlush.Size {
			t.Fatal("native stat did not observe the pre-reconnect size flush", heldStat, err)
		}
		flushEvidence["native_stat"] = heldStat
		for _, address := range adopted.Restart.ArmedAddresses {
			if !slices.ContainsFunc(adopted.Restart.OldFencing, func(b nativeMDSSessionsBlock) bool { return b.Address == address && !b.Range }) {
				t.Fatal("the failed incarnation's address is not blocklisted", address, adopted.Restart.OldFencing)
			}
		}
		sc.hf.MDSAfter = *ad
		// One bounded snapshot: an absent TID may also have aged out of it.
		// The waiting acquire is still in flight (it is checked through the
		// in-flight read), and a second client's TIDs are not this session's.
		acquireInOps := slices.ContainsFunc(sc.hf.Calls, func(c heldFlockCall) bool {
			return c.Type != cephFlockUnlock && c.Client == sc.gidR && c.TID != sc.cell.WaiterTID && find(c.TID) != nil
		})
		sc.hf.AcquireTIDInHistoricOps = &acquireInOps
		if acquireInOps {
			t.Fatal("the new incarnation's historic-ops snapshot holds a client request for an original SETFILELOCK TID", sc.hf.Calls)
		}
		replay := observeRecoveryReplay(ops.HistoricOps, sc.gidR, callA.Transaction())
		sc.restart.ReplayObservation, sc.restart.ReplayedHistoricOp = &replay, replay.Op
		sc.restart.ReplayExecutedByNewIncarnation = replay.Tracked && replay.ReplayFlag
		if callB != nil {
			sc.restart.UnansweredHistoricOp = find(callB.Transaction())
			if sc.restart.UnansweredHistoricOp == nil {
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
		_, n := sc.observe(t, sc.gidR)
		if err := checkNativeCephFSSession(n, sc.identity, sc.metadata("recovery")); err != nil {
			t.Fatal("reconnected session is not natively open", err)
		}
		sc.restart.NativeSessionAfter = n
		if n.Address != sc.addressR || n.Caps <= 0 {
			t.Fatalf("reconnected session changed address or holds no caps: %+v", n)
		}
		replayed, err := sc.nativeControl.stat(sc.ctx, sc.plan.Replayed)
		if err != nil {
			t.Fatal(err)
		}
		sc.restart.ReplayedNativeIno = replayed.Ino
		if !replayed.Exists || replayed.Ino != sc.restart.ReplayedIno || replayed.Mode != 0o100644 || replayed.NLink != 1 {
			t.Fatalf("replayed file differs natively: %+v (ino %d)", replayed, sc.restart.ReplayedIno)
		}
		if callB != nil {
			unanswered, err := sc.nativeControl.stat(sc.ctx, sc.plan.Unanswered)
			if err != nil {
				t.Fatal(err)
			}
			sc.restart.UnansweredNative = unanswered.Ino
			if !unanswered.Exists || unanswered.Ino != sc.restart.UnansweredIno {
				t.Fatalf("resubmitted unanswered create differs natively: %+v", unanswered)
			}
		}
		listing, err := sc.nativeControl.request(sc.ctx, "recovery-list", "")
		if err != nil {
			t.Fatal(err)
		}
		names := map[string]uint64{}
		for _, entry := range listing.Native.Entries {
			names[entry.Name] = entry.Stat.Ino
		}
		if len(names) != len(sc.inos) {
			t.Fatalf("native listing after replay differs: %v vs %v", names, sc.inos)
		}
		for name, ino := range sc.inos {
			if names[name] != ino {
				t.Fatalf("native listing entry %s differs: %d vs %d", name, names[name], ino)
			}
		}
	})
	mdsPhase(t, "verify_restored_locks", func() {
		// The restored lock: a native nonblocking probe conflicts with it and
		// the Go GETFILELOCK names the original owner and GlobalID, with the
		// same client identity and a different MDS incarnation.
		if sc.hf.MDSAfter.GID == sc.hf.MDSBefore.GID || sc.hf.MDSAfter.Nonce == sc.hf.MDSBefore.Nonce || sc.hf.MDSAfter.Rank != sc.hf.MDSBefore.Rank || sc.hf.MDSAfter.Rank != 0 {
			t.Fatal("held-lock recovery did not cross to a new rank-0 MDS incarnation", sc.hf.MDSBefore, sc.hf.MDSAfter)
		}
		// still is the lock state the new incarnation must hold: the restored
		// locks, none without the blob, and a granted waiter once granted.
		still := slices.Clone(sc.hf.Locks)
		if sc.recipe.NoBlob {
			still = nil
		}
		if sc.recipe.DirtySize != 0 {
			// The flushed size changed the file; the next probe fixes the
			// baseline the later ones must keep.
			sc.heldNativeBaseline = nil
		}
		observeHeld := func(t *testing.T, what string, afterTID uint64) {
			t.Helper()
			start := len(sc.hf.ProbeAfter)
			err := heldFlockObserve(sc.ctx, sc.nativeControl, sc.recipe.probesFor(still, sc.recipe.DirtySize), sc.hf.Ino, &sc.heldNativeBaseline, &sc.hf.ProbeAfter)
			for j := start; j < len(sc.hf.ProbeAfter); j++ {
				sc.hf.ProbeAfter[j].AfterUnlockTID = afterTID
			}
			if err != nil {
				t.Fatalf("native probes %s with %d Go locks held differ: %v", what, len(still), err)
			}
		}
		observeHeld(t, "after the restart", 0)
		if sc.hf.GetAfter, err = sc.heldLockGets(t, sessionR2, sc.agentR2, "reconnected", "after-restart", still); err != nil {
			t.Fatal("GETFILELOCK after restart does not identify the first original Go lock of each rule:", err)
		}
		if w := sc.recipe.Waiter; w != nil {
			sc.waiterPending(t, "after-restart")
			if w.Interrupt {
				// Client::_interrupt_filelock: the waiter's own arguments with
				// the *_INTR rule and type unlock.
				intr := sc.waiterLock
				intr.Rule += 2
				name := "waiter-interrupt"
				call, first, _, e := sc.submitFirstHooked(t, sessionR2, sc.agentR2, "reconnected", name, mds.Request{Op: cephmds.OpSetFileLock,
					Path: cephmds.FilePath{Ino: sc.hf.Ino}, Args: w.interruptArgs(sc.waiterLock)}, sc.hf.acceptFlock(name, intr, cephFlockUnlock), sc.hf.settleFlock)
				sc.cell.InterruptTID = call.Transaction()
				if safe := sc.waitSafe(t, sessionR2, call, first, e, false); first.Result != 0 || safe.Result != 0 {
					t.Fatalf("the interrupt of the waiting acquire failed: %d %d", first.Result, safe.Result)
				}
				if reply := sc.awaitWaiter(t); reply.Result != -cephEINTR {
					t.Fatal("the interrupted waiting acquire did not answer -EINTR", reply.Result)
				}
				sc.inflightCheck(t, "after-interrupt", false)
				observeHeld(t, "after the interrupt", call.Transaction())
				if _, err := sc.heldLockGets(t, sessionR2, sc.agentR2, "reconnected", "after-interrupt", still); err != nil {
					t.Fatal("GETFILELOCK after the interrupt does not identify the held lock:", err)
				}
			}
		}
		// One explicit unlock per held lock, in order, through the session
		// that holds it. After each one the probes and GETFILELOCK must match
		// the locks still held. The last unlock wakes a waiting acquire,
		// which is probed only once the MDS granted it.
		granted := sc.recipe.Waiter != nil && !sc.recipe.Waiter.Interrupt
		for i, l := range sc.hf.Locks {
			name := sc.recipe.callName("unlock", i)
			s, a, label := sessionR2, sc.agentR2, "reconnected"
			if sc.recipe.Locks[i].Second {
				s, a, label = sc.sessionS2, sc.agentS2, "second-reconnected"
			}
			unlockCall, unlockFirst, _, unlockE := sc.submitFirstHooked(t, s, a, label, name, mds.Request{Op: cephmds.OpSetFileLock,
				Path: cephmds.FilePath{Ino: sc.hf.Ino}, Args: l.args(cephFlockUnlock)}, sc.hf.acceptFlock(name, l, cephFlockUnlock), sc.hf.settleFlock)
			if unlockSafe := sc.waitSafe(t, s, unlockCall, unlockFirst, unlockE, false); unlockFirst.Result != 0 || unlockSafe.Result != 0 {
				t.Fatalf("explicit %s after restart failed: %d %d", name, unlockFirst.Result, unlockSafe.Result)
			}
			still = slices.DeleteFunc(still, func(h heldLock) bool { return h == l })
			if granted && i == len(sc.hf.Locks)-1 {
				if reply := sc.awaitWaiter(t); reply.Result != 0 {
					t.Fatal("the waiting acquire was not granted after the last unlock", reply.Result)
				}
				sc.inflightCheck(t, "after-grant", false)
				still = append(still, sc.waiterLock)
			}
			observeHeld(t, "after "+name, unlockCall.Transaction())
			if len(still) != 0 {
				holders, err := sc.heldLockGets(t, sessionR2, sc.agentR2, "reconnected", "after-"+name, still)
				sc.hf.GetBetween = append(sc.hf.GetBetween, holders)
				if err != nil {
					t.Fatalf("GETFILELOCK after %s does not identify the first still-held Go lock of each rule: %v", name, err)
				}
			}
		}
		if granted {
			name := "waiter-unlock"
			call, first, _, e := sc.submitFirstHooked(t, sessionR2, sc.agentR2, "reconnected", name, mds.Request{Op: cephmds.OpSetFileLock,
				Path: cephmds.FilePath{Ino: sc.hf.Ino}, Args: sc.waiterLock.args(cephFlockUnlock)}, sc.hf.acceptFlock(name, sc.waiterLock, cephFlockUnlock), sc.hf.settleFlock)
			if safe := sc.waitSafe(t, sessionR2, call, first, e, false); first.Result != 0 || safe.Result != 0 {
				t.Fatalf("the granted waiter's unlock failed: %d %d", first.Result, safe.Result)
			}
			still = nil
			observeHeld(t, "after the waiter's unlock", call.Transaction())
		}
		if err := heldFlockCallsMatch(sc.hf.Calls, sc.recipe.expectedCalls(sc.gidR, sc.gidS)); err != nil || sc.hf.SetFileLockSubmissions != len(sc.hf.Calls) {
			t.Fatal("application SETFILELOCK submissions differ from the recipe's exact sequence", err, sc.hf.Calls)
		}
		// The hooks record only the expected call sites; the common ledger
		// holds every request the recipe submitted.
		if err := heldFlockLedgerMatches(sc.requests, sc.hf.Calls); err != nil {
			t.Fatal("a SETFILELOCK was submitted outside the held-lock calls:", err)
		}
		if err := heldLockResubmissions(sc.requests, sc.cell.WaiterTID); err != nil {
			t.Fatal(err)
		}
		if sc.sessionS2 != nil {
			if _, _, err := sc.agentS2.close(sc.hf.Ino, cephFileModeRDWR); err != nil {
				t.Fatal("close the second client's lock handle", err)
			}
			items, barrier := sc.agentS2.releaseAll()
			releasing, stop := context.WithTimeout(sc.ctx, 10*time.Second)
			err := sc.sessionS2.ReleaseCaps(releasing, items, barrier)
			stop()
			if err != nil {
				t.Fatal("release the second client's caps", err)
			}
			closing, stopClose := context.WithTimeout(sc.ctx, 15*time.Second)
			err = sc.sessionS2.Close(closing)
			stopClose()
			if err != nil || sc.sessionS2.Status().State != mds.SessionClosed {
				t.Fatal("the second client's Close was not confirmed", err)
			}
			if r, err := sc.nativeControl.request(sc.ctx, "observe", strconv.FormatUint(sc.gidS, 10)); err != nil || r.session(sc.gidS) != nil {
				t.Fatal("the second client's session remains natively", err)
			}
		}
		if _, _, err := sc.agentR2.close(sc.hf.Ino, cephFileModeRDWR); err != nil {
			t.Fatal("close held-lock handle", err)
		}
		if _, _, err := sc.agentR2.close(heldIno, cephFileModeRD); err != nil {
			t.Fatal("close held handle", err)
		}
		if _, _, err := sc.agentR2.close(heldIno, cephFileModeRDWR); err != nil {
			t.Fatal("close held write handle", err)
		}
		if sc.fresh.StandbyName != "" {
			sc.verifyFailoverFscrypt(t, heldIno)
		}
		sc.restart.Phase = "verified"
	})
}

func (sc *recoveryScenario) cleanupUnlinkReleaseClose(t *testing.T) {
	begin := time.Now()
	defer func() { sc.caseTimes["cleanup_unlink_release_close"] = time.Since(begin).Milliseconds() }()
	call, first, _, e := sc.submitFirst(t, sc.active, sc.agentR2, "reconnected", "unlink "+sc.hf.File, mds.Request{Op: cephmds.OpUnlink, Path: cephmds.FilePath{Ino: sc.heldDirIno, Path: sc.hf.File}})
	if safe := sc.waitSafe(t, sc.active, call, first, e, true); safe.Result != 0 || first.Result != 0 {
		t.Fatalf("flock file unlink differs: %+v", e)
	}
	call, first, _, e = sc.submitFirst(t, sc.active, sc.agentR2, "reconnected", "rmdir "+sc.hf.Directory, mds.Request{Op: cephmds.OpRmdir, Path: cephmds.FilePath{Ino: 1, Path: sc.hf.Directory}})
	if safe := sc.waitSafe(t, sc.active, call, first, e, true); safe.Result != 0 || first.Result != 0 {
		t.Fatalf("flock directory rmdir differs: %+v", e)
	}
	call, first, _, e = sc.submitFirst(t, sc.active, sc.agentR2, "reconnected", "unlink "+sc.plan.Replayed, mds.Request{Op: cephmds.OpUnlink, Path: cephmds.FilePath{Ino: sc.boundaryIno, Path: sc.plan.Replayed}})
	if safe := sc.waitSafe(t, sc.active, call, first, e, true); safe.Result != 0 || first.Result != 0 {
		t.Fatalf("unlink differs: %+v", e)
	}
	call, first, _, e = sc.submitFirst(t, sc.active, sc.agentR2, "reconnected", "rmdir "+sc.plan.Boundary, mds.Request{Op: cephmds.OpRmdir, Path: cephmds.FilePath{Ino: sc.dirIno, Path: sc.plan.Boundary}})
	if safe := sc.waitSafe(t, sc.active, call, first, e, true); safe.Result != 0 || first.Result != 0 {
		t.Fatalf("boundary directory rmdir differs: %+v", e)
	}
	for _, name := range slices.Sorted(maps.Keys(sc.inos)) {
		if name == sc.plan.Boundary {
			continue
		}
		call, first, _, e := sc.submitFirst(t, sc.active, sc.agentR2, "reconnected", "unlink "+name, mds.Request{Op: cephmds.OpUnlink, Path: cephmds.FilePath{Ino: sc.dirIno, Path: name}})
		if safe := sc.waitSafe(t, sc.active, call, first, e, true); safe.Result != 0 || first.Result != 0 {
			t.Fatalf("unlink differs: %+v", e)
		}
	}
	call, first, _, e = sc.submitFirst(t, sc.active, sc.agentR2, "reconnected", "rmdir", mds.Request{Op: cephmds.OpRmdir, Path: cephmds.FilePath{Ino: 1, Path: sc.plan.Directory}})
	if safe := sc.waitSafe(t, sc.active, call, first, e, true); safe.Result != 0 || first.Result != 0 {
		t.Fatalf("rmdir differs: %+v", e)
	}
	st, err := sc.nativeControl.stat(sc.ctx, "dir")
	if err != nil {
		t.Fatal(err)
	}
	if st.Exists || st.Errno != 2 {
		t.Fatal("native stat still finds the recovery directory", st)
	}
	_, n := sc.observe(t, sc.gidR)
	if n == nil {
		t.Fatal("reconnected session vanished before close")
	}
	before := n.Caps
	items, barrier := sc.agentR2.releaseAll()
	releaseCtx, stop := context.WithTimeout(sc.ctx, 10*time.Second)
	err = sc.active.ReleaseCaps(releaseCtx, items, barrier)
	stop()
	if err != nil {
		t.Fatal("release caps", err)
	}
	samples, releaseErr := waitForNativeCaps(sc.ctx, before, 0, func() *nativeMDSSession {
		_, session := sc.observe(t, sc.gidR)
		return session
	})
	sc.facts["release_items"], sc.facts["num_caps_before_after_release"] = items, samples
	if releaseErr != nil {
		t.Fatal(releaseErr)
	}
	if len(items) == 0 {
		t.Fatal("no caps submitted for release")
	}
	closing, stopClose := context.WithTimeout(sc.ctx, 15*time.Second)
	closeErr := sc.active.Close(closing)
	stopClose()
	if closeErr != nil || sc.active.Status().State != mds.SessionClosed {
		t.Fatal("Close was not confirmed by the MDS", closeErr, sc.active.Err())
	}

	r, err := sc.nativeControl.request(sc.ctx, "observe", strconv.FormatUint(sc.gidR, 10))
	if err != nil {
		t.Fatal(err)
	}
	if r.session(sc.gidR) != nil {
		t.Fatal("closed session remains in the native session map")
	}
	var kinds []string
	for _, rec := range sc.agentR2.checkEnd(t, mds.ErrSessionClosed).Records {
		kinds = append(kinds, rec.Kind)
	}
	sort.Strings(kinds)
	sc.facts["reconnected_agent_record_kinds"] = slices.Compact(kinds)
	sc.facts["restart_client_dials"] = [2]uint32{sc.dialsR.MDS.Load(), sc.dialsR.OSD.Load()}
	if sc.dialsR.OSD.Load() != 0 {
		t.Fatal("restart client dialed an OSD")
	}
}

// A mode change makes partial application visible to a separate libcephfs
// client. The subsequent lookup reads both opaque fields from the rank.
func (sc *recoveryScenario) verifyFailoverFscrypt(t *testing.T, ino uint64) {
	before, err := sc.nativeControl.stat(sc.ctx, sc.plan.Held)
	if err != nil || !before.Exists || before.Ino != ino {
		t.Fatal("stat before fscrypt", before, err)
	}
	mode := before.Mode ^ 0o020
	req := mds.Request{Op: cephmds.OpSetattr, MDSMapEpoch: sc.epoch, Path: cephmds.FilePath{Ino: ino}, Args: cephfsSetattrArgs(cephSetattrMode|cephSetattrFscryptAuth|cephSetattrFscryptFile, mode, 0, 0), FscryptAuth: []byte("auth"), FscryptFile: []byte("file")}
	release := testcluster.ReleaseOf(t, "mds."+sc.fresh.StandbyName)
	if release.Number < 18 {
		if call, err := sc.active.Submit(sc.ctx, req); call != nil || !errors.Is(err, ceph.ErrRelease) {
			t.Fatal("Quincy admitted fscrypt", call, err)
		}
		mode = before.Mode
	} else {
		call, first, _, e := sc.submitFirst(t, sc.active, sc.agentR2, "reconnected", "set fscrypt", req)
		safe := sc.waitSafe(t, sc.active, call, first, e, true)
		// Umbrella requires unrestricted MDS caps for this SETATTR. The
		// recovery principal has only filesystem-scoped read/write access.
		if release.Number >= 21 {
			if safe.Result != -13 || first.Result != -13 {
				t.Fatal("scoped fscrypt SETATTR", first.Result, safe.Result)
			}
			mode = before.Mode
		} else if first.Result != 0 || safe.Result != 0 {
			t.Fatal("fscrypt SETATTR", first.Result, safe.Result)
		}
	}
	_, reply, trace, _ := sc.submitFirst(t, sc.active, sc.agentR2, "reconnected", "read fscrypt", mds.Request{Op: cephmds.OpLookupIno, Path: req.Path})
	if mode == before.Mode {
		req.FscryptAuth, req.FscryptFile = nil, nil
	}
	if reply.Result != 0 || trace.Target == nil || trace.Target.Ino != ino || !bytes.Equal(trace.Target.FscryptAuth, req.FscryptAuth) || !bytes.Equal(trace.Target.FscryptFile, req.FscryptFile) {
		t.Fatal("fscrypt readback differs", reply.Result)
	}
	after, err := sc.nativeControl.stat(sc.ctx, sc.plan.Held)
	if err != nil || !after.Exists || after.Ino != ino || after.Mode != mode || after.Size != before.Size {
		t.Fatal("stat after fscrypt", after, err)
	}
}
