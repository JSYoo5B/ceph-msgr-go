package integration_test

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/message"
)

// Raw OPEN images of the fresh native vector mds-session-native-open
// (internal/proto/mds/testdata), encoded by the pinned MDS with
// CEPHFS_FEATURES_MDS_SUPPORTED (bits 0-23) and CEPHFS_METRIC_FEATURES_ALL
// (bits 0-15). TestMDSSessionNativeOpenImages re-derives them from the vector.
const mdsSessionNativeSupportedHex = "ffffff0000000000"
const mdsSessionNativeMetricHex = "ffff000000000000"

type nativeMDSSessionsMap struct {
	Epoch     uint32            `json:"mdsmap_epoch"`
	Refuse    bool              `json:"refuse_client_session"`
	Required  map[string]string `json:"required_client_features"`
	Timeout   int64             `json:"session_timeout"`
	Autoclose int64             `json:"session_autoclose"`
}

type nativeMDSSessionsBlock struct {
	Address string `json:"address"`
	Range   bool   `json:"range"`
	Until   string `json:"until"`
}

type nativeMDSSessionsOracle struct {
	Source          string `json:"source_commit"`
	Token           string `json:"token"`
	FSID            string `json:"fsid"`
	FSCID           int32  `json:"fscid"`
	FSName          string `json:"fs_name"`
	MDSGID          uint64 `json:"mds_gid"`
	ClientIdentity  string `json:"client_identity"`
	ForeignIdentity string `json:"foreign_identity"`
	ForeignFSName   string `json:"foreign_fs_name"`
	Baseline        struct {
		Map                nativeMDSSessionsMap     `json:"map"`
		DeferStale         string                   `json:"daemon_mds_defer_session_stale"`
		BlocklistOnEvict   string                   `json:"daemon_mds_session_blocklist_on_evict"`
		BlocklistOnTimeout string                   `json:"daemon_mds_session_blocklist_on_timeout"`
		Blocklist          []nativeMDSSessionsBlock `json:"blocklist"`
	} `json:"baseline"`
	StaleWindow struct {
		Timeout   int64 `json:"session_timeout"`
		Autoclose int64 `json:"session_autoclose"`
	} `json:"stale_window"`
}

type nativeMDSSession struct {
	ID             uint64            `json:"id"`
	State          string            `json:"state"`
	AuthType       string            `json:"auth_type"`
	AuthID         string            `json:"auth_id"`
	EntityType     string            `json:"entity_type"`
	AddressType    string            `json:"address_type"`
	Address        string            `json:"address"`
	Caps           int64             `json:"num_caps"`
	Leases         int64             `json:"num_leases"`
	ClientFeatures string            `json:"client_features"`
	MetricFlags    string            `json:"metric_flags"`
	Metadata       map[string]string `json:"metadata"`
	// DelegatedInos is the native session's delegated_inos (Session::dump).
	DelegatedInos []nativeMDSInoRange `json:"delegated_inos"`
}

// nativeMDSInoRange is one inode range of a native session dump.
type nativeMDSInoRange struct {
	Start  uint64 `json:"start"`
	Length uint64 `json:"length"`
}

type nativeMDSSessionsReceipt struct {
	Source          string                   `json:"source_commit"`
	Token           string                   `json:"token"`
	RequestID       int64                    `json:"request_id"`
	Action          string                   `json:"action"`
	GlobalIDs       []uint64                 `json:"global_ids,omitempty"`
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
	DeferStale      string                   `json:"daemon_mds_defer_session_stale"`
	Sessions        []nativeMDSSession       `json:"sessions"`
	RawSessions     json.RawMessage          `json:"raw_sessions,omitempty"`
	Blocklist       []nativeMDSSessionsBlock `json:"blocklist"`
	Mutation        *struct {
		Kind      string `json:"kind"`
		RequestID int64  `json:"request_id"`
		Target    string `json:"target"`
		State     string `json:"state"`
		GlobalID  uint64 `json:"global_id"`
		Address   string `json:"address"`
		Until     string `json:"blocklist_until"`
		Output    string `json:"native_output"`
		Error     string `json:"error"`
	} `json:"mutation"`
	Complete          bool                     `json:"complete"`
	Error             string                   `json:"error"`
	ElapsedMillis     int64                    `json:"elapsed_ms"`
	ObservedUTC       string                   `json:"observed_utc"`
	BaselineBlocklist []nativeMDSSessionsBlock `json:"baseline_blocklist"`
}

func (r nativeMDSSessionsReceipt) session(gid uint64) *nativeMDSSession {
	for i := range r.Sessions {
		if r.Sessions[i].ID == gid {
			return &r.Sessions[i]
		}
	}
	return nil
}

func (r nativeMDSSessionsReceipt) blocked(address string) *nativeMDSSessionsBlock {
	for i := range r.Blocklist {
		if !r.Blocklist[i].Range && r.Blocklist[i].Address == address {
			return &r.Blocklist[i]
		}
	}
	return nil
}

// nativeFeatureBits renders a raw feature_bitset_t image the way the pinned
// feature_bitset_t::print does: "0x0" when empty, else every 64-bit block as
// 16 hex digits, highest block first.
func nativeFeatureBits(raw []byte) string {
	if len(raw) == 0 {
		return "0x0"
	}
	blocks := (len(raw) + 7) / 8
	var b strings.Builder
	b.WriteString("0x")
	for i := blocks - 1; i >= 0; i-- {
		var block [8]byte
		copy(block[:], raw[i*8:min(len(raw), i*8+8)])
		for j := 7; j >= 0; j-- {
			fmt.Fprintf(&b, "%02x", block[j])
		}
	}
	return b.String()
}

type mdsSessionsControl struct {
	dir      string
	oracle   nativeMDSSessionsOracle
	fresh    nativeMDSFresh
	incarn   int32
	last     int64
	receipts *[]nativeMDSSessionsReceipt
}

func (x *mdsSessionsControl) request(ctx context.Context, action string, gids ...uint64) (nativeMDSSessionsReceipt, error) {
	ctx, stop := context.WithTimeout(ctx, 120*time.Second)
	defer stop()
	var result nativeMDSSessionsReceipt
	path := filepath.Join(x.dir, "mds-sessions-result.json")
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return result, err
	}
	args := []string{x.oracle.Token, action}
	for _, gid := range gids {
		args = append(args, strconv.FormatUint(gid, 10))
	}
	if err := testcluster.RequestControl(ctx, x.dir, "mds-sessions", "mds-sessions-completed", args...); err != nil {
		return result, err
	}
	if err := readMDSFreshJSON(path, &result); err != nil {
		return result, err
	}
	*x.receipts = append(*x.receipts, result)
	f := x.fresh
	if result.Source == "" || result.Source != f.MDSSource || result.Token != x.oracle.Token || result.RequestID <= x.last || result.Action != action || !slices.Equal(result.GlobalIDs, gids) ||
		result.FSID != f.FSID || result.FSCID != f.FSCID || result.FSName != f.FSName || result.MDSGID != f.MDS.GID || result.MDSEndpoint != f.MDS.Endpoint || result.MDSNonce != f.MDS.Nonce ||
		result.MDSIncarnation != x.incarn || result.Rank != 0 || !result.IdentityChecked || !result.Complete || result.Error != "" || result.Map == nil || result.DaemonEpoch < result.Map.Epoch {
		return result, fmt.Errorf("native MDS sessions receipt scope or unchanged daemon identity differs: %s", result.Error)
	}
	x.last = result.RequestID
	return result, nil
}

func checkNativeOpenSession(n *nativeMDSSession, identity string, metadata map[string]string) error {
	if n == nil || n.AuthType != "client" || n.AuthID != strings.TrimPrefix(identity, "client.") {
		return fmt.Errorf("native session auth name differs from the declared client: %+v", n)
	}
	return checkOpenSessionFields(n, metadata, "0x0")
}

func checkOpenSessionFields(n *nativeMDSSession, metadata map[string]string, emptyMetrics string) error {
	declared := nativeFeatureBits(mds.SessionClientFeatures())
	if n == nil || n.State != "open" || n.EntityType != "client" || n.Address == "" || n.Caps != 0 || n.Leases != 0 ||
		n.ClientFeatures != declared || n.ClientFeatures != "0x00000000000005ff" || n.MetricFlags != emptyMetrics || !maps.Equal(n.Metadata, metadata) {
		return fmt.Errorf("native open session differs from the declared client: %+v", n)
	}
	return nil
}

type mdsSessionEvidence struct {
	Name, Identity               string
	GlobalID                     uint64
	State                        mds.SessionState
	Generation                   uint64
	ConnectionGeneration         uint64
	RenewSequence                uint64
	LastRenewal                  mds.SessionRenewal
	SupportedFeaturesHex         string
	MetricFlagsHex               string
	OpenFlags                    uint32
	OpenMetadata                 map[string]string
	CapAuths                     []cephmds.CapAuth
	Err                          string
	RejectReason                 string
	RejectFlags                  uint32
	RejectBlocklisted            bool
	RejectMetadata               map[string]string
	StaleAfterConfirmedMillis    int64 `json:",omitempty"`
	ResumedAfterStaleMillis      int64 `json:",omitempty"`
	EvictionToLostMillis         int64 `json:",omitempty"`
	CloseError, ReopenMDSError   string
	MDSDials, OSDDials           uint32
	Metadata                     map[string]string
	ObservedNonOpenDuringStale   []string `json:",omitempty"`
	EventsAfterStaleWindowSample string   `json:",omitempty"`
}

func describeMDSSession(name, identity string, s *mds.Session) mdsSessionEvidence {
	status := s.Status()
	e := mdsSessionEvidence{Name: name, Identity: identity, GlobalID: status.GlobalID, State: status.State, Generation: status.Generation, ConnectionGeneration: status.ConnectionGeneration,
		RenewSequence: status.RenewSequence, LastRenewal: status.LastRenewal, SupportedFeaturesHex: hex.EncodeToString(status.Open.SupportedFeatures), MetricFlagsHex: hex.EncodeToString(status.Open.MetricFlags),
		OpenFlags: status.Open.Flags, OpenMetadata: status.Open.Metadata, CapAuths: status.Open.CapAuths}
	if status.Err != nil {
		e.Err = status.Err.Error()
	}
	return e
}

func waitMDSSession(ctx context.Context, s *mds.Session, limit time.Duration, done func(mds.SessionStatus) bool) (mds.SessionStatus, error) {
	ctx, stop := context.WithTimeout(ctx, limit)
	defer stop()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		status := s.Status()
		if done(status) {
			return status, nil
		}
		select {
		case <-ctx.Done():
			return status, fmt.Errorf("MDS session status wait: %w", ctx.Err())
		case <-tick.C:
		}
	}
}

// mdsSessionsCaseBudget bounds each case of TestCephMDSSessionsIntegration.
const mdsSessionsCaseBudget = 4 * time.Minute

// TestCephMDSSessionsIntegration accepts the CephFS session against a live
// Tentacle MDS with native `session ls`. The explicit target is first selected
// from a live MDSMap watch, whose populated rank 0 (GID, name, state,
// incarnation, msgr2 address and nonce) and session timeouts must match the
// native fs dump of the active daemon. Then: open, renewal, STALE and resume,
// confirmed close, REJECT reasons, native and autoclose eviction observed as
// Lost with the address guard, required-feature admission per profile
// (including the CHARMAP opt-in), the REJECT of every profile for each bit
// all of them withhold, and reclaim. STALE needs
// mds_defer_session_stale=false, because Server::find_idle_sessions never
// marks a capless session stale by default.
// Reclaim encoding is checked only against the daemon. Not verified live:
// RECALL_STATE, FLUSHMSG, FORCE_RO, root-claim and duplicate-uuid REJECTs, a
// cancelled OPEN, reclaim EPERM and failover. The advisory 17.2.6 probe
// observes one OPEN and confirmed CLOSE by GlobalID. Its MDS cannot
// filter by auth name, so it cannot prove ownership for mutations.
//
//spec:live MDS/CephFS transport
//ceph:cluster key_type=aes connection_mode=crc runtime=host osd=1 osd_store=bluestore mds_fresh=1 mds_sessions=1
//ceph:cluster ip_family=6 osd=1 mds_fresh=1 mds_sessions=1
//scenario:covers CLIENT to MDS/CephFS
func TestCephMDSSessionsIntegration(t *testing.T) {
	sc := &mdsSessionsScenario{}

	if nativeProfile().MDSSessions != "1" {
		t.Skip("set CEPH_MSGR_TEST_MDS_SESSIONS=1 for owned native CephFS session acceptance")
	}
	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if dir == "" || !nativeProfile().freshLegacyMDS() || nativeProfile().MDSCommands == "1" {
		t.Fatal("MDS-only session acceptance requires its owned legacy/no-HASHPSPOOL fixture")
	}

	if err := readMDSFreshJSON(filepath.Join(dir, "mds-sessions-oracle.json"), &sc.oracle); err != nil {
		t.Fatal(err)
	}
	if err := readMDSFreshJSON(filepath.Join(dir, "mds-fresh-oracle.json"), &sc.fresh); err != nil {
		t.Fatal(err)
	}
	if err := readMDSFreshJSON(filepath.Join(dir, "mds-fresh-oracle.json"), &sc.incarnation); err != nil || sc.incarnation.MDS.Incarnation == nil {
		t.Fatal("owned MDS incarnation missing", err)
	}
	sc.identity, sc.foreign = os.Getenv("CEPH_MSGR_MDS_FRESH_IDENTITY"), os.Getenv("CEPH_MSGR_MDS_SESSIONS_FOREIGN_IDENTITY")
	token, tokenErr := hex.DecodeString(sc.oracle.Token)
	if !sc.fresh.matchesSources(t, sc.oracle.Source) || tokenErr != nil || len(token) != 16 || sc.oracle.Token != sc.fresh.Token || sc.oracle.FSID != os.Getenv("CEPH_MSGR_FSID") || sc.oracle.FSID != sc.fresh.FSID || sc.oracle.FSCID != sc.fresh.FSCID || sc.oracle.FSName != sc.fresh.FSName ||
		sc.oracle.MDSGID != sc.fresh.MDS.GID || sc.fresh.MDS.Rank != 0 || sc.fresh.MDS.State != "up:active" || sc.fresh.MDS.Nonce == 0 || sc.identity != sc.fresh.ClientIdentity || sc.oracle.ClientIdentity != sc.identity ||
		sc.foreign != "client.mds-sessions-foreign-"+sc.oracle.Token || sc.oracle.ForeignIdentity != sc.foreign || sc.oracle.ForeignFSName == "" || sc.oracle.ForeignFSName == sc.oracle.FSName {
		t.Fatal("owned MDS sessions and active-daemon oracle identities differ")
	}
	sc.base = sc.oracle.Baseline
	if sc.base.Map.Refuse || len(sc.base.Map.Required) != 0 || sc.base.DeferStale != "true" || sc.base.BlocklistOnEvict != "true" || sc.oracle.StaleWindow.Timeout != 30 || sc.oracle.StaleWindow.Autoclose <= 60 || sc.base.Map.Timeout == sc.oracle.StaleWindow.Timeout {
		t.Fatal("native session baseline or stale window differs", sc.base, sc.oracle.StaleWindow)
	}
	sc.target = mds.Target{FilesystemID: sc.fresh.FSCID, Rank: 0, Address: fmt.Sprintf("v2:%s/%d", sc.fresh.MDS.Endpoint, sc.fresh.MDS.Nonce)}
	sc.freshKey, sc.foreignKey = os.Getenv("CEPH_MSGR_MDS_FRESH_KEY_FILE"), os.Getenv("CEPH_MSGR_MDS_SESSIONS_FOREIGN_KEY_FILE")
	sc.prefix = sc.oracle.Token[:8]

	var receipts []nativeMDSSessionsReceipt

	sc.nativeControl = &mdsSessionsControl{dir: dir, oracle: sc.oracle, fresh: sc.fresh, incarn: *sc.incarnation.MDS.Incarnation, receipts: &receipts}
	started := time.Now()
	caseTimes := map[string]int64{}
	t.Cleanup(func() {
		dials := map[string][2]uint32{}
		for _, r := range sc.dialRecords {
			dials[r.name] = [2]uint32{r.dials.MDS.Load(), r.dials.OSD.Load()}
		}
		data, err := json.Marshal(struct {
			Source       string                     `json:"source_commit"`
			Oracle       nativeMDSSessionsOracle    `json:"oracle"`
			Target       mds.Target                 `json:"target"`
			Declared     string                     `json:"declared_client_features_hex"`
			Sessions     []mdsSessionEvidence       `json:"sessions"`
			Native       []nativeMDSSessionsReceipt `json:"native"`
			Dials        map[string][2]uint32       `json:"mds_osd_dials"`
			CaseMillis   map[string]int64           `json:"case_ms"`
			ElapsedMilli int64                      `json:"elapsed_ms"`
		}{testcluster.ReleaseOf(t, "mds").Commit, sc.oracle, sc.target, hex.EncodeToString(mds.SessionClientFeatures()), sc.sessions, receipts, dials, caseTimes, time.Since(started).Milliseconds()})
		if err == nil && len(data) > 8<<20 {
			err = errors.New("MDS sessions evidence exceeds bound")
		}
		if err == nil {
			err = testcluster.WritePublicEvidence(filepath.Join(dir, "mds-sessions-results.json"), data)
		}
		if err != nil {
			t.Error("preserve MDS sessions public evidence", err)
		}
	})

	// Each case has its own context, so a slow case that passes does not
	// spend the budget of a later one (one shared 8-minute context once
	// expired in reclaim_evicts_the_target_session on the Windows relay after
	// reject_required_withheld_features took 159 s). The longest case there
	// took 159 s; the bounds of single operations inside each case still
	// detect a hang.
	leaf := func(name string, run func(t *testing.T, ctx context.Context)) bool {
		begin := time.Now()
		ok := t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), mdsSessionsCaseBudget)
			defer cancel()
			run(t, ctx)
		})
		caseTimes[name] = time.Since(begin).Milliseconds()
		return ok
	}

	sc.parent = t
	// The explicit target is selectable from a live MDSMap: a watch of the
	// owned FSCID, on a separate client of the same identity, delivers the
	// populated rank 0 of the active daemon that the native fs dump names,
	// and its msgr2 address is exactly the target every session below uses.
	if !leaf("mdsmap_selects_active_rank", sc.mdsMapSelectsActiveRank) {
		return
	}
	if testcluster.ReleaseOf(t, "mds").Version == "17.2.6" {
		leaf("observe_upgrade_session", sc.observeUpgradeSession)
		return
	}
	// Sessions A and B span cases; their clients are set up under a bound of
	// their own (ctx governs only setup, control.Dial and mds.Open).
	setup, stopSetup := context.WithTimeout(context.Background(), mdsSessionsCaseBudget)
	sc.clientA, sc.connA, _ = sc.newClient(t, setup, "A", sc.identity, sc.freshKey)
	sc.clientB, sc.connB, _ = sc.newClient(t, setup, "B", sc.identity, sc.freshKey)
	stopSetup()
	sc.gidA, sc.gidB = sc.clientA.Snapshot().GlobalID, sc.clientB.Snapshot().GlobalID
	if sc.gidA == 0 || sc.gidB == 0 || sc.gidA == sc.gidB {
		t.Fatal("independent session clients did not retain distinct GlobalIDs")
	}

	sc.metaA, sc.metaB = sc.metadata(""), sc.metadata("-b")
	sc.supported = sc.fresh.supportedFeatures(t)
	sc.metric, _ = hex.DecodeString(mdsSessionNativeMetricHex)
	if testcluster.ReleaseOf(t, "mds").Family == "umbrella" {
		// v21.2.2 src/mds/cephfs_features.h adds SUBVOLUME_METRICS
		// to the server's OPEN. The client still declares no metrics.
		sc.metric[2] = 1
	}

	if !leaf("open_native_session", sc.openNativeSession) {
		return
	}

	if !leaf("periodic_renewal", sc.periodicRenewal) {
		return
	}

	if !leaf("stale_and_automatic_resume", sc.staleAndAutomaticResume) {
		return
	}

	if !leaf("confirmed_close", sc.confirmedClose) {
		return
	}

	// Quincy has no refuse_client_session, neither the setting of the MON nor the
	// check of the MDS (src/mon/FSCommands.cc and src/mds/Server.cc of v17.2.8 and
	// v18.2.7).
	sc.refusesSessions = testcluster.ReleaseOf(t, "mon").Number >= 18 && testcluster.ReleaseOf(t, "mds").Number >= 18
	if sc.refusesSessions && !leaf("reject_refused_sessions", sc.rejectRefusedSessions) {
		return
	}

	if !leaf("reject_missing_required_feature", sc.rejectMissingRequiredFeature) {
		return
	}

	// Every bit that all three Go bitsets withhold keeps its explicit
	// refusal. The owned filesystem requires one such bit at a time, and the
	// session-only profile, the CephFS profile and the CHARMAP opt-in each
	// get the native REJECT. Its reason names exactly the required bit: the
	// pinned handle_client_session prints the missing features as the
	// feature_bitset_t hex of one 64-bit block. A refused open leaves no local
	// session, so each profile reuses one connection for all bits.
	if !leaf("reject_required_withheld_features", sc.rejectRequiredWithheldFeatures) {
		return
	}

	// RECLAIM_CLIENT (bit 10) is declared by both profiles. The pinned MDS
	// reads it only for admission (Server::handle_client_session), so the
	// acceptance is an open in each profile while the owned filesystem
	// requires it, with the native session list as the independent observer.
	if !leaf("admit_required_reclaim_client", sc.admitRequiredReclaimClient) {
		return
	}

	// MULTI_RECONNECT is declared only by CephFS: the session-only profile
	// cannot submit reconnect state and must retain its explicit REJECT.
	if !leaf("admit_required_multi_reconnect_only_for_cephfs", sc.admitRequiredMultiReconnectOnlyForCephFS) {
		return
	}

	// DELEG_INO is declared only by CephFS, which decodes the delegated form
	// of created-inode reply extras; the session-only profile submits no
	// request and keeps its explicit REJECT. This requirement is also what the
	// deprecated min_compat_client maps Octopus and later releases to.
	if !leaf("admit_required_deleg_ino_only_for_cephfs", sc.admitRequiredDelegInoOnlyForCephFS) {
		return
	}

	// CHARMAP is declared only by the CephFS opt-in (EnableCephFSCharmap). A
	// filesystem that requires it refuses the default CephFS profile with the
	// native reason and admits the opt-in, whose MDS session record keeps the
	// bit; admission itself creates no entry.
	if sc.supportsFeature(ceph.CephFSFeatureCharmap) && !leaf("admit_required_charmap_only_with_the_opt_in", sc.admitRequiredCharmapOnlyWithTheOptIn) {
		return
	}

	if !leaf("reject_foreign_filesystem_caps", sc.rejectForeignFilesystemCaps) {
		return
	}

	if !leaf("native_eviction_is_lost", sc.nativeEvictionIsLost) {
		return
	}

	// A session that goes silent (its connection held without traffic) past
	// session_autoclose is evicted by the MDS itself, which blocklists its
	// address. When traffic resumes the client must report the session Lost,
	// never resurrect it.
	if !leaf("autoclose_eviction_is_lost", sc.autocloseEvictionIsLost) {
		return
	}

	if !leaf("reclaim_evicts_the_target_session", sc.reclaimEvictsTheTargetSession) {
		return
	}

	t.Run("mds_only_dials", sc.mdsOnlyDials)
}

type mdsSessionDialRecord struct {
	name  string
	dials *mdsCommandDials
}

type mdsSessionsScenario struct {
	oracle      nativeMDSSessionsOracle
	fresh       nativeMDSFresh
	incarnation struct {
		MDS struct {
			Incarnation *int32 `json:"incarnation"`
		} `json:"mds"`
	}
	identity string
	foreign  string
	base     struct {
		Map                nativeMDSSessionsMap     `json:"map"`
		DeferStale         string                   `json:"daemon_mds_defer_session_stale"`
		BlocklistOnEvict   string                   `json:"daemon_mds_session_blocklist_on_evict"`
		BlocklistOnTimeout string                   `json:"daemon_mds_session_blocklist_on_timeout"`
		Blocklist          []nativeMDSSessionsBlock `json:"blocklist"`
	}
	target          mds.Target
	freshKey        string
	foreignKey      string
	prefix          string
	sessions        []mdsSessionEvidence
	dialRecords     []mdsSessionDialRecord
	nativeControl   *mdsSessionsControl
	parent          *testing.T
	clientA         *control.Client
	connA           *mds.Connection
	clientB         *control.Client
	connB           *mds.Connection
	gidA            uint64
	gidB            uint64
	sA              *mds.Session
	sB              *mds.Session
	metaA           map[string]string
	metaB           map[string]string
	supported       []byte
	metric          []byte
	refusesSessions bool
}

func (sc *mdsSessionsScenario) metadata(suffix string) map[string]string {
	return map[string]string{"entity_id": strings.TrimPrefix(sc.identity, "client."), "hostname": "ceph-msgr-go-" + sc.prefix + suffix, "root": "/"}
}

func (sc *mdsSessionsScenario) newClient(t *testing.T, ctx context.Context, name, id, key string, configure ...func(*control.Options)) (*control.Client, *mds.Connection, *mdsCommandDials) {
	t.Helper()
	client, dials := mdsCommandClient(t, ctx, id, key, sc.fresh.MDS.Endpoint, true, configure...)
	sc.dialRecords = append(sc.dialRecords, mdsSessionDialRecord{name, dials})
	conn, err := mds.Open(ctx, client, sc.target)
	if err != nil {
		t.Fatal("open explicit MDS target", name, err)
	}
	return client, conn, dials
}

// Close any session a failed test leaves open before its client closes,
// so an abandoned session is not later evicted and blocklisted. Sessions
// spanning leaves register on the parent test, others on their leaf.
func (sc *mdsSessionsScenario) closeLater(t *testing.T, s *mds.Session) {
	t.Cleanup(func() {
		closing, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		_ = s.Close(closing)
	})
}

func (sc *mdsSessionsScenario) reject(t *testing.T, ctx context.Context, name, id string, conn *mds.Connection, gid uint64, meta map[string]string) *mds.SessionRejectedError {
	t.Helper()
	s, err := conn.OpenSession(ctx, mds.SessionOptions{Metadata: meta, RenewInterval: 2 * time.Second})
	e := mdsSessionEvidence{Name: name, Identity: id, GlobalID: gid, Metadata: meta}
	var rejected *mds.SessionRejectedError
	if err != nil {
		e.Err = err.Error()
	}
	if errors.As(err, &rejected) {
		e.State, e.RejectReason, e.RejectFlags, e.RejectBlocklisted, e.RejectMetadata = mds.SessionRejected, rejected.Reason, rejected.Flags, rejected.Blocklisted, rejected.Metadata
	}
	sc.sessions = append(sc.sessions, e)
	if s != nil {
		sc.closeLater(t, s)
	}
	if s != nil || rejected == nil || rejected.Blocklisted || rejected.Flags != 0 || rejected.Metadata["error_string"] != rejected.Reason || errors.Is(err, mds.ErrSessionActive) {
		t.Fatal("explicit native REJECT was not returned unchanged", name, err)
	}
	native, err := sc.nativeControl.request(ctx, "observe", gid)
	if err != nil {
		t.Fatal(err)
	}
	if native.session(gid) != nil {
		t.Fatal("rejected session is present in the native session map", name)
	}
	return rejected
}

func (sc *mdsSessionsScenario) mdsMapSelectsActiveRank(t *testing.T, ctx context.Context) {
	watcher, _ := mdsCommandClient(t, ctx, sc.identity, sc.freshKey, sc.fresh.MDS.Endpoint, false, func(o *control.Options) { o.EnableMDSMaps = true })
	defer cleanuptest.Close(watcher)
	stream, err := mds.WatchMaps(ctx, watcher, sc.fresh.FSCID, mds.MapOptions{})
	if err != nil {
		t.Fatal("watch the owned filesystem's MDSMap", err)
	}
	defer cleanuptest.Close(stream)
	next, stop := context.WithTimeout(ctx, 30*time.Second)
	defer stop()
	u, err := stream.Next(next)
	if err != nil {
		t.Fatal("no live MDSMap delivered", err)
	}
	m := u.Map
	// The MON's MMDSMap to a client leaves the wire map_fs_name empty
	// (the native vectors carry ""); the filesystem name is the map's own.
	if u.FSID.String() != sc.fresh.FSID || u.FilesystemID != sc.fresh.FSCID || m.Name != sc.fresh.FSName || m.Epoch != u.Epoch || u.Epoch < sc.base.Map.Epoch ||
		int64(m.SessionTimeout) != sc.base.Map.Timeout || int64(m.SessionAutoclose) != sc.base.Map.Autoclose || slices.ContainsFunc(m.RequiredClientFeatures, func(b byte) bool { return b != 0 }) {
		t.Fatalf("live MDSMap identity or session metadata differs from the native filesystem: fsid=%s/%s fscid=%d/%d name=%q/%q wire-name=%q epoch=%d/%d baseline=%d timeout=%d/%d autoclose=%d/%d required=%x",
			u.FSID, sc.fresh.FSID, u.FilesystemID, sc.fresh.FSCID, m.Name, sc.fresh.FSName, u.MapFSName, u.Epoch, m.Epoch, sc.base.Map.Epoch, m.SessionTimeout, sc.base.Map.Timeout, m.SessionAutoclose, sc.base.Map.Autoclose, m.RequiredClientFeatures)
	}
	if !slices.Contains(m.In, 0) || !slices.Contains(m.Up, cephmds.RankGID{Rank: 0, GID: sc.fresh.MDS.GID}) {
		t.Fatal("live MDSMap does not map rank 0 to the native active GID", m.In, m.Up)
	}
	i := slices.IndexFunc(m.Daemons, func(d cephmds.Daemon) bool { return d.GID == sc.fresh.MDS.GID })
	if i < 0 {
		t.Fatal("live MDSMap lacks the native active daemon", sc.fresh.MDS.GID)
	}
	d := m.Daemons[i]
	if d.Name != sc.fresh.MDS.Name || d.Rank != 0 || d.State != cephmds.StateActive || d.Incarnation != *sc.incarnation.MDS.Incarnation {
		t.Fatalf("live MDSMap daemon differs from the native active rank: %+v", d)
	}
	endpoint, err := netip.ParseAddrPort(sc.fresh.MDS.Endpoint)
	if err != nil {
		t.Fatal(err)
	}
	var v2 []ceph.Address
	for _, a := range d.Addresses {
		if a.Type == 2 {
			v2 = append(v2, a)
		}
	}
	if len(v2) != 1 || v2[0].Endpoint != endpoint || v2[0].Nonce != sc.fresh.MDS.Nonce {
		t.Fatalf("live MDSMap msgr2 address differs from the native daemon: %+v", d.Addresses)
	}
	selected := mds.Target{FilesystemID: u.FilesystemID, Rank: d.Rank, Address: fmt.Sprintf("v2:%s/%d", v2[0].Endpoint, v2[0].Nonce)}
	if selected != sc.target {
		t.Fatalf("target selected from the live MDSMap differs: %+v, want %+v", selected, sc.target)
	}
	t.Logf("live MDSMap epoch %d (wire name %q) selects FSCID %d rank 0: GID %d (%s), incarnation %d, %s", u.Epoch, u.MapFSName, u.FilesystemID, d.GID, d.Name, d.Incarnation, selected.Address)
}

func (sc *mdsSessionsScenario) observeUpgradeSession(t *testing.T, ctx context.Context) {
	client, conn, dials := sc.newClient(t, ctx, "A", sc.identity, sc.freshKey)
	sc.connA, sc.gidA, sc.metaA = conn, client.Snapshot().GlobalID, sc.metadata("")
	sc.supported = sc.fresh.supportedFeatures(t)
	sc.metric, _ = hex.DecodeString(mdsSessionNativeMetricHex)
	observe := func() *nativeMDSSession {
		native, err := sc.nativeControl.request(ctx, "observe", sc.gidA)
		if err != nil {
			t.Fatal("observe upgrade session", err)
		}
		return native.session(sc.gidA)
	}
	if sc.gidA == 0 || observe() != nil {
		t.Fatal("expected a fresh GlobalID before OPEN")
	}
	sc.openSession(t, ctx)
	// The 17.2.6 session dump prints the empty metric bitset as "0x".
	if err := checkOpenSessionFields(observe(), sc.metaA, "0x"); err != nil {
		t.Fatal(err)
	}
	if err := sc.sA.Close(ctx); err != nil || sc.sA.Status().State != mds.SessionClosed || !errors.Is(sc.sA.Err(), mds.ErrSessionClosed) {
		t.Fatal("MDS did not confirm CLOSE", err, sc.sA.Err())
	}
	sc.sessions = append(sc.sessions, describeMDSSession("A-closed", sc.identity, sc.sA))
	if observe() != nil || dials.MDS.Load() != 1 || dials.OSD.Load() != 0 {
		t.Fatal("session remained after CLOSE or dial counts differed")
	}
}

func (sc *mdsSessionsScenario) openSession(t *testing.T, ctx context.Context) {
	var err error
	sc.sA, err = sc.connA.OpenSession(ctx, mds.SessionOptions{Metadata: sc.metaA, RenewInterval: 2 * time.Second})
	if err != nil {
		t.Fatal("open CephFS session", err)
	}
	sc.closeLater(sc.parent, sc.sA)
	status := sc.sA.Status()
	e := describeMDSSession("A", sc.identity, sc.sA)
	e.Metadata = sc.metaA
	sc.sessions = append(sc.sessions, e)
	// The identity's MDS cap "allow r fsname=<fs>" is one grant: any UID,
	// no GIDs, no path, this filesystem name, read without write.
	// MClientSession v5 carries no grant list.
	if status.State != mds.SessionOpen || status.Generation != 1 || status.ConnectionGeneration != 1 || status.GlobalID != sc.gidA || status.Target != sc.target || status.Err != nil || status.ReadOnly || status.PushSequence != 0 ||
		status.Open.Sequence != 0 || status.Open.Flags != 0 || len(status.Open.Metadata) != 0 ||
		!isFilesystemGrant(testcluster.ReleaseOf(t, "mds").Version, status.Open.CapAuths, sc.fresh.FSName, false) {
		t.Fatalf("Go session OPEN state differs from the read-only fsname grant: %+v", e)
	}
	if !bytes.Equal(status.Open.SupportedFeatures, sc.supported) || !bytes.Equal(status.Open.MetricFlags, sc.metric) {
		t.Fatalf("live OPEN feature images differ from the pinned server features: supported=%x metric=%x", status.Open.SupportedFeatures, status.Open.MetricFlags)
	}
}

func (sc *mdsSessionsScenario) openNativeSession(t *testing.T, ctx context.Context) {
	sc.openSession(t, ctx)
	native, err := sc.nativeControl.request(ctx, "observe", sc.gidA)
	if err != nil {
		t.Fatal("native observation", err)
	}
	if err := checkNativeOpenSession(native.session(sc.gidA), sc.identity, sc.metaA); err != nil {
		t.Fatal(err)
	}
}

func (sc *mdsSessionsScenario) periodicRenewal(t *testing.T, ctx context.Context) {
	first, err := waitMDSSession(ctx, sc.sA, 5*time.Second, func(s mds.SessionStatus) bool { return s.LastRenewal.Sequence >= 1 })
	if err != nil {
		t.Fatal("immediate renewal after OPEN was not acknowledged", err)
	}
	previous := first.LastRenewal
	samples := []mds.SessionRenewal{previous}
	last, err := waitMDSSession(ctx, sc.sA, 10*time.Second, func(s mds.SessionStatus) bool {
		r := s.LastRenewal
		if r.Sequence != previous.Sequence {
			samples = append(samples, r)
			previous = r
		}
		return r.Sequence >= first.LastRenewal.Sequence+3
	})
	if err != nil || last.State != mds.SessionOpen {
		t.Fatal("periodic renewals did not advance", err, samples)
	}
	for i, r := range samples {
		if r.Requested.IsZero() || r.Confirmed.Before(r.Requested) || i > 0 && (r.Sequence <= samples[i-1].Sequence || r.Confirmed.Before(samples[i-1].Confirmed) || r.Requested.Sub(samples[i-1].Requested) < time.Second) {
			t.Fatal("renewal sequence or local timing is not monotonic", samples)
		}
	}
	if last.RenewSequence < last.LastRenewal.Sequence || last.RenewSequence-last.LastRenewal.Sequence > 1 {
		t.Fatal("renewals are outstanding beyond one period", last.RenewSequence, last.LastRenewal)
	}
	e := describeMDSSession("A-renewal", sc.identity, sc.sA)
	sc.sessions = append(sc.sessions, e)
	native, err := sc.nativeControl.request(ctx, "observe", sc.gidA)
	if err != nil {
		t.Fatal(err)
	}
	if err := checkNativeOpenSession(native.session(sc.gidA), sc.identity, sc.metaA); err != nil {
		t.Fatal(err)
	}
}

func (sc *mdsSessionsScenario) staleAndAutomaticResume(t *testing.T, ctx context.Context) {
	on, err := sc.nativeControl.request(ctx, "stale-on")
	if err != nil {
		t.Fatal("apply owned stale window", err)
	}
	if on.Map.Timeout != sc.oracle.StaleWindow.Timeout || on.Map.Autoclose != sc.oracle.StaleWindow.Autoclose || on.DeferStale != "false" || on.Mutation == nil || on.Mutation.State != "applied" {
		t.Fatal("native stale window was not applied", on.Map, on.DeferStale)
	}
	sc.sB, err = sc.connB.OpenSession(ctx, mds.SessionOptions{Metadata: sc.metaB, RenewInterval: time.Hour})
	if err != nil {
		t.Fatal("open second CephFS session", err)
	}
	sc.closeLater(sc.parent, sc.sB)
	opened, err := waitMDSSession(ctx, sc.sB, 5*time.Second, func(s mds.SessionStatus) bool { return s.LastRenewal.Sequence == 1 })
	if err != nil || opened.State != mds.SessionOpen || opened.Generation != 1 || opened.GlobalID != sc.gidB {
		t.Fatal("second session did not open with its immediate renewal", err, opened.State)
	}
	staleCtx, stop := context.WithTimeout(ctx, 80*time.Second)
	defer stop()
	type next struct {
		event mds.SessionEvent
		err   error
	}
	events := make(chan next, 1)
	go func() {
		e, err := sc.sB.Next(staleCtx)
		events <- next{e, err}
	}()
	var anomalies []string
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	var got next
wait:
	for {
		select {
		case got = <-events:
			break wait
		case <-tick.C:
			if s := sc.sA.Status(); s.State != mds.SessionOpen {
				anomalies = append(anomalies, fmt.Sprintf("%s state=%d", time.Now().UTC().Format(time.RFC3339Nano), s.State))
			}
		}
	}
	e := describeMDSSession("B-stale", sc.identity, sc.sB)
	e.Metadata, e.ObservedNonOpenDuringStale = sc.metaB, anomalies
	if got.err != nil || got.event.Op != cephmds.SessionStale || got.event.Received.Before(opened.LastRenewal.Confirmed) {
		sc.sessions = append(sc.sessions, e)
		t.Fatal("no STALE event within the bounded window", got.err, got.event.Op)
	}
	e.StaleAfterConfirmedMillis = got.event.Received.Sub(opened.LastRenewal.Confirmed).Milliseconds()
	resumed, err := waitMDSSession(ctx, sc.sB, 10*time.Second, func(s mds.SessionStatus) bool {
		return s.State == mds.SessionOpen && s.LastRenewal.Sequence == s.RenewSequence && s.LastRenewal.Sequence >= 2 && !s.LastRenewal.Requested.Before(got.event.Received)
	})
	e.ResumedAfterStaleMillis = time.Since(got.event.Received).Milliseconds()
	if err != nil {
		sc.sessions = append(sc.sessions, e)
		t.Fatal("automatic renewal did not resume the stale session", err, resumed.State)
	}
	e.State, e.RenewSequence, e.LastRenewal = resumed.State, resumed.RenewSequence, resumed.LastRenewal
	probe, stopProbe := context.WithTimeout(ctx, 200*time.Millisecond)
	extra, probeErr := sc.sA.Next(probe)
	stopProbe()
	if !errors.Is(probeErr, context.DeadlineExceeded) {
		e.EventsAfterStaleWindowSample = fmt.Sprintf("op=%d err=%v", extra.Op, probeErr)
	}
	sc.sessions = append(sc.sessions, e)
	if e.StaleAfterConfirmedMillis < 25_000 || len(anomalies) != 0 || e.EventsAfterStaleWindowSample != "" || sc.sA.Status().State != mds.SessionOpen {
		t.Fatal("stale timing or the renewing session's state differs", e.StaleAfterConfirmedMillis, anomalies, e.EventsAfterStaleWindowSample)
	}
	native, err := sc.nativeControl.request(ctx, "observe", sc.gidA, sc.gidB)
	if err != nil {
		t.Fatal(err)
	}
	if err := checkNativeOpenSession(native.session(sc.gidA), sc.identity, sc.metaA); err != nil {
		t.Fatal(err)
	}
	if err := checkNativeOpenSession(native.session(sc.gidB), sc.identity, sc.metaB); err != nil {
		t.Fatal("resumed session is not natively open", err)
	}
	off, err := sc.nativeControl.request(ctx, "stale-off")
	if err != nil {
		t.Fatal("restore owned stale window", err)
	}
	if off.Map.Timeout != sc.base.Map.Timeout || off.Map.Autoclose != sc.base.Map.Autoclose || off.DeferStale != sc.base.DeferStale || off.Mutation == nil || off.Mutation.State != "restored" {
		t.Fatal("native stale window was not restored", off.Map, off.DeferStale)
	}
}

func (sc *mdsSessionsScenario) confirmedClose(t *testing.T, ctx context.Context) {
	for _, c := range []struct {
		name string
		s    *mds.Session
	}{{"A-closed", sc.sA}, {"B-closed", sc.sB}} {
		closing, stop := context.WithTimeout(ctx, 15*time.Second)
		err := c.s.Close(closing)
		stop()
		e := describeMDSSession(c.name, sc.identity, c.s)
		if err != nil {
			e.CloseError = err.Error()
		}
		sc.sessions = append(sc.sessions, e)
		select {
		case <-c.s.Done():
		default:
			t.Fatal("closed session Done remained open", c.name)
		}
		if err != nil || c.s.Status().State != mds.SessionClosed || !errors.Is(c.s.Err(), mds.ErrSessionClosed) {
			t.Fatal("Close was not confirmed by the MDS", c.name, err, c.s.Err())
		}
	}
	native, err := sc.nativeControl.request(ctx, "observe", sc.gidA, sc.gidB)
	if err != nil {
		t.Fatal(err)
	}
	if native.session(sc.gidA) != nil || native.session(sc.gidB) != nil {
		t.Fatal("closed sessions remain in the native session map")
	}
}

func (sc *mdsSessionsScenario) rejectRefusedSessions(t *testing.T, ctx context.Context) {
	on, err := sc.nativeControl.request(ctx, "refuse-on")
	if err != nil || !on.Map.Refuse || on.Mutation == nil || on.Mutation.State != "applied" {
		t.Fatal("refuse_client_session was not applied", err)
	}
	client, conn, _ := sc.newClient(t, ctx, "C", sc.identity, sc.freshKey)
	gid := client.Snapshot().GlobalID
	rejected := sc.reject(t, ctx, "C-refused", sc.identity, conn, gid, sc.metadata("-c"))
	if !strings.Contains(rejected.Reason, "new sessions are not permitted") {
		t.Fatalf("refused-session REJECT reason differs: %q", rejected.Reason)
	}
	off, err := sc.nativeControl.request(ctx, "refuse-off")
	if err != nil || off.Map.Refuse != sc.base.Map.Refuse || off.Mutation == nil || off.Mutation.State != "restored" {
		t.Fatal("refuse_client_session was not restored", err)
	}
	// The REJECT left no local session: the same handle may open again.
	s, err := conn.OpenSession(ctx, mds.SessionOptions{Metadata: sc.metadata("-c"), RenewInterval: 2 * time.Second})
	if err != nil {
		t.Fatal("open after restored refusal", err)
	}
	sc.closeLater(t, s)
	closing, stop := context.WithTimeout(ctx, 15*time.Second)
	closeErr := s.Close(closing)
	stop()
	e := describeMDSSession("C-reopened", sc.identity, s)
	sc.sessions = append(sc.sessions, e)
	if s.Status().Generation != 2 || closeErr != nil || !errors.Is(s.Err(), mds.ErrSessionClosed) {
		t.Fatal("reopened session did not close confirmed", closeErr, e)
	}
	native, err := sc.nativeControl.request(ctx, "observe", gid)
	if err != nil || native.session(gid) != nil {
		t.Fatal("reopened session remained after close", err)
	}
}

func (sc *mdsSessionsScenario) rejectMissingRequiredFeature(t *testing.T, ctx context.Context) {
	on, err := sc.nativeControl.request(ctx, "require-on")
	if err != nil || on.Map.Required["feature_9"] != "reply_encoding" || len(on.Map.Required) != 1 || on.Mutation == nil || on.Mutation.State != "applied" {
		t.Fatal("reply_encoding requirement was not applied", err)
	}
	client, conn, _ := sc.newClient(t, ctx, "D", sc.identity, sc.freshKey)
	rejected := sc.reject(t, ctx, "D-required", sc.identity, conn, client.Snapshot().GlobalID, sc.metadata("-d"))
	if !strings.Contains(rejected.Reason, "missing required features") {
		t.Fatalf("required-feature REJECT reason differs: %q", rejected.Reason)
	}
	off, err := sc.nativeControl.request(ctx, "require-off")
	if err != nil || !maps.Equal(off.Map.Required, sc.base.Map.Required) || off.Mutation == nil || off.Mutation.State != "restored" {
		t.Fatal("required client features were not restored", err)
	}
}

func (sc *mdsSessionsScenario) rejectRequiredWithheldFeatures(t *testing.T, ctx context.Context) {
	type feature struct {
		action, feature string
		bit             uint
	}
	withheld := []feature{
		{"require-lazy", "lazy_caps_wanted", 11}, {"require-metric", "metric_collect", 14}, {"require-notify", "notify_session_state", 16},
		{"require-getvxattr", "op_getvxattr", 17}, {"require-authcaps", "client_mds_auth_caps", 21}, {"require-blockdiff", "blockdiff", 23},
	}
	profiles := []struct {
		name      string
		configure func(*control.Options)
		client    *control.Client
		conn      *mds.Connection
	}{
		{name: "Q-session-profile", configure: func(*control.Options) {}},
		{name: "R-cephfs-profile", configure: func(o *control.Options) { o.EnableCephFS = true }},
		{name: "S-charmap-opt-in", configure: func(o *control.Options) { o.EnableCephFS, o.EnableCephFSCharmap = true, true }},
	}
	// A MON cannot require a feature that its release does not know: Reef
	// lacks BLOCKDIFF, and Quincy also CLIENT_MDS_AUTH_CAPS. Dial refuses the
	// CHARMAP opt-in on both.
	withheld = slices.DeleteFunc(withheld, func(f feature) bool { return !sc.supportsFeature(f.bit) })
	if !sc.supportsFeature(ceph.CephFSFeatureCharmap) {
		profiles = profiles[:2]
	}
	for i := range profiles {
		p := &profiles[i]
		p.client, p.conn, _ = sc.newClient(t, ctx, p.name[:1], sc.identity, sc.freshKey, p.configure)
	}
	for _, w := range withheld {
		key := fmt.Sprintf("feature_%d", w.bit)
		on, err := sc.nativeControl.request(ctx, w.action+"-on")
		if err != nil || on.Map.Required[key] != w.feature || len(on.Map.Required) != 1 || on.Mutation == nil || on.Mutation.State != "applied" {
			t.Fatal("withheld-feature requirement was not applied", w.feature, err)
		}
		want := fmt.Sprintf("missing required features '0x%016x'", uint64(1)<<w.bit)
		for i, p := range profiles {
			if mds.FeatureBitsetHas(mds.ClientFeatures(p.client), w.bit) {
				t.Fatal("a Go profile declares a withheld bit", p.name, w.feature)
			}
			rejected := sc.reject(t, ctx, p.name+"-"+w.feature, sc.identity, p.conn, p.client.Snapshot().GlobalID, sc.metadata(fmt.Sprintf("-%c-%d", 'q'+i, w.bit)))
			if rejected.Reason != want {
				t.Fatalf("%s refusal for required %s differs: %q, want %q", p.name, w.feature, rejected.Reason, want)
			}
		}
		off, err := sc.nativeControl.request(ctx, w.action+"-off")
		if err != nil || !maps.Equal(off.Map.Required, sc.base.Map.Required) || off.Mutation == nil || off.Mutation.State != "restored" {
			t.Fatal("withheld-feature requirement was not restored", w.feature, err)
		}
	}
}

func (sc *mdsSessionsScenario) admitRequiredReclaimClient(t *testing.T, ctx context.Context) {
	on, err := sc.nativeControl.request(ctx, "require-reclaim-on")
	if err != nil || on.Map.Required["feature_10"] != "reclaim_client" || len(on.Map.Required) != 1 || on.Mutation == nil || on.Mutation.State != "applied" {
		t.Fatal("reclaim_client requirement was not applied", err)
	}
	sessionClient, sessionConn, _ := sc.newClient(t, ctx, "I", sc.identity, sc.freshKey)
	cephfsClient, cephfsConn, _ := sc.newClient(t, ctx, "J", sc.identity, sc.freshKey, func(o *control.Options) { o.EnableCephFS = true })
	if !mds.FeatureBitsetHas(mds.ClientFeatures(sessionClient), ceph.CephFSFeatureReclaimClient) || !mds.FeatureBitsetHas(mds.ClientFeatures(cephfsClient), ceph.CephFSFeatureReclaimClient) {
		t.Fatal("a profile does not declare RECLAIM_CLIENT")
	}
	sessionGID, cephfsGID := sessionClient.Snapshot().GlobalID, cephfsClient.Snapshot().GlobalID
	sessionMeta, cephfsMeta := sc.metadata("-i"), sc.metadata("-j")
	admitted := map[string]*mds.Session{}
	for _, c := range []struct {
		name string
		conn *mds.Connection
		meta map[string]string
	}{{"I-session-profile", sessionConn, sessionMeta}, {"J-cephfs-profile", cephfsConn, cephfsMeta}} {
		s, err := c.conn.OpenSession(ctx, mds.SessionOptions{Metadata: c.meta, RenewInterval: 2 * time.Second})
		if err != nil {
			e := mdsSessionEvidence{Name: c.name, Identity: sc.identity, Metadata: c.meta, Err: err.Error()}
			sc.sessions = append(sc.sessions, e)
			t.Fatal("open with reclaim_client required", c.name, err)
		}
		sc.closeLater(t, s)
		open, err := s.WaitOpen(ctx)
		if err != nil || !mds.FeatureBitsetHas(open.SupportedFeatures, ceph.CephFSFeatureReclaimClient) {
			t.Fatal("MDS OPEN does not advertise RECLAIM_CLIENT", c.name, err)
		}
		admitted[c.name] = s
	}
	native, err := sc.nativeControl.request(ctx, "observe", sessionGID, cephfsGID)
	if err != nil {
		t.Fatal(err)
	}
	if err := checkNativeOpenSession(native.session(sessionGID), sc.identity, sessionMeta); err != nil {
		t.Fatal(err)
	}
	if err := checkNativeCephFSSession(native.session(cephfsGID), sc.identity, cephfsMeta); err != nil {
		t.Fatal(err)
	}
	for name, s := range admitted {
		closing, stop := context.WithTimeout(ctx, 15*time.Second)
		err := s.Close(closing)
		stop()
		e := describeMDSSession(name, sc.identity, s)
		sc.sessions = append(sc.sessions, e)
		if err != nil || !errors.Is(s.Err(), mds.ErrSessionClosed) {
			t.Fatal("session admitted under reclaim_client did not close confirmed", name, err)
		}
	}
	closed, err := sc.nativeControl.request(ctx, "observe", sessionGID, cephfsGID)
	if err != nil || closed.session(sessionGID) != nil || closed.session(cephfsGID) != nil {
		t.Fatal("admitted sessions remained after close", err)
	}
	off, err := sc.nativeControl.request(ctx, "require-reclaim-off")
	if err != nil || !maps.Equal(off.Map.Required, sc.base.Map.Required) || off.Mutation == nil || off.Mutation.State != "restored" {
		t.Fatal("reclaim_client requirement was not restored", err)
	}
}

func (sc *mdsSessionsScenario) admitRequiredMultiReconnectOnlyForCephFS(t *testing.T, ctx context.Context) {
	on, err := sc.nativeControl.request(ctx, "require-multi-on")
	if err != nil || on.Map.Required["feature_12"] != "multi_reconnect" || len(on.Map.Required) != 1 || on.Mutation == nil || on.Mutation.State != "applied" {
		t.Fatal("multi_reconnect requirement was not applied", err)
	}
	plain, plainConn, _ := sc.newClient(t, ctx, "K", sc.identity, sc.freshKey)
	if mds.FeatureBitsetHas(mds.ClientFeatures(plain), ceph.CephFSFeatureMultiReconnect) {
		t.Fatal("session-only profile declares MULTI_RECONNECT")
	}
	rejected := sc.reject(t, ctx, "K-multi-required", sc.identity, plainConn, plain.Snapshot().GlobalID, sc.metadata("-k"))
	if !strings.Contains(rejected.Reason, "missing required features") {
		t.Fatal("session-only MULTI_RECONNECT refusal lost the native reason", rejected.Reason)
	}
	c, conn, _ := sc.newClient(t, ctx, "L", sc.identity, sc.freshKey, func(o *control.Options) { o.EnableCephFS = true })
	if !mds.FeatureBitsetHas(mds.ClientFeatures(c), ceph.CephFSFeatureMultiReconnect) {
		t.Fatal("CephFS profile does not declare MULTI_RECONNECT")
	}
	meta, gid := sc.metadata("-l"), c.Snapshot().GlobalID
	s, err := conn.OpenSession(ctx, mds.SessionOptions{Metadata: meta, RenewInterval: 2 * time.Second})
	if err != nil {
		t.Fatal("open CephFS with multi_reconnect required", err)
	}
	sc.closeLater(t, s)
	open, err := s.WaitOpen(ctx)
	if err != nil || !mds.FeatureBitsetHas(open.SupportedFeatures, ceph.CephFSFeatureMultiReconnect) {
		t.Fatal("MDS OPEN does not advertise MULTI_RECONNECT", err)
	}
	native, err := sc.nativeControl.request(ctx, "observe", gid)
	if err != nil {
		t.Fatal(err)
	}
	if err := checkNativeCephFSSession(native.session(gid), sc.identity, meta); err != nil {
		t.Fatal(err)
	}
	closing, stop := context.WithTimeout(ctx, 15*time.Second)
	err = s.Close(closing)
	stop()
	sc.sessions = append(sc.sessions, describeMDSSession("L-multi-required", sc.identity, s))
	if err != nil || !errors.Is(s.Err(), mds.ErrSessionClosed) {
		t.Fatal("admitted MULTI_RECONNECT session close was not confirmed", err)
	}
	closed, err := sc.nativeControl.request(ctx, "observe", gid)
	if err != nil || closed.session(gid) != nil {
		t.Fatal("admitted MULTI_RECONNECT session remained after close", err)
	}
	off, err := sc.nativeControl.request(ctx, "require-multi-off")
	if err != nil || !maps.Equal(off.Map.Required, sc.base.Map.Required) || off.Mutation == nil || off.Mutation.State != "restored" {
		t.Fatal("multi_reconnect requirement was not restored", err)
	}
}

func (sc *mdsSessionsScenario) admitRequiredDelegInoOnlyForCephFS(t *testing.T, ctx context.Context) {
	on, err := sc.nativeControl.request(ctx, "require-deleg-on")
	if err != nil || on.Map.Required["feature_13"] != "deleg_ino" || len(on.Map.Required) != 1 || on.Mutation == nil || on.Mutation.State != "applied" {
		t.Fatal("deleg_ino requirement was not applied", err)
	}
	plain, plainConn, _ := sc.newClient(t, ctx, "M", sc.identity, sc.freshKey)
	if mds.FeatureBitsetHas(mds.ClientFeatures(plain), ceph.CephFSFeatureDelegIno) {
		t.Fatal("session-only profile declares DELEG_INO")
	}
	rejected := sc.reject(t, ctx, "M-deleg-required", sc.identity, plainConn, plain.Snapshot().GlobalID, sc.metadata("-m"))
	if !strings.Contains(rejected.Reason, "missing required features") {
		t.Fatal("session-only DELEG_INO refusal lost the native reason", rejected.Reason)
	}
	c, conn, _ := sc.newClient(t, ctx, "N", sc.identity, sc.freshKey, func(o *control.Options) { o.EnableCephFS = true })
	if !mds.FeatureBitsetHas(mds.ClientFeatures(c), ceph.CephFSFeatureDelegIno) {
		t.Fatal("CephFS profile does not declare DELEG_INO")
	}
	meta, gid := sc.metadata("-n"), c.Snapshot().GlobalID
	s, err := conn.OpenSession(ctx, mds.SessionOptions{Metadata: meta, RenewInterval: 2 * time.Second})
	if err != nil {
		t.Fatal("open CephFS with deleg_ino required", err)
	}
	sc.closeLater(t, s)
	open, err := s.WaitOpen(ctx)
	if err != nil || !mds.FeatureBitsetHas(open.SupportedFeatures, ceph.CephFSFeatureDelegIno) {
		t.Fatal("MDS OPEN does not advertise DELEG_INO", err)
	}
	native, err := sc.nativeControl.request(ctx, "observe", gid)
	if err != nil {
		t.Fatal(err)
	}
	if err := checkNativeCephFSSession(native.session(gid), sc.identity, meta); err != nil {
		t.Fatal(err)
	}
	// Admission alone delegates nothing: ranges are granted with create
	// replies, and this session submits none.
	if n := native.session(gid); len(n.DelegatedInos) != 0 {
		t.Fatal("admitted session already holds delegated inodes", n.DelegatedInos)
	}
	closing, stop := context.WithTimeout(ctx, 15*time.Second)
	err = s.Close(closing)
	stop()
	sc.sessions = append(sc.sessions, describeMDSSession("N-deleg-required", sc.identity, s))
	if err != nil || !errors.Is(s.Err(), mds.ErrSessionClosed) {
		t.Fatal("admitted DELEG_INO session close was not confirmed", err)
	}
	closed, err := sc.nativeControl.request(ctx, "observe", gid)
	if err != nil || closed.session(gid) != nil {
		t.Fatal("admitted DELEG_INO session remained after close", err)
	}
	off, err := sc.nativeControl.request(ctx, "require-deleg-off")
	if err != nil || !maps.Equal(off.Map.Required, sc.base.Map.Required) || off.Mutation == nil || off.Mutation.State != "restored" {
		t.Fatal("deleg_ino requirement was not restored", err)
	}
}

func (sc *mdsSessionsScenario) admitRequiredCharmapOnlyWithTheOptIn(t *testing.T, ctx context.Context) {
	on, err := sc.nativeControl.request(ctx, "require-charmap-on")
	if err != nil || on.Map.Required["feature_22"] != "charmap" || len(on.Map.Required) != 1 || on.Mutation == nil || on.Mutation.State != "applied" {
		t.Fatal("charmap requirement was not applied", err)
	}
	plain, plainConn, _ := sc.newClient(t, ctx, "O", sc.identity, sc.freshKey, func(o *control.Options) { o.EnableCephFS = true })
	if mds.FeatureBitsetHas(mds.ClientFeatures(plain), ceph.CephFSFeatureCharmap) {
		t.Fatal("the default CephFS profile declares CHARMAP")
	}
	rejected := sc.reject(t, ctx, "O-charmap-required", sc.identity, plainConn, plain.Snapshot().GlobalID, sc.metadata("-o"))
	if !strings.Contains(rejected.Reason, "missing required features") {
		t.Fatal("default CephFS CHARMAP refusal lost the native reason", rejected.Reason)
	}
	c, conn, _ := sc.newClient(t, ctx, "P", sc.identity, sc.freshKey, func(o *control.Options) { o.EnableCephFS, o.EnableCephFSCharmap = true, true })
	if !bytes.Equal(mds.ClientFeatures(c), mds.CephFSCharmapClientFeatures()) {
		t.Fatal("the opt-in does not declare the CephFS bitset plus CHARMAP", mds.ClientFeatures(c))
	}
	meta, gid := sc.metadata("-p"), c.Snapshot().GlobalID
	s, err := conn.OpenSession(ctx, mds.SessionOptions{Metadata: meta, RenewInterval: 2 * time.Second})
	if err != nil {
		t.Fatal("open the CephFS charmap opt-in with charmap required", err)
	}
	sc.closeLater(t, s)
	open, err := s.WaitOpen(ctx)
	if err != nil || !mds.FeatureBitsetHas(open.SupportedFeatures, ceph.CephFSFeatureCharmap) {
		t.Fatal("MDS OPEN does not advertise CHARMAP", err)
	}
	native, err := sc.nativeControl.request(ctx, "observe", gid)
	if err != nil {
		t.Fatal(err)
	}
	if err := checkNativeCephFSCharmapSession(native.session(gid), sc.identity, meta); err != nil {
		t.Fatal(err)
	}
	closing, stop := context.WithTimeout(ctx, 15*time.Second)
	err = s.Close(closing)
	stop()
	sc.sessions = append(sc.sessions, describeMDSSession("P-charmap-required", sc.identity, s))
	if err != nil || !errors.Is(s.Err(), mds.ErrSessionClosed) {
		t.Fatal("admitted CHARMAP session close was not confirmed", err)
	}
	closed, err := sc.nativeControl.request(ctx, "observe", gid)
	if err != nil || closed.session(gid) != nil {
		t.Fatal("admitted CHARMAP session remained after close", err)
	}
	off, err := sc.nativeControl.request(ctx, "require-charmap-off")
	if err != nil || !maps.Equal(off.Map.Required, sc.base.Map.Required) || off.Mutation == nil || off.Mutation.State != "restored" {
		t.Fatal("charmap requirement was not restored", err)
	}
}

func (sc *mdsSessionsScenario) rejectForeignFilesystemCaps(t *testing.T, ctx context.Context) {
	client, conn, _ := sc.newClient(t, ctx, "E", sc.foreign, sc.foreignKey)
	meta := map[string]string{"entity_id": strings.TrimPrefix(sc.foreign, "client."), "hostname": "ceph-msgr-go-" + sc.prefix + "-e", "root": "/"}
	rejected := sc.reject(t, ctx, "E-foreign", sc.foreign, conn, client.Snapshot().GlobalID, meta)
	if rejected.Reason != fmt.Sprintf("client doesn't have caps for FS %q", sc.fresh.FSName) {
		t.Fatalf("filesystem-capability REJECT reason differs: %q", rejected.Reason)
	}
}

func (sc *mdsSessionsScenario) nativeEvictionIsLost(t *testing.T, ctx context.Context) {
	client, conn, dials := sc.newClient(t, ctx, "F", sc.identity, sc.freshKey)
	gid := client.Snapshot().GlobalID
	meta := sc.metadata("-f")
	s, err := conn.OpenSession(ctx, mds.SessionOptions{Metadata: meta, RenewInterval: 2 * time.Second})
	if err != nil {
		t.Fatal("open session to evict", err)
	}
	sc.closeLater(t, s)
	if _, err := waitMDSSession(ctx, s, 5*time.Second, func(s mds.SessionStatus) bool { return s.LastRenewal.Sequence >= 1 }); err != nil {
		t.Fatal(err)
	}
	before, err := sc.nativeControl.request(ctx, "observe", gid)
	if err != nil {
		t.Fatal(err)
	}
	victim := before.session(gid)
	if err := checkNativeOpenSession(victim, sc.identity, meta); err != nil {
		t.Fatal(err)
	}
	if before.blocked(victim.Address) != nil {
		t.Fatal("eviction target address is already blocklisted")
	}
	requested := time.Now()
	evicted, err := sc.nativeControl.request(ctx, "evict", gid)
	if err != nil {
		t.Fatal("native eviction", err)
	}
	if evicted.Mutation == nil || evicted.Mutation.State != "evicted" || evicted.Mutation.GlobalID != gid || evicted.Mutation.Address != victim.Address || evicted.Mutation.Until == "" || evicted.session(gid) != nil || evicted.blocked(victim.Address) == nil {
		t.Fatal("native eviction did not remove the session and blocklist its address", evicted.Mutation)
	}
	select {
	case <-s.Done():
	case <-time.After(30 * time.Second):
		sc.sessions = append(sc.sessions, describeMDSSession("F-not-lost", sc.identity, s))
		t.Fatal("evicted session did not end locally")
	}
	e := describeMDSSession("F-evicted", sc.identity, s)
	e.Metadata, e.EvictionToLostMillis = meta, time.Since(requested).Milliseconds()
	closing, stop := context.WithTimeout(ctx, 5*time.Second)
	closeErr := s.Close(closing)
	stop()
	if closeErr != nil {
		e.CloseError = closeErr.Error()
	}
	select {
	case <-conn.Done():
	case <-time.After(10 * time.Second):
		sc.sessions = append(sc.sessions, e)
		t.Fatal("evicted MDS transport did not end")
	}
	_, reopenErr := mds.Open(ctx, client, sc.target)
	if reopenErr != nil {
		e.ReopenMDSError = reopenErr.Error()
	}
	e.MDSDials, e.OSDDials = dials.MDS.Load(), dials.OSD.Load()
	sc.sessions = append(sc.sessions, e)
	if s.Status().State != mds.SessionLost || s.Err() == nil || errors.Is(s.Err(), mds.ErrSessionClosed) || !errors.Is(closeErr, mds.ErrSessionActive) || !errors.Is(reopenErr, mds.ErrSessionActive) || dials.MDS.Load() != 1 {
		t.Fatal("evicted session was not Lost with an unresolved address guard", s.Status().State, s.Err(), closeErr, reopenErr, dials.MDS.Load())
	}
	after, err := sc.nativeControl.request(ctx, "observe", gid)
	if err != nil {
		t.Fatal(err)
	}
	if after.session(gid) != nil || after.blocked(victim.Address) == nil {
		t.Fatal("native eviction result changed")
	}
}

func (sc *mdsSessionsScenario) autocloseEvictionIsLost(t *testing.T, ctx context.Context) {
	on, err := sc.nativeControl.request(ctx, "autoclose-on")
	if err != nil {
		t.Fatal("apply owned autoclose window", err)
	}
	if on.Map.Timeout != 30 || on.Map.Autoclose != 40 || on.DeferStale != "false" {
		t.Fatal("native autoclose window was not applied", on.Map, on.DeferStale)
	}
	defer func() {
		if _, err := sc.nativeControl.request(context.Background(), "stale-off"); err != nil {
			t.Error("restore the autoclose window", err)
		}
	}()
	var armed atomic.Bool
	release := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	client, dials := mdsCommandClient(t, ctx, sc.identity, sc.freshKey, sc.fresh.MDS.Endpoint, true, func(o *control.Options) {
		dial := o.DialContext
		o.DialContext = func(call context.Context, network, address string) (net.Conn, error) {
			conn, err := dial(call, network, address)
			if err != nil {
				return nil, err
			}
			return &silencedConn{Conn: conn, armed: &armed, release: release}, nil
		}
	})
	sc.dialRecords = append(sc.dialRecords, mdsSessionDialRecord{"G", dials})
	conn, err := mds.Open(ctx, client, sc.target)
	if err != nil {
		t.Fatal(err)
	}
	gid := client.Snapshot().GlobalID
	meta := sc.metadata("-g")
	sG, err := conn.OpenSession(ctx, mds.SessionOptions{Metadata: meta, RenewInterval: 2 * time.Second})
	if err != nil {
		t.Fatal("open session to silence", err)
	}
	sc.closeLater(t, sG)
	if _, err := waitMDSSession(ctx, sG, 5*time.Second, func(s mds.SessionStatus) bool { return s.LastRenewal.Sequence >= 1 }); err != nil {
		t.Fatal(err)
	}
	before, err := sc.nativeControl.request(ctx, "observe", gid)
	if err != nil {
		t.Fatal(err)
	}
	victim := before.session(gid)
	if err := checkNativeOpenSession(victim, sc.identity, meta); err != nil {
		t.Fatal(err)
	}
	armed.Store(true)
	silenced := time.Now()
	var after nativeMDSSessionsReceipt
	for {
		if after, err = sc.nativeControl.request(ctx, "observe", gid); err != nil {
			t.Fatal(err)
		}
		if after.session(gid) == nil && after.blocked(victim.Address) != nil {
			break
		}
		if !pollAgain(silenced.Add(150*time.Second), 5*time.Second) {
			t.Fatal("the MDS did not evict the silent session", after.session(gid))
		}
	}
	evicted := time.Since(silenced)
	armed.Store(false)
	releaseOnce.Do(func() { close(release) })
	select {
	case <-sG.Done():
	case <-time.After(60 * time.Second):
		t.Fatal("the evicted session did not end locally", sG.Status().State)
	}
	e := describeMDSSession("G-autoclosed", sc.identity, sG)
	e.Metadata, e.EvictionToLostMillis = meta, time.Since(silenced).Milliseconds()
	sc.sessions = append(sc.sessions, e)
	t.Logf("silent session evicted after %s; local state %d err %v", evicted.Round(time.Second), sG.Status().State, sG.Err())
	if sG.Status().State != mds.SessionLost || sG.Err() == nil || errors.Is(sG.Err(), mds.ErrSessionClosed) || evicted < 25*time.Second {
		t.Fatal("an autoclosed session was not Lost", sG.Status().State, sG.Err(), evicted)
	}
}

func (sc *mdsSessionsScenario) reclaimEvictsTheTargetSession(t *testing.T, ctx context.Context) {
	victimClient, victimConn, _ := sc.newClient(t, ctx, "G", sc.identity, sc.freshKey)
	reclaimClient, reclaimConn, _ := sc.newClient(t, ctx, "H", sc.identity, sc.freshKey)
	victimGID, reclaimGID := victimClient.Snapshot().GlobalID, reclaimClient.Snapshot().GlobalID
	victimUUID, reclaimUUID := "ceph-msgr-reclaim-victim-"+sc.prefix, "ceph-msgr-reclaim-taker-"+sc.prefix
	victimMeta, reclaimMeta := sc.metadata("-g"), sc.metadata("-h")
	victimMeta["uuid"], reclaimMeta["uuid"] = victimUUID, reclaimUUID
	victim, err := victimConn.OpenSession(ctx, mds.SessionOptions{Metadata: victimMeta, RenewInterval: 2 * time.Second})
	if err != nil {
		t.Fatal("open reclaim target session", err)
	}
	sc.closeLater(t, victim)
	taker, err := reclaimConn.OpenSession(ctx, mds.SessionOptions{Metadata: reclaimMeta, RenewInterval: 2 * time.Second})
	if err != nil {
		t.Fatal("open reclaiming session", err)
	}
	sc.closeLater(t, taker)
	before, err := sc.nativeControl.request(ctx, "observe", victimGID, reclaimGID)
	if err != nil {
		t.Fatal(err)
	}
	victimNative := before.session(victimGID)
	if err := checkNativeOpenSession(victimNative, sc.identity, victimMeta); err != nil {
		t.Fatal(err)
	}
	if err := checkNativeOpenSession(before.session(reclaimGID), sc.identity, reclaimMeta); err != nil {
		t.Fatal(err)
	}
	// Reclaiming a uuid no session carries: the MDS answers 0 with no address
	// (the native client reports ENOENT) and changes nothing.
	e := describeMDSSession("H-reclaim-miss", sc.identity, taker)
	missing, err := taker.Reclaim(ctx, "ceph-msgr-reclaim-absent-"+sc.prefix)
	if err != nil || missing.Result != 0 || len(missing.Addresses) != 0 {
		sc.sessions = append(sc.sessions, e)
		t.Fatal("reclaim of an absent uuid", missing, err)
	}
	afterMiss, err := sc.nativeControl.request(ctx, "observe", victimGID, reclaimGID)
	if err != nil {
		t.Fatal(err)
	}
	if afterMiss.session(victimGID) == nil || afterMiss.session(reclaimGID) == nil || afterMiss.blocked(victimNative.Address) != nil {
		t.Fatal("an absent-uuid reclaim changed native state")
	}
	requested := time.Now()
	reply, err := taker.Reclaim(ctx, victimUUID)
	if err != nil {
		sc.sessions = append(sc.sessions, e)
		t.Fatal("reclaim of the target session", err)
	}
	e.Metadata = reclaimMeta
	e.EvictionToLostMillis = time.Since(requested).Milliseconds()
	t.Logf("reclaim reply: result=%d epoch=%d addresses=%+v native victim address=%s", reply.Result, reply.Epoch, reply.Addresses, victimNative.Address)
	sc.sessions = append(sc.sessions, e)
	if reply.Result != 0 || reply.Epoch == 0 || len(reply.Addresses) != 1 || reply.Addresses[0].Endpoint.Port() != 0 || reply.Addresses[0].Nonce == 0 || blocklistAddress(reply.Addresses[0]) != victimNative.Address {
		t.Fatal("reclaim reply does not identify the evicted session", reply)
	}
	after, err := sc.nativeControl.request(ctx, "observe", victimGID, reclaimGID)
	if err != nil {
		t.Fatal(err)
	}
	if after.session(victimGID) != nil || after.session(reclaimGID) == nil || after.blocked(victimNative.Address) == nil {
		t.Fatal("reclaim did not evict and blocklist the target while keeping the reclaimer")
	}
	select {
	case <-victim.Done():
	case <-time.After(30 * time.Second):
		t.Fatal("reclaimed session did not end locally")
	}
	if victim.Status().State != mds.SessionLost || taker.Status().State != mds.SessionOpen {
		t.Fatal("session states after reclaim", victim.Status().State, taker.Status().State)
	}
	if err := taker.FinishReclaim(ctx); err != nil {
		t.Fatal("finish reclaim", err)
	}
	if still, err := sc.nativeControl.request(ctx, "observe", reclaimGID); err != nil || still.session(reclaimGID) == nil {
		t.Fatal("FINISH disturbed the reclaiming session", err)
	}
}

func (sc *mdsSessionsScenario) mdsOnlyDials(t *testing.T) {
	for _, r := range sc.dialRecords {
		if r.dials.OSD.Load() != 0 || r.dials.MDS.Load() != 1 {
			t.Fatal("session client dialed an OSD or redialed the MDS", r.name, r.dials.MDS.Load(), r.dials.OSD.Load())
		}
	}
	// Two of them (O and P) belong to the CHARMAP admission leaf and three
	// (Q, R and S) to the withheld-feature refusals. O, P and S need
	// CHARMAP, which Reef lacks.
	want := 20
	if !sc.supportsFeature(ceph.CephFSFeatureCharmap) {
		want -= 3
	}
	if !sc.refusesSessions { // C
		want--
	}
	if len(sc.dialRecords) != want {
		t.Fatal("unexpected number of session clients", len(sc.dialRecords))
	}
}

func TestMDSSessionProbeIsNotOwnershipEvidence(t *testing.T) {
	meta := map[string]string{"entity_id": "owned"}
	n := &nativeMDSSession{State: "open", EntityType: "client", Address: "192.0.2.1:0/1", ClientFeatures: "0x00000000000005ff", MetricFlags: "0x", Metadata: meta}
	if err := checkOpenSessionFields(n, meta, "0x"); err != nil {
		t.Fatal(err)
	}
	for _, flags := range []string{"", "0x0", "0x1"} {
		n.MetricFlags = flags
		if checkOpenSessionFields(n, meta, "0x") == nil || checkNativeOpenSession(n, "client.owned", meta) == nil {
			t.Fatal("unexpected metric image or unverified identity accepted", flags)
		}
	}
}

func TestMDSSessionNativeOpenImages(t *testing.T) {
	read := func(name string) []byte {
		data, err := os.ReadFile(filepath.Join("..", "internal", "proto", "mds", "testdata", name))
		if err != nil {
			t.Fatal(err)
		}
		raw, err := hex.DecodeString(strings.TrimSpace(string(data)))
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	front, header := read("mds-session-native-open.front.hex"), read("mds-session-native-open.header.hex")
	// ceph_msg_header2: type at 16, version at 20, compat_version at 37.
	if len(header) != 41 || header[16] != 22 || header[20] != 7 || header[37] != 1 {
		t.Fatal("native OPEN vector header differs", hex.EncodeToString(header))
	}
	open, err := mdsproto.DecodeClientSession(message.Message{Type: 22, Priority: 127, Version: 7, CompatVersion: 1, Front: front}, 0)
	if err != nil || open.Op != cephmds.SessionOpen || hex.EncodeToString(open.SupportedFeatures) != mdsSessionNativeSupportedHex || hex.EncodeToString(open.MetricFlags) != mdsSessionNativeMetricHex {
		t.Fatal("native OPEN vector feature images differ from the acceptance constants", open, err)
	}
	if got := nativeFeatureBits(mds.SessionClientFeatures()); got != "0x00000000000005ff" {
		t.Fatal("declared client features do not print as bits 0-8 and 10", got)
	}
	if got := nativeFeatureBits(mds.CephFSClientFeatures()); got != "0x00000000001cb7ff" {
		t.Fatal("declared CephFS client features do not print as bits 0-10, 12, 13, 15 and 18-20", got)
	}
	if got := nativeFeatureBits(mds.CephFSCharmapClientFeatures()); got != "0x00000000005cb7ff" {
		t.Fatal("declared CephFS charmap opt-in features do not print as bits 0-10, 12, 13, 15, 18-20 and 22", got)
	}
	for raw, want := range map[string]string{"": "0x0", "ff01": "0x00000000000001ff", "000000000000000001": "0x00000000000000010000000000000000"} {
		data, _ := hex.DecodeString(raw)
		if got := nativeFeatureBits(data); got != want {
			t.Fatal("feature_bitset_t rendering differs", raw, got, want)
		}
	}
}

// silencedConn holds all traffic while armed: reads and writes wait until it
// is disarmed or released, so the peer sees a silent but open connection.
type silencedConn struct {
	net.Conn
	armed   *atomic.Bool
	release chan struct{}
}

func (c *silencedConn) hold() {
	for c.armed.Load() {
		select {
		case <-c.release:
			return
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func (c *silencedConn) Read(p []byte) (int, error) {
	c.hold()
	return c.Conn.Read(p)
}

func (c *silencedConn) Write(p []byte) (int, error) {
	c.hold()
	return c.Conn.Write(p)
}

// The MON must be able to set the requirement and the rank must enforce it.
func (sc *mdsSessionsScenario) supportsFeature(bit uint) bool {
	return sc.fresh.knows(bit) && mds.FeatureBitsetHas(sc.supported, bit)
}

func TestMDSOlderRankFeatures(t *testing.T) {
	for _, tc := range []struct {
		release int
		last    uint
	}{{17, 20}, {18, 21}, {19, 23}, {20, 23}, {21, 23}} {
		bits := rankFeatures(tc.release)
		if !mds.FeatureBitsetHas(bits, tc.last) || mds.FeatureBitsetHas(bits, tc.last+1) {
			t.Errorf("MDS %d OPEN: %x", tc.release, bits)
		}
	}
}
