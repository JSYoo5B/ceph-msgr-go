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
	"github.com/JSYoo5B/ceph-msgr-go/message"

	mdsproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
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
	if !testcluster.FixtureSource(result.Source) || result.Token != x.oracle.Token || result.RequestID <= x.last || result.Action != action || !slices.Equal(result.GlobalIDs, gids) ||
		result.FSID != f.FSID || result.FSCID != f.FSCID || result.FSName != f.FSName || result.MDSGID != f.MDS.GID || result.MDSEndpoint != f.MDS.Endpoint || result.MDSNonce != f.MDS.Nonce ||
		result.MDSIncarnation != x.incarn || result.Rank != 0 || !result.IdentityChecked || !result.Complete || result.Error != "" || result.Map == nil || result.DaemonEpoch < result.Map.Epoch {
		return result, fmt.Errorf("native MDS sessions receipt scope or unchanged daemon identity differs: %s", result.Error)
	}
	x.last = result.RequestID
	return result, nil
}

func checkNativeOpenSession(n *nativeMDSSession, identity string, metadata map[string]string) error {
	declared := nativeFeatureBits(mds.SessionClientFeatures())
	if n == nil || n.State != "open" || n.AuthType != "client" || n.AuthID != strings.TrimPrefix(identity, "client.") || n.EntityType != "client" || n.Address == "" || n.Caps != 0 || n.Leases != 0 ||
		n.ClientFeatures != declared || n.ClientFeatures != "0x00000000000005ff" || n.MetricFlags != "0x0" || !maps.Equal(n.Metadata, metadata) {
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
// cancelled OPEN, reclaim EPERM and failover.
//
//spec:live MDS/CephFS transport
//scenario:row mds-sessions.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-1.osd-profile-legacy-v6.t-mdssessions key=aes service=aes mode=crc family=4 stress= runtime=host osd=1 osd_store=bluestore osd_replicas=1 osd_profile=legacy-v6 mds_fresh=1 mds_sessions=1
//scenario:row mds-sessions.aes256k.ip6.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-mdssessions key=aes256k service=aes256k family=6 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=legacy-v6 mds_fresh=1 mds_sessions=1
//scenario:row mds-sessions.aes.ip4.ceph-squid.t-mdssessions key=aes service=aes family=4 ceph=squid mode=crc runtime=host osd=1 osd_store=bluestore osd_replicas=1 osd_profile=legacy-v6 mds_fresh=1 mds_sessions=1
//scenario:row mds-sessions.aes.ip4.ceph-umbrella.t-mdssessions key=aes service=aes family=4 ceph=umbrella mode=crc runtime=host osd=1 osd_store=bluestore osd_replicas=1 osd_profile=legacy-v6 mds_fresh=1 mds_sessions=1
//scenario:covers CLIENT to MDS/CephFS
//fixture:isolated evicts sessions natively, by autoclose and by reclaim, adding OSDMap blocklist entries it does not remove
func TestCephMDSSessionsIntegration(t *testing.T) {
	if nativeProfile().MDSSessions != "1" {
		t.Skip("set CEPH_MSGR_TEST_MDS_SESSIONS=1 for owned native CephFS session acceptance")
	}
	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if dir == "" || !nativeProfile().freshLegacyMDS() || nativeProfile().MDSCommands == "1" {
		t.Fatal("MDS-only session acceptance requires its owned legacy/no-HASHPSPOOL fixture")
	}
	var oracle nativeMDSSessionsOracle
	var fresh nativeMDSFresh
	var incarnation struct {
		MDS struct {
			Incarnation *int32 `json:"incarnation"`
		} `json:"mds"`
	}
	if err := readMDSFreshJSON(filepath.Join(dir, "mds-sessions-oracle.json"), &oracle); err != nil {
		t.Fatal(err)
	}
	if err := readMDSFreshJSON(filepath.Join(dir, "mds-fresh-oracle.json"), &fresh); err != nil {
		t.Fatal(err)
	}
	if err := readMDSFreshJSON(filepath.Join(dir, "mds-fresh-oracle.json"), &incarnation); err != nil || incarnation.MDS.Incarnation == nil {
		t.Fatal("owned MDS incarnation missing", err)
	}
	identity, foreign := os.Getenv("CEPH_MSGR_MDS_FRESH_IDENTITY"), os.Getenv("CEPH_MSGR_MDS_SESSIONS_FOREIGN_IDENTITY")
	token, tokenErr := hex.DecodeString(oracle.Token)
	if !testcluster.FixtureSource(oracle.Source) || tokenErr != nil || len(token) != 16 || oracle.Token != fresh.Token || oracle.FSID != os.Getenv("CEPH_MSGR_FSID") || oracle.FSID != fresh.FSID || oracle.FSCID != fresh.FSCID || oracle.FSName != fresh.FSName ||
		oracle.MDSGID != fresh.MDS.GID || fresh.MDS.Rank != 0 || fresh.MDS.State != "up:active" || fresh.MDS.Nonce == 0 || identity != fresh.ClientIdentity || oracle.ClientIdentity != identity ||
		foreign != "client.mds-sessions-foreign-"+oracle.Token || oracle.ForeignIdentity != foreign || oracle.ForeignFSName == "" || oracle.ForeignFSName == oracle.FSName {
		t.Fatal("owned MDS sessions and active-daemon oracle identities differ")
	}
	base := oracle.Baseline
	if base.Map.Refuse || len(base.Map.Required) != 0 || base.DeferStale != "true" || base.BlocklistOnEvict != "true" || oracle.StaleWindow.Timeout != 30 || oracle.StaleWindow.Autoclose <= 60 || base.Map.Timeout == oracle.StaleWindow.Timeout {
		t.Fatal("native session baseline or stale window differs", base, oracle.StaleWindow)
	}
	target := mds.Target{FilesystemID: fresh.FSCID, Rank: 0, Address: fmt.Sprintf("v2:%s/%d", fresh.MDS.Endpoint, fresh.MDS.Nonce)}
	freshKey, foreignKey := os.Getenv("CEPH_MSGR_MDS_FRESH_KEY_FILE"), os.Getenv("CEPH_MSGR_MDS_SESSIONS_FOREIGN_KEY_FILE")
	prefix := oracle.Token[:8]
	metadata := func(suffix string) map[string]string {
		return map[string]string{"entity_id": strings.TrimPrefix(identity, "client."), "hostname": "ceph-msgr-go-" + prefix + suffix, "root": "/"}
	}
	var receipts []nativeMDSSessionsReceipt
	var sessions []mdsSessionEvidence
	type dialRecord struct {
		name  string
		dials *mdsCommandDials
	}
	var dialRecords []dialRecord
	nativeControl := &mdsSessionsControl{dir: dir, oracle: oracle, fresh: fresh, incarn: *incarnation.MDS.Incarnation, receipts: &receipts}
	started := time.Now()
	caseTimes := map[string]int64{}
	t.Cleanup(func() {
		dials := map[string][2]uint32{}
		for _, r := range dialRecords {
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
		}{testcluster.FixtureRelease(t).Commit, oracle, target, hex.EncodeToString(mds.SessionClientFeatures()), sessions, receipts, dials, caseTimes, time.Since(started).Milliseconds()})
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
	newClient := func(t *testing.T, ctx context.Context, name, id, key string, configure ...func(*control.Options)) (*control.Client, *mds.Connection, *mdsCommandDials) {
		t.Helper()
		client, dials := mdsCommandClient(t, ctx, id, key, fresh.MDS.Endpoint, true, configure...)
		dialRecords = append(dialRecords, dialRecord{name, dials})
		conn, err := mds.Open(ctx, client, target)
		if err != nil {
			t.Fatal("open explicit MDS target", name, err)
		}
		return client, conn, dials
	}
	// Close any session a failed test leaves open before its client closes,
	// so an abandoned session is not later evicted and blocklisted. Sessions
	// spanning leaves register on the parent test, others on their leaf.
	closeLater := func(t *testing.T, s *mds.Session) {
		t.Cleanup(func() {
			closing, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			_ = s.Close(closing)
		})
	}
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

	parent := t
	// The explicit target is selectable from a live MDSMap: a watch of the
	// owned FSCID, on a separate client of the same identity, delivers the
	// populated rank 0 of the active daemon that the native fs dump names,
	// and its msgr2 address is exactly the target every session below uses.
	if !leaf("mdsmap_selects_active_rank", func(t *testing.T, ctx context.Context) {
		watcher, _ := mdsCommandClient(t, ctx, identity, freshKey, fresh.MDS.Endpoint, false, func(o *control.Options) { o.EnableMDSMaps = true })
		defer cleanuptest.Close(watcher)
		stream, err := mds.WatchMaps(ctx, watcher, fresh.FSCID, mds.MapOptions{})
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
		if u.FSID.String() != fresh.FSID || u.FilesystemID != fresh.FSCID || m.Name != fresh.FSName || m.Epoch != u.Epoch || u.Epoch < base.Map.Epoch ||
			int64(m.SessionTimeout) != base.Map.Timeout || int64(m.SessionAutoclose) != base.Map.Autoclose || slices.ContainsFunc(m.RequiredClientFeatures, func(b byte) bool { return b != 0 }) {
			t.Fatalf("live MDSMap identity or session metadata differs from the native filesystem: fsid=%s/%s fscid=%d/%d name=%q/%q wire-name=%q epoch=%d/%d baseline=%d timeout=%d/%d autoclose=%d/%d required=%x",
				u.FSID, fresh.FSID, u.FilesystemID, fresh.FSCID, m.Name, fresh.FSName, u.MapFSName, u.Epoch, m.Epoch, base.Map.Epoch, m.SessionTimeout, base.Map.Timeout, m.SessionAutoclose, base.Map.Autoclose, m.RequiredClientFeatures)
		}
		if !slices.Contains(m.In, 0) || !slices.Contains(m.Up, cephmds.RankGID{Rank: 0, GID: fresh.MDS.GID}) {
			t.Fatal("live MDSMap does not map rank 0 to the native active GID", m.In, m.Up)
		}
		i := slices.IndexFunc(m.Daemons, func(d cephmds.Daemon) bool { return d.GID == fresh.MDS.GID })
		if i < 0 {
			t.Fatal("live MDSMap lacks the native active daemon", fresh.MDS.GID)
		}
		d := m.Daemons[i]
		if d.Name != fresh.MDS.Name || d.Rank != 0 || d.State != cephmds.StateActive || d.Incarnation != *incarnation.MDS.Incarnation {
			t.Fatalf("live MDSMap daemon differs from the native active rank: %+v", d)
		}
		endpoint, err := netip.ParseAddrPort(fresh.MDS.Endpoint)
		if err != nil {
			t.Fatal(err)
		}
		var v2 []ceph.Address
		for _, a := range d.Addresses {
			if a.Type == 2 {
				v2 = append(v2, a)
			}
		}
		if len(v2) != 1 || v2[0].Endpoint != endpoint || v2[0].Nonce != fresh.MDS.Nonce {
			t.Fatalf("live MDSMap msgr2 address differs from the native daemon: %+v", d.Addresses)
		}
		selected := mds.Target{FilesystemID: u.FilesystemID, Rank: d.Rank, Address: fmt.Sprintf("v2:%s/%d", v2[0].Endpoint, v2[0].Nonce)}
		if selected != target {
			t.Fatalf("target selected from the live MDSMap differs: %+v, want %+v", selected, target)
		}
		t.Logf("live MDSMap epoch %d (wire name %q) selects FSCID %d rank 0: GID %d (%s), incarnation %d, %s", u.Epoch, u.MapFSName, u.FilesystemID, d.GID, d.Name, d.Incarnation, selected.Address)
	}) {
		return
	}
	// Sessions A and B span cases; their clients are set up under a bound of
	// their own (ctx governs only setup, control.Dial and mds.Open).
	setup, stopSetup := context.WithTimeout(context.Background(), mdsSessionsCaseBudget)
	clientA, connA, _ := newClient(t, setup, "A", identity, freshKey)
	clientB, connB, _ := newClient(t, setup, "B", identity, freshKey)
	stopSetup()
	gidA, gidB := clientA.Snapshot().GlobalID, clientB.Snapshot().GlobalID
	if gidA == 0 || gidB == 0 || gidA == gidB {
		t.Fatal("independent session clients did not retain distinct GlobalIDs")
	}
	var sA, sB *mds.Session
	metaA, metaB := metadata(""), metadata("-b")
	supported, _ := hex.DecodeString(mdsSessionNativeSupportedHex)
	metric, _ := hex.DecodeString(mdsSessionNativeMetricHex)
	if testcluster.FixtureRelease(t).Family == "umbrella" {
		// v21.2.2 src/mds/cephfs_features.h adds SUBVOLUME_METRICS
		// to the server's OPEN. The client still declares no metrics.
		metric[2] = 1
	}

	if !leaf("open_native_session", func(t *testing.T, ctx context.Context) {
		var err error
		sA, err = connA.OpenSession(ctx, mds.SessionOptions{Metadata: metaA, RenewInterval: 2 * time.Second})
		if err != nil {
			t.Fatal("open CephFS session", err)
		}
		closeLater(parent, sA)
		status := sA.Status()
		e := describeMDSSession("A", identity, sA)
		e.Metadata = metaA
		sessions = append(sessions, e)
		// The identity's MDS cap "allow r fsname=<fs>" is one grant: any UID,
		// no GIDs, no path, this filesystem name, read without write.
		if status.State != mds.SessionOpen || status.Generation != 1 || status.ConnectionGeneration != 1 || status.GlobalID != gidA || status.Target != target || status.Err != nil || status.ReadOnly || status.PushSequence != 0 ||
			status.Open.Sequence != 0 || status.Open.Flags != 0 || len(status.Open.Metadata) != 0 || len(status.Open.CapAuths) != 1 ||
			status.Open.CapAuths[0].UID != -1 || len(status.Open.CapAuths[0].GIDs) != 0 || status.Open.CapAuths[0].Path != "" || status.Open.CapAuths[0].FilesystemName != fresh.FSName ||
			status.Open.CapAuths[0].RootSquash || !status.Open.CapAuths[0].Readable || status.Open.CapAuths[0].Writeable {
			t.Fatalf("Go session OPEN state differs from the read-only fsname grant: %+v", e)
		}
		if !bytes.Equal(status.Open.SupportedFeatures, supported) || !bytes.Equal(status.Open.MetricFlags, metric) {
			t.Fatalf("live OPEN feature images differ from the pinned server features: supported=%x metric=%x", status.Open.SupportedFeatures, status.Open.MetricFlags)
		}
		native, err := nativeControl.request(ctx, "observe", gidA)
		if err != nil {
			t.Fatal("native observation", err)
		}
		if err := checkNativeOpenSession(native.session(gidA), identity, metaA); err != nil {
			t.Fatal(err)
		}
	}) {
		return
	}

	if !leaf("periodic_renewal", func(t *testing.T, ctx context.Context) {
		first, err := waitMDSSession(ctx, sA, 5*time.Second, func(s mds.SessionStatus) bool { return s.LastRenewal.Sequence >= 1 })
		if err != nil {
			t.Fatal("immediate renewal after OPEN was not acknowledged", err)
		}
		previous := first.LastRenewal
		samples := []mds.SessionRenewal{previous}
		last, err := waitMDSSession(ctx, sA, 10*time.Second, func(s mds.SessionStatus) bool {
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
		e := describeMDSSession("A-renewal", identity, sA)
		sessions = append(sessions, e)
		native, err := nativeControl.request(ctx, "observe", gidA)
		if err != nil {
			t.Fatal(err)
		}
		if err := checkNativeOpenSession(native.session(gidA), identity, metaA); err != nil {
			t.Fatal(err)
		}
	}) {
		return
	}

	if !leaf("stale_and_automatic_resume", func(t *testing.T, ctx context.Context) {
		on, err := nativeControl.request(ctx, "stale-on")
		if err != nil {
			t.Fatal("apply owned stale window", err)
		}
		if on.Map.Timeout != oracle.StaleWindow.Timeout || on.Map.Autoclose != oracle.StaleWindow.Autoclose || on.DeferStale != "false" || on.Mutation == nil || on.Mutation.State != "applied" {
			t.Fatal("native stale window was not applied", on.Map, on.DeferStale)
		}
		sB, err = connB.OpenSession(ctx, mds.SessionOptions{Metadata: metaB, RenewInterval: time.Hour})
		if err != nil {
			t.Fatal("open second CephFS session", err)
		}
		closeLater(parent, sB)
		opened, err := waitMDSSession(ctx, sB, 5*time.Second, func(s mds.SessionStatus) bool { return s.LastRenewal.Sequence == 1 })
		if err != nil || opened.State != mds.SessionOpen || opened.Generation != 1 || opened.GlobalID != gidB {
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
			e, err := sB.Next(staleCtx)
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
				if s := sA.Status(); s.State != mds.SessionOpen {
					anomalies = append(anomalies, fmt.Sprintf("%s state=%d", time.Now().UTC().Format(time.RFC3339Nano), s.State))
				}
			}
		}
		e := describeMDSSession("B-stale", identity, sB)
		e.Metadata, e.ObservedNonOpenDuringStale = metaB, anomalies
		if got.err != nil || got.event.Op != cephmds.SessionStale || got.event.Received.Before(opened.LastRenewal.Confirmed) {
			sessions = append(sessions, e)
			t.Fatal("no STALE event within the bounded window", got.err, got.event.Op)
		}
		e.StaleAfterConfirmedMillis = got.event.Received.Sub(opened.LastRenewal.Confirmed).Milliseconds()
		resumed, err := waitMDSSession(ctx, sB, 10*time.Second, func(s mds.SessionStatus) bool {
			return s.State == mds.SessionOpen && s.LastRenewal.Sequence == s.RenewSequence && s.LastRenewal.Sequence >= 2 && !s.LastRenewal.Requested.Before(got.event.Received)
		})
		e.ResumedAfterStaleMillis = time.Since(got.event.Received).Milliseconds()
		if err != nil {
			sessions = append(sessions, e)
			t.Fatal("automatic renewal did not resume the stale session", err, resumed.State)
		}
		e.State, e.RenewSequence, e.LastRenewal = resumed.State, resumed.RenewSequence, resumed.LastRenewal
		probe, stopProbe := context.WithTimeout(ctx, 200*time.Millisecond)
		extra, probeErr := sA.Next(probe)
		stopProbe()
		if !errors.Is(probeErr, context.DeadlineExceeded) {
			e.EventsAfterStaleWindowSample = fmt.Sprintf("op=%d err=%v", extra.Op, probeErr)
		}
		sessions = append(sessions, e)
		if e.StaleAfterConfirmedMillis < 25_000 || len(anomalies) != 0 || e.EventsAfterStaleWindowSample != "" || sA.Status().State != mds.SessionOpen {
			t.Fatal("stale timing or the renewing session's state differs", e.StaleAfterConfirmedMillis, anomalies, e.EventsAfterStaleWindowSample)
		}
		native, err := nativeControl.request(ctx, "observe", gidA, gidB)
		if err != nil {
			t.Fatal(err)
		}
		if err := checkNativeOpenSession(native.session(gidA), identity, metaA); err != nil {
			t.Fatal(err)
		}
		if err := checkNativeOpenSession(native.session(gidB), identity, metaB); err != nil {
			t.Fatal("resumed session is not natively open", err)
		}
		off, err := nativeControl.request(ctx, "stale-off")
		if err != nil {
			t.Fatal("restore owned stale window", err)
		}
		if off.Map.Timeout != base.Map.Timeout || off.Map.Autoclose != base.Map.Autoclose || off.DeferStale != base.DeferStale || off.Mutation == nil || off.Mutation.State != "restored" {
			t.Fatal("native stale window was not restored", off.Map, off.DeferStale)
		}
	}) {
		return
	}

	if !leaf("confirmed_close", func(t *testing.T, ctx context.Context) {
		for _, c := range []struct {
			name string
			s    *mds.Session
		}{{"A-closed", sA}, {"B-closed", sB}} {
			closing, stop := context.WithTimeout(ctx, 15*time.Second)
			err := c.s.Close(closing)
			stop()
			e := describeMDSSession(c.name, identity, c.s)
			if err != nil {
				e.CloseError = err.Error()
			}
			sessions = append(sessions, e)
			select {
			case <-c.s.Done():
			default:
				t.Fatal("closed session Done remained open", c.name)
			}
			if err != nil || c.s.Status().State != mds.SessionClosed || !errors.Is(c.s.Err(), mds.ErrSessionClosed) {
				t.Fatal("Close was not confirmed by the MDS", c.name, err, c.s.Err())
			}
		}
		native, err := nativeControl.request(ctx, "observe", gidA, gidB)
		if err != nil {
			t.Fatal(err)
		}
		if native.session(gidA) != nil || native.session(gidB) != nil {
			t.Fatal("closed sessions remain in the native session map")
		}
	}) {
		return
	}

	reject := func(t *testing.T, ctx context.Context, name, id string, conn *mds.Connection, gid uint64, meta map[string]string) *mds.SessionRejectedError {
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
		sessions = append(sessions, e)
		if s != nil {
			closeLater(t, s)
		}
		if s != nil || rejected == nil || rejected.Blocklisted || rejected.Flags != 0 || rejected.Metadata["error_string"] != rejected.Reason || errors.Is(err, mds.ErrSessionActive) {
			t.Fatal("explicit native REJECT was not returned unchanged", name, err)
		}
		native, err := nativeControl.request(ctx, "observe", gid)
		if err != nil {
			t.Fatal(err)
		}
		if native.session(gid) != nil {
			t.Fatal("rejected session is present in the native session map", name)
		}
		return rejected
	}

	if !leaf("reject_refused_sessions", func(t *testing.T, ctx context.Context) {
		on, err := nativeControl.request(ctx, "refuse-on")
		if err != nil || !on.Map.Refuse || on.Mutation == nil || on.Mutation.State != "applied" {
			t.Fatal("refuse_client_session was not applied", err)
		}
		client, conn, _ := newClient(t, ctx, "C", identity, freshKey)
		gid := client.Snapshot().GlobalID
		rejected := reject(t, ctx, "C-refused", identity, conn, gid, metadata("-c"))
		if !strings.Contains(rejected.Reason, "new sessions are not permitted") {
			t.Fatalf("refused-session REJECT reason differs: %q", rejected.Reason)
		}
		off, err := nativeControl.request(ctx, "refuse-off")
		if err != nil || off.Map.Refuse != base.Map.Refuse || off.Mutation == nil || off.Mutation.State != "restored" {
			t.Fatal("refuse_client_session was not restored", err)
		}
		// The REJECT left no local session: the same handle may open again.
		s, err := conn.OpenSession(ctx, mds.SessionOptions{Metadata: metadata("-c"), RenewInterval: 2 * time.Second})
		if err != nil {
			t.Fatal("open after restored refusal", err)
		}
		closeLater(t, s)
		closing, stop := context.WithTimeout(ctx, 15*time.Second)
		closeErr := s.Close(closing)
		stop()
		e := describeMDSSession("C-reopened", identity, s)
		sessions = append(sessions, e)
		if s.Status().Generation != 2 || closeErr != nil || !errors.Is(s.Err(), mds.ErrSessionClosed) {
			t.Fatal("reopened session did not close confirmed", closeErr, e)
		}
		native, err := nativeControl.request(ctx, "observe", gid)
		if err != nil || native.session(gid) != nil {
			t.Fatal("reopened session remained after close", err)
		}
	}) {
		return
	}

	if !leaf("reject_missing_required_feature", func(t *testing.T, ctx context.Context) {
		on, err := nativeControl.request(ctx, "require-on")
		if err != nil || on.Map.Required["feature_9"] != "reply_encoding" || len(on.Map.Required) != 1 || on.Mutation == nil || on.Mutation.State != "applied" {
			t.Fatal("reply_encoding requirement was not applied", err)
		}
		client, conn, _ := newClient(t, ctx, "D", identity, freshKey)
		rejected := reject(t, ctx, "D-required", identity, conn, client.Snapshot().GlobalID, metadata("-d"))
		if !strings.Contains(rejected.Reason, "missing required features") {
			t.Fatalf("required-feature REJECT reason differs: %q", rejected.Reason)
		}
		off, err := nativeControl.request(ctx, "require-off")
		if err != nil || !maps.Equal(off.Map.Required, base.Map.Required) || off.Mutation == nil || off.Mutation.State != "restored" {
			t.Fatal("required client features were not restored", err)
		}
	}) {
		return
	}

	// Every bit that all three Go bitsets withhold keeps its explicit
	// refusal. The owned filesystem requires one such bit at a time, and the
	// session-only profile, the CephFS profile and the CHARMAP opt-in each
	// get the native REJECT. Its reason names exactly the required bit: the
	// pinned handle_client_session prints the missing features as the
	// feature_bitset_t hex of one 64-bit block. A refused open leaves no local
	// session, so each profile reuses one connection for all six bits.
	if !leaf("reject_required_withheld_features", func(t *testing.T, ctx context.Context) {
		withheld := []struct {
			action, feature string
			bit             uint
		}{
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
		for i := range profiles {
			p := &profiles[i]
			p.client, p.conn, _ = newClient(t, ctx, p.name[:1], identity, freshKey, p.configure)
		}
		for _, w := range withheld {
			key := fmt.Sprintf("feature_%d", w.bit)
			on, err := nativeControl.request(ctx, w.action+"-on")
			if err != nil || on.Map.Required[key] != w.feature || len(on.Map.Required) != 1 || on.Mutation == nil || on.Mutation.State != "applied" {
				t.Fatal("withheld-feature requirement was not applied", w.feature, err)
			}
			want := fmt.Sprintf("missing required features '0x%016x'", uint64(1)<<w.bit)
			for i, p := range profiles {
				if mds.FeatureBitsetHas(mds.ClientFeatures(p.client), w.bit) {
					t.Fatal("a Go profile declares a withheld bit", p.name, w.feature)
				}
				rejected := reject(t, ctx, p.name+"-"+w.feature, identity, p.conn, p.client.Snapshot().GlobalID, metadata(fmt.Sprintf("-%c-%d", 'q'+i, w.bit)))
				if rejected.Reason != want {
					t.Fatalf("%s refusal for required %s differs: %q, want %q", p.name, w.feature, rejected.Reason, want)
				}
			}
			off, err := nativeControl.request(ctx, w.action+"-off")
			if err != nil || !maps.Equal(off.Map.Required, base.Map.Required) || off.Mutation == nil || off.Mutation.State != "restored" {
				t.Fatal("withheld-feature requirement was not restored", w.feature, err)
			}
		}
	}) {
		return
	}

	// RECLAIM_CLIENT (bit 10) is declared by both profiles. The pinned MDS
	// reads it only for admission (Server::handle_client_session), so the
	// acceptance is an open in each profile while the owned filesystem
	// requires it, with the native session list as the independent observer.
	if !leaf("admit_required_reclaim_client", func(t *testing.T, ctx context.Context) {
		on, err := nativeControl.request(ctx, "require-reclaim-on")
		if err != nil || on.Map.Required["feature_10"] != "reclaim_client" || len(on.Map.Required) != 1 || on.Mutation == nil || on.Mutation.State != "applied" {
			t.Fatal("reclaim_client requirement was not applied", err)
		}
		sessionClient, sessionConn, _ := newClient(t, ctx, "I", identity, freshKey)
		cephfsClient, cephfsConn, _ := newClient(t, ctx, "J", identity, freshKey, func(o *control.Options) { o.EnableCephFS = true })
		if !mds.FeatureBitsetHas(mds.ClientFeatures(sessionClient), ceph.CephFSFeatureReclaimClient) || !mds.FeatureBitsetHas(mds.ClientFeatures(cephfsClient), ceph.CephFSFeatureReclaimClient) {
			t.Fatal("a profile does not declare RECLAIM_CLIENT")
		}
		sessionGID, cephfsGID := sessionClient.Snapshot().GlobalID, cephfsClient.Snapshot().GlobalID
		sessionMeta, cephfsMeta := metadata("-i"), metadata("-j")
		admitted := map[string]*mds.Session{}
		for _, c := range []struct {
			name string
			conn *mds.Connection
			meta map[string]string
		}{{"I-session-profile", sessionConn, sessionMeta}, {"J-cephfs-profile", cephfsConn, cephfsMeta}} {
			s, err := c.conn.OpenSession(ctx, mds.SessionOptions{Metadata: c.meta, RenewInterval: 2 * time.Second})
			if err != nil {
				e := mdsSessionEvidence{Name: c.name, Identity: identity, Metadata: c.meta, Err: err.Error()}
				sessions = append(sessions, e)
				t.Fatal("open with reclaim_client required", c.name, err)
			}
			closeLater(t, s)
			open, err := s.WaitOpen(ctx)
			if err != nil || !mds.FeatureBitsetHas(open.SupportedFeatures, ceph.CephFSFeatureReclaimClient) {
				t.Fatal("MDS OPEN does not advertise RECLAIM_CLIENT", c.name, err)
			}
			admitted[c.name] = s
		}
		native, err := nativeControl.request(ctx, "observe", sessionGID, cephfsGID)
		if err != nil {
			t.Fatal(err)
		}
		if err := checkNativeOpenSession(native.session(sessionGID), identity, sessionMeta); err != nil {
			t.Fatal(err)
		}
		if err := checkNativeCephFSSession(native.session(cephfsGID), identity, cephfsMeta); err != nil {
			t.Fatal(err)
		}
		for name, s := range admitted {
			closing, stop := context.WithTimeout(ctx, 15*time.Second)
			err := s.Close(closing)
			stop()
			e := describeMDSSession(name, identity, s)
			sessions = append(sessions, e)
			if err != nil || !errors.Is(s.Err(), mds.ErrSessionClosed) {
				t.Fatal("session admitted under reclaim_client did not close confirmed", name, err)
			}
		}
		closed, err := nativeControl.request(ctx, "observe", sessionGID, cephfsGID)
		if err != nil || closed.session(sessionGID) != nil || closed.session(cephfsGID) != nil {
			t.Fatal("admitted sessions remained after close", err)
		}
		off, err := nativeControl.request(ctx, "require-reclaim-off")
		if err != nil || !maps.Equal(off.Map.Required, base.Map.Required) || off.Mutation == nil || off.Mutation.State != "restored" {
			t.Fatal("reclaim_client requirement was not restored", err)
		}
	}) {
		return
	}

	// MULTI_RECONNECT is declared only by CephFS: the session-only profile
	// cannot submit reconnect state and must retain its explicit REJECT.
	if !leaf("admit_required_multi_reconnect_only_for_cephfs", func(t *testing.T, ctx context.Context) {
		on, err := nativeControl.request(ctx, "require-multi-on")
		if err != nil || on.Map.Required["feature_12"] != "multi_reconnect" || len(on.Map.Required) != 1 || on.Mutation == nil || on.Mutation.State != "applied" {
			t.Fatal("multi_reconnect requirement was not applied", err)
		}
		plain, plainConn, _ := newClient(t, ctx, "K", identity, freshKey)
		if mds.FeatureBitsetHas(mds.ClientFeatures(plain), ceph.CephFSFeatureMultiReconnect) {
			t.Fatal("session-only profile declares MULTI_RECONNECT")
		}
		rejected := reject(t, ctx, "K-multi-required", identity, plainConn, plain.Snapshot().GlobalID, metadata("-k"))
		if !strings.Contains(rejected.Reason, "missing required features") {
			t.Fatal("session-only MULTI_RECONNECT refusal lost the native reason", rejected.Reason)
		}
		c, conn, _ := newClient(t, ctx, "L", identity, freshKey, func(o *control.Options) { o.EnableCephFS = true })
		if !mds.FeatureBitsetHas(mds.ClientFeatures(c), ceph.CephFSFeatureMultiReconnect) {
			t.Fatal("CephFS profile does not declare MULTI_RECONNECT")
		}
		meta, gid := metadata("-l"), c.Snapshot().GlobalID
		s, err := conn.OpenSession(ctx, mds.SessionOptions{Metadata: meta, RenewInterval: 2 * time.Second})
		if err != nil {
			t.Fatal("open CephFS with multi_reconnect required", err)
		}
		closeLater(t, s)
		open, err := s.WaitOpen(ctx)
		if err != nil || !mds.FeatureBitsetHas(open.SupportedFeatures, ceph.CephFSFeatureMultiReconnect) {
			t.Fatal("MDS OPEN does not advertise MULTI_RECONNECT", err)
		}
		native, err := nativeControl.request(ctx, "observe", gid)
		if err != nil {
			t.Fatal(err)
		}
		if err := checkNativeCephFSSession(native.session(gid), identity, meta); err != nil {
			t.Fatal(err)
		}
		closing, stop := context.WithTimeout(ctx, 15*time.Second)
		err = s.Close(closing)
		stop()
		sessions = append(sessions, describeMDSSession("L-multi-required", identity, s))
		if err != nil || !errors.Is(s.Err(), mds.ErrSessionClosed) {
			t.Fatal("admitted MULTI_RECONNECT session close was not confirmed", err)
		}
		closed, err := nativeControl.request(ctx, "observe", gid)
		if err != nil || closed.session(gid) != nil {
			t.Fatal("admitted MULTI_RECONNECT session remained after close", err)
		}
		off, err := nativeControl.request(ctx, "require-multi-off")
		if err != nil || !maps.Equal(off.Map.Required, base.Map.Required) || off.Mutation == nil || off.Mutation.State != "restored" {
			t.Fatal("multi_reconnect requirement was not restored", err)
		}
	}) {
		return
	}

	// DELEG_INO is declared only by CephFS, which decodes the delegated form
	// of created-inode reply extras; the session-only profile submits no
	// request and keeps its explicit REJECT. This requirement is also what the
	// deprecated min_compat_client maps Octopus and later releases to.
	if !leaf("admit_required_deleg_ino_only_for_cephfs", func(t *testing.T, ctx context.Context) {
		on, err := nativeControl.request(ctx, "require-deleg-on")
		if err != nil || on.Map.Required["feature_13"] != "deleg_ino" || len(on.Map.Required) != 1 || on.Mutation == nil || on.Mutation.State != "applied" {
			t.Fatal("deleg_ino requirement was not applied", err)
		}
		plain, plainConn, _ := newClient(t, ctx, "M", identity, freshKey)
		if mds.FeatureBitsetHas(mds.ClientFeatures(plain), ceph.CephFSFeatureDelegIno) {
			t.Fatal("session-only profile declares DELEG_INO")
		}
		rejected := reject(t, ctx, "M-deleg-required", identity, plainConn, plain.Snapshot().GlobalID, metadata("-m"))
		if !strings.Contains(rejected.Reason, "missing required features") {
			t.Fatal("session-only DELEG_INO refusal lost the native reason", rejected.Reason)
		}
		c, conn, _ := newClient(t, ctx, "N", identity, freshKey, func(o *control.Options) { o.EnableCephFS = true })
		if !mds.FeatureBitsetHas(mds.ClientFeatures(c), ceph.CephFSFeatureDelegIno) {
			t.Fatal("CephFS profile does not declare DELEG_INO")
		}
		meta, gid := metadata("-n"), c.Snapshot().GlobalID
		s, err := conn.OpenSession(ctx, mds.SessionOptions{Metadata: meta, RenewInterval: 2 * time.Second})
		if err != nil {
			t.Fatal("open CephFS with deleg_ino required", err)
		}
		closeLater(t, s)
		open, err := s.WaitOpen(ctx)
		if err != nil || !mds.FeatureBitsetHas(open.SupportedFeatures, ceph.CephFSFeatureDelegIno) {
			t.Fatal("MDS OPEN does not advertise DELEG_INO", err)
		}
		native, err := nativeControl.request(ctx, "observe", gid)
		if err != nil {
			t.Fatal(err)
		}
		if err := checkNativeCephFSSession(native.session(gid), identity, meta); err != nil {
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
		sessions = append(sessions, describeMDSSession("N-deleg-required", identity, s))
		if err != nil || !errors.Is(s.Err(), mds.ErrSessionClosed) {
			t.Fatal("admitted DELEG_INO session close was not confirmed", err)
		}
		closed, err := nativeControl.request(ctx, "observe", gid)
		if err != nil || closed.session(gid) != nil {
			t.Fatal("admitted DELEG_INO session remained after close", err)
		}
		off, err := nativeControl.request(ctx, "require-deleg-off")
		if err != nil || !maps.Equal(off.Map.Required, base.Map.Required) || off.Mutation == nil || off.Mutation.State != "restored" {
			t.Fatal("deleg_ino requirement was not restored", err)
		}
	}) {
		return
	}

	// CHARMAP is declared only by the CephFS opt-in (EnableCephFSCharmap). A
	// filesystem that requires it refuses the default CephFS profile with the
	// native reason and admits the opt-in, whose MDS session record keeps the
	// bit; admission itself creates no entry.
	if !leaf("admit_required_charmap_only_with_the_opt_in", func(t *testing.T, ctx context.Context) {
		on, err := nativeControl.request(ctx, "require-charmap-on")
		if err != nil || on.Map.Required["feature_22"] != "charmap" || len(on.Map.Required) != 1 || on.Mutation == nil || on.Mutation.State != "applied" {
			t.Fatal("charmap requirement was not applied", err)
		}
		plain, plainConn, _ := newClient(t, ctx, "O", identity, freshKey, func(o *control.Options) { o.EnableCephFS = true })
		if mds.FeatureBitsetHas(mds.ClientFeatures(plain), ceph.CephFSFeatureCharmap) {
			t.Fatal("the default CephFS profile declares CHARMAP")
		}
		rejected := reject(t, ctx, "O-charmap-required", identity, plainConn, plain.Snapshot().GlobalID, metadata("-o"))
		if !strings.Contains(rejected.Reason, "missing required features") {
			t.Fatal("default CephFS CHARMAP refusal lost the native reason", rejected.Reason)
		}
		c, conn, _ := newClient(t, ctx, "P", identity, freshKey, func(o *control.Options) { o.EnableCephFS, o.EnableCephFSCharmap = true, true })
		if !bytes.Equal(mds.ClientFeatures(c), mds.CephFSCharmapClientFeatures()) {
			t.Fatal("the opt-in does not declare the CephFS bitset plus CHARMAP", mds.ClientFeatures(c))
		}
		meta, gid := metadata("-p"), c.Snapshot().GlobalID
		s, err := conn.OpenSession(ctx, mds.SessionOptions{Metadata: meta, RenewInterval: 2 * time.Second})
		if err != nil {
			t.Fatal("open the CephFS charmap opt-in with charmap required", err)
		}
		closeLater(t, s)
		open, err := s.WaitOpen(ctx)
		if err != nil || !mds.FeatureBitsetHas(open.SupportedFeatures, ceph.CephFSFeatureCharmap) {
			t.Fatal("MDS OPEN does not advertise CHARMAP", err)
		}
		native, err := nativeControl.request(ctx, "observe", gid)
		if err != nil {
			t.Fatal(err)
		}
		if err := checkNativeCephFSCharmapSession(native.session(gid), identity, meta); err != nil {
			t.Fatal(err)
		}
		closing, stop := context.WithTimeout(ctx, 15*time.Second)
		err = s.Close(closing)
		stop()
		sessions = append(sessions, describeMDSSession("P-charmap-required", identity, s))
		if err != nil || !errors.Is(s.Err(), mds.ErrSessionClosed) {
			t.Fatal("admitted CHARMAP session close was not confirmed", err)
		}
		closed, err := nativeControl.request(ctx, "observe", gid)
		if err != nil || closed.session(gid) != nil {
			t.Fatal("admitted CHARMAP session remained after close", err)
		}
		off, err := nativeControl.request(ctx, "require-charmap-off")
		if err != nil || !maps.Equal(off.Map.Required, base.Map.Required) || off.Mutation == nil || off.Mutation.State != "restored" {
			t.Fatal("charmap requirement was not restored", err)
		}
	}) {
		return
	}

	if !leaf("reject_foreign_filesystem_caps", func(t *testing.T, ctx context.Context) {
		client, conn, _ := newClient(t, ctx, "E", foreign, foreignKey)
		meta := map[string]string{"entity_id": strings.TrimPrefix(foreign, "client."), "hostname": "ceph-msgr-go-" + prefix + "-e", "root": "/"}
		rejected := reject(t, ctx, "E-foreign", foreign, conn, client.Snapshot().GlobalID, meta)
		if rejected.Reason != fmt.Sprintf("client doesn't have caps for FS %q", fresh.FSName) {
			t.Fatalf("filesystem-capability REJECT reason differs: %q", rejected.Reason)
		}
	}) {
		return
	}

	if !leaf("native_eviction_is_lost", func(t *testing.T, ctx context.Context) {
		client, conn, dials := newClient(t, ctx, "F", identity, freshKey)
		gid := client.Snapshot().GlobalID
		meta := metadata("-f")
		s, err := conn.OpenSession(ctx, mds.SessionOptions{Metadata: meta, RenewInterval: 2 * time.Second})
		if err != nil {
			t.Fatal("open session to evict", err)
		}
		closeLater(t, s)
		if _, err := waitMDSSession(ctx, s, 5*time.Second, func(s mds.SessionStatus) bool { return s.LastRenewal.Sequence >= 1 }); err != nil {
			t.Fatal(err)
		}
		before, err := nativeControl.request(ctx, "observe", gid)
		if err != nil {
			t.Fatal(err)
		}
		victim := before.session(gid)
		if err := checkNativeOpenSession(victim, identity, meta); err != nil {
			t.Fatal(err)
		}
		if before.blocked(victim.Address) != nil {
			t.Fatal("eviction target address is already blocklisted")
		}
		requested := time.Now()
		evicted, err := nativeControl.request(ctx, "evict", gid)
		if err != nil {
			t.Fatal("native eviction", err)
		}
		if evicted.Mutation == nil || evicted.Mutation.State != "evicted" || evicted.Mutation.GlobalID != gid || evicted.Mutation.Address != victim.Address || evicted.Mutation.Until == "" || evicted.session(gid) != nil || evicted.blocked(victim.Address) == nil {
			t.Fatal("native eviction did not remove the session and blocklist its address", evicted.Mutation)
		}
		select {
		case <-s.Done():
		case <-time.After(30 * time.Second):
			sessions = append(sessions, describeMDSSession("F-not-lost", identity, s))
			t.Fatal("evicted session did not end locally")
		}
		e := describeMDSSession("F-evicted", identity, s)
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
			sessions = append(sessions, e)
			t.Fatal("evicted MDS transport did not end")
		}
		_, reopenErr := mds.Open(ctx, client, target)
		if reopenErr != nil {
			e.ReopenMDSError = reopenErr.Error()
		}
		e.MDSDials, e.OSDDials = dials.MDS.Load(), dials.OSD.Load()
		sessions = append(sessions, e)
		if s.Status().State != mds.SessionLost || s.Err() == nil || errors.Is(s.Err(), mds.ErrSessionClosed) || !errors.Is(closeErr, mds.ErrSessionActive) || !errors.Is(reopenErr, mds.ErrSessionActive) || dials.MDS.Load() != 1 {
			t.Fatal("evicted session was not Lost with an unresolved address guard", s.Status().State, s.Err(), closeErr, reopenErr, dials.MDS.Load())
		}
		after, err := nativeControl.request(ctx, "observe", gid)
		if err != nil {
			t.Fatal(err)
		}
		if after.session(gid) != nil || after.blocked(victim.Address) == nil {
			t.Fatal("native eviction result changed")
		}
	}) {
		return
	}

	// A session that goes silent (its connection held without traffic) past
	// session_autoclose is evicted by the MDS itself, which blocklists its
	// address. When traffic resumes the client must report the session Lost,
	// never resurrect it.
	if !leaf("autoclose_eviction_is_lost", func(t *testing.T, ctx context.Context) {
		on, err := nativeControl.request(ctx, "autoclose-on")
		if err != nil {
			t.Fatal("apply owned autoclose window", err)
		}
		if on.Map.Timeout != 30 || on.Map.Autoclose != 40 || on.DeferStale != "false" {
			t.Fatal("native autoclose window was not applied", on.Map, on.DeferStale)
		}
		defer func() {
			if _, err := nativeControl.request(context.Background(), "stale-off"); err != nil {
				t.Error("restore the autoclose window", err)
			}
		}()
		var armed atomic.Bool
		release := make(chan struct{})
		var releaseOnce sync.Once
		defer releaseOnce.Do(func() { close(release) })
		client, dials := mdsCommandClient(t, ctx, identity, freshKey, fresh.MDS.Endpoint, true, func(o *control.Options) {
			dial := o.DialContext
			o.DialContext = func(call context.Context, network, address string) (net.Conn, error) {
				conn, err := dial(call, network, address)
				if err != nil {
					return nil, err
				}
				return &silencedConn{Conn: conn, armed: &armed, release: release}, nil
			}
		})
		dialRecords = append(dialRecords, dialRecord{"G", dials})
		conn, err := mds.Open(ctx, client, target)
		if err != nil {
			t.Fatal(err)
		}
		gid := client.Snapshot().GlobalID
		meta := metadata("-g")
		sG, err := conn.OpenSession(ctx, mds.SessionOptions{Metadata: meta, RenewInterval: 2 * time.Second})
		if err != nil {
			t.Fatal("open session to silence", err)
		}
		closeLater(t, sG)
		if _, err := waitMDSSession(ctx, sG, 5*time.Second, func(s mds.SessionStatus) bool { return s.LastRenewal.Sequence >= 1 }); err != nil {
			t.Fatal(err)
		}
		before, err := nativeControl.request(ctx, "observe", gid)
		if err != nil {
			t.Fatal(err)
		}
		victim := before.session(gid)
		if err := checkNativeOpenSession(victim, identity, meta); err != nil {
			t.Fatal(err)
		}
		armed.Store(true)
		silenced := time.Now()
		var after nativeMDSSessionsReceipt
		for {
			if after, err = nativeControl.request(ctx, "observe", gid); err != nil {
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
		e := describeMDSSession("G-autoclosed", identity, sG)
		e.Metadata, e.EvictionToLostMillis = meta, time.Since(silenced).Milliseconds()
		sessions = append(sessions, e)
		t.Logf("silent session evicted after %s; local state %d err %v", evicted.Round(time.Second), sG.Status().State, sG.Err())
		if sG.Status().State != mds.SessionLost || sG.Err() == nil || errors.Is(sG.Err(), mds.ErrSessionClosed) || evicted < 25*time.Second {
			t.Fatal("an autoclosed session was not Lost", sG.Status().State, sG.Err(), evicted)
		}
	}) {
		return
	}

	if !leaf("reclaim_evicts_the_target_session", func(t *testing.T, ctx context.Context) {
		victimClient, victimConn, _ := newClient(t, ctx, "G", identity, freshKey)
		reclaimClient, reclaimConn, _ := newClient(t, ctx, "H", identity, freshKey)
		victimGID, reclaimGID := victimClient.Snapshot().GlobalID, reclaimClient.Snapshot().GlobalID
		victimUUID, reclaimUUID := "ceph-msgr-reclaim-victim-"+prefix, "ceph-msgr-reclaim-taker-"+prefix
		victimMeta, reclaimMeta := metadata("-g"), metadata("-h")
		victimMeta["uuid"], reclaimMeta["uuid"] = victimUUID, reclaimUUID
		victim, err := victimConn.OpenSession(ctx, mds.SessionOptions{Metadata: victimMeta, RenewInterval: 2 * time.Second})
		if err != nil {
			t.Fatal("open reclaim target session", err)
		}
		closeLater(t, victim)
		taker, err := reclaimConn.OpenSession(ctx, mds.SessionOptions{Metadata: reclaimMeta, RenewInterval: 2 * time.Second})
		if err != nil {
			t.Fatal("open reclaiming session", err)
		}
		closeLater(t, taker)
		before, err := nativeControl.request(ctx, "observe", victimGID, reclaimGID)
		if err != nil {
			t.Fatal(err)
		}
		victimNative := before.session(victimGID)
		if err := checkNativeOpenSession(victimNative, identity, victimMeta); err != nil {
			t.Fatal(err)
		}
		if err := checkNativeOpenSession(before.session(reclaimGID), identity, reclaimMeta); err != nil {
			t.Fatal(err)
		}
		// Reclaiming a uuid no session carries: the MDS answers 0 with no address
		// (the native client reports ENOENT) and changes nothing.
		e := describeMDSSession("H-reclaim-miss", identity, taker)
		missing, err := taker.Reclaim(ctx, "ceph-msgr-reclaim-absent-"+prefix)
		if err != nil || missing.Result != 0 || len(missing.Addresses) != 0 {
			sessions = append(sessions, e)
			t.Fatal("reclaim of an absent uuid", missing, err)
		}
		afterMiss, err := nativeControl.request(ctx, "observe", victimGID, reclaimGID)
		if err != nil {
			t.Fatal(err)
		}
		if afterMiss.session(victimGID) == nil || afterMiss.session(reclaimGID) == nil || afterMiss.blocked(victimNative.Address) != nil {
			t.Fatal("an absent-uuid reclaim changed native state")
		}
		requested := time.Now()
		reply, err := taker.Reclaim(ctx, victimUUID)
		if err != nil {
			sessions = append(sessions, e)
			t.Fatal("reclaim of the target session", err)
		}
		e.Metadata = reclaimMeta
		e.EvictionToLostMillis = time.Since(requested).Milliseconds()
		t.Logf("reclaim reply: result=%d epoch=%d addresses=%+v native victim address=%s", reply.Result, reply.Epoch, reply.Addresses, victimNative.Address)
		sessions = append(sessions, e)
		if reply.Result != 0 || reply.Epoch == 0 || len(reply.Addresses) != 1 || reply.Addresses[0].Endpoint.Port() != 0 || reply.Addresses[0].Nonce == 0 || !strings.Contains(victimNative.Address, reply.Addresses[0].Endpoint.Addr().String()) || !strings.Contains(victimNative.Address, fmt.Sprint(reply.Addresses[0].Nonce)) {
			t.Fatal("reclaim reply does not identify the evicted session", reply)
		}
		after, err := nativeControl.request(ctx, "observe", victimGID, reclaimGID)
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
		if still, err := nativeControl.request(ctx, "observe", reclaimGID); err != nil || still.session(reclaimGID) == nil {
			t.Fatal("FINISH disturbed the reclaiming session", err)
		}
	}) {
		return
	}

	t.Run("mds_only_dials", func(t *testing.T) {
		for _, r := range dialRecords {
			if r.dials.OSD.Load() != 0 || r.dials.MDS.Load() != 1 {
				t.Fatal("session client dialed an OSD or redialed the MDS", r.name, r.dials.MDS.Load(), r.dials.OSD.Load())
			}
		}
		// Two of them (O and P) belong to the CHARMAP admission leaf and three
		// (Q, R and S) to the withheld-feature refusals.
		if len(dialRecords) != 20 {
			t.Fatal("unexpected number of session clients", len(dialRecords))
		}
	})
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
