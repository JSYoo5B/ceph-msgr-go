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
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// CEPH_STAT_RSTAT (CEPH_CAP_FILE_WREXTEND): a getattr asking for it requires
// the authoritative MDS (Server::handle_client_getattr), so a non-auth rank
// forwards it.
const cephStatRStat = cephCapFileWRExtend

type nativeMDSCephFSRanksPlan struct {
	Directory    string   `json:"directory"`
	Forward      string   `json:"forward"`
	ForwardFile  string   `json:"forward_file"`
	Migrate      string   `json:"migrate"`
	MigrateFiles []string `json:"migrate_files"`
	// The standby-replay extension's directories.
	Chain         string   `json:"chain"`
	ChainFiles    []string `json:"chain_files"`
	Inflight      string   `json:"inflight"`
	InflightFiles []string `json:"inflight_files"`
	Replayed      string   `json:"replayed"`
	ReplayedFiles []string `json:"replayed_files"`
	// The two-rank plan's charmap directory; nil in the standby-replay
	// extension.
	Charmap *struct {
		Dir           string `json:"dir"`
		Normalization string `json:"normalization"`
		Seed          string `json:"seed"`
		Entry         string `json:"entry"`
	} `json:"charmap"`
}

// ranksCharmapWireNames is this test's consumer name policy for the plan's
// charmap entries in a case-insensitive NFKC/UTF-8 directory: the NFKC, fully
// case-folded name a stock client sends (Client::_wrap_name). The stock
// client's listing checks it.
var ranksCharmapWireNames = map[string]string{"\uff32\uff41\uff4e\uff4b-\uff3a\uff45\uff52\uff4f": "rank-zero", "\uff32\uff41\uff4e\uff4b-\uff2f\uff4e\uff45": "rank-one"}

type nativeMDSCephFSRanksDaemon struct {
	Name        string `json:"name"`
	GID         uint64 `json:"gid"`
	Rank        int32  `json:"rank"`
	State       string `json:"state"`
	Incarnation int32  `json:"incarnation"`
	Endpoint    string `json:"endpoint"`
	Nonce       uint32 `json:"nonce"`
}

func (d *nativeMDSCephFSRanksDaemon) same(o *nativeMDSCephFSRanksDaemon) bool {
	return d != nil && o != nil && d.Name == o.Name && d.GID == o.GID && d.Rank == o.Rank && d.Incarnation == o.Incarnation && d.Endpoint == o.Endpoint && d.Nonce == o.Nonce
}

func (d *nativeMDSCephFSRanksDaemon) target(fscid, rank int32) mds.Target {
	return mds.Target{FilesystemID: fscid, Rank: rank, Address: fmt.Sprintf("v2:%s/%d", d.Endpoint, d.Nonce)}
}

type nativeMDSCephFSRanksTopology struct {
	FSMapEpoch    uint32                        `json:"fsmap_epoch"`
	MDSMapEpoch   uint32                        `json:"mdsmap_epoch"`
	MaxMDS        int                           `json:"max_mds"`
	In            []int                         `json:"in"`
	Failed        []int                         `json:"failed"`
	Ranks         []*nativeMDSCephFSRanksDaemon `json:"ranks"`
	Daemons       []nativeMDSCephFSRanksDaemon  `json:"daemons"`
	Standbys      []nativeMDSCephFSRanksDaemon  `json:"owned_standbys"`
	Followers     []nativeMDSCephFSRanksDaemon  `json:"standby_replay"`
	OtherStandbys int                           `json:"other_standbys"`
}

// nativeMDSCephFSRanksShape is the steady topology of one profile: the number
// of active ranks and whether the one spare follows rank 0 (standby replay).
type nativeMDSCephFSRanksShape struct {
	Ranks  int  `json:"ranks"`
	Follow bool `json:"follow"`
}

// spare returns the one spare daemon: the standby or the follower.
func (t nativeMDSCephFSRanksTopology) spare() *nativeMDSCephFSRanksDaemon {
	if len(t.Standbys) == 1 && len(t.Followers) == 0 {
		return &t.Standbys[0]
	}
	if len(t.Followers) == 1 && len(t.Standbys) == 0 {
		return &t.Followers[0]
	}
	return nil
}

// stable reports two active ranks and one standby on three distinct daemons.
func (t nativeMDSCephFSRanksTopology) stable() bool {
	return t.stableAs(nativeMDSCephFSRanksShape{Ranks: 2})
}

// stableAs reports shape.Ranks active ranks and one spare on distinct
// daemons: a standby, or with Follow a standby-replay follower of rank 0.
func (t nativeMDSCephFSRanksTopology) stableAs(shape nativeMDSCephFSRanksShape) bool {
	in := make([]int, shape.Ranks)
	for rank := range in {
		in[rank] = rank
	}
	spare := t.spare()
	if t.MaxMDS != shape.Ranks || !slices.Equal(t.In, in) || len(t.Failed) != 0 || len(t.Ranks) != shape.Ranks || spare == nil || (len(t.Followers) == 1) != shape.Follow || t.OtherStandbys != 0 {
		return false
	}
	names := map[string]bool{}
	for rank, d := range append(slices.Clone(t.Ranks), spare) {
		want, wantRank := "up:active", rank
		if rank == shape.Ranks {
			want, wantRank = "up:standby", -1
			if shape.Follow {
				want, wantRank = "up:standby-replay", 0
			}
		}
		if d == nil || names[d.Name] || d.State != want || d.GID == 0 || d.Nonce == 0 || d.Endpoint == "" || wantRank >= 0 && int(d.Rank) != wantRank {
			return false
		}
		names[d.Name] = true
	}
	return true
}

func (t nativeMDSCephFSRanksTopology) sameAs(o nativeMDSCephFSRanksTopology) bool {
	a, b := t.spare(), o.spare()
	if len(t.Ranks) < 2 || len(t.Ranks) != len(o.Ranks) || a == nil || b == nil {
		return false
	}
	for rank := range t.Ranks {
		if !t.Ranks[rank].same(o.Ranks[rank]) {
			return false
		}
	}
	return a.Name == b.Name && a.GID == b.GID && a.Nonce == b.Nonce && a.State == b.State
}

type nativeMDSCephFSRanksSubtree struct {
	Path            string `json:"path"`
	DirFrag         string `json:"dirfrag"`
	IsAuth          bool   `json:"is_auth"`
	AuthFirst       int    `json:"auth_first"`
	AuthSecond      int    `json:"auth_second"`
	ExportPin       int    `json:"export_pin"`
	ExportPinTarget int    `json:"export_pin_target"`
}

type nativeMDSCephFSRanksCounters struct {
	Forward        uint64 `json:"forward"`
	Exported       uint64 `json:"exported"`
	ExportedInodes uint64 `json:"exported_inodes"`
	Imported       uint64 `json:"imported"`
	ImportedInodes uint64 `json:"imported_inodes"`
}

type nativeMDSCephFSRanksView struct {
	Rank         int32                         `json:"rank"`
	Name         string                        `json:"name"`
	GID          uint64                        `json:"gid"`
	DaemonEpoch  uint32                        `json:"daemon_mdsmap_epoch"`
	Sessions     []nativeMDSSession            `json:"sessions"`
	Subtrees     []nativeMDSCephFSRanksSubtree `json:"subtrees"`
	SubtreeCount int                           `json:"subtree_count"`
	Counters     nativeMDSCephFSRanksCounters  `json:"counters"`
}

func (v nativeMDSCephFSRanksView) session(gid uint64) *nativeMDSSession {
	for i := range v.Sessions {
		if v.Sessions[i].ID == gid {
			return &v.Sessions[i]
		}
	}
	return nil
}

func (v nativeMDSCephFSRanksView) subtree(path string) *nativeMDSCephFSRanksSubtree {
	for i := range v.Subtrees {
		if v.Subtrees[i].Path == path {
			return &v.Subtrees[i]
		}
	}
	return nil
}

type nativeMDSCephFSRanksPin struct {
	Kind           string `json:"kind"`
	RequestID      int64  `json:"request_id"`
	Target         string `json:"target"`
	Path           string `json:"path"`
	Inode          uint64 `json:"inode"`
	Previous       string `json:"previous"`
	Value          string `json:"value"`
	State          string `json:"state"`
	SetterGlobalID uint64 `json:"setter_global_id"`
	Readback       string `json:"readback"`
	ReaderGlobalID uint64 `json:"reader_global_id"`
	Error          string `json:"error"`
}

type nativeMDSCephFSRanksPlacement struct {
	Target       string `json:"target"`
	Path         string `json:"path"`
	Rank         int32  `json:"rank"`
	Converged    bool   `json:"converged"`
	Polls        int    `json:"polls"`
	WaitedMillis int64  `json:"waited_ms"`
}

type nativeMDSCephFSRanksTakeover struct {
	State          string                        `json:"state"`
	Armed          nativeMDSCephFSRanksDaemon    `json:"armed"`
	Standby        nativeMDSCephFSRanksDaemon    `json:"standby"`
	Rank1          nativeMDSCephFSRanksDaemon    `json:"rank1"`
	Others         []nativeMDSCephFSRanksDaemon  `json:"other_ranks"`
	Follow         bool                          `json:"follow"`
	ArmedAddresses []string                      `json:"armed_blocklist_addresses"`
	Output         string                        `json:"native_output"`
	Error          string                        `json:"error"`
	FireStartedUTC string                        `json:"fire_started_utc"`
	FiredUTC       string                        `json:"fired_utc"`
	Adopted        *nativeMDSCephFSRanksTopology `json:"adopted"`
	AdoptedUTC     string                        `json:"adopted_utc"`
	AdoptPolls     int                           `json:"adopt_polls"`
	OldFencing     []nativeMDSSessionsBlock      `json:"old_incarnation_blocklist"`
}

type nativeMDSCephFSRanksStatus struct {
	Topology       nativeMDSCephFSRanksTopology `json:"topology"`
	ArmedPresent   bool                         `json:"armed_gid_present"`
	ArmedBlocklist []nativeMDSSessionsBlock     `json:"armed_blocklist"`
}

type nativeMDSCephFSRanksNative struct {
	Action         string                 `json:"action"`
	Path           string                 `json:"path"`
	NativeGlobalID uint64                 `json:"native_global_id"`
	Stat           *nativeMDSCephFSStat   `json:"stat"`
	Pin            *string                `json:"pin"`
	PinSet         *string                `json:"pin_set"`
	Entries        []nativeMDSCephFSEntry `json:"entries"`
	// Flock is the held-lock takeover's probe.
	Flock *nativeMDSCephFSFlockProbe `json:"flock"`
}

type nativeMDSCephFSRanksReplayEnable struct {
	State        string                        `json:"state"`
	Standby      nativeMDSCephFSRanksDaemon    `json:"standby"`
	Output       string                        `json:"native_output"`
	Error        string                        `json:"error"`
	StartedUTC   string                        `json:"started_utc"`
	AppliedUTC   string                        `json:"applied_utc"`
	FollowingUTC string                        `json:"following_utc"`
	Polls        int                           `json:"polls"`
	WaitedMillis int64                         `json:"waited_ms"`
	Follower     *nativeMDSCephFSRanksDaemon   `json:"follower"`
	Topology     *nativeMDSCephFSRanksTopology `json:"topology"`
}

type nativeMDSCephFSRanksRuntime struct {
	Kind            string `json:"kind"`
	Name            string `json:"name"`
	Value           string `json:"value"`
	Baseline        string `json:"baseline"`
	Daemon          string `json:"daemon"`
	GID             uint64 `json:"gid"`
	State           string `json:"state"`
	Readback        string `json:"readback"`
	RestoreReadback string `json:"restore_readback"`
	Error           string `json:"error"`
}

type nativeMDSCephFSRanksHistoryCoverage struct {
	Size, Duration uint64
	TotalOps       int
}

type nativeMDSCephFSRanksReceipt struct {
	Source          string                               `json:"source_commit"`
	Token           string                               `json:"token"`
	RequestID       int64                                `json:"request_id"`
	Action          string                               `json:"action"`
	Target          string                               `json:"target"`
	Value           string                               `json:"value"`
	GlobalID        uint64                               `json:"global_id"`
	FSID            string                               `json:"fsid"`
	FSCID           int32                                `json:"fscid"`
	FSName          string                               `json:"fs_name"`
	Topology        *nativeMDSCephFSRanksTopology        `json:"topology"`
	IdentityChecked bool                                 `json:"identity_checked"`
	Views           []nativeMDSCephFSRanksView           `json:"views"`
	Blocklist       []nativeMDSSessionsBlock             `json:"blocklist"`
	Native          *nativeMDSCephFSRanksNative          `json:"native"`
	Charmap         *nativeMDSCephFSCharmapOutput        `json:"charmap_native"`
	Processes       json.RawMessage                      `json:"native_processes,omitempty"`
	Pin             *nativeMDSCephFSRanksPin             `json:"pin"`
	Placement       *nativeMDSCephFSRanksPlacement       `json:"placement"`
	Takeover        *nativeMDSCephFSRanksTakeover        `json:"takeover"`
	Mutation        *nativeMDSCephFSMutation             `json:"mutation"`
	Status          *nativeMDSCephFSRanksStatus          `json:"status"`
	ReplayEnable    *nativeMDSCephFSRanksReplayEnable    `json:"replay_enable"`
	Runtime         *nativeMDSCephFSRanksRuntime         `json:"runtime"`
	HistoricOps     []nativeMDSCephFSHistoricOp          `json:"historic_ops"`
	InFlightOps     []nativeMDSCephFSHistoricOp          `json:"ops_in_flight"`
	OpsDaemon       *nativeMDSCephFSRanksDaemon          `json:"ops_daemon"`
	HistoryCoverage *nativeMDSCephFSRanksHistoryCoverage `json:"history_coverage"`
	Inode           *nativeMDSCephFSRanksInode           `json:"inode"`
	Complete        bool                                 `json:"complete"`
	Error           string                               `json:"error"`
	ElapsedMillis   int64                                `json:"elapsed_ms"`
	ObservedUTC     string                               `json:"observed_utc"`
}

func (r nativeMDSCephFSRanksReceipt) view(rank int32) *nativeMDSCephFSRanksView {
	for i := range r.Views {
		if r.Views[i].Rank == rank {
			return &r.Views[i]
		}
	}
	return nil
}

type nativeMDSCephFSRanksOracle struct {
	Source            string                       `json:"source_commit"`
	Token             string                       `json:"token"`
	FSID              string                       `json:"fsid"`
	FSCID             int32                        `json:"fscid"`
	FSName            string                       `json:"fs_name"`
	ClientIdentity    string                       `json:"client_identity"`
	NativeIdentity    string                       `json:"native_identity"`
	ClientCaps        map[string]string            `json:"client_caps"`
	NativeCaps        map[string]string            `json:"native_caps"`
	Plan              nativeMDSCephFSRanksPlan     `json:"plan"`
	BaselineBlocklist []nativeMDSSessionsBlock     `json:"baseline_blocklist"`
	Topology          nativeMDSCephFSRanksTopology `json:"topology"`
	Shape             nativeMDSCephFSRanksShape    `json:"shape"`
	Extension         bool                         `json:"standby_replay_extension"`
}

// mdsCephFSRanksControl drives the closed fixture control of this test. One
// request is outstanding at a time; the fixture slot is single-entry.
type mdsCephFSRanksControl struct {
	mu       sync.Mutex
	dir      string
	oracle   nativeMDSCephFSRanksOracle
	topology nativeMDSCephFSRanksTopology
	shape    nativeMDSCephFSRanksShape
	last     int64
	goGID    uint64
	receipts []nativeMDSCephFSRanksReceipt
}

func (x *mdsCephFSRanksControl) request(ctx context.Context, action string, args ...string) (nativeMDSCephFSRanksReceipt, error) {
	x.mu.Lock()
	defer x.mu.Unlock()
	ctx, stop := context.WithTimeout(ctx, 120*time.Second)
	defer stop()
	var result nativeMDSCephFSRanksReceipt
	path := filepath.Join(x.dir, "mds-cephfs-ranks-result.json")
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return result, err
	}
	if err := testcluster.RequestControl(ctx, x.dir, "mds-cephfs-ranks", "mds-cephfs-ranks-completed", append([]string{x.oracle.Token, action}, args...)...); err != nil {
		return result, err
	}
	if err := readMDSFreshJSON(path, &result); err != nil {
		return result, err
	}
	x.receipts = append(x.receipts, result)
	o := x.oracle
	if result.Source == "" || result.Source != o.Source || result.Token != o.Token || result.RequestID <= x.last || result.Action != action || result.FSID != o.FSID || result.FSCID != o.FSCID ||
		result.FSName != o.FSName || !result.Complete || result.Error != "" {
		return result, fmt.Errorf("native MDS CephFS ranks receipt scope differs: %s", result.Error)
	}
	x.last = result.RequestID
	switch action {
	case "takeover-fire", "takeover-status":
		if result.Takeover == nil || result.Takeover.Armed.GID != x.topology.Ranks[0].GID || action == "takeover-status" && result.Status == nil {
			return result, errors.New("native MDS CephFS ranks takeover receipt is incomplete")
		}
		return result, nil
	case "takeover-adopt":
		r := result.Takeover
		if r == nil || r.State != "adopted" || r.Adopted == nil || result.Topology == nil || !r.Adopted.sameAs(*result.Topology) || !r.Adopted.stableAs(x.shape) {
			return result, errors.New("native MDS CephFS ranks takeover adoption receipt differs")
		}
		old, adopted := x.topology, *r.Adopted
		oldSpare, newSpare := old.spare(), adopted.spare()
		others := len(adopted.Ranks) == len(old.Ranks)
		for rank := 1; others && rank < len(old.Ranks); rank++ {
			others = adopted.Ranks[rank].same(old.Ranks[rank])
		}
		if adopted.Ranks[0].Name != oldSpare.Name || adopted.Ranks[0].GID != oldSpare.GID || adopted.Ranks[0].Incarnation == old.Ranks[0].Incarnation ||
			!others || newSpare.Name != old.Ranks[0].Name || newSpare.GID == old.Ranks[0].GID {
			return result, errors.New("adopted topology is not the spare's takeover of rank 0")
		}
		x.topology = adopted
	case "replay-enable":
		r := result.ReplayEnable
		follow := nativeMDSCephFSRanksShape{Ranks: x.shape.Ranks, Follow: true}
		old := x.topology.spare()
		if r == nil || r.State != "following" || r.Follower == nil || r.Topology == nil || result.Topology == nil || !r.Topology.stableAs(follow) || !result.Topology.sameAs(*r.Topology) ||
			old == nil || r.Follower.Name != old.Name || r.Follower.GID != old.GID || r.Follower.Rank != 0 || r.Follower.State != "up:standby-replay" {
			return result, errors.New("native MDS CephFS ranks standby-replay receipt differs")
		}
		for rank := range x.topology.Ranks {
			if !r.Topology.Ranks[rank].same(x.topology.Ranks[rank]) {
				return result, errors.New("standby replay changed an active rank")
			}
		}
		x.shape, x.topology = follow, *r.Topology
	}
	if !result.IdentityChecked || result.Topology == nil || !result.Topology.sameAs(x.topology) || !result.Topology.stableAs(x.shape) {
		return result, errors.New("native MDS CephFS ranks receipt lacks its identity proof or names other daemons")
	}
	switch action {
	case "observe":
		if strconv.FormatUint(result.GlobalID, 10) != args[0] || len(result.Views) != x.shape.Ranks {
			return result, errors.New("native MDS CephFS ranks observation scope differs")
		}
		// The fixture proves each daemon's applied epoch after the views; a
		// view may predate a later map epoch.
		for rank, v := range result.Views {
			d := result.Topology.Ranks[rank]
			if v.Rank != int32(rank) || v.Name != d.Name || v.GID != d.GID || v.Sessions == nil || v.DaemonEpoch == 0 {
				return result, errors.New("native MDS CephFS ranks view names another daemon")
			}
		}
	case "stat":
		if result.Native == nil || result.Native.Stat == nil || result.Native.NativeGlobalID == 0 || result.Native.NativeGlobalID == x.goGID {
			return result, errors.New("native CephFS ranks stat missing or bound to the Go client")
		}
	case "pin", "pin-restore":
		p := result.Pin
		if p == nil || p.Target != args[0] || (p.State != "applied" && p.State != "unchanged") || p.Readback != p.Value || action == "pin" && p.Value != args[1] {
			return result, errors.New("native MDS CephFS ranks pin receipt differs")
		}
		if p.State == "applied" && (p.SetterGlobalID == 0 || p.ReaderGlobalID == 0 || p.SetterGlobalID == p.ReaderGlobalID) {
			return result, errors.New("native MDS CephFS ranks pin readback is not independent of the setting mount")
		}
	case "placement":
		if result.Placement == nil || result.Placement.Target != args[0] || strconv.Itoa(int(result.Placement.Rank)) != args[1] || len(result.Views) != x.shape.Ranks {
			return result, errors.New("native MDS CephFS ranks placement receipt differs")
		}
	case "takeover-arm":
		r := result.Takeover
		if r == nil || r.State != "armed" || !r.Armed.same(x.topology.Ranks[0]) || !r.Rank1.same(x.topology.Ranks[1]) || r.Standby.GID != x.topology.spare().GID || r.Follow != x.shape.Follow ||
			len(r.ArmedAddresses) == 0 {
			return result, errors.New("native MDS CephFS ranks takeover arm receipt differs")
		}
	case "list":
		if result.Native == nil || result.Native.Entries == nil || result.Native.NativeGlobalID == 0 || result.Native.NativeGlobalID == x.goGID {
			return result, errors.New("native CephFS ranks listing missing or bound to the Go client")
		}
	case "ops", "ops-in-flight":
		rank, _ := strconv.Atoi(args[0])
		ops := result.HistoricOps
		if action == "ops-in-flight" {
			ops = result.InFlightOps
		}
		if result.OpsDaemon == nil || !result.OpsDaemon.same(x.topology.Ranks[rank]) || strconv.FormatUint(result.GlobalID, 10) != args[1] || ops == nil {
			return result, errors.New("native MDS CephFS ranks op tracker receipt differs")
		}
		if action == "ops" {
			h := result.HistoryCoverage
			if h == nil || h.Size != 256 || h.Duration != 600 || h.TotalOps < len(ops) || h.TotalOps >= int(h.Size) {
				return result, errors.New("native MDS CephFS ranks history coverage differs")
			}
		}
	case "inode":
		rank, _ := strconv.Atoi(args[0])
		in := result.Inode
		if in == nil || in.Rank != int32(rank) || !in.Daemon.same(x.topology.Ranks[rank]) || strconv.FormatUint(in.Ino, 10) != args[1] || in.Locks == nil ||
			(in.ForwardAllToAuth != "true" && in.ForwardAllToAuth != "false") {
			return result, errors.New("native MDS CephFS ranks inode receipt differs")
		}
	case "log-pause", "log-resume":
		r, d := result.Runtime, x.topology.Ranks[0]
		want := map[string]string{"log-pause": "applied", "log-resume": "restored"}[action]
		if r == nil || r.Kind != "log-pause" || r.State != want || r.Daemon != d.Name || r.GID != d.GID || action == "log-pause" && r.Readback != "true" ||
			action == "log-resume" && r.RestoreReadback != r.Baseline {
			return result, errors.New("native MDS CephFS ranks journal pause receipt differs")
		}
	}
	return result, nil
}

// ranksRequestEvidence is one Go request and, after a forward, its
// resubmission to the destination rank.
type ranksRequestEvidence struct {
	Name               string
	Rank               int32
	Op                 uint32
	Transaction        uint64
	Forward            uint32
	MDSMapEpoch        uint32
	ForwardedTo        int32  `json:",omitempty"`
	ForwardedCount     int32  `json:",omitempty"`
	MustResend         bool   `json:",omitempty"`
	ForwardedMicros    int64  `json:",omitempty"`
	ResubmittedAs      uint64 `json:",omitempty"`
	FirstSafe          bool
	FirstResult        int32
	FirstArrival       uint64
	FirstMicros        int64
	FlushRequested     bool
	SafeResult         int32
	SafeArrival        uint64
	SafeMicros         int64
	IsDentry, IsTarget bool
	DentryName         string `json:",omitempty"`
	TargetIno          uint64 `json:",omitempty"`
	TargetCapID        uint64 `json:",omitempty"`
	TargetCaps         string `json:",omitempty"`
	PushBefore         uint64
	PushAfter          uint64
	Error              string `json:",omitempty"`
}

// ranksMigrationEvidence is one subtree migration seen by both sides.
type ranksMigrationEvidence struct {
	Target                        string
	FromRank, ToRank              int32
	Pin                           *nativeMDSCephFSRanksPin
	Placement                     *nativeMDSCephFSRanksPlacement
	CountersBefore, CountersAfter [2]nativeMDSCephFSRanksCounters
	NumCapsBefore, NumCapsAfter   [2]int64
	SubtreesAfter                 [2][]nativeMDSCephFSRanksSubtree
	PushBefore, PushAfter         [2]uint64
	Exports, Imports              []cephfsMigrationEvent
	Flushes                       []cephfsFlushEvent
	MigratedInodes                []uint64
	// HandledFirst names, per migrated inode, whether the agents handled the
	// EXPORT or the IMPORT first (they arrive on two connections).
	HandledFirst                    map[uint64]string
	AgentCapsBefore, AgentCapsAfter map[string][]cephfsCap
}

type ranksTakeoverEvidence struct {
	Armed, Standby, Rank1    nativeMDSCephFSRanksDaemon
	FireStarted, FireAcked   time.Time
	LostAt                   time.Time
	LostAfterFireMillis      int64
	ResumeError              recoveryErrorChain
	ResumesBeforeLost        uint64
	LostGeneration           uint64
	LostPushSequence         uint64
	Timeline                 []ranksStatusSample
	ReconnectState           string
	ReconnectTarget          mds.Target
	ReconnectCaps            []cephmds.CapReconnect
	ReconnectRealms          []cephmds.RealmReconnect
	ReconnectStarted         time.Time
	ReconnectAfterFireMillis int64
	ReconnectMicros          int64
	ReconnectError           recoveryErrorChain
	Reopened                 *mdsSessionEvidence
	ReconnectedFrom          uint64
	ActiveAfterFireMillis    int64
	Adopted                  *nativeMDSCephFSRanksTopology
	OldFencing               []nativeMDSSessionsBlock
	Rank0Before, Rank0After  *nativeMDSSession
	Rank1Before, Rank1After  *nativeMDSSession
	Rank1Status              [2]mds.SessionStatus
	Rank1Resumes             [2]uint64
	Rank1PushDuring          uint64
	PostReconnect            *ranksRequestEvidence
	MDSDials                 []recoveryDial
}

type ranksStatusSample struct {
	AfterFireMillis int64
	FSMapEpoch      uint32
	Rank0, Rank1    *nativeMDSCephFSRanksDaemon
	Standbys        []nativeMDSCephFSRanksDaemon
	Failed          []int
	ArmedPresent    bool
	ArmedBlocklist  []nativeMDSSessionsBlock
}

// TestCephMDSCephFSRanksIntegration accepts one Go client's CephFS sessions
// with two active MDS ranks of one filesystem: explicit per-rank targets, a
// request forward answered by resubmitting to the destination rank, the
// capability EXPORT/IMPORT of a subtree migration between the ranks, and a
// standby takeover of rank 0 followed by a CephFS reconnect to the new daemon,
// against live Tentacle daemons with native oracles. Both sessions share one
// GlobalID and address instance. A forward resolves the call as
// mds.RequestForwardedError without ending the session; FLUSHMSG precedes each
// EXPORT, and EXPORT and IMPORT of one cap arrive on different connections in
// either order.
//
// CHARMAP with two ranks: the stock client marks a Go-created directory
// case-insensitive (NFKC) and creates a seed subdirectory in it, and the
// directory is then pinned to rank 1, so its inode stays with rank 0 and
// rank 1 holds the fragment. Both daemons' `dump inode` prove that placement
// and report mds_forward_all_requests_to_auth false. Rank 0 reports the
// charmap in a GETATTR InodeStat and issues Fs; that reply is held. A default
// session's MKDIR in the directory, sent to rank 0, is forwarded to rank 1
// and resubmitted under the same TID; rank 1 wrlocks the directory's filelock
// and refuses it with -EPERM. The wrlock makes rank 0 revoke the held reply's
// Fs; the cap agent defers that revoke until the reply is applied and then
// acknowledges it (unacknowledged, it left the filelock in sync->mix and
// a GETATTR on rank 1 waited without a reply). A GETATTR sent to rank 1 is
// answered from its replica, without a forward, with the same charmap; the
// same GETATTR with CEPH_STAT_RSTAT is forwarded to rank 0 and answered there
// under the same TID; and the fwd directory, placed the same way without a
// charmap, answers GETATTR on both ranks. Each of these requests is matched by
// TID in the daemons' historic ops. A second Go client with
// the CHARMAP opt-in opens a session on rank 1 only, which records its bit
// 22, and creates a subdirectory there under the consumer's wire name with
// the original as the alternate name; the subdirectory inherits the charmap.
// The stock client lists exactly the seed and that subdirectory by their
// original spellings, with their inodes and the inherited charmap. The
// default session's GETVXATTR (it declares no op_getvxattr) of the three
// charmap values, on rank 0 for the directory and on rank 1 for the
// subdirectory, equals the stock client's. The opt-in session removes both
// subdirectories and closes.
//
// Not exercised: migration back to rank 0, takeover of rank 1, caps of dirty
// files across a migration, a charmap set after the fragment moved (a
// fragment moves only when nonempty, and a charmap is set only on an empty
// directory), a filesystem that requires CHARMAP with several ranks, and the
// charmap across the takeover.
//
//ceph:cluster key_type=aes connection_mode=crc runtime=host osd=1 osd_store=bluestore mds_fresh=1 mds_cephfs_ranks=1
//ceph:cluster ip_family=6 osd=1 mds_fresh=1 mds_cephfs_ranks=1
//scenario:covers CLIENT to MDS/CephFS
//scenario:covers Daemon-to-daemon
func TestCephMDSCephFSRanksIntegration(t *testing.T) {
	sc := &ranksScenario{}

	if nativeProfile().MDSCephFSRanks != "1" {
		t.Skip("set CEPH_MSGR_TEST_MDS_CEPHFS_RANKS=1 for owned multi-rank CephFS acceptance")
	}
	dir := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if dir == "" || !nativeProfile().freshLegacyMDS() || nativeProfile().MDSCommands == "1" || nativeProfile().MDSSessions == "1" ||
		nativeProfile().MDSCephFS == "1" || nativeProfile().MDSCephFSRanksReplay == "1" {
		t.Fatal("multi-rank CephFS acceptance requires its owned legacy/no-HASHPSPOOL two-rank fixture")
	}
	var cancel context.CancelFunc
	sc.ctx, cancel = context.WithTimeout(context.Background(), 9*time.Minute)
	t.Cleanup(cancel)

	if err := readMDSFreshJSON(filepath.Join(dir, "mds-cephfs-ranks-oracle.json"), &sc.oracle); err != nil {
		t.Fatal(err)
	}
	if err := readMDSFreshJSON(filepath.Join(dir, "mds-fresh-oracle.json"), &sc.fresh); err != nil {
		t.Fatal(err)
	}
	sc.identity, sc.keyFile = os.Getenv("CEPH_MSGR_MDS_CEPHFS_RANKS_IDENTITY"), os.Getenv("CEPH_MSGR_MDS_CEPHFS_RANKS_KEY_FILE")
	sc.plan, sc.topo = sc.oracle.Plan, sc.oracle.Topology
	_, tokenErr := hex.DecodeString(sc.oracle.Token)
	fsName := sc.fresh.FSName
	if !sc.fresh.matchesSources(t, sc.oracle.Source) || tokenErr != nil || len(sc.oracle.Token) != 32 || sc.oracle.Token != sc.fresh.Token || sc.oracle.FSID != os.Getenv("CEPH_MSGR_FSID") || sc.oracle.FSID != sc.fresh.FSID ||
		sc.oracle.FSCID != sc.fresh.FSCID || sc.oracle.FSName != fsName || sc.identity != "client.mds-cephfs-ranks-"+sc.oracle.Token || sc.oracle.ClientIdentity != sc.identity ||
		sc.oracle.NativeIdentity != "client.mds-cephfs-ranks-native-"+sc.oracle.Token || sc.oracle.ClientCaps["mon"] != "allow r" || sc.oracle.ClientCaps["mds"] != "allow rw fsname="+fsName ||
		sc.oracle.ClientCaps["osd"] != "" || sc.oracle.NativeCaps["mds"] != "allow rwp fsname="+fsName || sc.oracle.NativeCaps["osd"] != "" ||
		sc.plan.Directory != "ceph-msgr-ranks-"+sc.oracle.Token || sc.plan.Forward != "fwd" || sc.plan.ForwardFile != "target" || sc.plan.Migrate != "mig" ||
		!slices.Equal(sc.plan.MigrateFiles, []string{"file-0", "file-1", "file-2"}) || sc.plan.Charmap == nil || sc.plan.Charmap.Dir != "cmap" || sc.plan.Charmap.Normalization != "nfkc" ||
		ranksCharmapWireNames[sc.plan.Charmap.Entry] == "" || ranksCharmapWireNames[sc.plan.Charmap.Seed] == "" || sc.plan.Charmap.Seed == sc.plan.Charmap.Entry || !sc.topo.stable() ||
		sc.topo.Ranks[0].Name != sc.fresh.MDS.Name || sc.topo.Ranks[0].GID != sc.fresh.MDS.GID || sc.topo.Ranks[0].Endpoint != sc.fresh.MDS.Endpoint || sc.topo.Ranks[0].Nonce != sc.fresh.MDS.Nonce {
		t.Fatal("owned multi-rank CephFS oracle, plan, identity or topology differ")
	}
	sc.nativeControl = &mdsCephFSRanksControl{dir: dir, oracle: sc.oracle, topology: sc.topo, shape: nativeMDSCephFSRanksShape{Ranks: 2}}
	sc.metadata = map[string]string{"entity_id": strings.TrimPrefix(sc.identity, "client."), "hostname": "ceph-msgr-go-" + sc.oracle.Token[:8] + "-ranks", "root": "/"}
	sc.options = mds.SessionOptions{Metadata: sc.metadata, RenewInterval: 2 * time.Second, MaxEvents: 1024}
	sc.dirPath = "/" + sc.plan.Directory

	sc.agents = newCephFSRankedAgents()

	sc.dials = newRecoveryDials(false, sc.topo.Ranks[0].Endpoint, sc.topo.Ranks[1].Endpoint, sc.topo.Standbys[0].Endpoint)
	sc.facts = map[string]any{}
	sc.pushes = map[string][2]uint64{}
	sc.caseTimes = map[string]int64{}
	sc.realms = map[uint64]cephmds.SnapRealm{}
	sc.started = time.Now()

	t.Cleanup(func() {
		data, err := json.Marshal(struct {
			Source        string                         `json:"source_commit"`
			Oracle        nativeMDSCephFSRanksOracle     `json:"oracle"`
			Opens         [2]*mdsSessionEvidence         `json:"open"`
			Requests      []*ranksRequestEvidence        `json:"requests"`
			Migrations    []*ranksMigrationEvidence      `json:"migrations"`
			Takeover      ranksTakeoverEvidence          `json:"takeover"`
			Agents        map[string]cephfsAgentSnapshot `json:"capability_agents"`
			Facts         map[string]any                 `json:"facts"`
			PushSequence  map[string][2]uint64           `json:"push_sequence_after_leaf"`
			Native        []nativeMDSCephFSRanksReceipt  `json:"native"`
			Dials         []recoveryDial                 `json:"mds_dials"`
			OSDDials      uint32                         `json:"osd_dials"`
			CaseMillis    map[string]int64               `json:"case_ms"`
			ElapsedMillis int64                          `json:"elapsed_ms"`
		}{testcluster.ReleaseOf(t, "mds").Commit, sc.oracle, sc.opens, sc.requests, sc.migrations, sc.takeover, sc.snapshots(), sc.facts, sc.pushes, sc.nativeControl.receipts, sc.dials.attempts(), sc.dials.OSD.Load(), sc.caseTimes,
			time.Since(sc.started).Milliseconds()})
		if err == nil && len(data) > 12<<20 {
			err = errors.New("MDS CephFS ranks evidence exceeds bound")
		}
		if err == nil {
			err = testcluster.WritePublicEvidence(filepath.Join(dir, "mds-cephfs-ranks-results.json"), data)
		}
		if err != nil {
			t.Error("preserve MDS CephFS ranks public evidence", err)
		}
	})
	leaf := func(name string, run func(t *testing.T)) bool {
		begin := time.Now()
		ok := t.Run(name, run)
		sc.caseTimes[name] = time.Since(begin).Milliseconds()
		var seq [2]uint64
		for rank, s := range sc.sessions {
			if s != nil {
				seq[rank] = s.Status().PushSequence
			}
		}
		sc.pushes[name] = seq
		for label, s := range sc.snapshots() {
			if len(s.Errors) != 0 {
				t.Errorf("capability agent %s errors after %s: %v", label, name, s.Errors)
				return false
			}
		}
		return ok
	}

	// send submits one request to a rank and applies its first reply to that
	// rank's agent. A forward is answered, when allowed, by a new request to
	// the destination rank with the forward count the MDS reported, as the
	// native client resends (Client::handle_client_request_forward).

	sc.client = recoveryClient(t, sc.ctx, sc.identity, sc.keyFile, sc.dials, func(o *control.Options) {
		o.EnableMDS, o.EnableCephFS, o.EnableOSD, o.MaxMDSConnections = true, true, false, 2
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

	if !leaf("open_sessions_on_two_ranks", sc.openSessionsOnTwoRanks) {
		return
	}

	if !leaf("forward_to_pinned_rank_and_resubmit", sc.forwardToPinnedRankAndResubmit) {
		return
	}

	if !leaf("cap_export_import_on_migration", sc.capExportImportOnMigration) {
		return
	}

	sc.hasCharmap = sc.fresh.knows(ceph.CephFSFeatureCharmap) // Reef does not
	if sc.hasCharmap && !leaf("charmap_directory_on_rank_one", sc.charmapDirectoryOnRankOne) {
		return
	}

	if !leaf("standby_takeover_reconnect", sc.standbyTakeoverReconnect) {
		return
	}

	// An MDS command goes to the daemon its explicit target names. The ranks
	// identity's MDS grant is not admin, so a test-only identity with an MDS
	// admin grant (created and removed through the fixture admin's MON auth
	// commands) sends "status" to rank 1 and to the daemon that took over
	// rank 0; each answers as that rank with its own GID.
	if !leaf("commands_follow_rank_targets", sc.commandsFollowRankTargets) {
		return
	}

	t.Run("cleanup_restore_pins_unlink_release_close", sc.cleanupRestorePinsUnlinkReleaseClose)
}

type ranksScenario struct {
	ctx           context.Context
	oracle        nativeMDSCephFSRanksOracle
	fresh         nativeMDSFresh
	identity      string
	keyFile       string
	plan          nativeMDSCephFSRanksPlan
	topo          nativeMDSCephFSRanksTopology
	nativeControl *mdsCephFSRanksControl
	metadata      map[string]string
	options       mds.SessionOptions
	dirPath       string
	requests      []*ranksRequestEvidence
	migrations    []*ranksMigrationEvidence
	takeover      ranksTakeoverEvidence
	opens         [2]*mdsSessionEvidence
	conns         [2]*mds.Connection
	sessions      [2]*mds.Session
	agents        *cephfsRankedAgents
	lostAgents    []*cephfsCapAgent
	dials         *recoveryDials
	facts         map[string]any
	pushes        map[string][2]uint64
	caseTimes     map[string]int64
	realms        map[uint64]cephmds.SnapRealm
	started       time.Time
	epoch         uint32
	client        *control.Client
	gid           uint64
	cephfsNonce   uint32
	dirIno        uint64
	fwdIno        uint64
	targetIno     uint64
	migIno        uint64
	migInos       []uint64
	cmapIno       uint64
	hasCharmap    bool
}

func (sc *ranksScenario) agent(rank int32) *cephfsCapAgent {
	sc.agents.mu.Lock()
	defer sc.agents.mu.Unlock()
	return sc.agents.agents[rank]
}

func (sc *ranksScenario) snapshots() map[string]cephfsAgentSnapshot {
	out := map[string]cephfsAgentSnapshot{}
	for _, rank := range []int32{0, 1} {
		if a := sc.agent(rank); a != nil {
			out[fmt.Sprintf("rank%d", rank)] = a.snapshot()
		}
	}
	for i, a := range sc.lostAgents {
		out[fmt.Sprintf("lost%d", i)] = a.snapshot()
	}
	return out
}

func (sc *ranksScenario) observe(t *testing.T) nativeMDSCephFSRanksReceipt {
	t.Helper()
	r, err := sc.nativeControl.request(sc.ctx, "observe", strconv.FormatUint(sc.nativeControl.goGID, 10))
	if err != nil {
		t.Fatal("native observation", err)
	}
	sc.epoch = r.Topology.MDSMapEpoch
	return r
}

func (sc *ranksScenario) native(t *testing.T, action string, args ...string) nativeMDSCephFSRanksReceipt {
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

func (sc *ranksScenario) send(t *testing.T, rank int32, name string, request mds.Request, forwards int) (mds.Reply, mds.Reply, cephmds.Trace, *ranksRequestEvidence) {
	t.Helper()
	s := sc.sessions[rank]
	request.MDSMapEpoch = sc.epoch
	e := &ranksRequestEvidence{Name: name, Rank: rank, Op: request.Op, Forward: request.Forward, MDSMapEpoch: sc.epoch, PushBefore: s.Status().PushSequence}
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
	var forwarded *mds.RequestForwardedError
	if errors.As(err, &forwarded) {
		e.ForwardedTo, e.ForwardedCount, e.MustResend, e.ForwardedMicros = forwarded.DestinationMDS, forwarded.Forward, forwarded.MustResend, time.Since(begin).Microseconds()
		if forwarded.Transaction != call.Transaction() {
			t.Fatal("forward names another transaction", forwarded)
		}
		if forwards == 0 || forwarded.DestinationMDS < 0 || forwarded.DestinationMDS > 1 || forwarded.DestinationMDS == rank || forwarded.Forward <= int32(request.Forward) {
			e.Error = err.Error()
			t.Fatalf("unexpected forward of %s: %+v", name, forwarded)
		}
		request.Forward = uint32(forwarded.Forward)
		f, safe, trace, next := sc.send(t, forwarded.DestinationMDS, name+" resubmitted", request, forwards-1)
		e.ResubmittedAs = next.Transaction
		return f, safe, trace, next
	}
	if err != nil {
		e.Error = err.Error()
		t.Fatal("first reply", name, err)
	}
	e.FirstMicros, e.FirstSafe, e.FirstResult, e.FirstArrival = time.Since(begin).Microseconds(), first.Safe, first.Result, first.Arrival
	e.IsDentry, e.IsTarget = first.IsDentry, first.IsTarget
	out := cephfsResponse{call: call, first: first}
	consumer := cephfsConsumer{agent: sc.agent(rank)}
	if rank == 0 {
		consumer.realms = sc.realms
	}
	if err := out.apply(consumer, name, e.Op); err != nil {
		e.Error = err.Error()
		t.Fatal(name, err)
	}
	trace := out.trace
	e.DentryName = trace.DentryName
	if trace.Target != nil {
		e.TargetIno, e.TargetCapID, e.TargetCaps = trace.Target.Ino, trace.Target.Cap.CapID, cephCapString(trace.Target.Cap.Caps)
	}
	errSafe := out.complete(waitCtx, s, e.Op)
	safe := out.safe
	e.FlushRequested = out.flushed
	if errSafe != nil {
		e.Error = errSafe.Error()
		t.Fatal(e.Name, errSafe)
	}
	e.SafeMicros, e.SafeResult, e.SafeArrival, e.PushAfter = time.Since(begin).Microseconds(), safe.Result, safe.Arrival, s.Status().PushSequence
	return first, safe, trace, e
}

func (sc *ranksScenario) create(t *testing.T, rank int32, parent uint64, name string) uint64 {
	t.Helper()
	first, safe, trace, e := sc.send(t, rank, "create "+name, mds.Request{Op: cephmds.OpCreate, Flags: cephmds.RequestFlagWantDentry,
		Args: cephfsOpenArgs(cephOpenCreate|cephOpenExclusive|cephOpenReadWrite, 0o644, 0), Path: cephmds.FilePath{Ino: parent, Path: name}}, 0)
	if first.Result != 0 || safe.Result != 0 || trace.Target == nil || !cephfsCreated(first.Extra, trace.Target.Ino) || trace.DentryName != name {
		t.Fatalf("create %s differs: %+v", name, e)
	}
	ino := trace.Target.Ino
	// The created file is open read-write; close it as an application would.
	a := sc.agent(rank)
	a.open(ino, cephFileModeRDWR)
	if _, _, err := a.close(ino, cephFileModeRDWR); err != nil {
		t.Fatal("close created file", name, err)
	}
	return ino
}

func (sc *ranksScenario) mkdir(t *testing.T, rank int32, parent uint64, name string) uint64 {
	t.Helper()
	first, safe, trace, e := sc.send(t, rank, "mkdir "+name, mds.Request{Op: cephmds.OpMkdir, Flags: cephmds.RequestFlagWantDentry, Args: cephfsMkdirArgs(0o40755),
		Path: cephmds.FilePath{Ino: parent, Path: name}}, 0)
	if first.Result != 0 || safe.Result != 0 || trace.Target == nil || trace.DentryName != name {
		t.Fatalf("mkdir %s differs: %+v", name, e)
	}
	return trace.Target.Ino
}

func (sc *ranksScenario) numCaps(r nativeMDSCephFSRanksReceipt) [2]int64 {
	var out [2]int64
	for rank := range out {
		if v := r.view(int32(rank)); v != nil {
			if n := v.session(sc.nativeControl.goGID); n != nil {
				out[rank] = n.Caps
			}
		}
	}
	return out
}

func (sc *ranksScenario) counters(r nativeMDSCephFSRanksReceipt) [2]nativeMDSCephFSRanksCounters {
	var out [2]nativeMDSCephFSRanksCounters
	for rank := range out {
		if v := r.view(int32(rank)); v != nil {
			out[rank] = v.Counters
		}
	}
	return out
}

func (sc *ranksScenario) agentCaps(inos ...uint64) map[string][]cephfsCap {
	out := map[string][]cephfsCap{}
	for _, rank := range []int32{0, 1} {
		for _, ino := range inos {
			if c, ok := sc.agent(rank).cap(ino); ok {
				out[fmt.Sprintf("rank%d", rank)] = append(out[fmt.Sprintf("rank%d", rank)], c)
			}
		}
	}
	return out
}

// migrate pins one owned directory to the other rank and records what both
// sessions and both daemons report until the agents hold the moved caps.
func (sc *ranksScenario) migrate(t *testing.T, target string, from, to int32, inos []uint64) *ranksMigrationEvidence {
	t.Helper()
	e := &ranksMigrationEvidence{Target: target, FromRank: from, ToRank: to}
	sc.migrations = append(sc.migrations, e)
	before := sc.observe(t)
	e.CountersBefore, e.NumCapsBefore = sc.counters(before), sc.numCaps(before)
	marks := [2]int{}
	flushMark := 0
	for _, rank := range []int32{0, 1} {
		e.PushBefore[rank] = sc.sessions[rank].Status().PushSequence
		marks[rank] = len(sc.agent(rank).snapshot().Migrations)
	}
	flushMark = len(sc.agent(from).snapshot().Flushes)
	e.AgentCapsBefore = sc.agentCaps(inos...)
	pin := sc.native(t, "pin", target, strconv.Itoa(int(to)))
	e.Pin = pin.Pin
	placed := sc.native(t, "placement", target, strconv.Itoa(int(to)))
	e.Placement = placed.Placement
	if !placed.Placement.Converged {
		t.Fatalf("subtree %s did not converge on rank %d: %+v", target, to, placed.Views)
	}
	path := sc.dirPath + "/" + target
	for rank := range e.SubtreesAfter {
		e.SubtreesAfter[rank] = placed.view(int32(rank)).Subtrees
	}
	if s := placed.view(to).subtree(path); s == nil || !s.IsAuth || s.AuthFirst != int(to) || s.ExportPin != int(to) {
		t.Fatalf("rank %d does not report the pinned subtree %s: %+v", to, path, s)
	}
	// The agents run asynchronously; wait until both sides of every
	// migrated cap were handled.
	deadline := time.Now().Add(30 * time.Second)
	for {
		done := true
		for _, ino := range inos {
			c0, _ := sc.agent(from).cap(ino)
			c1, _ := sc.agent(to).cap(ino)
			done = done && c0.CapID == 0 && c0.Exported && c1.CapID != 0 && !c1.Exported && !c1.Released
		}
		s0, s1 := sc.agent(from).snapshot(), sc.agent(to).snapshot()
		done = done && s0.Pending == 0 && s1.Pending == 0
		if done || !pollAgain(deadline, 20*time.Millisecond) {
			break
		}
	}
	after := sc.observe(t)
	e.CountersAfter, e.NumCapsAfter = sc.counters(after), sc.numCaps(after)
	for _, rank := range []int32{0, 1} {
		e.PushAfter[rank] = sc.sessions[rank].Status().PushSequence
		for _, m := range sc.agent(rank).snapshot().Migrations[marks[rank]:] {
			switch m.Op {
			case cephmds.CapOpExport:
				e.Exports = append(e.Exports, m)
			case cephmds.CapOpImport:
				e.Imports = append(e.Imports, m)
			}
		}
	}
	e.Flushes = sc.agent(from).snapshot().Flushes[flushMark:]
	e.AgentCapsAfter = sc.agentCaps(inos...)
	e.HandledFirst = map[uint64]string{}
	for _, m := range e.Imports {
		e.MigratedInodes = append(e.MigratedInodes, m.Ino)
	}
	for _, m := range e.Exports {
		if strings.Contains(m.Action, "cap") && strings.Contains(m.Action, "added for rank") {
			e.HandledFirst[m.Ino] = "export"
		} else {
			e.HandledFirst[m.Ino] = "import"
		}
	}
	slices.Sort(e.MigratedInodes)
	return e
}

// checkMigration requires one export and one import per moved cap, each
// naming the other side's cap as its peer, the exporter's FLUSHMSG
// (Migrator::export_frozen flushes the sessions holding caps in the
// subtree) answered before any EXPORT and carrying the session's push
// count, the native counters of one subtree migration, and native num_caps
// moving between the ranks.
func (sc *ranksScenario) checkMigration(t *testing.T, e *ranksMigrationEvidence, inos []uint64) {
	t.Helper()
	if len(e.Flushes) == 0 {
		t.Fatalf("no FLUSHMSG reached the exporting session during the %s migration", e.Target)
	}
	for _, f := range e.Flushes {
		if f.Error != "" || f.Acked.IsZero() || f.Sequence != f.AgentPushes {
			t.Fatalf("FLUSHMSG was not acknowledged with the counted push sequence: %+v", f)
		}
		for _, exp := range e.Exports {
			if exp.Arrival <= f.Arrival {
				t.Fatalf("EXPORT arrived before the exporter's FLUSHMSG: %+v %+v", exp, f)
			}
		}
	}
	want := slices.Sorted(slices.Values(inos))
	if !slices.Equal(e.MigratedInodes, want) || len(e.Exports) != len(want) || len(e.Imports) != len(want) {
		t.Fatalf("cap migration of %s differs: imports %v exports %d, want %v", e.Target, e.MigratedInodes, len(e.Exports), want)
	}
	for _, imp := range e.Imports {
		if imp.Rank != e.ToRank || imp.Peer.MDS != e.FromRank || imp.Peer.CapID == 0 || imp.CapID == 0 {
			t.Fatalf("IMPORT does not name the exporting rank's cap: %+v", imp)
		}
		i := slices.IndexFunc(e.Exports, func(x cephfsMigrationEvent) bool { return x.Ino == imp.Ino })
		if i < 0 {
			t.Fatalf("no EXPORT for imported inode %d", imp.Ino)
		}
		exp := e.Exports[i]
		if exp.Rank != e.FromRank || exp.Peer.MDS != e.ToRank || exp.Peer.CapID != imp.CapID || exp.CapID != imp.Peer.CapID {
			t.Fatalf("EXPORT and IMPORT peers do not name each other: %+v %+v", exp, imp)
		}
		moved, _ := sc.agent(e.ToRank).cap(imp.Ino)
		if moved.CapID != imp.CapID || moved.Issued == 0 {
			t.Fatalf("agent does not hold the imported cap on rank %d: %+v", e.ToRank, moved)
		}
	}
	b, a := e.CountersBefore, e.CountersAfter
	if a[e.FromRank].Exported != b[e.FromRank].Exported+1 || a[e.ToRank].Imported != b[e.ToRank].Imported+1 ||
		a[e.FromRank].ExportedInodes-b[e.FromRank].ExportedInodes != a[e.ToRank].ImportedInodes-b[e.ToRank].ImportedInodes ||
		a[e.FromRank].ExportedInodes-b[e.FromRank].ExportedInodes < uint64(len(want)) {
		t.Fatalf("native migration counters differ: before %+v after %+v", b, a)
	}
	moved := int64(len(want))
	if e.NumCapsAfter[e.FromRank] != e.NumCapsBefore[e.FromRank]-moved || e.NumCapsAfter[e.ToRank] != e.NumCapsBefore[e.ToRank]+moved {
		t.Fatalf("native num_caps did not move %d caps from rank %d to rank %d: before %v after %v", moved, e.FromRank, e.ToRank, e.NumCapsBefore, e.NumCapsAfter)
	}
}

func (sc *ranksScenario) openSessionsOnTwoRanks(t *testing.T) {
	for _, rank := range []int32{0, 1} {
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
	if sc.sessions[0].Status().Generation == sc.sessions[1].Status().Generation {
		t.Fatal("the two rank sessions share a generation")
	}
	r := sc.observe(t)
	addresses := map[string]bool{}
	for rank, v := range r.Views {
		n := v.session(sc.gid)
		if err := checkNativeCephFSSession(n, sc.identity, sc.metadata); err != nil {
			t.Fatal("rank", rank, err)
		}
		if n.Caps != 0 || n.Leases != 0 || !strings.HasSuffix(n.Address, ":0/"+strconv.FormatUint(uint64(sc.cephfsNonce), 10)) {
			t.Fatalf("rank %d native session holds caps or lacks the shared nonce: %+v", rank, n)
		}
		addresses[n.Address] = true
	}
	if len(addresses) != 1 {
		t.Fatal("the two ranks see different client address instances", addresses)
	}
	sc.facts["client"] = map[string]any{"global_id": sc.gid, "cephfs_nonce": sc.cephfsNonce, "native_address": slices.Collect(maps.Keys(addresses))[0]}
	sc.facts["startup_topology"] = r.Topology
}

func (sc *ranksScenario) forwardToPinnedRankAndResubmit(t *testing.T) {
	sc.dirIno = sc.mkdir(t, 0, 1, sc.plan.Directory)
	sc.fwdIno = sc.mkdir(t, 0, sc.dirIno, sc.plan.Forward)
	sc.targetIno = sc.create(t, 0, sc.fwdIno, sc.plan.ForwardFile)
	e := sc.migrate(t, sc.plan.Forward, 0, 1, []uint64{sc.targetIno})
	sc.checkMigration(t, e, []uint64{sc.targetIno})
	before := sc.observe(t)
	// Rank 0 still holds fwd's inode but not its directory fragment, and a
	// getattr with CEPH_STAT_RSTAT needs the authority of the target.
	first, safe, trace, resubmitted := sc.send(t, 0, "lookup "+sc.plan.ForwardFile+" on rank 0", mds.Request{Op: cephmds.OpLookup, Flags: cephmds.RequestFlagWantDentry,
		Args: cephfsGetattrArgs(cephStatAll | cephStatRStat), Path: cephmds.FilePath{Ino: sc.fwdIno, Path: sc.plan.ForwardFile}}, 1)
	original := sc.requests[len(sc.requests)-2]
	if original.Rank != 0 || original.ForwardedTo != 1 || original.ForwardedCount != 1 || !original.MustResend || original.ResubmittedAs != resubmitted.Transaction ||
		resubmitted.Rank != 1 || resubmitted.Forward != 1 || resubmitted.Transaction == original.Transaction {
		t.Fatalf("forward and resubmission differ: %+v %+v", original, resubmitted)
	}
	if first.Result != 0 || !first.Safe || !safe.Safe || trace.Target == nil || trace.Target.Ino != sc.targetIno || trace.DentryName != sc.plan.ForwardFile || trace.DirInode == nil || trace.DirInode.Ino != sc.fwdIno {
		t.Fatalf("resubmitted lookup on rank 1 differs: %+v", resubmitted)
	}
	if sc.sessions[0].Status().State != mds.SessionOpen {
		t.Fatal("the forward ended the rank-0 session", sc.sessions[0].Err())
	}
	after := sc.observe(t)
	b, a := sc.counters(before), sc.counters(after)
	sc.facts["forward_counters"] = map[string]any{"before": b, "after": a}
	if a[0].Forward != b[0].Forward+1 || a[1].Forward != b[1].Forward {
		t.Fatalf("native forward counters differ: before %+v after %+v", b, a)
	}
	native := sc.native(t, "stat", sc.plan.Forward+"/"+sc.plan.ForwardFile).Native.Stat
	st := trace.Target
	if !native.Exists || native.Ino != st.Ino || native.Mode != st.Mode || native.UID != st.UID || native.GID != st.GID || native.NLink != nativeStatxNLink(st) || native.Size != st.Size {
		t.Fatalf("native stat differs from the rank-1 lookup: native=%+v go=%+v", native, summarizeInode(st))
	}
	sc.facts["forward_lookup_target"] = summarizeInode(st)
}

func (sc *ranksScenario) capExportImportOnMigration(t *testing.T) {
	sc.migIno = sc.mkdir(t, 0, sc.dirIno, sc.plan.Migrate)
	sc.migInos = nil
	for _, name := range sc.plan.MigrateFiles {
		sc.migInos = append(sc.migInos, sc.create(t, 0, sc.migIno, name))
	}
	// Make rank 0's authority explicit first: pin 0 creates its own
	// subtree there, so the native view proves where the caps start.
	sc.native(t, "pin", sc.plan.Migrate, "0")
	placed := sc.native(t, "placement", sc.plan.Migrate, "0")
	if !placed.Placement.Converged {
		t.Fatalf("subtree %s did not converge on rank 0: %+v", sc.plan.Migrate, placed.Views)
	}
	sc.facts["migrate_rank0_subtree"] = placed.view(0).subtree(sc.dirPath + "/" + sc.plan.Migrate)
	for _, ino := range sc.migInos {
		if c, _ := sc.agent(0).cap(ino); c.CapID == 0 || c.Issued == 0 {
			t.Fatalf("Go holds no rank-0 cap on %d before the migration: %+v", ino, c)
		}
	}
	e := sc.migrate(t, sc.plan.Migrate, 0, 1, sc.migInos)
	sc.checkMigration(t, e, sc.migInos)
	// The rank-1 MDS recognizes Go's imported cap: a getattr there reports
	// the same cap ID.
	first, _, trace, re := sc.send(t, 1, "getattr "+sc.plan.MigrateFiles[0]+" on rank 1", mds.Request{Op: cephmds.OpGetattr, Args: cephfsGetattrArgs(cephStatAll),
		Path: cephmds.FilePath{Ino: sc.migInos[0]}}, 0)
	imported := e.Imports[slices.IndexFunc(e.Imports, func(m cephfsMigrationEvent) bool { return m.Ino == sc.migInos[0] })]
	if first.Result != 0 || trace.Target == nil || trace.Target.Ino != sc.migInos[0] || trace.Target.Cap.CapID != imported.CapID {
		t.Fatalf("rank 1 does not report the imported cap: %+v imported %d", re, imported.CapID)
	}
}

func (sc *ranksScenario) charmapDirectoryOnRankOne(t *testing.T) {
	cp := sc.plan.Charmap
	wire := ranksCharmapWireNames[cp.Entry]
	want := cephmds.Charmap{CaseSensitive: false, Normalization: cp.Normalization, Encoding: "utf8"}
	wantNative := nativeMDSCephFSCharmapText{CaseSensitive: "0", Normalization: cp.Normalization, Encoding: "utf8"}
	// A charmap is set only on an empty directory, and an export pin
	// moves only a nonempty fragment: the stock client sets the charmap
	// and creates a seed subdirectory on rank 0 before the pin. The
	// directory's inode stays with rank 0, which holds its dentry; the pin
	// moves its fragment, where entries are created, to rank 1.
	sc.cmapIno = sc.mkdir(t, 0, sc.dirIno, cp.Dir)
	set := sc.native(t, "charmap-set").Charmap
	if set == nil || set.Charmap == nil || *set.Charmap != wantNative || set.Stat == nil || set.Stat.Ino != sc.cmapIno {
		t.Fatal("native charmap set readback differs", set)
	}
	seeded := sc.native(t, "charmap-seed").Charmap
	if seeded == nil || len(seeded.Entries) != 1 || seeded.Entries[0].Name != cp.Seed || seeded.Entries[0].Charmap == nil || *seeded.Entries[0].Charmap != wantNative {
		t.Fatal("native seed subdirectory differs", seeded)
	}
	seedIno := seeded.Entries[0].Stat.Ino
	sc.native(t, "pin", cp.Dir, "1")
	placed := sc.native(t, "placement", cp.Dir, "1")
	if !placed.Placement.Converged {
		t.Fatalf("subtree %s did not converge on rank 1: %+v", cp.Dir, placed.Views)
	}
	// Inode authority, not the fragment, decides where a GETATTR
	// without CEPH_STAT_RSTAT runs. Rank 0 is the inode's authority and
	// rank 1 holds a replica of it (and the fragment's authority, proven
	// by the placement above); neither daemon forwards every request to
	// the authority.
	prober := ranksReplicaProber{ctx: sc.ctx, control: sc.nativeControl, sessions: &sc.sessions, agent: sc.agent, epoch: func() uint32 { return sc.epoch }, gid: sc.gid,
		observeAfter: 10 * time.Second, limit: 60 * time.Second}
	var placedInode [2]*nativeMDSCephFSRanksInode
	for _, rank := range []int32{0, 1} {
		in, err := prober.inode(rank, sc.cmapIno)
		if err != nil {
			t.Fatal("inode state of the charmap directory on rank", rank, err)
		}
		placedInode[rank] = in
	}
	sc.facts["charmap_placed_inode"] = placedInode
	if p0, p1 := placedInode[0], placedInode[1]; !p0.IsAuth || p0.Authority != [2]int32{0, -2} || p0.Replicas["1"] == 0 || p1.IsAuth || p1.Authority[0] != 0 ||
		p0.ForwardAllToAuth != "false" || p1.ForwardAllToAuth != "false" {
		t.Fatalf("charmap directory inode authority differs: rank 0 %+v rank 1 %+v", p0, p1)
	}
	var probes []*ranksReplicaProbe
	defer func() { sc.facts["charmap_probes"] = probes }()
	// Positive control: rank 0 answers with the charmap in its InodeStat
	// and issues Fs with its filelock in sync. The reply is held, as a
	// consumer may handle it after later pushes of the session.
	ctl := prober.start(t, "getattr charmap directory on rank 0", 0, sc.topo.Ranks[0].GID, sc.cmapIno, mds.Request{Op: cephmds.OpGetattr,
		Args: cephfsGetattrArgs(cephStatAll), Path: cephmds.FilePath{Ino: sc.cmapIno}})
	ctl.Mask = cephStatAll
	probes = append(probes, ctl)
	prober.finish(t, ctl, nil)
	if ctl.Outcome != "reply" || ctl.Result != 0 || ctl.historicOp(0) == nil || len(ctl.Historic[1]) != 0 {
		t.Fatalf("getattr of the charmap directory on rank 0 differs: %+v", ctl)
	}
	held, err := ctl.reply.DecodeTrace()
	if err != nil || held.Target == nil || held.Target.Ino != sc.cmapIno || held.Target.Cap.Caps&cephCapFileShared == 0 {
		t.Fatalf("rank 0 did not issue Fs on the charmap directory: %+v %v", held.Target, err)
	}
	if opt, err := mds.DecodeOptionalMetadata(held.Target.OptionalMetadata); err != nil || opt.Charmap == nil || *opt.Charmap != want || len(opt.Options) != 1 {
		t.Fatalf("rank 0 charmap differs: %+v %v", opt, err)
	}
	// A default session's MKDIR sent to rank 0 is forwarded to rank 1,
	// which holds the fragment and refuses it without bit 22, after it
	// wrlocked the directory's filelock: rank 0 moves that lock to mix
	// and revokes the Fs of the held reply. The agent defers the revoke,
	// which names a reply it has not applied, and acknowledges it once
	// the reply is applied; dropping the revoke leaves the
	// filelock in sync->mix with every replica request waiting.
	refused := prober.start(t, "mkdir refused in the charmap directory", 0, sc.topo.Ranks[0].GID, sc.cmapIno, mds.Request{Op: cephmds.OpMkdir,
		Flags: cephmds.RequestFlagWantDentry, Args: cephfsMkdirArgs(0o40755), Path: cephmds.FilePath{Ino: sc.cmapIno, Path: "refused"}})
	probes = append(probes, refused)
	deferred := false
	prober.finish(t, refused, func() {
		deadline := time.Now().Add(30 * time.Second)
		for sc.ctx.Err() == nil {
			deferred = sc.agent(0).deferredRevoke(sc.cmapIno, held.Target.Cap.Seq)
			if deferred || !pollAgainContext(sc.ctx, deadline, 20*time.Millisecond) {
				break
			}
		}
		sc.facts["charmap_revoke_deferred_before_reply"] = deferred
		prober.apply(t, ctl)
	})
	if !refused.Forwarded || refused.ForwardedTo != 1 || !refused.MustResend || refused.ResubmittedTransaction != refused.Transaction || refused.Outcome != "forwarded-reply" ||
		refused.Result != -1 || refused.historicOp(0) == nil || refused.historicOp(1) == nil {
		t.Fatalf("the default MKDIR was not forwarded to rank 1 and refused with -EPERM: %+v", refused)
	}
	if !deferred {
		if err := sc.ctx.Err(); err != nil {
			t.Fatal("deferred revoke", err)
		}
		t.Fatalf("rank 0 did not revoke the held reply's Fs while rank 1 wrlocked the filelock: %+v", sc.agent(0).snapshot().Records)
	}
	if c, _ := sc.agent(0).cap(sc.cmapIno); c.Issued&cephCapFileShared != 0 || sc.agent(0).snapshot().Pending != 0 {
		t.Fatalf("the Fs revoke of the charmap directory was not acknowledged: %+v", c)
	}
	// The replica-targeted GETATTR: rank 1 answers from its replica, with
	// the charmap the policy lock carried, without a forward.
	replica, trace := prober.getattr(t, "getattr charmap directory on rank 1", 1, sc.topo.Ranks[1].GID, sc.cmapIno, cephStatAll)
	probes = append(probes, replica)
	if replica.Outcome != "reply" || replica.Result != 0 || trace.Target == nil || trace.Target.Ino != sc.cmapIno || replica.historicOp(1) == nil || len(replica.Historic[0]) != 0 {
		t.Fatalf("the replica-targeted GETATTR of the charmap directory differs: %+v", replica)
	}
	if opt, err := mds.DecodeOptionalMetadata(trace.Target.OptionalMetadata); err != nil || opt.Charmap == nil || *opt.Charmap != want || len(opt.Options) != 1 {
		t.Fatalf("rank 1 charmap differs: %+v %v", opt, err)
	}
	// Routing control: CEPH_STAT_RSTAT needs the authority, so rank 1
	// forwards and rank 0 answers the same TID.
	rstat, _ := prober.getattr(t, "getattr rstat charmap directory on rank 1", 1, sc.topo.Ranks[1].GID, sc.cmapIno, cephStatAll|cephStatRStat)
	probes = append(probes, rstat)
	if rstat.Outcome != "forwarded-reply" || rstat.ForwardedTo != 0 || !rstat.MustResend || rstat.Result != 0 || rstat.TargetIno != sc.cmapIno || rstat.historicOp(0) == nil ||
		rstat.historicOp(1) == nil || !slices.Contains(rstat.historicOp(1).Events, "forwarding request to mds.0") {
		t.Fatalf("the RSTAT GETATTR was not forwarded to the authority and answered there: %+v", rstat)
	}
	// Non-charmap control: fwd has the same placement (inode on rank 0,
	// fragment pinned to rank 1) without a charmap.
	for _, rank := range []int32{0, 1} {
		plain, trace := prober.getattr(t, fmt.Sprintf("getattr %s directory on rank %d", sc.plan.Forward, rank), rank, sc.topo.Ranks[rank].GID, sc.fwdIno, cephStatAll)
		probes = append(probes, plain)
		if plain.Outcome != "reply" || plain.Result != 0 || trace.Target == nil || trace.Target.Ino != sc.fwdIno || plain.historicOp(rank) == nil {
			t.Fatalf("GETATTR of the %s directory on rank %d differs: %+v", sc.plan.Forward, rank, plain)
		}
	}
	var first mds.Reply
	// An opt-in client's session on rank 1 creates the entry there with
	// the consumer's wire name and the original as the alternate name.
	optClient := recoveryClient(t, sc.ctx, sc.identity, sc.keyFile, sc.dials, func(o *control.Options) {
		o.EnableMDS, o.EnableCephFS, o.EnableCephFSCharmap, o.EnableOSD = true, true, true, false
	})
	optGID := optClient.Snapshot().GlobalID
	optConn, err := mds.Open(sc.ctx, optClient, sc.topo.Ranks[1].target(sc.fresh.FSCID, 1))
	if err != nil {
		t.Fatal(err)
	}
	optMeta := maps.Clone(sc.metadata)
	optMeta["hostname"] = "ceph-msgr-go-" + sc.oracle.Token[:8] + "-charmap"
	optSession, err := optConn.OpenSession(sc.ctx, mds.SessionOptions{Metadata: optMeta, RenewInterval: 2 * time.Second, MaxEvents: 1024})
	if err != nil {
		t.Fatal(err)
	}
	optAgent := startCephFSCapAgent(sc.ctx, optSession)
	optObserve := func(t *testing.T) *nativeMDSSession {
		t.Helper()
		r, err := sc.nativeControl.request(sc.ctx, "observe", strconv.FormatUint(optGID, 10))
		if err != nil {
			t.Fatal(err)
		}
		return r.view(1).session(optGID)
	}
	if err := checkNativeCephFSCharmapSession(optObserve(t), sc.identity, optMeta); err != nil {
		t.Fatal("rank 1 does not record the opt-in declaration", err)
	}
	optSubmit := func(t *testing.T, name string, r mds.Request) (mds.Reply, cephmds.Trace) {
		t.Helper()
		r.MDSMapEpoch = sc.epoch
		out, err := (cephfsConsumer{session: optSession, agent: optAgent}).request(sc.ctx, name, r, nil)
		if err != nil {
			t.Fatal(name, err)
		}
		first, trace := out.first, out.trace
		sc.facts["charmap_opt_in_"+name] = map[string]any{"result": first.Result, "dentry": trace.DentryName}
		return first, trace
	}
	first, trace = optSubmit(t, "mkdir", mds.Request{Op: cephmds.OpMkdir, Flags: cephmds.RequestFlagWantDentry, Args: cephfsMkdirArgs(0o40755),
		Path: cephmds.FilePath{Ino: sc.cmapIno, Path: wire}, AlternateName: []byte(cp.Entry)})
	if first.Result != 0 || trace.Target == nil || trace.DirInode == nil || trace.DirInode.Ino != sc.cmapIno || trace.DentryName != wire || trace.Lease == nil ||
		string(trace.Lease.AlternateName) != cp.Entry {
		t.Fatalf("the opt-in MKDIR on rank 1 differs: result %d dentry %q", first.Result, trace.DentryName)
	}
	subIno := trace.Target.Ino
	if opt, err := mds.DecodeOptionalMetadata(trace.Target.OptionalMetadata); err != nil || opt.Charmap == nil || *opt.Charmap != want {
		t.Fatal("the subdirectory created on rank 1 did not inherit the charmap", opt, err)
	}
	// The stock client lists the original spellings with their inodes
	// and the inherited charmap, and no refused entry. It stats each
	// entry by the listed original, which it wraps again, so a Go entry
	// stored under any other name would not be found.
	names := sc.native(t, "charmap-names").Charmap
	listed := map[string]uint64{}
	for _, e := range names.Entries {
		if e.Charmap == nil || *e.Charmap != wantNative || e.DIno != e.Stat.Ino {
			t.Fatal("a listed charmap subdirectory differs", e)
		}
		listed[e.Name] = e.DIno
	}
	if names.Charmap == nil || *names.Charmap != wantNative || names.Stat == nil || names.Stat.Ino != sc.cmapIno || len(listed) != 2 || listed[cp.Entry] != subIno || listed[cp.Seed] != seedIno {
		t.Fatal("the stock client's listing of the charmap directory differs", names)
	}
	// GETVXATTR from the default session, which lacks op_getvxattr: the
	// charmap directory's inode on rank 0, the subdirectory's on rank 1.
	for _, q := range []struct {
		rank int32
		ino  uint64
	}{{0, sc.cmapIno}, {1, subIno}} {
		got := map[string]string{}
		for _, name := range []string{"casesensitive", "normalization", "encoding"} {
			first, _, _, e := sc.send(t, q.rank, fmt.Sprintf("getvxattr ceph.dir.%s of %d on rank %d", name, q.ino, q.rank), mds.Request{Op: cephmds.OpGetVxattr,
				Path: cephmds.FilePath{Ino: q.ino}, Path2: cephmds.FilePath{Path: "ceph.dir." + name}}, 1)
			value, err := decodeCephFSVxattrExtra(first.Extra)
			if first.Result != 0 || err != nil {
				t.Fatalf("GETVXATTR ceph.dir.%s differs: %+v %v", name, e, err)
			}
			got[name] = value
		}
		if (nativeMDSCephFSCharmapText{got["casesensitive"], got["normalization"], got["encoding"]}) != wantNative {
			t.Fatalf("GETVXATTR on rank %d differs from the stock client: %v", q.rank, got)
		}
	}
	for _, name := range []string{wire, ranksCharmapWireNames[cp.Seed]} {
		if first, _ := optSubmit(t, "rmdir "+name, mds.Request{Op: cephmds.OpRmdir, Path: cephmds.FilePath{Ino: sc.cmapIno, Path: name}}); first.Result != 0 {
			t.Fatal("opt-in rmdir on rank 1 differs", name, first.Result)
		}
	}
	items, barrier := optAgent.releaseAll()
	if len(items) != 0 {
		if err := optSession.ReleaseCaps(sc.ctx, items, barrier); err != nil {
			t.Fatal(err)
		}
	}
	closing, stop := context.WithTimeout(sc.ctx, 15*time.Second)
	err = optSession.Close(closing)
	stop()
	if err != nil || optSession.Status().State != mds.SessionClosed {
		t.Fatal("opt-in close on rank 1 unconfirmed", err)
	}
	if optObserve(t) != nil {
		t.Fatal("the opt-in session remains on rank 1")
	}
	sc.facts["charmap_directory_ino"], sc.facts["charmap_subdirectory_ino"], sc.facts["charmap_seed_ino"], sc.facts["charmap_opt_in_gid"] = sc.cmapIno, subIno, seedIno, optGID
}

func (sc *ranksScenario) standbyTakeoverReconnect(t *testing.T) {
	before := sc.observe(t)
	sc.takeover.Rank0Before, sc.takeover.Rank1Before = before.view(0).session(sc.gid), before.view(1).session(sc.gid)
	sc.takeover.Rank1Status[0], sc.takeover.Rank1Resumes[0] = sc.sessions[1].Status(), sc.conns[1].Resumes()
	armed := sc.native(t, "takeover-arm").Takeover
	sc.takeover.Armed, sc.takeover.Standby, sc.takeover.Rank1 = armed.Armed, armed.Standby, armed.Rank1
	lost := sc.sessions[0]
	lostConn := sc.conns[0]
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
	select {
	case sc.takeover.LostAt = <-lostSeen:
	case <-time.After(45 * time.Second):
		t.Fatal("the rank-0 session did not end after its daemon failed")
	}
	status := lost.Status()
	sc.takeover.LostAfterFireMillis, sc.takeover.ResumeError, sc.takeover.ResumesBeforeLost = afterFire(sc.takeover.LostAt), describeRecoveryError(lost.Err()), lostConn.Resumes()
	sc.takeover.LostGeneration, sc.takeover.LostPushSequence = status.Generation, status.PushSequence
	if status.State != mds.SessionLost {
		t.Fatalf("rank-0 session ended %d, not Lost: %v", status.State, lost.Err())
	}
	previous := sc.agent(0)
	select {
	case <-previous.done:
	case <-time.After(10 * time.Second):
		t.Fatal("rank-0 agent did not observe the lost session")
	}
	sc.lostAgents = append(sc.lostAgents, previous)
	// Native: wait for the standby in rank 0's reconnect phase.
	transition := rankTakeover{native: sc.nativeControl, armed: armed, record: rankTimeline(sc.takeover.FireStarted, &sc.takeover.Timeline)}
	newRank0 := transition.awaitReconnect(t, sc.ctx)
	sc.takeover.ReconnectState = newRank0.State
	sc.dials.allowMDS(newRank0.Endpoint)
	sc.takeover.ReconnectTarget = newRank0.target(sc.fresh.FSCID, 0)
	state := takeoverState(t, lostConn, previous, sc.realms)
	sc.takeover.ReconnectCaps, sc.takeover.ReconnectRealms = state.Caps, state.Realms
	sc.takeover.ReconnectStarted = time.Now()
	sc.takeover.ReconnectAfterFireMillis = afterFire(sc.takeover.ReconnectStarted)
	reconnect := cephfsReconnect{client: sc.client, target: sc.takeover.ReconnectTarget, lost: lost, state: state, options: sc.options}
	session, calls, err := reconnect.open(sc.ctx, &sc.conns[0])
	sc.takeover.ReconnectMicros, sc.takeover.ReconnectError = time.Since(sc.takeover.ReconnectStarted).Microseconds(), describeRecoveryError(err)
	if err != nil {
		t.Fatal("CephFS reconnect to the new rank-0 daemon", err)
	}
	sc.sessions[0] = session
	sc.agents.startFrom(sc.ctx, 0, session, previous)
	reopened := describeMDSSession("rank0-reconnected", sc.identity, session)
	sc.takeover.Reopened = &reopened
	st := session.Status()
	sc.takeover.ReconnectedFrom = st.ReconnectedFrom
	if st.State != mds.SessionOpen || st.ReconnectedFrom != sc.takeover.LostGeneration || st.GlobalID != sc.gid || st.Target != sc.takeover.ReconnectTarget || len(calls) != 0 {
		t.Fatalf("reconnected rank-0 session differs: %+v", st)
	}
	adopted, active := transition.adopt(t, sc.ctx)
	sc.takeover.ActiveAfterFireMillis = afterFire(active)
	sc.takeover.Adopted, sc.takeover.OldFencing = adopted.Adopted, adopted.OldFencing
	after := sc.observe(t)
	sc.takeover.Rank0After, sc.takeover.Rank1After = after.view(0).session(sc.gid), after.view(1).session(sc.gid)
	if err := checkNativeCephFSSession(sc.takeover.Rank0After, sc.identity, sc.metadata); err != nil {
		t.Fatal("the reconnected session is not open on the new rank-0 daemon", err)
	}
	if sc.takeover.Rank0After.Caps != int64(len(state.Caps)) || sc.takeover.Rank0After.Address != sc.takeover.Rank0Before.Address {
		t.Fatalf("new rank-0 daemon holds %d caps at %s, the reconnect sent %d from %s", sc.takeover.Rank0After.Caps, sc.takeover.Rank0After.Address, len(state.Caps), sc.takeover.Rank0Before.Address)
	}
	if err := checkNativeCephFSSession(sc.takeover.Rank1After, sc.identity, sc.metadata); err != nil {
		t.Fatal("the rank-1 session changed natively", err)
	}
	sc.takeover.Rank1Status[1], sc.takeover.Rank1Resumes[1] = sc.sessions[1].Status(), sc.conns[1].Resumes()
	sc.takeover.Rank1PushDuring = sc.takeover.Rank1Status[1].PushSequence - sc.takeover.Rank1Status[0].PushSequence
	if sc.takeover.Rank1After.Caps != sc.takeover.Rank1Before.Caps || sc.takeover.Rank1Status[1].State != mds.SessionOpen ||
		sc.takeover.Rank1Status[1].Generation != sc.takeover.Rank1Status[0].Generation || sc.takeover.Rank1Resumes[1] != sc.takeover.Rank1Resumes[0] {
		t.Fatalf("the rank-1 session was affected by the rank-0 takeover: %+v %+v", sc.takeover.Rank1Status, sc.takeover.Rank1After)
	}
	// The reconnected session serves requests on the new daemon.
	first, _, trace, re := sc.send(t, 0, "getattr "+sc.plan.Directory+" after takeover", mds.Request{Op: cephmds.OpGetattr, Args: cephfsGetattrArgs(cephStatAll),
		Path: cephmds.FilePath{Ino: sc.dirIno}}, 0)
	sc.takeover.PostReconnect = re
	if first.Result != 0 || trace.Target == nil || trace.Target.Ino != sc.dirIno {
		t.Fatalf("getattr on the new rank-0 daemon differs: %+v", re)
	}
	sc.takeover.MDSDials = sc.dials.attempts()
}

func (sc *ranksScenario) commandsFollowRankTargets(t *testing.T) {
	monAdmin, err := control.Dial(sc.ctx, integrationOptions(t))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(monAdmin)
	const entity = "client.ceph-msgr-ranks-commands"
	mon := func(call context.Context, fields map[string]any) ceph.Result {
		encoded, _ := json.Marshal(fields)
		result, err := monAdmin.MonCommand(call, ceph.Command{JSON: encoded})
		if err != nil {
			t.Fatal(fields["prefix"], err)
		}
		return result
	}
	options := integrationOptions(t)
	if options.Key, err = testcluster.CreateKey(sc.ctx, monAdmin, options.ConnectionMode, entity, "mon", "allow r", "mds", "allow *"); err != nil {
		t.Fatal("scoped credential", err)
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		mon(cleanup, map[string]any{"prefix": "auth rm", "entity": entity})
	}()
	options.Identity = entity
	options.EnableMDS, options.EnableOSD, options.EnableMDSMaps, options.MaxMDSConnections = true, false, false, 2
	admin, err := control.Dial(sc.ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(admin)
	for _, tc := range []struct {
		rank   int32
		target mds.Target
		gid    uint64
	}{{0, sc.takeover.ReconnectTarget, sc.takeover.Standby.GID}, {1, sc.topo.Ranks[1].target(sc.fresh.FSCID, 1), sc.topo.Ranks[1].GID}} {
		conn, err := mds.Open(sc.ctx, admin, tc.target)
		if err != nil {
			t.Fatal("open the rank target for a command", tc.rank, err)
		}
		result, err := conn.Command(sc.ctx, ceph.Command{JSON: []byte(`{"prefix":"status","format":"json"}`)})
		var status struct {
			Whoami int32  `json:"whoami"`
			ID     uint64 `json:"id"`
			State  string `json:"state"`
		}
		if err != nil || result.Code != 0 || json.Unmarshal(result.Data, &status) != nil || status.Whoami != tc.rank || status.ID != tc.gid || status.State != "up:active" {
			t.Fatalf("rank %d command answered as %+v (want GID %d): %v", tc.rank, status, tc.gid, err)
		}
	}
}

func (sc *ranksScenario) cleanupRestorePinsUnlinkReleaseClose(t *testing.T) {
	begin := time.Now()
	defer func() { sc.caseTimes["cleanup_restore_pins_unlink_release_close"] = time.Since(begin).Milliseconds() }()
	directories := []string{sc.plan.Forward, sc.plan.Migrate}
	if sc.hasCharmap {
		directories = append(directories, sc.plan.Charmap.Dir)
	}
	for _, target := range directories {
		r := sc.native(t, "pin-restore", target)
		sc.facts["pin_restore_"+target] = r.Pin
		if r.Pin.Value != "-1" {
			t.Fatal("pin baseline of", target, "is not -1:", r.Pin)
		}
	}
	unlink := func(rank int32, parent uint64, name string) {
		first, safe, _, e := sc.send(t, rank, "unlink "+name, mds.Request{Op: cephmds.OpUnlink, Path: cephmds.FilePath{Ino: parent, Path: name}}, 2)
		if first.Result != 0 || safe.Result != 0 {
			t.Fatalf("unlink %s differs: %+v", name, e)
		}
	}
	rmdir := func(rank int32, parent uint64, name string) {
		first, safe, _, e := sc.send(t, rank, "rmdir "+name, mds.Request{Op: cephmds.OpRmdir, Path: cephmds.FilePath{Ino: parent, Path: name}}, 2)
		if first.Result != 0 || safe.Result != 0 {
			t.Fatalf("rmdir %s differs: %+v", name, e)
		}
	}
	// Files live in fragments rank 1 now holds; the directories' dentries in
	// the owned directory, which rank 0 holds.
	unlink(1, sc.fwdIno, sc.plan.ForwardFile)
	for _, name := range sc.plan.MigrateFiles {
		unlink(1, sc.migIno, name)
	}
	for _, name := range directories {
		rmdir(0, sc.dirIno, name)
	}
	rmdir(0, 1, sc.plan.Directory)
	st := sc.native(t, "stat", "dir").Native.Stat
	if st.Exists || st.Errno != 2 {
		t.Fatal("native stat still finds the owned directory", st)
	}
	before := sc.numCaps(sc.observe(t))
	for _, rank := range []int32{0, 1} {
		items, _ := cephfsConsumer{session: sc.sessions[rank], agent: sc.agent(rank)}.release(t, sc.ctx)
		sc.facts[fmt.Sprintf("release_items_rank%d", rank)] = items
	}
	samples := [][2]int64{before}
	for range 8 {
		n := sc.numCaps(sc.observe(t))
		samples = append(samples, n)
		if n == [2]int64{} {
			break
		}
	}
	sc.facts["num_caps_before_after_release"] = samples
	if last := samples[len(samples)-1]; last[0] >= before[0] && before[0] != 0 || last[1] >= before[1] && before[1] != 0 {
		t.Fatal("native num_caps did not drop after the release", samples)
	}
	for _, rank := range []int32{0, 1} {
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
