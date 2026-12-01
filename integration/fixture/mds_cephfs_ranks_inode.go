package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
)

// The two-rank acceptance reads one owned inode's cache state on one proven
// rank (issue #273): `dump inode` (MDSRank::command_dump_inode,
// MDCache::dump_inode, CInode::dump, MDSCacheObject::dump and
// SimpleLock::dump at mdsFreshSource), together with that daemon's runtime
// mds_forward_all_requests_to_auth, which Server::rdlock_path_pin_ref reads to
// forward every client request to the inode's authority. It separates inode
// authority from the exported directory fragment and shows the lock state a
// replica-side request waits on. The read changes nothing; an inode outside
// the owned directory is refused after the read and its dump is discarded.
// LGPL-2.1 references; no code copied.

// mdsCephFSRanksInodeLocks are the lock sections CInode::dump writes.
var mdsCephFSRanksInodeLocks = []string{"versionlock", "authlock", "linklock", "dirfragtreelock", "filelock", "xattrlock", "snaplock", "nestlock", "flocklock", "policylock", "quiescelock"}

// mdsCephFSRanksLock is one SimpleLock::dump. The native dump of a lock in
// sync with no holders is an empty object: State is then "sync".
type mdsCephFSRanksLock struct {
	State     string `json:"state"`
	GatherSet []int  `json:"gather_set"`
	Leased    bool   `json:"is_leased"`
	Rdlocks   int    `json:"num_rdlocks"`
	Wrlocks   int    `json:"num_wrlocks"`
	Xlocks    int    `json:"num_xlocks"`
	Xlocked   bool   `json:"xlocked"`
}

type mdsCephFSRanksClientCap struct {
	ClientID int64  `json:"client_id"`
	Pending  string `json:"pending"`
	Issued   string `json:"issued"`
	Wanted   string `json:"wanted"`
	LastSent uint64 `json:"last_sent"`
}

type mdsCephFSRanksCapWanted struct {
	Rank int32  `json:"rank"`
	Cap  string `json:"cap"`
}

// mdsCephFSRanksInode is one rank's view of one owned inode.
type mdsCephFSRanksInode struct {
	Rank   int32                `json:"rank"`
	Daemon mdsCephFSRanksDaemon `json:"daemon"`
	Ino    uint64               `json:"ino"`
	Path   string               `json:"path"`
	IsAuth bool                 `json:"is_auth"`
	// Authority is the native (first, second) authority pair.
	Authority     [2]int32                      `json:"authority"`
	Replicas      map[string]uint64             `json:"replicas"`
	ReplicaNonce  uint64                        `json:"replica_nonce"`
	AuthPins      int64                         `json:"auth_pins"`
	Frozen        bool                          `json:"is_frozen"`
	Freezing      bool                          `json:"is_freezing"`
	States        []string                      `json:"states"`
	Locks         map[string]mdsCephFSRanksLock `json:"locks"`
	ClientCaps    []mdsCephFSRanksClientCap     `json:"client_caps"`
	Loner         int64                         `json:"loner"`
	WantLoner     int64                         `json:"want_loner"`
	MDSCapsWanted []mdsCephFSRanksCapWanted     `json:"mds_caps_wanted"`
	// ForwardAllToAuth is the daemon's runtime readback of
	// mds_forward_all_requests_to_auth.
	ForwardAllToAuth string `json:"mds_forward_all_requests_to_auth"`
}

// parseMDSCephFSRanksInode accepts one native inode dump of ino inside the
// owned directory.
func parseMDSCephFSRanksInode(data []byte, ino uint64, directory string) (mdsCephFSRanksInode, error) {
	var r mdsCephFSRanksInode
	if len(data) == 0 || len(data) > mdsSessionsJSONLimit || !json.Valid(data) {
		return r, errors.New("MDS ranks inode dump exceeds its bound or is invalid")
	}
	var root map[string]json.RawMessage
	if json.Unmarshal(data, &root) != nil {
		return r, errors.New("MDS ranks inode dump is not an object")
	}
	if inner, ok := root["inode"]; ok && len(root) == 1 {
		if json.Unmarshal(inner, &root) != nil {
			return r, errors.New("MDS ranks inode dump section is not an object")
		}
	}
	var head struct {
		Path      *string `json:"path"`
		Ino       *uint64 `json:"ino"`
		IsAuth    *bool   `json:"is_auth"`
		AuthState struct {
			Replicas map[string]uint64 `json:"replicas"`
		} `json:"auth_state"`
		ReplicaState struct {
			Authority    []int32 `json:"authority"`
			ReplicaNonce uint64  `json:"replica_nonce"`
		} `json:"replica_state"`
		AuthPins   int64                     `json:"auth_pins"`
		Frozen     bool                      `json:"is_frozen"`
		Freezing   bool                      `json:"is_freezing"`
		States     []string                  `json:"states"`
		ClientCaps []mdsCephFSRanksClientCap `json:"client_caps"`
		Loner      int64                     `json:"loner"`
		WantLoner  int64                     `json:"want_loner"`
		CapsWanted []mdsCephFSRanksCapWanted `json:"mds_caps_wanted"`
	}
	// Re-marshal the selected object so a wrapped dump decodes the same way.
	object, _ := json.Marshal(root)
	if err := json.Unmarshal(object, &head); err != nil || head.Path == nil || head.Ino == nil || head.IsAuth == nil || len(head.ReplicaState.Authority) != 2 {
		return r, errors.New("MDS ranks inode dump shape differs")
	}
	prefix := "/" + directory
	if *head.Ino != ino || directory == "" || (*head.Path != prefix && !strings.HasPrefix(*head.Path, prefix+"/")) {
		return mdsCephFSRanksInode{}, errors.New("MDS ranks inode dump names an inode outside the owned directory")
	}
	r = mdsCephFSRanksInode{Ino: ino, Path: *head.Path, IsAuth: *head.IsAuth, Authority: [2]int32{head.ReplicaState.Authority[0], head.ReplicaState.Authority[1]},
		Replicas: head.AuthState.Replicas, ReplicaNonce: head.ReplicaState.ReplicaNonce, AuthPins: head.AuthPins, Frozen: head.Frozen, Freezing: head.Freezing,
		States: head.States, ClientCaps: head.ClientCaps, Loner: head.Loner, WantLoner: head.WantLoner, MDSCapsWanted: head.CapsWanted, Locks: map[string]mdsCephFSRanksLock{}}
	if r.Replicas == nil {
		r.Replicas = map[string]uint64{}
	}
	if r.States == nil {
		r.States = []string{}
	}
	if r.ClientCaps == nil {
		r.ClientCaps = []mdsCephFSRanksClientCap{}
	}
	if r.MDSCapsWanted == nil {
		r.MDSCapsWanted = []mdsCephFSRanksCapWanted{}
	}
	if len(r.ClientCaps) > 64 || len(r.States) > 64 || len(r.Replicas) > 8 || len(r.MDSCapsWanted) > 8 {
		return mdsCephFSRanksInode{}, errors.New("MDS ranks inode dump exceeds its bound")
	}
	for _, name := range mdsCephFSRanksInodeLocks {
		raw, ok := root[name]
		if !ok {
			return mdsCephFSRanksInode{}, errors.New("MDS ranks inode dump lacks lock " + name)
		}
		var lock struct {
			mdsCephFSRanksLock
			State   *string         `json:"state"`
			XlockBy json.RawMessage `json:"xlock_by"`
		}
		if json.Unmarshal(raw, &lock) != nil {
			return mdsCephFSRanksInode{}, errors.New("MDS ranks inode lock " + name + " shape differs")
		}
		l := lock.mdsCephFSRanksLock
		l.State = "sync"
		if lock.State != nil {
			l.State = *lock.State
		} else if !bytes.Equal(bytes.TrimSpace(raw), []byte("{}")) {
			return mdsCephFSRanksInode{}, errors.New("MDS ranks inode lock " + name + " lacks its state")
		}
		if l.GatherSet == nil {
			l.GatherSet = []int{}
		}
		var by map[string]json.RawMessage
		l.Xlocked = json.Unmarshal(lock.XlockBy, &by) == nil && len(by) != 0
		r.Locks[name] = l
	}
	return r, nil
}

// mdsCephFSRanksInodeState reads one owned inode on one proven rank.
func (c *fixtureCluster) mdsCephFSRanksInodeState(ctx context.Context, action mdsCephFSRanksAction, result *mdsCephFSRanksResult) error {
	x := c.mdsCephFSRanks
	rank, _ := strconv.Atoi(action.value)
	ino, err := strconv.ParseUint(action.target, 10, 64)
	if err != nil || rank < 0 || rank >= len(x.current.Ranks) {
		return errors.New("MDS CephFS ranks inode read scope differs")
	}
	d := x.current.Ranks[rank]
	data, err := c.mdsCephFSRanksTell(ctx, d, "dump", "inode", action.target, "--format", "json")
	if err != nil {
		return err
	}
	state, err := parseMDSCephFSRanksInode(bytes.TrimSpace(data), ino, x.plan.Directory)
	if err != nil {
		return err
	}
	if data, err = c.mdsCephFSRanksTell(ctx, d, "config", "get", "mds_forward_all_requests_to_auth", "--format", "json"); err != nil {
		return err
	}
	if state.ForwardAllToAuth, err = parseMDSCephFSCompletionConfig(bytes.TrimSpace(data), "mds_forward_all_requests_to_auth"); err != nil {
		return err
	}
	if !slices.Contains([]string{"true", "false"}, state.ForwardAllToAuth) {
		return errors.New("MDS ranks forward-all readback is not a boolean")
	}
	state.Rank, state.Daemon = int32(rank), *d
	result.Inode = &state
	return nil
}
