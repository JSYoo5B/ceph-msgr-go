package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/client"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// The MDS peer of the stock MGRs is a stock MDS of an owned
// filesystem on the one-OSD, two-MGR container fixture: a stock MDS's
// MgrClient connects to the active MGR like the OSD's, which
// mgr-handshake-log then reads from the MDS's own container log. The
// fixture otherwise runs no MDS, so this control starts one through the
// provider's released cephfs.Start (ceph-testcontainers-go) and
// removes it again.
//
// Requests are "<id> <action> [<period>]":
//
//	admission     answer whether this run admits the control; reads nothing
//	start         create the owned filesystem with one active MDS and no
//	              standby, and record its MDS name and GID
//	inject <n>    set that MDS's ms_inject_socket_failures to n (0 disables
//	              it) through its own admin socket, as mgr-osd-inject does
//	              for osd.0: the MDS would learn a MON config change over its
//	              MON session, which the injection itself cuts
//	finish        remove the filesystem, its pools, MDS container and key
//	              (cephfs.Filesystem.Remove) and confirm the removals
//	              independently: the filesystem and pools are gone from the
//	              native listings, mon_allow_pool_delete reads back false and
//	              the Docker engine no longer knows the MDS container
//
// start is admitted once, inject only after a successful start and before
// finish, finish once after start. Every mutation is issued once and never
// retried. Each request replaces mgr-peer-mds.json; a failed action is
// recorded there with its error, so the test can still request finish. The
// fixture's termination finishes a scope the test left unfinished.
var capMgrPeerMDS = defineCapability("mgr-peer-mds",
	"start an owned filesystem with one stock MDS beside the stock MGRs, inject socket failures on that MDS through its admin socket, and remove the filesystem",
	"+mgr-daemon-control OSD=1 MGR_COUNT=2 RUNTIME=container MDS_FRESH=0 RBD=0 OSD_CACHE_POOLS=0 MGR_SERVICE=0 OSD_SOAK=", func(p profile) bool {
		// On four OSDs the topology admits both client profiles. The
		// daemon uses its own v6 session independently of that selection.
		if p.osdReplicas == "4" {
			return p.declares(capMDSRoleData)
		}
		return p.osdReplicas == "1" && p.osdProfile == "legacy-v6"
	})

const (
	mgrPeerMDSReceipt = "mgr-peer-mds.json"
	// mgrPeerMDSFilesystem names the owned filesystem; its pools carry it
	// as their prefix.
	mgrPeerMDSFilesystem = "msgr-mgr-peer-mds"
	mgrPeerMDSJSONLimit  = 64 << 10
)

// mgrPeerMDSDaemon is one MDS of the owned filesystem as the provider's
// native status reports it.
type mgrPeerMDSDaemon struct {
	Name  string `json:"name"`
	GID   uint64 `json:"gid"`
	Rank  int    `json:"rank"`
	State string `json:"state"`
}

// mgrPeerMDSCleanup records the independent confirmation of finish.
type mgrPeerMDSCleanup struct {
	Attempted         bool     `json:"attempted"`
	FilesystemsLeft   []string `json:"filesystems_left"`
	PoolsLeft         []string `json:"pools_left"`
	PoolDeletionAfter string   `json:"pool_deletion_after"`
	Containers        int      `json:"containers"`
	Confirmed         bool     `json:"confirmed"`
}

// mgrPeerMDSReceiptData is the public receipt of the last request. It holds
// names, GIDs, the admin socket's bounded answer and cleanup results, no
// key material.
type mgrPeerMDSReceiptData struct {
	Label      string               `json:"label"`
	Capability string               `json:"capability"`
	Admitted   bool                 `json:"admitted"`
	Action     string               `json:"action"`
	Filesystem string               `json:"filesystem,omitempty"`
	FSCID      int64                `json:"fscid,omitempty"`
	MDS        []mgrPeerMDSDaemon   `json:"mds"`
	Inject     *mgrOSDInjectReceipt `json:"inject,omitempty"`
	Cleanup    mgrPeerMDSCleanup    `json:"cleanup"`
	Error      string               `json:"error,omitempty"`
}

// mgrPeerMDSScope is the owned filesystem and what finish confirms.
type mgrPeerMDSScope struct {
	out      string
	fs       *cephfs.Filesystem
	started  bool
	finished bool
	receipt  mgrPeerMDSReceiptData
	// owned are the MDS container IDs whose removal finish confirms.
	owned map[string]bool
}

func (s *mgrPeerMDSScope) save() error {
	data, err := json.Marshal(s.receipt)
	if err != nil {
		return err
	}
	temporary := filepath.Join(s.out, "mgr-peer-mds.tmp")
	if err := os.WriteFile(temporary, data, 0o644); err != nil {
		return err
	}
	return os.Rename(temporary, filepath.Join(s.out, mgrPeerMDSReceipt))
}

// mgrPeerMDSAdmitted reports whether action may run on the scope: start
// once, inject only between a successful start and finish, finish once
// after start.
func mgrPeerMDSAdmitted(s *mgrPeerMDSScope, action string) bool {
	switch action {
	case "start":
		return s == nil
	case "inject":
		return s != nil && s.started && !s.receipt.Cleanup.Attempted
	case "finish":
		return s != nil && !s.finished
	}
	return false
}

// controlMgrPeerMDS serves "mgr-peer-mds <label> <action> [<period>]".
func (c *fixtureCluster) controlMgrPeerMDS(ctx context.Context, out string, fields []string) error {
	if len(fields) < 3 || len(fields) > 4 || (fields[2] == "inject") != (len(fields) == 4) {
		return errors.New("invalid MGR peer MDS request")
	}
	label, action := fields[1], fields[2]
	admitted := c.profile.admits(capMgrPeerMDS)
	if action == "admission" {
		receipt := mgrPeerMDSScope{out: out, receipt: mgrPeerMDSReceiptData{Label: label, Capability: capMgrPeerMDS.name, Admitted: admitted, Action: action, MDS: []mgrPeerMDSDaemon{}}}
		return receipt.save()
	}
	if !admitted {
		return errors.New("the MGR peer MDS control requires its capability on the one-OSD two-MGR container fixture")
	}
	if !slices.Contains([]string{"start", "inject", "finish"}, action) {
		return errors.New("invalid MGR peer MDS action")
	}
	if !mgrPeerMDSAdmitted(c.mgrPeerMDS, action) {
		return fmt.Errorf("MGR peer MDS action %s is not admitted in this state", action)
	}
	if c.mgrPeerMDS == nil {
		c.mgrPeerMDS = &mgrPeerMDSScope{out: out, owned: map[string]bool{}, receipt: mgrPeerMDSReceiptData{Capability: capMgrPeerMDS.name, Admitted: true, MDS: []mgrPeerMDSDaemon{}}}
	}
	s := c.mgrPeerMDS
	s.receipt.Label, s.receipt.Action, s.receipt.Inject, s.receipt.Error = label, action, nil, ""
	bounds := map[string]time.Duration{"start": 8 * time.Minute, "inject": 30 * time.Second, "finish": 3 * time.Minute}
	call, stop := context.WithTimeout(ctx, bounds[action])
	defer stop()
	var err error
	switch action {
	case "start":
		err = c.mgrPeerMDSStart(call, s)
	case "inject":
		err = c.mgrPeerMDSInject(call, s, fields[3])
	case "finish":
		err = c.mgrPeerMDSFinish(call, s)
	}
	if err != nil {
		s.receipt.Error = action + ": " + err.Error()
	}
	if saveErr := s.save(); saveErr != nil {
		return errors.Join(err, saveErr)
	}
	if err != nil && action == "finish" {
		return fmt.Errorf("MGR peer MDS cleanup: %w", err)
	}
	// A failed start or injection is acknowledged with its error in the
	// receipt, so the control stays available for the test's finish
	// request; the test fails on the recorded error.
	return nil
}

var _ = defineRequestControl("mgr-peer-mds", controlAfterRanked, (*fixtureCluster).controlMgrPeerMDS)

var _ = collectDiagnosticFiles(mgrPeerMDSReceipt)

// mgrPeerMDSConfig is the owned filesystem: one active MDS, no standby, and
// one-replica pools without HASHPSPOOL like the legacy-v6 fixture's other
// pools.
func mgrPeerMDSConfig() cephfs.Config {
	return cephfs.Config{Name: mgrPeerMDSFilesystem, ActiveMDS: 1,
		MetadataPool: ceph.PoolConfig{Name: mgrPeerMDSFilesystem + "-meta", PGNum: 8, Replicas: 1, MinSize: 1, NoHashPSPool: true},
		DataPool:     ceph.PoolConfig{Name: mgrPeerMDSFilesystem + "-data", PGNum: 8, Replicas: 1, MinSize: 1, NoHashPSPool: true}}
}

func (c *fixtureCluster) mgrPeerMDSStart(ctx context.Context, s *mgrPeerMDSScope) error {
	s.receipt.Filesystem = mgrPeerMDSFilesystem
	var err error
	// A partial start still returns the descriptor whose resources finish
	// removes.
	s.fs, err = cephfs.Start(ctx, c.cluster, mgrPeerMDSConfig())
	if s.fs != nil {
		for _, mds := range s.fs.MDSs() {
			if mds != nil && mds.Container != nil && mds.GetContainerID() != "" {
				s.owned[mds.GetContainerID()] = true
			}
		}
	}
	if err != nil {
		return fmt.Errorf("start the owned filesystem: %w", err)
	}
	if err := s.fs.WaitReady(ctx); err != nil {
		return fmt.Errorf("owned filesystem ready: %w", err)
	}
	status, err := s.fs.MDSStatus(ctx)
	if err != nil {
		return err
	}
	s.receipt.FSCID = status.FilesystemID
	for _, d := range append(append([]cephfs.MDSDaemonStatus{}, status.Active...), status.Standby...) {
		s.receipt.MDS = append(s.receipt.MDS, mgrPeerMDSDaemon{Name: d.Name, GID: d.GID, Rank: d.Rank, State: d.State})
	}
	if len(status.Active) != 1 || len(status.Standby) != 0 || len(s.fs.MDSs()) != 1 || s.fs.MDSs()[0].DaemonName != status.Active[0].Name {
		return fmt.Errorf("the owned filesystem does not have exactly its one active MDS: %+v", status)
	}
	s.started = true
	return nil
}

func (c *fixtureCluster) mgrPeerMDSInject(ctx context.Context, s *mgrPeerMDSScope, field string) error {
	value, err := strconv.ParseUint(field, 10, 32)
	if err != nil {
		return fmt.Errorf("invalid socket failure period %q", field)
	}
	mds := s.fs.MDSs()[0]
	inject := &mgrOSDInjectReceipt{Label: s.receipt.Label, Admitted: true, Value: value, Code: -1}
	s.receipt.Inject = inject
	code, stream, err := mds.Exec(ctx, []string{"ceph", "daemon", "mds." + mds.DaemonName, "config", "set", "ms_inject_socket_failures", field}, tcexec.Multiplexed())
	var data []byte
	if err == nil && stream != nil {
		data, err = io.ReadAll(io.LimitReader(stream, 4096))
	}
	if err != nil {
		return fmt.Errorf("mds.%s admin socket config set: %w", mds.DaemonName, err)
	}
	inject.Code, inject.Output = code, string(data)
	if code != 0 {
		return fmt.Errorf("mds.%s admin socket config set exited %d", mds.DaemonName, code)
	}
	return nil
}

// mgrPeerMDSFinish removes the owned filesystem once and confirms the
// removal from native listings and the Docker engine.
func (c *fixtureCluster) mgrPeerMDSFinish(ctx context.Context, s *mgrPeerMDSScope) error {
	if s.finished {
		return nil
	}
	r := &s.receipt.Cleanup
	r.Attempted = true
	s.finished = true
	if s.fs == nil {
		return errors.New("no owned filesystem descriptor to remove")
	}
	for _, mds := range s.fs.MDSs() {
		if mds != nil && mds.Container != nil && mds.GetContainerID() != "" {
			s.owned[mds.GetContainerID()] = true
		}
	}
	// The provider enables mon_allow_pool_delete only while it removes each
	// owned pool and restores it; the setting is read back afterwards.
	if err := s.fs.Remove(ctx); err != nil {
		return fmt.Errorf("remove the owned filesystem: %w", err)
	}
	setting, err := c.cluster.Ceph(ctx, "config", "get", "mon", "mon_allow_pool_delete")
	r.PoolDeletionAfter = strings.TrimSpace(string(setting))
	if err != nil || r.PoolDeletionAfter != "false" {
		return errors.Join(err, fmt.Errorf("pool deletion setting after the removal is %q", r.PoolDeletionAfter))
	}
	if r.FilesystemsLeft, r.PoolsLeft, err = c.mgrPeerMDSLeft(ctx); err != nil {
		return err
	}
	if len(r.FilesystemsLeft) != 0 || len(r.PoolsLeft) != 0 {
		return fmt.Errorf("owned filesystem %v or pools %v remain", r.FilesystemsLeft, r.PoolsLeft)
	}
	engine, err := rbdMirrorDockerEngine(ctx)
	if err != nil {
		return fmt.Errorf("open the Docker inventory: %w", err)
	}
	defer func() { _ = engine.Close() }()
	r.Containers = len(s.owned)
	for id := range s.owned {
		if _, err := engine.ContainerInspect(ctx, id, client.ContainerInspectOptions{}); !errdefs.IsNotFound(err) {
			return fmt.Errorf("owned MDS container removal not independently confirmed: %v", err)
		}
	}
	r.Confirmed = r.Containers != 0
	if !r.Confirmed {
		return errors.New("no owned MDS container was recorded")
	}
	return nil
}

// mgrPeerMDSLeft lists the owned filesystem and its pools where they
// remain in the native listings.
func (c *fixtureCluster) mgrPeerMDSLeft(ctx context.Context) ([]string, []string, error) {
	raw, err := c.cluster.Ceph(ctx, "fs", "ls", "--format", "json")
	if err != nil {
		return nil, nil, err
	}
	var filesystems []struct {
		Name string `json:"name"`
	}
	if len(raw) > mgrPeerMDSJSONLimit || json.Unmarshal(raw, &filesystems) != nil {
		return nil, nil, fmt.Errorf("fs ls is malformed: %q", raw)
	}
	left := []string{}
	for _, fs := range filesystems {
		if fs.Name == mgrPeerMDSFilesystem {
			left = append(left, fs.Name)
		}
	}
	raw, err = c.cluster.Ceph(ctx, "osd", "pool", "ls", "--format", "json")
	if err != nil {
		return nil, nil, err
	}
	var pools []string
	if len(raw) > mgrPeerMDSJSONLimit || json.Unmarshal(raw, &pools) != nil {
		return nil, nil, fmt.Errorf("pool listing is malformed: %q", raw)
	}
	remaining := []string{}
	for _, pool := range pools {
		if strings.HasPrefix(pool, mgrPeerMDSFilesystem+"-") {
			remaining = append(remaining, pool)
		}
	}
	return left, remaining, nil
}
