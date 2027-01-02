package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	cephfssession "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/session"
)

const mdsFreshJSONLimit = 256 << 10

type mdsFreshAddress struct {
	Type  string `json:"type"`
	Addr  string `json:"addr"`
	Nonce uint32 `json:"nonce"`
}
type mdsFreshDaemon struct {
	Name        string            `json:"name"`
	GID         uint64            `json:"gid"`
	Rank        int32             `json:"rank"`
	State       string            `json:"state"`
	Incarnation int32             `json:"incarnation"`
	Addresses   []mdsFreshAddress `json:"addresses"`
	Endpoint    string            `json:"endpoint"`
	Nonce       uint32            `json:"nonce"`
}
type mdsFreshOracle struct {
	StandbyName    string                  `json:"standby_name,omitempty"`
	StandbyGID     uint64                  `json:"standby_gid,omitempty"`
	StandbySource  string                  `json:"standby_source_commit,omitempty"`
	MDSSource      string                  `json:"mds_source_commit"`
	Source         string                  `json:"source_commit"`
	Token          string                  `json:"token"`
	FSID           string                  `json:"fsid"`
	FSCID          int64                   `json:"fscid"`
	FSName         string                  `json:"fs_name"`
	FSMapEpoch     uint32                  `json:"fsmap_epoch"`
	MDSMapEpoch    uint32                  `json:"mdsmap_epoch"`
	MetadataPool   int64                   `json:"metadata_pool"`
	DataPools      []int64                 `json:"data_pools"`
	ClientIdentity string                  `json:"client_identity"`
	MDS            mdsFreshDaemon          `json:"mds"`
	BeforeSessions []cephfssession.Session `json:"before_sessions"`
	Filesystem     json.RawMessage         `json:"filesystem"`
	FSDump         json.RawMessage         `json:"fs_dump"`
	// Features are the CephFS features that the release knows, as its MON lists
	// them. The MDS is built with the same list and offers it in its OPEN.
	Features []mdsFreshFeature `json:"cephfs_features"`
}
type mdsFreshFeature struct {
	Index uint   `json:"index"`
	Name  string `json:"name"`
}
type mdsFreshScope struct {
	mu               sync.Mutex
	fs               *cephfs.Filesystem
	client           *ceph.ClientConfig
	out, token, name string
	oracle           mdsFreshOracle
	globalID         uint64
	otherGlobalID    uint64
	lastRequestID    int64
	cleanupAttempted bool
	cleanupErr       error
	removeFilesystem func(context.Context) error
}
type mdsFreshNativeFS struct {
	ID  int64 `json:"id"`
	Map struct {
		Epoch        uint32            `json:"epoch"`
		Name         string            `json:"fs_name"`
		Enabled      bool              `json:"enabled"`
		MaxMDS       int               `json:"max_mds"`
		MetadataPool int64             `json:"metadata_pool"`
		DataPools    []int64           `json:"data_pools"`
		In           []int             `json:"in"`
		Up           map[string]uint64 `json:"up"`
		Failed       []int             `json:"failed"`
		Stopped      []int             `json:"stopped"`
		Damaged      []int             `json:"damaged"`
		Info         map[string]struct {
			mdsFreshDaemon
			Addrs struct {
				Vector []mdsFreshAddress `json:"addrvec"`
			} `json:"addrs"`
			JoinFSCID int64 `json:"join_fscid"`
		} `json:"info"`
	} `json:"mdsmap"`
}

// Native map data stays consumer-only. A complete identity must agree with the
// provider-owned filesystem, daemon descriptor and independent native OSDMap.
func parseMDSFreshOracle(p profile, token, name, identity string, owned map[string]bool, status *cephfs.FilesystemStatus, get, dump, osd []byte) (mdsFreshOracle, error) {
	var result mdsFreshOracle
	if len(token) != 32 || name != "ceph-msgr-fresh-"+token || identity != "client.mds-fresh-"+token || status == nil || status.FilesystemName != name || len(owned) == 0 {
		return result, errors.New("MDS fresh owned scope differs")
	}
	if _, err := hex.DecodeString(token); err != nil {
		return result, errors.New("MDS fresh token differs")
	}
	fsidHex := strings.ReplaceAll(p.fsid, "-", "")
	if len(p.fsid) != 36 || p.fsid[8] != '-' || p.fsid[13] != '-' || p.fsid[18] != '-' || p.fsid[23] != '-' || len(fsidHex) != 32 {
		return result, errors.New("MDS fresh fixture FSID is invalid")
	}
	if _, err := hex.DecodeString(fsidHex); err != nil {
		return result, errors.New("MDS fresh fixture FSID is invalid")
	}
	for _, data := range [][]byte{get, dump, osd} {
		if len(data) == 0 || len(data) > mdsFreshJSONLimit || !json.Valid(data) {
			return result, errors.New("MDS fresh native JSON exceeds its bound or is invalid")
		}
	}
	var fs mdsFreshNativeFS
	var directory struct {
		Epoch       uint32            `json:"epoch"`
		Filesystems []json.RawMessage `json:"filesystems"`
		Standbys    []json.RawMessage `json:"standbys"`
	}
	var pools struct {
		FSID  string `json:"fsid"`
		Pools []struct {
			ID   int64  `json:"pool"`
			Name string `json:"pool_name"`
		} `json:"pools"`
	}
	if json.Unmarshal(get, &fs) != nil || json.Unmarshal(dump, &directory) != nil || json.Unmarshal(osd, &pools) != nil || p.fsid == "" || pools.FSID != p.fsid {
		return result, errors.New("MDS fresh native cluster identity differs")
	}
	// The oracle describes rank 0. The multi-rank profile also requires its
	// second active rank and one owned standby (the rank fixture proves
	// those daemons separately).
	active, standby := p.mdsFreshTopology()
	if p.mixedRank() {
		standby = 1
	}
	if directory.Epoch == 0 || len(directory.Filesystems) != 1 || directory.Standbys == nil || len(directory.Standbys) != standby || fs.ID < 0 || fs.ID > math.MaxInt32 || fs.ID != status.FilesystemID ||
		status.MaxMDS != active || len(status.Active) != active || len(status.Standby) != standby || len(status.StandbyReplay) != 0 || len(owned) != active+standby {
		return result, errors.New("MDS fresh filesystem or rank topology differs")
	}
	var fromGet, fromDump any
	if json.Unmarshal(get, &fromGet) != nil || json.Unmarshal(directory.Filesystems[0], &fromDump) != nil || !reflect.DeepEqual(fromGet, fromDump) {
		return result, errors.New("MDS fresh native fs get and fs dump disagree")
	}
	m := fs.Map
	in := make([]int, active)
	for rank := range in {
		in[rank] = rank
	}
	if m.Name != name || m.Epoch == 0 || !m.Enabled || m.MaxMDS != active || !reflect.DeepEqual(m.In, in) || len(m.Up) != active || len(m.Info) != active || len(m.Failed)+len(m.Stopped)+len(m.Damaged) != 0 || m.MetadataPool < 0 || len(m.DataPools) != 1 || m.DataPools[0] < 0 || m.DataPools[0] == m.MetadataPool {
		return result, errors.New("MDS fresh native map metadata differs")
	}
	for _, d := range append(append([]cephfs.MDSDaemonStatus{}, status.Active...), status.Standby...) {
		if !d.Owned || !owned[d.Name] || d.GID == 0 {
			return result, errors.New("MDS fresh filesystem has a daemon it does not own")
		}
	}
	a := status.Active[0]
	info, ok := m.Info["gid_"+strconv.FormatUint(a.GID, 10)]
	if !ok || !a.Owned || !owned[a.Name] || a.Rank != 0 || a.GID == 0 || a.State != "up:active" || info.Name != a.Name || info.GID != a.GID || info.Rank != 0 || info.State != a.State || info.JoinFSCID != fs.ID || info.Incarnation < 0 || m.Up["mds_0"] != a.GID {
		return result, errors.New("MDS fresh active native daemon identity differs")
	}
	wantedPools := map[string]int64{name + "-meta": m.MetadataPool, name + "-data": m.DataPools[0]}
	seen := map[string]bool{}
	for _, pool := range pools.Pools {
		if want, exists := wantedPools[pool.Name]; exists {
			if seen[pool.Name] || want != pool.ID {
				return result, errors.New("MDS fresh native owned pool identity differs")
			}
			seen[pool.Name] = true
		}
	}
	if len(seen) != 2 || len(info.Addrs.Vector) == 0 || len(info.Addrs.Vector) > 16 {
		return result, errors.New("MDS fresh owned pools or address vector missing")
	}
	selected := 0
	for _, address := range info.Addrs.Vector {
		endpoint, err := netip.ParseAddrPort(address.Addr)
		if err != nil || endpoint.Port() == 0 || endpoint.Addr().IsUnspecified() || endpoint.Addr().IsMulticast() || endpoint.Addr().Is4In6() || endpoint.Addr().Zone() != "" || address.Type != "v1" && address.Type != "v2" {
			return result, errors.New("MDS fresh native address is invalid")
		}
		family := "6"
		if endpoint.Addr().Is4() {
			family = "4"
		}
		if address.Type == "v2" && family == p.ipFamily {
			if address.Nonce == 0 {
				return result, errors.New("MDS fresh selected daemon nonce is zero")
			}
			selected++
			info.Endpoint, info.Nonce = address.Addr, address.Nonce
		}
	}
	if selected != 1 {
		return result, errors.New("MDS fresh requires exactly one advertised v2 address of the selected family")
	}
	info.Addresses = info.Addrs.Vector
	return mdsFreshOracle{Source: p.release().Commit, MDSSource: p.roleRelease(mdsCeph).Commit, Token: token, FSID: p.fsid, FSCID: fs.ID, FSName: name,
		FSMapEpoch: directory.Epoch, MDSMapEpoch: m.Epoch, MetadataPool: m.MetadataPool, DataPools: m.DataPools,
		ClientIdentity: identity, MDS: info.mdsFreshDaemon, Filesystem: bytes.Clone(get), FSDump: bytes.Clone(dump)}, nil
}

func writeMDSFreshJSON(out, name string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil || len(data) > 1<<20 {
		return errors.Join(err, errors.New("MDS fresh public evidence cannot be encoded within its bound"))
	}
	return publishAckData(out, name, append(data, '\n'))
}

func (c *fixtureCluster) mdsFreshOwnership() map[string]string {
	if c == nil || c.cluster == nil || !c.profile.mdsFresh {
		return nil
	}
	result := map[string]string{}
	for _, fs := range cephfs.Filesystems(c.cluster) {
		if fs == nil {
			continue
		}
		for _, daemon := range fs.MDSs() {
			if daemon != nil && daemon.Container != nil && daemon.GetContainerID() != "" {
				result["mds."+daemon.DaemonName] = daemon.GetContainerID()
			}
		}
	}
	return result
}

// parseMDSFreshFeatures requires the closed range of bits 0 to the last one that
// MDSMonitor prints for "fs feature ls". Client features fit one 64-bit block.
func parseMDSFreshFeatures(data []byte) ([]mdsFreshFeature, error) {
	var features []mdsFreshFeature
	if len(data) > mdsFreshJSONLimit || json.Unmarshal(data, &features) != nil || len(features) == 0 || len(features) > 64 {
		return nil, errors.New("MDS fresh native feature list differs")
	}
	for i, feature := range features {
		if feature.Index != uint(i) || feature.Name == "" {
			return nil, errors.New("MDS fresh native feature list has a gap")
		}
	}
	return features, nil
}

func (c *fixtureCluster) readMDSFreshOracle(ctx context.Context) (mdsFreshOracle, error) {
	s := c.mdsFresh
	var zero mdsFreshOracle
	for attempt := 0; ; attempt++ {
		get, err := c.cephCommand(ctx, "fs", "get", s.name, "--format", "json")
		if err != nil {
			return zero, err
		}
		dump, err := c.cephCommand(ctx, "fs", "dump", "--format", "json")
		if err != nil {
			return zero, err
		}
		osd, err := c.cephCommand(ctx, "osd", "dump", "--format", "json")
		if err != nil {
			return zero, err
		}
		status, err := s.fs.MDSStatus(ctx)
		if err != nil {
			return zero, err
		}
		owned := map[string]bool{}
		for _, daemon := range s.fs.MDSs() {
			if daemon != nil && daemon.Container != nil && daemon.GetContainerID() != "" {
				owned[daemon.DaemonName] = true
			}
		}
		result, err := parseMDSFreshOracle(c.profile, s.token, s.name, "client.mds-fresh-"+s.token, owned, status, get, dump, osd)
		if err == nil {
			result.StandbyName, result.StandbyGID, result.StandbySource = s.oracle.StandbyName, s.oracle.StandbyGID, s.oracle.StandbySource
			if result.MDS.Name == result.StandbyName {
				result.MDSSource = result.StandbySource
			}
			return result, nil
		}
		if attempt == 2 {
			return zero, err
		}
		// Only read-only map observations are repeated. No mutating command
		// is replayed when a map is changing or startup becomes uncertain.
		if waitErr := sleepContext(ctx, 200*time.Millisecond); waitErr != nil {
			return zero, errors.Join(err, waitErr)
		}
	}
}

// prepareMDSFresh creates a filesystem with one active rank and an optional mixed standby
// or two or three active ranks with one standby, as selected by mdsFreshTopology.
// It never adopts an existing filesystem. The MDS service modes stay at native
// defaults; the Go test offers one mode and does not claim the server rejects
// others. The endpoint is the single advertised numeric v2 address of the
// selected family; no port is guessed. An accepted connection holds a closed
// Session that is not in SessionMap until OPEN (mds/MDSDaemon.cc), so absence
// from session ls shows only that no session is open.
func (c *fixtureCluster) prepareMDSFresh(ctx context.Context, out string) error {
	if !c.profile.mdsFresh || !c.profile.osd || !c.profile.mdsFreshOSDAllowed() || c.profile.osdReplicas != "1" || c.mdsFresh != nil {
		return errors.New("invalid MDS fresh fixture preparation scope")
	}
	ctx, stop := context.WithTimeout(ctx, fixtureStartupTimeout)
	defer stop()
	initial, err := c.cephCommand(ctx, "fs", "dump", "--format", "json")
	if err := checkFreshDirectory(initial, err); err != nil {
		return err
	}
	var token [16]byte
	if _, err := rand.Read(token[:]); err != nil {
		return err
	}
	s := &mdsFreshScope{out: out, token: hex.EncodeToString(token[:])}
	s.name = "ceph-msgr-fresh-" + s.token
	s.removeFilesystem = func(call context.Context) error { return removeOwnedFilesystem(call, c.cluster, s.name) }
	c.mdsFresh = s
	// Record names before the first mutation, including partial Start errors.
	if err := writeMDSFreshJSON(out, "mds-fresh-owned.json", map[string]any{"source_commit": c.profile.roleRelease(mdsCeph).Commit, "token": s.token, "fsid": c.profile.fsid, "fs_name": s.name}); err != nil {
		return err
	}
	s.fs, err = cephfs.Start(ctx, c.cluster, mdsFreshFilesystemConfig(c.profile, s.name))
	if err != nil {
		return fmt.Errorf("prepare owned MDS fresh filesystem: %w", err)
	}
	if err := s.fs.WaitReady(ctx); err != nil {
		return err
	}
	if c.profile.mixedRank() {
		spare, err := s.fs.AddMDS(ctx, cephfs.MDSOptions{}.WithImage(c.profile.spareRelease().Image))
		if err != nil {
			return fmt.Errorf("add mixed standby: %w", err)
		}
		status, err := s.fs.MDSStatus(ctx)
		if err != nil || status == nil || spare == nil || len(status.Standby) != 1 || status.Standby[0].Name != spare.DaemonName || !status.Standby[0].Owned || status.Standby[0].GID == 0 {
			return fmt.Errorf("mixed standby identity differs: %v", err)
		}
		s.oracle.StandbyName, s.oracle.StandbyGID, s.oracle.StandbySource = spare.DaemonName, status.Standby[0].GID, c.profile.spareRelease().Commit
	}
	if err := c.verifyMDSFreshPoolPolicy(ctx, out, s.name); err != nil {
		return err
	}
	s.oracle, err = c.readMDSFreshOracle(ctx)
	if err != nil {
		return err
	}
	// Read once: every control request reads the oracle again to prove that the
	// daemon is still the same, and the features belong to the release.
	features, err := c.cephCommand(ctx, "fs", "feature", "ls", "--format", "json")
	if err != nil {
		return err
	}
	if s.oracle.Features, err = parseMDSFreshFeatures(features); err != nil {
		return err
	}
	clientName := "mds-fresh-" + s.token
	// AUTH/MGR/MDS are requested, but native KeyServerData::get_caps returns
	// an empty capability ticket for an existing identity's omitted service.
	// Requesting a MGR ticket does not require granting MGR permissions.
	if err := c.createFixtureIdentity(ctx, fixtureIdentity{name: clientName, caps: mdsFreshCaps(s.name), client: &s.client, keyFile: filepath.Join(out, "mds-fresh.key"), keyring: true}); err != nil {
		return err
	}
	s.oracle.BeforeSessions, err = cephfssession.List(ctx, s.fs)
	if err != nil || len(s.oracle.BeforeSessions) > 4096 {
		return errors.Join(err, errors.New("native MDS fresh baseline sessions unavailable within bound"))
	}
	var peers map[string]string
	if json.Unmarshal([]byte(c.profile.peers), &peers) != nil || peers == nil {
		return errors.New("MDS fresh relay peer inventory missing")
	}
	peers["mds."+s.oracle.MDS.Name] = s.oracle.MDS.Endpoint
	encoded, _ := json.Marshal(peers)
	c.profile.peers, c.profile.mdsFreshIdentity = string(encoded), s.oracle.ClientIdentity
	if err := os.WriteFile(filepath.Join(out, "peers.json"), encoded, 0600); err != nil {
		return err
	}
	return writeMDSFreshJSON(out, "mds-fresh-oracle.json", s.oracle)
}

func mdsFreshCaps(name string) ceph.ClientCaps {
	return ceph.ClientCaps{Mon: "allow r", MDS: "allow r fsname=" + name}
}

// validateMDSFreshPoolPolicy checks every pool after cephfs.Start created the
// owned filesystem's pools. The legacy fixture keeps HASHPSPOOL off for
// every pool, including the new metadata and data pools
// (ceph-testcontainers-go v0.3.0 "Profiles": check every pool's flags, not
// only the pool under test). Flags are verified, never repaired.
func validateMDSFreshPoolPolicy(policy poolPolicy, name string, managers bool) error {
	if err := validateLegacyPoolPolicy(policy, managers); err != nil {
		return fmt.Errorf("MDS fresh legacy pool policy: %w", err)
	}
	for _, pool := range []string{name + "-meta", name + "-data"} {
		if !slices.ContainsFunc(policy.Pools, func(entry poolPolicyEntry) bool { return entry.Name == pool }) {
			return fmt.Errorf("MDS fresh legacy pool policy lacks owned pool %s", pool)
		}
	}
	return nil
}

func (c *fixtureCluster) verifyMDSFreshPoolPolicy(ctx context.Context, out, name string) error {
	if !c.profile.mdsPublicClient() {
		return nil
	}
	policy, err := c.poolPolicy(ctx)
	if err != nil {
		return err
	}
	if err := validateMDSFreshPoolPolicy(policy, name, c.profile.mgrCount == "2"); err != nil {
		return err
	}
	return writeMDSFreshJSON(out, "mds-fresh-pool-policy.json", policy)
}

func mdsFreshFilesystemConfig(p profile, name string) cephfs.Config {
	legacy := p.mdsPublicClient()
	active, standby := p.mdsFreshTopology()
	return cephfs.Config{Name: name, ActiveMDS: active, StandbyMDS: standby,
		MetadataPool: ceph.PoolConfig{Name: name + "-meta", PGNum: 16, Replicas: 1, MinSize: 1, NoHashPSPool: legacy},
		DataPool:     ceph.PoolConfig{Name: name + "-data", PGNum: 1, Replicas: 1, MinSize: 1, NoHashPSPool: legacy}}
}

func parseMDSFreshObservation(fields []string, token string, previousID int64, previousGlobalID uint64) (int64, uint64, error) {
	if len(fields) != 3 || len(token) != 32 || fields[1] != token {
		return 0, 0, errors.New("invalid owned MDS fresh observation scope")
	}
	if _, err := hex.DecodeString(token); err != nil {
		return 0, 0, errors.New("invalid owned MDS fresh observation token")
	}
	id, err := strconv.ParseInt(fields[0], 10, 64)
	gid, gidErr := strconv.ParseUint(fields[2], 10, 64)
	if err != nil || gidErr != nil || id <= previousID || id <= 0 || gid == 0 || previousGlobalID != 0 && gid != previousGlobalID || strconv.FormatInt(id, 10) != fields[0] || strconv.FormatUint(gid, 10) != fields[2] {
		return 0, 0, errors.New("invalid MDS fresh observation identity")
	}
	return id, gid, nil
}

func lockMDSFresh(ctx context.Context, mu *sync.Mutex) error {
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if mu.TryLock() {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}

func (c *fixtureCluster) observeMDSFresh(ctx context.Context, out string, fields []string) error {
	s := c.mdsFresh
	if !c.profile.mdsFresh || s == nil || s.fs == nil || s.out != out {
		return errors.New("invalid owned MDS fresh observation scope")
	}
	ctx, stop := context.WithTimeout(ctx, 15*time.Second)
	defer stop()
	if err := lockMDSFresh(ctx, &s.mu); err != nil {
		return err
	}
	defer s.mu.Unlock()
	if s.cleanupAttempted {
		return errors.New("MDS fresh observation requested after cleanup began")
	}
	var id int64
	var gid uint64
	var gids []uint64
	var err error
	if c.profile.mdsCommands {
		id, gids, err = parseMDSCommandsObservation(fields, s.token, s.lastRequestID, s.globalID, s.otherGlobalID)
		if err == nil {
			gid = gids[0]
		}
	} else {
		id, gid, err = parseMDSFreshObservation(fields, s.token, s.lastRequestID, s.globalID)
	}
	if err != nil {
		return err
	}
	current, err := c.readMDSFreshOracle(ctx)
	if err != nil {
		return err
	}
	if current.FSID != s.oracle.FSID || current.FSCID != s.oracle.FSCID || current.MDS.GID != s.oracle.MDS.GID || current.MDS.Endpoint != s.oracle.MDS.Endpoint || current.MDS.Nonce != s.oracle.MDS.Nonce || current.MDS.Incarnation != s.oracle.MDS.Incarnation || current.MetadataPool != s.oracle.MetadataPool || !reflect.DeepEqual(current.DataPools, s.oracle.DataPools) {
		return errors.New("MDS fresh native target changed during the owned observation")
	}
	sessions, err := cephfssession.List(ctx, s.fs)
	if err != nil || len(sessions) > 4096 {
		return errors.Join(err, errors.New("MDS fresh native sessions unavailable within bound"))
	}
	present := false
	var presentIDs []uint64
	for _, session := range sessions {
		if session.Rank != 0 {
			return errors.New("MDS fresh session observation includes another rank")
		}
		present = present || session.ID == gid
		for _, expected := range gids {
			if session.ID == expected {
				present, presentIDs = true, append(presentIDs, expected)
			}
		}
	}
	result := struct {
		Source     string                  `json:"source_commit"`
		Token      string                  `json:"token"`
		RequestID  int64                   `json:"request_id"`
		FSID       string                  `json:"fsid"`
		FSCID      int64                   `json:"fscid"`
		FSName     string                  `json:"fs_name"`
		MDSGID     uint64                  `json:"mds_gid"`
		Rank       int32                   `json:"rank"`
		GlobalID   uint64                  `json:"expected_global_id"`
		GlobalIDs  []uint64                `json:"expected_global_ids,omitempty"`
		PresentIDs []uint64                `json:"present_global_ids,omitempty"`
		Present    bool                    `json:"expected_global_id_present"`
		Sessions   []cephfssession.Session `json:"sessions"`
		Filesystem json.RawMessage         `json:"filesystem"`
		FSDump     json.RawMessage         `json:"fs_dump"`
	}{c.profile.roleRelease(mdsCeph).Commit, s.token, id, current.FSID, current.FSCID, current.FSName, current.MDS.GID, current.MDS.Rank, gid, gids, presentIDs, present, sessions, current.Filesystem, current.FSDump}
	if err := writeMDSFreshJSON(out, "mds-fresh-session-result.json", result); err != nil {
		return err
	}
	s.lastRequestID, s.globalID = id, gid
	if len(gids) == 2 {
		s.otherGlobalID = gids[1]
	}
	if present {
		return errors.New("fresh Messenger client's GlobalID unexpectedly owns an open native MDS session")
	}
	return nil
}

// Reserve each phase independently. Metadata can issue three native reads.
// Data may need both an OSD restart and the outstanding reader to finish.
// Ranks and completion each need a topology wait before namespace readback.
const (
	// Filesystem.Remove uses the provider startup timeout for draining
	// ranks, removing MDS daemons, and deleting both pools and their rules.
	mdsFilesystemBound = fixtureStartupTimeout
	mdsFinishLockBound = 15 * time.Second
	mdsFreshFinishBase = mdsFilesystemBound + 2*cephCommandBound + 2*identityRemoveBound + mdsFinishLockBound
	mdsRestoreBound    = 90 * time.Second
	mdsCheckBound      = 45 * time.Second
	mdsIdentityBound   = 4 * identityRemoveBound
	mdsMetadataBound   = 2*mdsRestoreBound + 3*30*time.Second + 2*mdsCheckBound
	// Runtime, OSD drop and blocklist repair each have their own window.
	// Resolve the owned OSD before its restart wait.
	mdsDataRestartBound = mdsCheckBound + mdsCephFSDataOSDRestartWait
	mdsDataBound        = 3*mdsRestoreBound + mdsDataRestartBound + mdsReaderBound + mdsCheckBound
	mdsReaderBound      = mdsCephFSDataReaderTimeout + 15*time.Second
	mdsPinBound         = 3 * 30 * time.Second // read, restore, verify
	mdsRankBound        = time.Minute + 2*mdsRestoreBound + 2*mdsCheckBound
)

func (p profile) mdsFinishBudget() time.Duration {
	budget := mdsFreshFinishBase
	if p.mdsSessions {
		budget += 4*mdsRestoreBound + 2*mdsCheckBound + identityRemoveBound
	}
	if p.mdsCephFS {
		budget += mdsMetadataBound + mdsIdentityBound
	}
	if p.mdsCephFSData {
		budget += mdsDataBound + mdsIdentityBound
	}
	if p.mdsCephFSRanks {
		plan := mdsCephFSRanksPlanFor("", p.mdsCephFSRanksReplay)
		budget += time.Minute + 2*mdsRestoreBound + 2*mdsCheckBound + time.Duration(len(plan.pinTargets()))*mdsPinBound + 2*identityRemoveBound
	}
	if p.mdsCephFSCompletion {
		budget += mdsRankBound + mdsIdentityBound
	}
	return budget
}

// finishMDSFresh records the cleanup attempt before calling the provider.
// A later call returns the cached result without repeating a removal or
// identity revocation whose outcome may be unknown.
func (c *fixtureCluster) finishMDSFresh(ctx context.Context) error {
	if c == nil || c.mdsFresh == nil {
		return nil
	}
	s := c.mdsFresh
	budget := c.profile.mdsFinishBudget()
	ctx, stop := context.WithTimeout(ctx, budget)
	defer stop()
	// Before the lock is acquired, teardown can still owe the entire
	// finish. Bound this wait independently of the resource operations.
	lock, unlock := context.WithTimeout(ctx, mdsFinishLockBound)
	lockErr := lockMDSFresh(lock, &s.mu)
	unlock()
	if lockErr != nil {
		return fmt.Errorf("lock fresh cleanup: %w", lockErr)
	}
	defer s.mu.Unlock()
	if s.cleanupAttempted {
		return s.cleanupErr
	}
	s.cleanupAttempted = true
	receipt := freshCleanup{Source: c.profile.roleRelease(mdsCeph).Commit, Token: s.token, FSID: c.profile.fsid, FSName: s.name, FSCID: s.oracle.FSCID, MetadataPool: s.oracle.MetadataPool, DataPools: s.oracle.DataPools, Attempted: true, RemovePending: true}
	if err := writeMDSFreshJSON(s.out, "mds-fresh-cleanup.json", receipt); err != nil {
		// Keep the failure and still remove resources this scope owns.
		s.cleanupErr = err
	}
	// Owned session mutations, blocklist entries and their identity are
	// reconciled while the MDS still exists. Their failure is reported but does
	// not prevent the filesystem removal below.
	sessionsErr := c.finishMDSSessions(ctx)
	receipt.SessionsRestored = c.mdsSessions != nil && sessionsErr == nil
	// CephFS acceptance verifies its namespace, sessions and blocklist while
	// the MDS still exists, then removes its two identities.
	cephfsErr := c.finishMDSCephFS(ctx)
	receipt.CephFSVerified = c.mdsCephFS != nil && cephfsErr == nil
	ranksErr := c.finishMDSCephFSRanks(ctx)
	receipt.CephFSRanksVerified = c.mdsCephFSRanks != nil && ranksErr == nil
	completionErr := c.finishMDSCephFSCompletion(ctx)
	receipt.CephFSCompletion = c.mdsCephFSCompletion != nil && completionErr == nil
	dataErr := c.finishMDSCephFSData(ctx)
	receipt.CephFSData = c.mdsCephFSData != nil && dataErr == nil
	sessionsErr = errors.Join(sessionsErr, cephfsErr, ranksErr, completionErr, dataErr)

	fsErr := c.removeFreshFilesystem(ctx, &receipt)
	identityErr := c.removeFreshIdentities(ctx, &receipt)
	removeErr := errors.Join(s.cleanupErr, sessionsErr, fsErr, identityErr)
	receipt.Completed = removeErr == nil
	if removeErr != nil {
		receipt.Error = removeErr.Error()
	}
	s.cleanupErr = errors.Join(removeErr, writeMDSFreshJSON(s.out, "mds-fresh-cleanup.json", receipt))
	return s.cleanupErr
}

type freshCleanup struct {
	Source                 string          `json:"source_commit"`
	Token                  string          `json:"token"`
	FSID                   string          `json:"fsid"`
	FSName                 string          `json:"fs_name"`
	FSCID                  int64           `json:"fscid"`
	MetadataPool           int64           `json:"metadata_pool"`
	DataPools              []int64         `json:"data_pools"`
	Attempted              bool            `json:"attempted"`
	RemovePending          bool            `json:"remove_pending"`
	FilesystemRemoved      bool            `json:"filesystem_removed"`
	PoolsRemoved           bool            `json:"pools_removed"`
	IdentityRemoved        bool            `json:"identity_removed"`
	CommandIdentityRemoved bool            `json:"command_identity_removed,omitempty"`
	SessionsRestored       bool            `json:"sessions_restored,omitempty"`
	CephFSVerified         bool            `json:"cephfs_verified,omitempty"`
	CephFSRanksVerified    bool            `json:"cephfs_ranks_verified,omitempty"`
	CephFSCompletion       bool            `json:"cephfs_completion_verified,omitempty"`
	CephFSData             bool            `json:"cephfs_data_verified,omitempty"`
	Completed              bool            `json:"completed"`
	Error                  string          `json:"error,omitempty"`
	FSDump                 json.RawMessage `json:"fs_dump,omitempty"`
	OSDDump                json.RawMessage `json:"osd_dump,omitempty"`
}

func (c *fixtureCluster) removeFreshFilesystem(ctx context.Context, receipt *freshCleanup) error {
	s := c.mdsFresh
	var removeErr error
	if s.removeFilesystem == nil {
		removeErr = errors.New("owned MDS fresh removal operation unavailable")
	} else {
		remove, cancel := context.WithTimeout(ctx, mdsFilesystemBound)
		removeErr = s.removeFilesystem(remove)
		cancel()
	}

	if removeErr != nil {
		return fmt.Errorf("remove fresh filesystem: %w", removeErr)
	}
	receipt.RemovePending = false
	if err := c.checkFreshFilesystem(ctx, receipt); err != nil {
		return fmt.Errorf("verify fresh filesystem removal: %w", err)
	}
	if err := c.checkFreshPools(ctx, receipt); err != nil {
		return fmt.Errorf("verify fresh pool removal: %w", err)
	}
	return nil
}

func (c *fixtureCluster) checkFreshFilesystem(ctx context.Context, receipt *freshCleanup) error {
	s := c.mdsFresh
	var removeErr error
	receipt.FSDump, removeErr = c.cephCommand(ctx, "fs", "dump", "--format", "json")
	var fs struct {
		Filesystems []struct {
			ID  int64 `json:"id"`
			Map struct {
				Name string `json:"fs_name"`
			} `json:"mdsmap"`
		} `json:"filesystems"`
	}
	if removeErr == nil && (len(receipt.FSDump) > mdsFreshJSONLimit || json.Unmarshal(receipt.FSDump, &fs) != nil || fs.Filesystems == nil) {
		removeErr = errors.New("MDS fresh cleanup native FSMap unavailable")
	}
	if removeErr == nil {
		receipt.FilesystemRemoved = true
		for _, f := range fs.Filesystems {
			if f.Map.Name == s.name || s.oracle.FSCID > 0 && f.ID == s.oracle.FSCID {
				receipt.FilesystemRemoved = false
				removeErr = errors.New("owned MDS fresh filesystem remained after Remove")
			}
		}
	}

	return removeErr
}

func (c *fixtureCluster) checkFreshPools(ctx context.Context, receipt *freshCleanup) error {
	s := c.mdsFresh
	var removeErr error
	receipt.OSDDump, removeErr = c.cephCommand(ctx, "osd", "dump", "--format", "json")
	var pools struct {
		FSID  string `json:"fsid"`
		Pools []struct {
			Name string `json:"pool_name"`
		} `json:"pools"`
	}
	if removeErr == nil && (len(receipt.OSDDump) > mdsFreshJSONLimit || json.Unmarshal(receipt.OSDDump, &pools) != nil || pools.FSID != c.profile.fsid || pools.Pools == nil) {
		removeErr = errors.New("MDS fresh cleanup native OSDMap unavailable")
	}
	if removeErr == nil {
		receipt.PoolsRemoved = true
		for _, p := range pools.Pools {
			if p.Name == s.name+"-meta" || p.Name == s.name+"-data" {
				receipt.PoolsRemoved = false
				removeErr = errors.New("owned MDS fresh pools remained after Remove")
			}
		}
	}

	return removeErr
}

func (c *fixtureCluster) removeFreshIdentities(ctx context.Context, receipt *freshCleanup) error {
	s := c.mdsFresh
	var removeErr error
	removeIdentity := func(client *ceph.ClientConfig) bool {
		call, cancel := context.WithTimeout(ctx, identityRemoveBound)
		defer cancel()
		err := client.Remove(call)
		removeErr = errors.Join(removeErr, err)
		return err == nil
	}
	if c.mdsCommands != nil && c.mdsCommands.client != nil {
		receipt.CommandIdentityRemoved = removeIdentity(c.mdsCommands.client)
	}
	if s.client != nil {
		receipt.IdentityRemoved = removeIdentity(s.client)
	}

	if removeErr != nil {
		return fmt.Errorf("remove fresh identities: %w", removeErr)
	}
	return nil
}

// removeOwnedFilesystem removes the owned filesystem of the given name through
// its descriptor, including one whose Start partially failed.
func removeOwnedFilesystem(ctx context.Context, cluster *ceph.Container, name string) error {
	for _, fs := range cephfs.Filesystems(cluster) {
		if fs.FilesystemName == name {
			return fs.Remove(ctx)
		}
	}
	return fmt.Errorf("no owned filesystem %q", name)
}

// saveMetadata collects these public receipts of this
// file's controls when they exist.
var _ = collectDiagnosticFiles(
	"mds-fresh-cleanup.json",
	"mds-fresh-oracle.json",
	"mds-fresh-owned.json",
	"mds-fresh-pool-policy.json",
	"mds-fresh-results.json",
	"mds-fresh-session-result.json",
)

func checkFreshDirectory(initial []byte, err error) error {
	if err != nil {
		return fmt.Errorf("MDS fresh fs dump: %w", err)
	}
	if len(initial) > mdsFreshJSONLimit {
		return fmt.Errorf("MDS fresh fs dump exceeds %d bytes", mdsFreshJSONLimit)
	}
	var directory struct {
		Filesystems []json.RawMessage `json:"filesystems"`
		Standbys    []json.RawMessage `json:"standbys"`
	}

	if err := json.Unmarshal(initial, &directory); err != nil {
		return fmt.Errorf("decode MDS fresh fs dump: %w", err)
	}
	if directory.Filesystems == nil || directory.Standbys == nil {
		return errors.New("MDS fresh fs dump missing filesystems or standbys")
	}
	if len(directory.Filesystems)+len(directory.Standbys) != 0 {
		return fmt.Errorf("MDS fresh requires an empty directory, found %d filesystems and %d standbys", len(directory.Filesystems), len(directory.Standbys))
	}
	return nil
}

func (f mdsFreshOracle) successor(old, name string, gid uint64) bool {
	if f.StandbyName == "" {
		return name == old
	}
	return name != old && name == f.StandbyName && gid != 0 && gid == f.StandbyGID
}
