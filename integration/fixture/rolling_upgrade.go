package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

var upgradeCeph = defineInput("upgrade_ceph", "")
var _ = defineRequestControl("rolling-upgrade", controlAfterRanked, (*fixtureCluster).controlRollingUpgrade)
var _ = collectDiagnosticFiles("rolling-upgrade.json")

const rollingFS = "msgr-rolling"

type rollingUpgrade struct {
	fs          *cephfs.Filesystem
	replacement testcontainers.Container
	steps       []upgradeStep
}

type upgradeStep struct {
	Action   string
	Daemon   string
	Version  string
	Epoch    uint32
	Minimum  uint8
	Required string
	MgrGID   uint64
	FSCID    int32
	MDS      string
	GID      uint64
	State    string
}

func (p profile) rolling() bool { return p.input(upgradeCeph) != "" }

func (p profile) checkUpgrade() error {
	if !p.rolling() {
		return nil
	}
	to, err := cephReleases.selectRelease(p.input(upgradeCeph))
	from := p.release()
	if err != nil || to.Commit == "" || from.Commit == "" || p.image != from.Image || to.Number != from.Number+2 || (from.Number != 17 && from.Number != 19) ||
		p.testRun != "^TestCephRollingUpgradeIntegration$" || !p.osd || p.osdStore != "bluestore" || p.osdReplicas != "1" || p.osdProfile != "replicated-pg-reply-v8" || p.mgrCount != "2" ||
		p.capabilities != "" || p.mdsFresh || p.rbdBase || p.input(peersCeph) != "" || p.input(mdsCeph) != "" || p.input(osdCeph) != "" || p.input(mgrCeph) != "" || p.input(oracleCeph) != "" {
		return fmt.Errorf("unsupported rolling upgrade from %s to %s", from.Version, p.input(upgradeCeph))
	}
	return nil
}

func (c *fixtureCluster) startRollingFS(ctx context.Context) error {
	fs, err := cephfs.Start(ctx, c.cluster, mdsFreshFilesystemConfig(c.profile, rollingFS))
	if err != nil {
		return err
	}
	c.upgrade = &rollingUpgrade{fs: fs}
	return fs.WaitReady(ctx)
}

func (c *fixtureCluster) controlRollingUpgrade(ctx context.Context, out string, fields []string) error {
	actions := [...]string{"initial", "mon-a", "mon-b", "mon-c", "mgr-a", "mgr-b", "osd", "mds", "active"}
	u := c.upgrade
	if u == nil || len(fields) != 2 || len(u.steps) >= len(actions) || fields[1] != actions[len(u.steps)] {
		return errors.New("unexpected rolling upgrade request")
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Minute)
	defer cancel()
	step := upgradeStep{Action: fields[1]}
	target := c.profile.roleRelease(upgradeCeph)
	if err := c.replaceDaemon(ctx, &step, target); err != nil {
		return fmt.Errorf("%s: %w", step.Action, err)
	}
	if step.Daemon != "" && step.Version != target.Version {
		return fmt.Errorf("%s reports %s, want %s", step.Daemon, step.Version, target.Version)
	}
	if err := c.observeUpgrade(ctx, &step); err != nil {
		return fmt.Errorf("observe %s: %w", step.Action, err)
	}
	u.steps = append(u.steps, step)
	raw, err := json.MarshalIndent(u.steps, "", "  ")
	if err != nil {
		return err
	}
	return publishAckData(out, "rolling-upgrade.json", raw)
}

func (c *fixtureCluster) replaceDaemon(ctx context.Context, s *upgradeStep, target cephRelease) error {
	opts := ceph.DaemonOptions{}.WithImage(target.Image)
	switch s.Action {
	case "mon-a", "mon-b", "mon-c":
		mons, err := c.cluster.Monitors(ctx)
		if err != nil {
			return err
		}
		for _, m := range mons {
			if m.DaemonName != s.Action[4:] {
				continue
			}
			next, err := m.Replace(ctx, opts)
			if err != nil {
				return err
			}
			s.Daemon = "mon." + next.DaemonName
			s.Version, err = next.Version(ctx)
			return err
		}
	case "mgr-a", "mgr-b":
		mgrs, err := c.cluster.Managers(ctx)
		if err != nil {
			return err
		}
		for _, m := range mgrs {
			if m.DaemonName != s.Action[4:] {
				continue
			}
			next, err := c.cluster.AddManager(ctx, "next"+m.DaemonName, opts)
			if err != nil {
				return err
			}
			s.Daemon = "mgr." + next.DaemonName
			s.Version, err = next.Version(ctx)
			if err != nil {
				return err
			}
			return m.Remove(ctx)
		}
	case "osd":
		osds, err := c.cluster.OSDs(ctx)
		if err != nil || len(osds) != 1 {
			return errors.Join(err, errors.New("need one retained OSD"))
		}
		store, err := osds[0].Detach(ctx)
		if err != nil {
			return err
		}
		next, err := store.Reopen(ctx, ceph.OSDOptions{}.WithImage(target.Image))
		if err != nil {
			return err
		}
		s.Daemon = "osd." + strconv.Itoa(next.ID)
		s.Version, err = next.Version(ctx)
		if err != nil {
			return err
		}
		_, err = c.cluster.Ceph(ctx, "osd", "require-osd-release", target.Family)
		return err
	case "mds":
		return c.replaceRollingMDS(ctx, s, target)
	case "initial", "active":
		return nil
	}
	return fmt.Errorf("no daemon for %s", s.Action)
}

// The provider fixes the CephFS image at bootstrap. Reuse the sole
// stopped rank's key and filesystem on its replacement image. Neither
// the keyring nor the admin connection files enter the public receipt.
func (c *fixtureCluster) replaceRollingMDS(ctx context.Context, s *upgradeStep, target cephRelease) error {
	u := c.upgrade
	old := u.fs.MDSs()[0]
	id := old.DaemonName
	s.Daemon = "mds." + id
	keyring, err := c.cluster.Ceph(ctx, "auth", "get", s.Daemon)
	if err != nil {
		return errors.New("read retained rank keyring")
	}
	zero := time.Duration(0)
	if err = old.Stop(ctx, &zero); err != nil {
		return err
	}
	if _, err = c.cluster.Ceph(ctx, "mds", "fail", strconv.FormatUint(u.steps[len(u.steps)-1].GID, 10)); err != nil {
		return err
	}
	u.replacement, err = testcontainers.Run(ctx, target.Image, c.cluster.WithClient(),
		testcontainers.WithFiles(testcontainers.ContainerFile{Reader: bytes.NewReader(keyring), ContainerFilePath: "/etc/ceph/rolling.keyring", FileMode: 0600}),
		testcontainers.WithEntrypoint("sh", "-ec", `mkdir -p "/var/lib/ceph/mds/ceph-$1" /var/run/ceph
exec ceph-mds -f -i "$1" --keyring /etc/ceph/rolling.keyring --mds-join-fs "$2" --mds-cache-memory-limit 134217728`, "sh", id, rollingFS),
		testcontainers.WithCmd(),
		testcontainers.WithWaitStrategy(wait.ForExec([]string{"test", "-S", "/var/run/ceph/ceph-mds." + id + ".asok"}).WithStartupTimeout(time.Minute)))
	if err != nil {
		return err
	}
	s.Version, err = socketVersion(ctx, u.replacement, "/var/run/ceph/ceph-mds."+id+".asok", target)
	return err
}

func (c *fixtureCluster) observeUpgrade(ctx context.Context, s *upgradeStep) error {
	if err := c.waitReady(ctx, true); err != nil {
		return err
	}
	return waitFixtureReady(ctx, func(call context.Context) error {
		var mon struct {
			Epoch   uint32
			Minimum uint8 `json:"min_mon_release"`
		}
		var osd struct {
			Required string `json:"require_osd_release"`
		}
		var fs mdsFreshNativeFS
		for _, q := range []struct {
			args   []string
			result any
		}{
			{[]string{"mon", "dump"}, &mon}, {[]string{"osd", "dump"}, &osd}, {[]string{"fs", "get", rollingFS}, &fs},
		} {
			data, err := c.cluster.Ceph(call, append(q.args, "--format", "json")...)
			if err != nil {
				return err
			}
			if err = json.Unmarshal(data, q.result); err != nil {
				return err
			}
		}
		mgr, err := observe(c.cluster).ManagerStatus(call)
		if err != nil {
			return err
		}
		// A quorum can still publish a manager whose socket went away
		// with the previous MON session. Require a live tell and the same
		// active daemon on both sides of that read before releasing the client.
		if !mgr.Available || len(mgr.Standbys) != 1 || mgr.ActiveName == "" {
			return errors.New("waiting for active and standby MGRs")
		}
		if _, err = c.cephCommand(call, "tell", "mgr."+mgr.ActiveName, "version", "--format", "json"); err != nil {
			return err
		}
		after, err := observe(c.cluster).ManagerStatus(call)
		if err != nil {
			return err
		}
		if !after.Available || after.ActiveGID != mgr.ActiveGID || after.ActiveName != mgr.ActiveName || len(after.Standbys) != 1 {
			return errors.New("manager changed during version probe")
		}
		if mon.Epoch == 0 || mon.Minimum == 0 || osd.Required == "" || mgr.ActiveGID == 0 {
			return errors.New("incomplete upgrade maps")
		}
		if s.Action == "mon-c" && mon.Minimum != c.profile.roleRelease(upgradeCeph).Number {
			return fmt.Errorf("minimum MON release still %d", mon.Minimum)
		}
		s.Epoch, s.Minimum, s.Required, s.MgrGID = mon.Epoch, mon.Minimum, osd.Required, mgr.ActiveGID
		state := "up:active"
		if s.Action == "mds" {
			state = "up:reconnect"
		}
		for _, info := range fs.Map.Info {
			if info.Rank != 0 || info.GID == 0 || info.State != state {
				continue
			}
			for _, a := range info.Addrs.Vector {
				if a.Type == "v2" && a.Addr != "" {
					s.FSCID, s.MDS, s.GID, s.State = int32(fs.ID), fmt.Sprintf("v2:%s/%d", a.Addr, a.Nonce), info.GID, info.State
					return nil
				}
			}
		}
		return fmt.Errorf("rank zero has not reached %s", state)
	})
}
