package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

var (
	destinationCeph = defineInput("destination_ceph", "")
	rgwCeph         = defineInput("rgw_ceph", "")
	peersCeph       = defineInput("peers_ceph", "")
	osdCeph         = defineInput("osd_ceph", "")
	mgrCeph         = defineInput("mgr_ceph", "")
	mdsCeph         = defineInput("mds_ceph", "")
	oracleCeph      = defineInput("oracle_ceph", "")
)

// peers_ceph is shorthand for the three non-MON daemon roles. The oracle
// is independent. Only pinned images can be used as additional releases.
func (p profile) roleRelease(role *fixtureInput) cephRelease {
	v := p.input(role)
	if v == "" && (role == osdCeph || role == mgrCeph || role == mdsCeph) {
		v = p.input(peersCeph)
	}
	if v == "" {
		return p.release()
	}
	r, _ := cephReleases.selectRelease(v) // checked before bootstrap
	return r
}

func (p profile) checkReleases() (cephRelease, error) {
	mon := p.release()
	oldest := mon
	for _, in := range []*fixtureInput{peersCeph, osdCeph, mgrCeph, mdsCeph, oracleCeph} {
		v := p.input(in)
		if v == "" {
			continue
		}
		r, err := cephReleases.selectRelease(v)
		if err != nil || r.Commit == "" || mon.Commit == "" || p.image != mon.Image || (in != oracleCeph && (r.Number > mon.Number || mon.Number-r.Number > 2)) {
			return oldest, fmt.Errorf("unsupported %s=%s with MON %s", in.name, v, mon.Version)
		}
		if r.Number < oldest.Number {
			oldest = r
		}
	}
	return oldest, nil
}

// Start with the OSD release so the initial require_osd_release admits
// those stores. Replace each MON on its original volume and address.
func (c *fixtureCluster) upgradeMonitors(ctx context.Context) error {
	mons, err := c.cluster.Monitors(ctx)
	if err != nil {
		return err
	}
	for _, m := range mons {
		// Replace waits for the new member to join a majority. The next
		// replacement needs both other members in quorum before it starts.
		if err := c.waitReady(ctx, false); err != nil {
			return fmt.Errorf("wait for full quorum before replacing mon.%s: %w", m.DaemonName, err)
		}
		if _, err = m.Replace(ctx, ceph.DaemonOptions{}.WithImage(c.profile.image)); err != nil {
			return fmt.Errorf("replace mon.%s: %w", m.DaemonName, err)
		}
	}
	return nil
}

type releaseEvidence struct {
	Daemons    map[string]cephRelease `json:"daemons"`
	Oracle     cephRelease            `json:"oracle"`
	MinMon     uint8                  `json:"min_mon_release"`
	RequireOSD string                 `json:"require_osd_release"`
}

type versionSocket interface {
	AdminSocket(context.Context, ...string) ([]byte, error)
}

// The mirror and the replacement rank each own a known socket, but
// their container handles have no AdminSocket method.
func socketVersion(ctx context.Context, ctr testcontainers.Container, socket string, want cephRelease) (string, error) {
	code, output, err := ctr.Exec(ctx, []string{"ceph", "--admin-daemon", socket, "version"}, tcexec.Multiplexed())
	if err != nil || code != 0 {
		return "", fmt.Errorf("version at %s: exit %d: %v", socket, code, err)
	}
	data, err := io.ReadAll(io.LimitReader(output, 4097))
	if err != nil || len(data) > 4096 {
		return "", fmt.Errorf("read version at %s: %v", socket, err)
	}
	return checkSocketVersion(socket, data, want)
}

func checkSocketVersion(name string, data []byte, want cephRelease) (string, error) {
	var got struct{ Version, Release string }
	if json.Unmarshal(data, &got) != nil || got.Release != want.Family || got.Version != want.Version {
		return "", fmt.Errorf("%s reports %.256q, want %s %s", name, data, want.Family, want.Version)
	}
	return got.Version, nil
}

func (e releaseEvidence) record(ctx context.Context, name string, d versionSocket, want cephRelease) error {
	data, err := d.AdminSocket(ctx, "version")
	if err != nil {
		return fmt.Errorf("%s version: %w", name, err)
	}
	if _, err = checkSocketVersion(name, data, want); err != nil {
		return err
	}
	e.Daemons[name] = want
	return nil
}

func (c *fixtureCluster) observeReleases(ctx context.Context, out string) error {
	p := c.profile
	e := releaseEvidence{Daemons: map[string]cephRelease{}, Oracle: p.roleRelease(oracleCeph)}
	mons, err := c.cluster.Monitors(ctx)
	if err != nil {
		return err
	}
	for _, m := range mons {
		if err = e.record(ctx, "mon."+m.DaemonName, m, p.release()); err != nil {
			return err
		}
	}
	mgrs, err := c.cluster.Managers(ctx)
	if err != nil {
		return err
	}
	for _, m := range mgrs {
		if err = e.record(ctx, "mgr."+m.DaemonName, m, p.roleRelease(mgrCeph)); err != nil {
			return err
		}
	}
	osds, err := c.cluster.OSDs(ctx)
	if err != nil {
		return err
	}
	for _, d := range osds {
		if err = e.record(ctx, fmt.Sprintf("osd.%d", d.ID), d, p.roleRelease(osdCeph)); err != nil {
			return err
		}
	}
	for _, fs := range cephfs.Filesystems(c.cluster) {
		for _, m := range fs.MDSs() {
			want := p.roleRelease(mdsCeph)
			if c.mdsFresh != nil && m.DaemonName == c.mdsFresh.oracle.StandbyName {
				want = p.spareRelease()
			}
			if err = e.record(ctx, "mds."+m.DaemonName, m, want); err != nil {
				return err
			}
		}
	}
	for _, role := range []string{"mon", "osd"} {
		data, err := c.cluster.Ceph(ctx, role, "dump", "--format", "json")
		if err != nil {
			return err
		}
		if err = json.Unmarshal(data, &e); err != nil {
			return fmt.Errorf("%s dump release: %w", role, err)
		}
	}
	if e.MinMon == 0 || e.RequireOSD == "" {
		return fmt.Errorf("missing release floors: mon %d osd %q", e.MinMon, e.RequireOSD)
	}
	version, err := nativeVersion(ctx, c)
	if err != nil {
		return err
	}
	if !strings.HasPrefix(version, e.Oracle.daemonVersion()+" "+e.Oracle.Family+" (") {
		return fmt.Errorf("oracle runs %q, want %s", version, e.Oracle.Version)
	}
	data, err := json.MarshalIndent(e, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(out, "daemon-releases.json"), data, 0644)
}

// The MGR peer control adds its filesystem after the initial census.
func (c *fixtureCluster) recordMDSRelease(ctx context.Context, out string, m *cephfs.MDS) error {
	data, err := os.ReadFile(filepath.Join(out, "daemon-releases.json"))
	if err != nil {
		return err
	}
	var e releaseEvidence
	if err = json.Unmarshal(data, &e); err != nil {
		return err
	}
	if err = e.record(ctx, "mds."+m.DaemonName, m, c.profile.roleRelease(mdsCeph)); err != nil {
		return err
	}
	data, err = json.MarshalIndent(e, "", "  ")
	if err != nil {
		return err
	}
	return publishAckData(out, "daemon-releases.json", data)
}

var _ = collectDiagnosticFiles("daemon-releases.json")
