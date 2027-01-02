package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// rgwNativeStartFixture starts the dedicated owned RGW fixture shared by the
// native checkpoints and registers its independently verified cleanup. Each
// test gets a new disposable cluster; no cluster is reused across tests.
func rgwNativeStartFixture(t *testing.T, ctx context.Context, managers int) (*rgw.Container, *rgw.Gateway) {
	t.Helper()
	if managers != 1 && managers != 2 {
		t.Fatal("RGW checkpoint requires one or two managers")
	}
	// This go test process is a child of the runner, so its Testcontainers
	// session differs from the one the runner announced; announce it too
	// before the cluster exists. Output written here reaches
	// the job log through the runner's test2json copy.
	config := filepath.Join(t.TempDir(), "rgw-checkpoint.conf")
	if err := os.WriteFile(config, []byte("[global]\nosd_pool_default_pg_num = 1\n[osd]\nosd_op_history_size = 4096\nosd_op_history_duration = 600\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	gatewayRelease := rgwNativeRelease
	if v := os.Getenv(rgwCeph.variable); v != "" {
		var err error
		gatewayRelease, err = cephReleases.selectRelease(v)
		if err != nil {
			t.Fatal(err)
		}
	}
	cluster, err := rgw.Run(ctx, rgwNativeImage,
		ceph.WithImageOptions(ceph.ImageOptions{}.WithRGWImage(gatewayRelease.Image)),
		ceph.WithClusterConfig(ceph.ClusterConfig{}.WithMonitorCount(1).WithManagerCount(managers).WithOSDCount(1).WithPoolDefaults(1, 1)),
		ceph.WithOSDStorage(ceph.OSDStorage{}.WithObjectStore(ceph.OSDBlueStore)),
		ceph.WithNetworkConfig(ceph.NetworkConfig{}.WithMessengerMode(ceph.MessengerV2Secure)),
		ceph.WithAuthConfig(ceph.AuthConfig{KeyType: ceph.CipherAES256K, ServiceCipher: ceph.CipherAES256K}),
		ceph.WithConfigFile(config), rgw.WithGateways(rgw.Config{SkipUserCreation: true}))
	if cluster != nil {
		t.Cleanup(func() {
			cleanup, stop := context.WithTimeout(context.Background(), 90*time.Second)
			defer stop()
			var owned []testcontainers.Container
			monitors, err := cluster.Monitors(cleanup)
			if err != nil {
				t.Errorf("list owned monitors before cleanup: %v", err)
			}
			for _, monitor := range monitors {
				owned = append(owned, monitor.Container)
			}
			managers, err := cluster.Managers(cleanup)
			if err != nil {
				t.Errorf("list owned managers before cleanup: %v", err)
			}
			for _, manager := range managers {
				owned = append(owned, manager.Container)
			}
			osds, err := cluster.OSDs(cleanup)
			if err != nil {
				t.Errorf("list owned OSDs before cleanup: %v", err)
			}
			for _, osd := range osds {
				owned = append(owned, osd.Container)
			}
			services, err := observe(cluster.Container).ServiceContainers(cleanup)
			if err != nil {
				t.Errorf("list owned services before cleanup: %v", err)
			}
			owned = append(owned, services...)
			volumes := map[string]bool{}
			for _, container := range owned {
				inspected, err := container.Inspect(cleanup)
				if err != nil {
					t.Errorf("inspect owned resources before cleanup: %v", err)
					continue
				}
				for _, mount := range inspected.Mounts {
					if mount.Type == "volume" && mount.Name != "" {
						volumes[mount.Name] = true
					}
				}
			}
			network := clusterNetworkName(cluster.Container)
			if err := cluster.Terminate(cleanup); err != nil {
				t.Errorf("terminate owned RGW fixture: %v", err)
				return
			}
			docker, err := testcontainers.NewDockerClientWithOpts(cleanup)
			if err != nil {
				t.Error("open independent cleanup inspector:", err)
				return
			}
			defer func() { _ = docker.Close() }()
			for _, container := range owned {
				if _, err := docker.ContainerInspect(cleanup, container.GetContainerID(), client.ContainerInspectOptions{}); !errdefs.IsNotFound(err) {
					t.Errorf("owned container removal not independently confirmed: %v", err)
				}
			}
			for volume := range volumes {
				if _, err := docker.VolumeInspect(cleanup, volume, client.VolumeInspectOptions{}); !errdefs.IsNotFound(err) {
					t.Errorf("owned volume removal not independently confirmed: %v", err)
				}
			}
			if network != "" {
				if _, err := docker.NetworkInspect(cleanup, network, client.NetworkInspectOptions{}); !errdefs.IsNotFound(err) {
					t.Errorf("owned network removal not independently confirmed: %v", err)
				}
			}
			if !t.Failed() {
				t.Logf("RGW_NATIVE_CLEANUP independent inspection confirms containers=%d volumes=%d network=removed", len(owned), len(volumes))
			}
		})
	}
	if err != nil {
		t.Fatal("start RGW fixture:", err)
	}
	gateways, err := rgw.Gateways(ctx, cluster.Container)
	if err != nil {
		t.Fatal("list owned gateways:", err)
	}
	if len(gateways) != 1 || len(rgwNativeOSDs(t, ctx, cluster)) != 1 {
		t.Fatal("checkpoint requires exactly one gateway and OSD")
	}
	version := string(rgwNativeExec(t, ctx, gateways[0].Container, "radosgw", "--version"))
	gateway, err := rgwReportedRelease(gatewayRelease, version)
	if err != nil {
		t.Fatalf("gateway reports %q, want %s: %v", version, gatewayRelease.Version, err)
	}
	osdVersion, err := rgwNativeOSDs(t, ctx, cluster)[0].Version(ctx)
	if err != nil || osdVersion != rgwNativeRelease.Version {
		t.Fatalf("OSD version %q: %v", osdVersion, err)
	}
	oracle := rgwNativeSource(t, string(rgwNativeExec(t, ctx, cluster.Container.Container, "ceph", "--version")))
	t.Logf("RGW_NATIVE_RELEASES cluster=%s osd=%s gateway=%s oracle=%s", rgwNativeRelease.Version, osdVersion, gateway.Version, oracle.Version)
	return cluster, gateways[0]
}

// rgwNativeOSDs lists the fixture's owned OSD descriptors.
func rgwNativeOSDs(t *testing.T, ctx context.Context, cluster *rgw.Container) []*ceph.OSDContainer {
	t.Helper()
	osds, err := cluster.OSDs(ctx)
	if err != nil {
		t.Fatal("list owned OSDs:", err)
	}
	if len(osds) == 0 {
		t.Fatal("RGW fixture has no owned OSD")
	}
	return osds
}

// rgwNativePoolStates reads the native state, including the pool ID, of every
// pool the cluster has. Pool discovery is MON metadata traffic.
func rgwNativePoolStates(ctx context.Context, cluster *rgw.Container) ([]ceph.PoolState, error) {
	pools, err := observe(cluster.Container).Pools(ctx)
	if err != nil {
		return nil, err
	}
	states := make([]ceph.PoolState, 0, len(pools))
	for _, pool := range pools {
		state, err := pool.Status(ctx)
		if err != nil {
			return nil, err
		}
		states = append(states, state)
	}
	return states, nil
}

// rgwReportedRelease checks a pin when present. Other supported patches
// get their source commit from the running image.
func rgwReportedRelease(want cephRelease, version string) (cephRelease, error) {
	got, err := want.named(version, want.Image)
	if err == nil && want.Commit != "" && got.Commit != want.Commit {
		return cephRelease{}, fmt.Errorf("source commit %s, want %s", got.Commit, want.Commit)
	}
	return got, err
}

func TestRGWReportedRelease(t *testing.T) {
	patch, err := cephReleases.selectRelease("20.2.1")
	if err != nil || patch.Commit != "" {
		t.Fatalf("expected unpinned patch: %v", err)
	}
	commit := strings.Repeat("a", 40)
	line := "ceph version 20.2.1 (" + commit + ") tentacle (stable)"
	if got, err := rgwReportedRelease(patch, line); err != nil || got.Commit != commit {
		t.Fatalf("unreported source: %v %v", got, err)
	}
	if _, err := rgwReportedRelease(patch, strings.Replace(line, "20.2.1", "20.2.2", 1)); err == nil {
		t.Error("accepted wrong patch")
	}
	patch.Commit = strings.Repeat("b", 40)
	if _, err := rgwReportedRelease(patch, line); err == nil {
		t.Error("accepted wrong pinned commit")
	}
}
