package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	containerexec "github.com/testcontainers/testcontainers-go/exec"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := command(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

type cleanupFailure struct{ cause error }

func (e *cleanupFailure) Error() string { return "fixture cleanup: " + e.cause.Error() }
func (e *cleanupFailure) Unwrap() error { return e.cause }

func command(ctx context.Context, args []string) (result error) {
	public := []string{"run", "serve", "probe-osd-ignore-cache"}
	commands := slices.Clone(public)
	for _, spec := range nativeEncoders {
		commands = append(commands, spec.command)
		if len(args) > 0 && args[0] == spec.command {
			return runNativeEncoder(ctx, args[1:], spec)
		}
	}
	if len(args) == 0 || !slices.Contains(public, args[0]) {
		return fmt.Errorf("usage: fixture-controller %s [options]", strings.Join(commands, "|"))
	}
	if args[0] == "probe-osd-ignore-cache" {
		return ignoreCacheProbeCommand(ctx, args[1:])
	}
	flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
	project := flags.String("project", "../..", "product checkout")
	output := flags.String("output", "", "private fixture IPC directory (required for serve)")
	diagnostics := flags.String("diagnostics", "", "whitelisted diagnostic output directory")
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("unexpected positional arguments")
	}
	// A serve that ends before serve acquires anything records why, beside
	// provider.unstarted (recordUnstarted).
	served := false
	if args[0] == "serve" && *output != "" {
		defer func() {
			if result != nil && !served {
				result = recordUnstarted(*output, result)
			}
		}()
	}
	p, err := loadEnvironmentProfile(os.Environ())
	if err != nil {
		return err
	}
	budget, err := loadJobBudget(os.Getenv)
	if err != nil {
		return err
	}
	if *diagnostics != "" {
		p.diagnostics = *diagnostics
	}
	root, err := filepath.Abs(*project)
	if err != nil {
		return err
	}
	if _, err := os.Stat(filepath.Join(root, "SPEC.md")); err != nil {
		return fmt.Errorf("product checkout: %w", err)
	}
	if p.rgwNative {
		// A routed RGW checkpoint starts and removes its own owned cluster.
		if args[0] != "run" {
			return fmt.Errorf("%s=1 is supported only by run", rgwNativeEnv)
		}
		return runRGWNative(ctx, root, p, os.Stdout)
	}
	if p.osdSoak != "" {
		if p.sourceSHA, err = soakSourceSHA(root, p.sourceSHA); err != nil {
			return err
		}
	}
	if args[0] == "serve" && *output == "" {
		return errors.New("serve requires an existing private -output directory")
	}
	out := *output
	if out == "" {
		out, err = os.MkdirTemp("", "ceph-msgr-integration-")
		if err != nil {
			return err
		}
		defer func() {
			var cleanup *cleanupFailure
			if errors.As(result, &cleanup) {
				fmt.Fprintln(os.Stderr, "Cleanup failed; private ownership files retained at "+out)
				return
			}
			_ = os.RemoveAll(out)
		}()
	}
	out, err = filepath.Abs(out)
	if err != nil {
		return err
	}
	if args[0] == "serve" {
		if _, err := os.Stat(out); err != nil {
			return err
		}
		served = true
		return serve(ctx, root, out, p)
	}
	arch, err := imageArchitecture(ctx, p.image)
	if err != nil {
		return err
	}
	if p.ceph, err = readRelease(ctx, p); err != nil {
		return err
	}
	if err := buildTests(ctx, root, out, arch, p); err != nil {
		return err
	}
	return run(ctx, root, out, p, budget)
}

func run(ctx context.Context, project, out string, p profile, budget jobBudget) (result error) {
	if err := stageAssets(project, out, p); err != nil {
		return err
	}
	c, err := startCluster(ctx, p, out)
	defer func() { result = teardown(c, project, out, p, result, false) }()
	if ownerErr := recordOwnership(c, out); ownerErr != nil {
		return errors.Join(err, ownerErr)
	}
	if err != nil {
		return err
	}
	p = c.profile
	proxy, err := prepareEvidence(ctx, c, out, p)
	if err != nil {
		return err
	}
	// The client package's final recovery test leaves MON a down. Preserve the
	// public API -> daemon -> client suite ordering within each disposable fixture,
	// also within a suite part.
	if err := runSuites(ctx, p, suiteRunner(c, out, proxy, p, budget)); err != nil {
		return err
	}
	if err := c.checkControl(); err != nil {
		return err
	}
	// The finish steps are reserved by the suites' timeouts and cut at the
	// start of the teardown reserve.
	finish, stopFinish := budget.finishContext(ctx, p)
	defer stopFinish()
	if err := c.finishSteps(finish); err != nil {
		return err
	}
	return saveMetadata(out, p.diagnostics)
}

// finishSteps follow a fixture's passing suites: the owned MDS fresh, RBD
// base and cache-pool controls verify and reconcile their state while the
// cluster still exists. run takes them after its suites; serve takes them
// when its client, whose own tests passed, requests provider.finish
// (integration/windows-fixture.sh finish).
func (c *fixtureCluster) finishSteps(ctx context.Context) error {
	if err := c.finishMDSFresh(ctx); err != nil {
		return err
	}
	if err := c.finishRBDBase(ctx); err != nil {
		return err
	}
	return c.finishOSDCachePools(ctx)
}

// serveFinishTimeout bounds the finish request inside the Windows wrapper deadline.
const serveFinishTimeout = 4 * time.Minute

// serveTestEnvironment is the file in which serve publishes, before
// provider.ready, the environment run gives a host-runtime suite
// (testEnvironment), so a client that runs the suites itself
// (tools/windows_interop.py) takes the fixture's own description of the
// cluster instead of rebuilding it.
const serveTestEnvironment = "test-environment.json"

// coldBootstrapProofBudget bounds the read-only removal proof of the
// cold-bootstrap fixture after termination; teardownReserve counts it.
const coldBootstrapProofBudget = 30 * time.Second

// nativeSuites are the native suites in the order every fixture runs them:
// each suite's name and the package directory its test binary is built from.
// The client suite runs last: its final recovery test leaves MON a down.
var nativeSuites = []struct{ name, pkg string }{
	{"api", "integration"},
	{"daemon", "daemon/mgr"},
	{"client", "client/control"},
}

// suiteNames are the names of nativeSuites, in that order.
var suiteNames = func() []string {
	names := make([]string, len(nativeSuites))
	for i, suite := range nativeSuites {
		names[i] = suite.name
	}
	return names
}()

// suiteRunner binds the default path (runSuites) to the started fixture.
// Each suite run gets the time the job budget leaves it; its
// listing is bounded by the start of the teardown reserve.
func suiteRunner(c *fixtureCluster, out, proxy string, p profile, budget jobBudget) suiteSteps {
	return suiteSteps{
		alive: c.checkControl,
		list: func(ctx context.Context, suite, selector string) (string, error) {
			var listing bytes.Buffer
			ctx, stop := budget.workContext(ctx, p)
			defer stop()
			err := c.runSuite(ctx, out, proxy, p, suite, []string{"-test.list", selector}, &listing)
			return listing.String(), err
		},
		run: func(ctx context.Context, suite, selector string, w io.Writer) error {
			timeout, err := budget.suiteTimeout(p, time.Now())
			if err != nil {
				return fmt.Errorf("%s native suite: %w", suite, err)
			}
			budget.report(os.Stderr, suite, timeout)
			_, _ = fmt.Fprintf(w, "Running Ceph test suite: %s\n", suite)
			return c.runSuite(ctx, out, proxy, p, suite, []string{"-test.run", selector, "-test.v", "-test.timeout", timeout}, w)
		},
		stdout: os.Stdout,
	}
}

// runSuite runs one native suite binary with args, its output to w.
func (c *fixtureCluster) runSuite(ctx context.Context, out, proxy string, p profile, name string, args []string, w io.Writer) error {
	if p.runtime == "host" {
		cmd := exec.CommandContext(ctx, filepath.Join(out, name+".test"), args...)
		cmd.Env = environment(p.testEnvironment(out, proxy), true)
		cmd.Stdout, cmd.Stderr = w, os.Stderr
		if err := cmd.Run(); err != nil {
			return fmt.Errorf("%s native suite: %w", name, err)
		}
		return nil
	}
	args = append([]string{"/out/" + name + ".test"}, args...)
	code, err := mountedExec(ctx, c.Container, out, "/out", args, w, 0, containerexec.WithEnv(envList(p.testEnvironment("/out", ""))))
	if err != nil || code != 0 {
		return fmt.Errorf("%s container suite exit=%d: %w", name, code, errors.Join(err, errors.New("native Ceph suite failed")))
	}
	return nil
}

// recordUnstarted records a serve that ended before it acquired any fixture
// resource: the cause in provider.error, then provider.unstarted. Nothing
// was acquired, so there is nothing to clean up, and provider.stopped (the
// confirmation of a cleanup of acquired resources) is not written. The
// Windows wrapper and driver (integration/windows-fixture.sh,
// tools/windows_interop.py) tell this exit apart from a controller that
// ended without confirming its cleanup.
func recordUnstarted(out string, cause error) error {
	err := os.WriteFile(filepath.Join(out, "provider.error"), []byte(cause.Error()+"\n"), 0o600)
	if err == nil {
		err = os.WriteFile(filepath.Join(out, "provider.unstarted"), nil, 0o600)
	}
	return errors.Join(cause, err)
}

// Match the Windows wrapper lifetime of 1800 seconds.
const serveLifetime = 30 * time.Minute

func serve(ctx context.Context, project, out string, p profile) (result error) {
	if p.runtime != "host" {
		return recordUnstarted(out, errors.New("serve requires CEPH_MSGR_TEST_RUNTIME=host"))
	}
	if p.input(suitePartInput) != "" {
		return recordUnstarted(out, errors.New("serve does not support suite_part"))
	}
	release, err := readRelease(ctx, p)
	if err != nil {
		return recordUnstarted(out, err)
	}
	p.ceph = release
	// Staging copies files into the output directory; the cluster below is
	// the first fixture resource.
	if err := stageAssets(project, out, p); err != nil {
		return recordUnstarted(out, err)
	}
	ctx, cancel := context.WithTimeout(ctx, serveLifetime)
	defer cancel()
	c, err := startCluster(ctx, p, out)
	defer func() {
		result = teardown(c, project, out, p, result, true)
		if result != nil {
			_ = os.WriteFile(filepath.Join(out, "provider.error"), []byte(result.Error()+"\n"), 0o600)
			if err := saveMetadata(out, p.diagnostics); err != nil {
				result = errors.Join(result, err)
			}
		}
		_ = os.WriteFile(filepath.Join(out, "provider.stopped"), nil, 0o600)
	}()
	if ownerErr := recordOwnership(c, out); ownerErr != nil {
		return errors.Join(err, ownerErr)
	}
	if err != nil {
		return err
	}
	p = c.profile
	proxy, err := prepareEvidence(ctx, c, out, p)
	if err != nil {
		return err
	}
	environment, err := json.MarshalIndent(p.testEnvironment(out, proxy), "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(out, serveTestEnvironment), append(environment, '\n'), 0o600); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(out, "provider.ready"), nil, 0o600); err != nil {
		return err
	}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if err := c.checkControl(); err != nil {
				return err
			}
			if fileExists(filepath.Join(out, "provider.diagnostics")) {
				if err := collectDiagnostics(c, out, p.diagnostics); err != nil {
					return err
				}
				if err := os.Remove(filepath.Join(out, "provider.diagnostics")); err != nil {
					return err
				}
				if err := os.WriteFile(filepath.Join(out, "provider.diagnostics.done"), nil, 0o600); err != nil {
					return err
				}
			}
			if fileExists(filepath.Join(out, "provider.finish")) {
				// The client's tests passed: the finish steps run as after
				// run's suites. A failure ends serve, which records it in
				// provider.error and cleans up.
				finish, stopFinish := context.WithTimeout(ctx, serveFinishTimeout)
				err := c.finishSteps(finish)
				stopFinish()
				if err != nil {
					return err
				}
				if err := os.Remove(filepath.Join(out, "provider.finish")); err != nil {
					return err
				}
				if err := os.WriteFile(filepath.Join(out, "provider.finished"), nil, 0o600); err != nil {
					return err
				}
			}
			if fileExists(filepath.Join(out, "provider.stop")) {
				return nil
			}
		}
	}
}

func recordOwnership(c *fixtureCluster, out string, created ...*ceph.ManagerContainer) error {
	if c == nil {
		return nil
	}
	if c.Container != nil {
		if err := os.WriteFile(filepath.Join(out, "container-name"), []byte(c.GetContainerID()+"\n"), 0o600); err != nil {
			return err
		}
	}
	// Ownership is also recorded after the run context ended. The listings
	// only wait for a concurrent topology change, as before.
	ctx, cancel := context.WithTimeout(context.Background(), fixtureStartupTimeout)
	defer cancel()
	containerID, owned, err := c.ownedContainers(ctx, created...)
	if err != nil {
		return err
	}
	return writeFixtureOwnership(out, containerID, c.NetworkName(), owned)
}

// ownedContainers snapshots the source cluster, oracle, and fresh MDS scope.
// Dynamic filesystems and mirror destinations have separate cleanup receipts.
func (c *fixtureCluster) ownedContainers(ctx context.Context, created ...*ceph.ManagerContainer) (string, map[string]string, error) {
	containerID := ""
	owned := map[string]string{}
	if c.Container != nil {
		containerID = c.GetContainerID()
		owned["messenger-oracles"] = containerID
	}
	monitors, err := c.cluster.Monitors(ctx)
	if err != nil {
		return "", nil, err
	}
	for _, mon := range monitors {
		owned["mon."+mon.DaemonName] = mon.GetContainerID()
	}
	managers, err := c.cluster.Managers(ctx)
	if err != nil {
		return "", nil, err
	}
	addManagerOwnership(owned, managers...)
	// Preserve even a returned partial descriptor absent from a later snapshot.
	addManagerOwnership(owned, created...)
	osds, err := c.cluster.OSDs(ctx)
	if err != nil {
		return "", nil, err
	}
	for _, osd := range osds {
		owned[fmt.Sprintf("osd.%d", osd.ID)] = osd.GetContainerID()
	}
	for name, id := range c.mdsFreshOwnership() {
		owned[name] = id
	}
	control, err := c.cluster.ControlContainer(ctx)
	if err != nil {
		return containerID, owned, fmt.Errorf("list control container: %w", err)
	}
	if control != nil {
		owned["control"] = control.GetContainerID()
	}
	return containerID, owned, nil
}

func writeFixtureOwnership(out, containerID, network string, owned map[string]string) error {
	data, err := json.MarshalIndent(map[string]any{"container_id": containerID, "network": network, "containers": owned}, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(out, "fixture-ownership.json"), append(data, '\n'), 0o600)
}

func prepareEvidence(ctx context.Context, c *fixtureCluster, out string, p profile) (string, error) {
	imageID, architecture, err := inspectImageMetadata(ctx, c)
	if err != nil {
		return "", err
	}
	version, err := nativeVersion(ctx, c)
	if err != nil {
		return "", err
	}
	oracleVersion := version
	mons, err := c.cluster.Monitors(ctx)
	if err != nil || len(mons) == 0 {
		return "", fmt.Errorf("MON inventory: %v", err)
	}
	version, err = nativeVersion(ctx, &fixtureCluster{Container: mons[0]})
	if err != nil {
		return "", err
	}
	if err := os.WriteFile(filepath.Join(out, "daemon-version"), []byte(version+"\n"), 0o600); err != nil {
		return "", err
	}
	manifest := p.evidenceManifest(imageID, architecture, version)
	manifest["oracle_version"] = oracleVersion
	manifest["image"] = p.roleRelease(oracleCeph).Image
	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return "", err
	}
	if err := os.WriteFile(filepath.Join(out, "fixture-manifest.json"), append(data, '\n'), 0o600); err != nil {
		return "", err
	}
	if release := p.release(); !strings.HasPrefix(version, release.daemonVersion()+" "+release.Family+" (") {
		return "", fmt.Errorf("the daemons run %q, not %s", version, release.daemonVersion())
	}
	if p.runtime != "host" {
		return "", nil
	}
	return publishProxy(ctx, c, out)
}
func (p profile) evidenceManifest(imageID, architecture, version string) map[string]any {
	manifest := map[string]any{"image": p.image, "image_id": imageID, "architecture": architecture, "daemon_version": version,
		"bootstrap": "public-api", "topology": p.topologyDescription(), "runtime": p.runtime, "fsid": p.fsid,
		"key_type": p.keyType, "service_cipher": p.serviceCipher, "connection_mode": p.connectionMode, "ip_family": p.ipFamily, "osd": flagValue(p.osd), "osd_store": p.osdStore, "osd_replicas": p.osdReplicas, "osd_profile": p.osdProfile, "native_sparse_read_oracle": p.sparseReadOracle != "", "native_mapext_range_oracle": p.mapExtOracle != ""}
	for field, value := range currentFixtureProviderIdentity() {
		manifest[field] = value
	}
	manifest["mon_ping"] = p.monPing
	manifest["osd_cache_pools"] = p.osdCachePools
	manifest["mgr_service"] = p.mgrService
	manifest["native_u64_xattr_oracle"] = p.u64XattrOracle != ""
	manifest["native_writesame_oracle"] = p.writeSameOracle != ""
	manifest["mds_fresh"] = p.mdsFresh
	manifest["mds_commands"] = p.mdsCommands
	manifest["mds_sessions"] = p.mdsSessions
	manifest["mds_cephfs"] = p.mdsCephFS
	manifest["mds_cephfs_ranks"] = p.mdsCephFSRanks
	manifest["mds_cephfs_completion"] = p.mdsCephFSCompletion
	manifest["mds_cephfs_data"] = p.mdsCephFSData
	manifest["rbd_base"] = p.rbdBase
	if p.rbdBase {
		manifest["rbd_base_mutations"] = "one owned pool (application rbd, eight PGs without HASHPSPOOL) created, initialized and removed with its CRUSH rule; two owned identities (Go and native librbd, profile rbd bound to the pool) created and removed; one native format-2 layering image written, snapshotted, rewritten and resized twice, discarded with the pool; on the write test's request a second native layering image written, snapshotted and rewritten, then written, resized, tagged with image metadata, locked and unlocked by the Go client, discarded with the pool; on the exclusive-lock test's request a third native image with exclusive-lock, object-map and fast-diff written by native librbd and the Go client, its managed lock handed between them, checked with rbd object-map check and discarded with the pool; on the clone test's request a native layering parent written around a snapshot and its format-2 clone, written by the Go client (copy-ups) and by native librbd, snapshotted and flattened natively, both discarded with the pool"
		if p.admits(capRBDJournalPrimaryChange) {
			manifest["rbd_journal_primary_change_mutations"] = "for the primary-change selector only, in place of the other RBD tests' images: the journaling image and its native oracle journal client, one Go journal append sent twice under one transaction, and the OSD that led the owned pool's PG marked out, which moves the acting primary to another member; the OSD keeps running and is marked in again and read back during cleanup"
		}
		if p.admits(capRBDLockPendingRequests) {
			manifest["rbd_lock_owner_loss_pending_mutations"] = "for the pending lock-owner-loss selector only: the lock-owner-loss mutations below, and the owned pool's " + rbdLockAdvanceFlag + " flag set and cleared until the OSDMap epoch is " + fmt.Sprint(rbdLockPendingEpochs) + " higher, left clear"
		}
		if p.admits(capRBDLockOwnerLoss) {
			manifest["rbd_lock_owner_loss_mutations"] = "for the lock-owner-loss selector only, in place of the other RBD tests' images: the exclusive-lock image written by native librbd and the Go client, its managed lock broken twice without a release (by native librbd against a Go owner whose watch expired, and by the Go client against a native owner killed with SIGKILL inside the oracle container), one OSDMap blocklist entry per broken owner (the Go owner's by native librbd, the native owner's by the Go client's MON command), both removed and verified absent during cleanup"
		}
	}
	if p.mdsCephFSRanks {
		manifest["cephfs_ranks_mutations"] = "owned Go and native LibCephFS identities, one directory tree created and removed through Go requests and verified natively; export pins on two owned directories set and restored with fresh-mount readbacks; one owned standby takeover of rank 0 (ceph mds fail of the proven GID) whose blocklist entries are removed and verified during cleanup"
	}
	if p.mdsCephFSCompletion {
		manifest["cephfs_completion_mutations"] = "owned Go and native LibCephFS identities and one directory tree created and removed through Go requests and verified natively; one native create+write and one native snapshot created and removed; runtime-only admin-socket changes of ms_blackhole_client, mds_early_reply, mds_log_pause and debug levels on the owned daemon, each restored or discarded by a restart; owned central mds_deny_all_reconnect and mds_reconnect_timeout entries of the owned daemon's section, each restored; one force_readonly; up to four owned rank-0 restarts and evictions of owned Go sessions whose blocklist entries are removed and verified during cleanup"
	}
	if p.mdsCephFSData {
		manifest["cephfs_data_mutations"] = "owned Go and native LibCephFS identities with OSD write grants on the owned data pool; one directory created natively with a small striped ceph.dir.layout that is removed again; six files created and written through Go requests and Go OSD writes or natively (one sparse, one truncated natively), all unlinked through Go requests; three native snapshots created and removed, including two dirty-data cap-snap generations; the directory removed through a Go request and verified natively; owned daemon-local mds_log_pause, ms_blackhole_client and debug_mds/debug_ms changes journaled, read back and restored or verified discarded after respawn; one journal barrier after a proven log resume with client ACKs blackholed; bounded owned-client capability source/handler, dropped-ACK and completed-flush logs; one explicitly armed rank-0 MDS GID failed once, its owned new incarnation adopted after native identity proof and runtime baseline readback, and only its new exact old-incarnation blocklist entries removed after the old GID leaves the map; for the writeback-fence selector only, up to two sequential changes of one owned OSD's debug_ms and ms_blackhole_client, each read back and restored, one background native read of shared-file, and one registered owned Go session evicted whose blocklist entry is removed and verified during cleanup"
	}
	if p.mdsSessions {
		manifest["session_mutations"] = "owned refuse_client_session, required_client_features, session timeouts, mds_defer_session_stale, eviction blocklist entries and one foreign identity, each reconciled during cleanup"
	}
	if p.mdsCephFS {
		manifest["cephfs_mutations"] = "owned Go, recovery, native and push-native LibCephFS identities, three directories with their files, one user xattr and two native writes removed through Go requests and verified natively; one native rename, one snapshot and one quota created and removed natively; the owned daemon's mds_min_caps_per_client and mds_max_caps_per_client lowered and restored, and one cache drop; one owned client eviction and one owned rank-0 MDS restart whose blocklist entries are removed and verified during cleanup"
	}
	return manifest
}
func publishProxy(ctx context.Context, c *fixtureCluster, out string) (string, error) {
	proxy, err := proxyEndpoint(ctx, c)
	if err != nil {
		return "", err
	}
	if err := os.WriteFile(filepath.Join(out, "proxy"), []byte(proxy+"\n"), 0o600); err != nil {
		return "", err
	}
	return proxy, nil
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// Do not let a caller's external Ceph credentials/proxy leak into the native
// subprocess. Fixture configuration is passed explicitly for every suite.
func environment(values map[string]string, cleanCeph bool) []string {
	var env []string
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		if _, replaced := values[key]; replaced || (cleanCeph && (strings.HasPrefix(key, "CEPH_MSGR_") || strings.HasPrefix(key, "CEPH_TEST_"))) {
			continue
		}
		env = append(env, entry)
	}
	return append(env, envList(values)...)
}

func envList(values map[string]string) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	env := make([]string, 0, len(keys))
	for _, key := range keys {
		env = append(env, key+"="+values[key])
	}
	return env
}

// A descriptor can own authentication state before any container exists. Only
// inspectable container IDs belong in the Docker cleanup inventory.
func addManagerOwnership(owned map[string]string, managers ...*ceph.ManagerContainer) {
	for _, mgr := range managers {
		if mgr == nil || mgr.Container == nil {
			continue
		}
		// testcontainers.Run returns *DockerContainer. A nil result assigned
		// to the embedded interface is not itself a nil interface.
		if value := reflect.ValueOf(mgr.Container); value.Kind() == reflect.Pointer && value.IsNil() {
			continue
		}
		if id := mgr.GetContainerID(); id != "" {
			owned["mgr."+mgr.DaemonName] = id
		}
	}
}

// saveMetadata collects these public receipts of the
// fixture run when they exist.
var _ = collectDiagnosticFiles(
	"daemon-version",
	"ceph-release.json",
)

var _ = collectDiagnosticFiles(
	"fixture-manifest.json",
)

var _ = collectDiagnosticFiles(
	"fixture-ownership.json",
)

var _ = collectDiagnosticFiles(
	"fixture-unusable.json",
)

var _ = collectDiagnosticFiles(
	"provider.cleanup.error",
)

func teardown(c *fixtureCluster, project, out string, p profile, result error, serving bool) error {

	if c != nil {
		if result != nil {
			result = errors.Join(result, collectDiagnostics(c, out, p.diagnostics))
		}
		cleanup, cancel := context.WithTimeout(context.Background(), p.cleanupBudget())
		defer cancel()
		suiteErr := result
		terminationStarted := time.Now()
		terminationErr := c.Terminate(cleanup)
		if p.mgrServiceColdBootstrap() {
			// Independent inspection is read-only and never repeats teardown.
			proof, stopProof := context.WithTimeout(context.Background(), coldBootstrapProofBudget)
			proofErr := confirmColdBootstrapCleanup(proof, out)
			stopProof()
			terminationErr = errors.Join(terminationErr, proofErr)
		}
		if err := terminationErr; err != nil {
			result = errors.Join(result, &cleanupFailure{cause: err})
			if serving {
				_ = os.WriteFile(filepath.Join(out, "provider.cleanup.error"), []byte(err.Error()+"\n"), 0600)
			}
		}
		if !serving {
			result = errors.Join(result, finishSoakReceipts(project, out, p, suiteErr, terminationErr, time.Since(terminationStarted)))
		}
		if p.osd || p.mdsFresh || p.rbdBase || p.osdCachePools {
			result = errors.Join(result, saveMetadata(out, p.diagnostics))
		}
	}
	return result
}

func (p profile) topologyDescription() string {
	n := 0
	if p.osd {
		n = p.osdTopology().daemons
	}
	topology := fmt.Sprintf("3 MON, %s MGR, %d OSD", p.mgrCount, n)
	switch {
	case p.mdsFresh:
		active, standby := p.mdsFreshTopology()
		topology += fmt.Sprintf(", %d active MDS, %d standby MDS", active, standby)
	case p.rbdBase:
		topology += " with an owned RBD pool"
	}
	return topology + " plus a native oracle client"
}
