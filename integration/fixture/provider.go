package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// The provider owns daemons and topology; the adapter owns only the native
// oracle/test client and the IPC directory. No daemon entrypoint is replaced.
type fixtureCluster struct {
	upgrade   *rollingUpgrade
	fullFSMap fullFSMapScope
	testcontainers.Container
	cluster    *ceph.Container
	profile    profile
	cancel     context.CancelFunc
	done       chan struct{}
	mu         sync.Mutex
	controlErr error
	// leases are the daemon pause leases, served by
	// leaseLoop, which closes leaseDone when it stops.
	leases    *daemonLeases
	leaseDone chan struct{}
	// runOwnedPool runs one owned-pool oracle command; nil runs it in the
	// cluster's control container (runOracleCommandWithTimeout).
	runOwnedPool     func(ctx context.Context, out string, args []string, budget time.Duration) error
	xattrLimits      *osdLimitsScope
	omapLimits       *osdLimitsScope
	copyFromError    *copyFromErrorScope
	copyFromErrorOut string
	mdsFresh         *mdsFreshScope
	mdsCommands      *mdsCommandsScope
	mdsSessions      *mdsSessionsScope
	mdsCephFS        *mdsCephFSScope
	// mdsCephFSRanks is the multi-rank CephFS acceptance scope.
	mdsCephFSRanks *mdsCephFSRanksScope
	// mdsCephFSCompletion is the CephFS request-completion acceptance scope.
	mdsCephFSCompletion *mdsCephFSCompletionScope
	// mdsCephFSData is the CephFS file data acceptance scope.
	mdsCephFSData *mdsCephFSDataScope
	// rbdBase is the RBD base acceptance scope (owned pool and image).
	rbdBase    *rbdBaseScope
	cachePools *osdCachePoolScope
	// setChunkSelected records that the native-only SET_CHUNK checkpoint
	// was requested; it is never selected twice per fixture.
	setChunkSelected bool
	// mgrServiceConfig owns only the selected active daemon runtime overrides.
	mgrServiceConfig *mgrServiceConfigScope
	// rbdMirror owns the RBD mirror checkpoint's destination cluster, mirror
	// daemon and directed source OSD fault.
	rbdMirror *rbdMirrorScope
	// cephFSMirror owns the CephFS mirror checkpoint's source filesystem,
	// destination cluster, mirror daemon and directed source OSD fault.
	cephFSMirror *cephFSMirrorScope
	// mgrPeerMDS owns the filesystem and MDS of the MGR peer MDS control.
	mgrPeerMDS *mgrPeerMDSScope
	// mdsRoleFailed are the GIDs the MDS role control failed.
	mdsRoleFailed map[string]bool
	// mdsRoleFrozen are the GIDs the MDS role control froze and has not
	// thawed yet.
	mdsRoleFrozen map[string]bool
	// mdsRoleFuse owns the ceph-fuse helper of the MDS role's stock client.
	mdsRoleFuse *mdsRoleFuseScope
	// mgrVIP owns the MGR VIP helpers and public_addr overrides.
	mgrVIP *mgrVIPScope
	// osdHeartbeat owns the cluster-endpoint cut of the OSD heartbeat
	// control.
	osdHeartbeat *osdHeartbeatScope
}

func (c *fixtureCluster) NetworkName() string { return clusterNetworkName(c.cluster) }

// clusterNetworkName returns the cluster's public bridge from its recorded
// static facts, or "" when the cluster has no facts yet.
func clusterNetworkName(cluster *ceph.Container) string {
	facts, err := ceph.FactsOf(cluster)
	if err != nil {
		return ""
	}
	return facts.NetworkName
}

// observe returns the read-only observation group of cluster. A nil cluster
// yields a nil Observer, whose queries return an error.
func observe(cluster *ceph.Container) *ceph.Observer {
	observer, _ := ceph.Observe(cluster)
	return observer
}

// connectionKeyring keeps only the keyring of a client's connection files.
func connectionKeyring(config ceph.ConnectionConfig, err error) ([]byte, error) {
	if err != nil {
		return nil, err
	}
	return config.Keyring, nil
}

// adminSocket runs one admin socket command on an owned daemon of the
// fixture's cluster; see the package-level adminSocket.
func (c *fixtureCluster) adminSocket(ctx context.Context, daemon string, args ...string) ([]byte, error) {
	return adminSocket(ctx, c.cluster, daemon, args...)
}

// adminSocket runs one admin socket command on the owned MON, MGR or OSD
// named like "mon.a", "mgr.b" or "osd.0", through that daemon's handle.
func adminSocket(ctx context.Context, cluster *ceph.Container, daemon string, args ...string) ([]byte, error) {
	if cluster == nil {
		return nil, errors.New("admin socket: no cluster")
	}
	kind, id, ok := strings.Cut(daemon, ".")
	if !ok || id == "" {
		return nil, fmt.Errorf("admin socket: invalid daemon name %q", daemon)
	}
	switch kind {
	case "mon":
		monitors, err := cluster.Monitors(ctx)
		if err != nil {
			return nil, err
		}
		for _, mon := range monitors {
			if mon.DaemonName == id {
				return mon.AdminSocket(ctx, args...)
			}
		}
	case "mgr":
		managers, err := cluster.Managers(ctx)
		if err != nil {
			return nil, err
		}
		for _, mgr := range managers {
			if mgr.DaemonName == id {
				return mgr.AdminSocket(ctx, args...)
			}
		}
	case "osd":
		osds, err := cluster.OSDs(ctx)
		if err != nil {
			return nil, err
		}
		for _, osd := range osds {
			if strconv.Itoa(osd.ID) == id {
				return osd.AdminSocket(ctx, args...)
			}
		}
	default:
		return nil, fmt.Errorf("admin socket: unsupported daemon %q", daemon)
	}
	return nil, fmt.Errorf("admin socket: daemon %s is not owned by this cluster", daemon)
}
func (c *fixtureCluster) Terminate(ctx context.Context, opts ...testcontainers.TerminateOption) error {
	if c.cancel != nil {
		c.cancel()
		<-c.done
		<-c.leaseDone
	}
	restoreErr := c.restoreFeatures(ctx)
	if c.upgrade != nil && c.upgrade.replacement != nil {
		restoreErr = errors.Join(restoreErr, removeOwned(ctx, func(call context.Context) error { return c.upgrade.replacement.Terminate(call) }))
	}
	var clientErr, clusterErr error
	if c.Container != nil {
		clientErr = removeOwned(ctx, func(call context.Context) error { return c.Container.Terminate(call, opts...) })
	}
	if c.cluster != nil {
		clusterErr = removeOwned(ctx, func(call context.Context) error { return c.cluster.Terminate(call) })
	}
	return errors.Join(restoreErr, clientErr, clusterErr)
}

// Neither a stalled restore nor a failed client removal may spend the
// cluster's removal budget. teardownReserve accounts for both calls.
const removalBudget = time.Minute

func removeOwned(ctx context.Context, remove func(context.Context) error) error {
	call, cancel := context.WithTimeout(context.WithoutCancel(ctx), removalBudget)
	defer cancel()
	return remove(call)
}

func (c *fixtureCluster) restoreFeatures(ctx context.Context) error {
	var errs []error
	errs = append(errs, c.restoreMgrServiceConfig(ctx), c.terminateMgrVIP(ctx))
	errs = append(errs, c.finishMDSFresh(ctx), c.finishRBDBase(ctx), c.finishOSDCachePools(ctx), c.finishOSDHeartbeat(ctx))
	// Restore paused containers before requesting their orderly cleanup.
	if c.leases != nil {
		errs = append(errs, c.leases.resumeAll(ctx))
	}
	if c.copyFromError != nil {
		errs = append(errs, c.copyFromError.Restore(ctx), c.copyFromError.save(c.copyFromErrorOut))
	}
	if c.xattrLimits != nil {
		errs = append(errs, c.xattrLimits.Restore(ctx))
	}
	if c.omapLimits != nil {
		errs = append(errs, c.omapLimits.Restore(ctx))
	}
	if c.rbdMirror != nil && !c.rbdMirror.finished {
		// The mirror and destination go before the source cluster they read.
		errs = append(errs, c.rbdMirror.finish(ctx), c.rbdMirror.save())
	}
	if c.cephFSMirror != nil && !c.cephFSMirror.finished {
		// The same order: the mirror and destination go first, then the
		// owned source filesystem, before the source cluster itself.
		errs = append(errs, c.cephFSMirrorFinish(ctx, c.cephFSMirror), c.cephFSMirror.save())
	}
	// The stock CephFS clients of the owned filesystem go before it.
	errs = append(errs, c.terminateMDSRoleFuse(ctx))
	if c.mgrPeerMDS != nil && !c.mgrPeerMDS.finished {
		// The owned filesystem goes before the cluster that holds it.
		errs = append(errs, c.mgrPeerMDSFinish(ctx, c.mgrPeerMDS), c.mgrPeerMDS.save())
	}
	return errors.Join(errs...)
}
func (c *fixtureCluster) checkControl() error { c.mu.Lock(); defer c.mu.Unlock(); return c.controlErr }

// fixtureBootstrapConfig is passed through WithConfigFile before ceph.Run.
// Pool defaults must reach MGR's automatic .mgr creation as well as explicit
// data pools; changing .mgr after bootstrap is too late for initial admission.
func fixtureBootstrapConfig(p profile) string {
	tick := 5
	if p.shortTickets {
		tick = 1
	}
	config := fmt.Sprintf("[global]\nmon_tick_interval = %d\nmon_subscribe_interval = 86400\n", tick)
	if p.idleSessions {
		config = "[global]\nmon_tick_interval = 1\nmon_subscribe_interval = 2\nmon_session_timeout = 3\nmon_client_ping_interval = 1\nmon_client_hunt_interval = 1\n"
	}
	if p.mdsFresh {
		// Only this closed disposable fixture permits removal of its owned
		// CephFS pools. Other profiles retain their existing deletion policy.
		config += "mon_allow_pool_delete = true\n"
	}
	if p.osd {
		hashPool := "false"
		if p.osdPGV8() {
			hashPool = "true"
		}
		config += "osd_pool_default_flag_hashpspool = " + hashPool + "\nosd_crush_update_on_start = false\nosd_beacon_report_interval = 1\n[mon]\npaxos_service_trim_min = 1\nmon_min_osdmap_epochs = 5\nmon_osd_force_trim_to = 5\n"
		if p.osdPGV8() {
			// Keep short ACK controls available for independent native
			// history observation alongside the fixture's preparation work:
			// TrackedOp.cc:101-117 (Ceph 20.2.4) retains the longest completed
			// ops, so the default twenty entries can discard a fast ACK.
			config += "[osd]\nosd_op_history_size = 1024\n"
		}
		if p.copyFromMultiChunkSelected() {
			// OpHistory::cleanup trims the shortest ops first once the
			// history is full, which discards fast copy-get reads. Only this
			// exclusive disposable cell starts with a larger history.
			config += fmt.Sprintf("[osd]\nosd_op_history_size = %d\n", copyHistoryCapacity)
		}
	}
	return config
}

// shortTicketAuthTTL is the fractional AUTH ticket lifetime of the
// short-ticket profile. Native MonClients renew at expiry minus a quarter of
// the validity and only on their one-second tick (pinned CephxProtocol.cc
// 218-223, MonClient.cc 1025-1107). Under the former 1.5 s TTL with one-second
// MON key rotation they often presented an AUTH ticket whose key the MON had
// already discarded and were refused for good, so the native MGR stopped
// refreshing its rotating keys and refused Go authorizers with -13. 6.5 s keeps
// native MonClients alive while staying fractional for the Go renewal test.
const shortTicketAuthTTL = 6500 * time.Millisecond

// fixtureTicketTTLs returns the AUTH and service ticket lifetimes of a profile.
func fixtureTicketTTLs(p profile) (auth, service time.Duration) {
	service = 12 * time.Second
	if p.idleSessions || p.authEpoch {
		service = 120 * time.Second
	}
	auth = service
	if p.monFreeze.enabled {
		// The opt-in freeze can outlast the ordinary 12 s AUTH proof.
		// A native OSD whose MON hunt then fails authentication may stop
		// reconnecting altogether. Keep its reclaim proof valid across the
		// bounded pause; service tickets still expire on the ordinary clock.
		// Dedicated short-ticket authentication below retains its own TTL.
		auth = 120 * time.Second
	}
	if p.admits(capOSDFrozenTickets) {
		// An OSD paused for up to 16 s must still present a decodable
		// AUTH ticket when it resumes.
		auth = 120 * time.Second
	}
	if p.rolling() || p.admits(capOSDLongTickets) || p.admits(capPeeringFaults) {
		// Placement and peering restarts can spend tens of seconds in native
		// controls. A 12 s ticket leaves only 3 s at renewal, less than one
		// 10 s MON setup attempt. Give both reclaim and OSD service proofs
		// the same window already used by other long-control profiles.
		// Dedicated short/fractional authentication profiles stay unchanged.
		auth = 120 * time.Second
		service = 120 * time.Second
	}
	if p.admits(capMONPause) {
		// A stock MGR keeps the paused MON's session past the pause and then
		// presents a reclaim proof from before it.
		auth = 120 * time.Second
	}
	if p.monForcedKillSelected() {
		// The unprocessed-request cell keeps every MON out of quorum for
		// tens of seconds. Routine 12 s renewal would replace the subject
		// session during that window and move the pending request onto a
		// retired connection, and native daemons would present reclaim
		// proofs older than their validity once the MONs return.
		auth = 120 * time.Second
		service = 120 * time.Second
	}
	if p.shortTickets {
		auth = shortTicketAuthTTL
	}
	return auth, service
}

// fixtureOSDBlockSize returns an explicit sparse-file capacity only for
// three-OSD BlueStore soaks. Durations through ten minutes use 4 GiB per
// device and longer runs use 16 GiB. The four-minute workloads
// share the same devices: bounded object bytes do not bound BlueStore/RocksDB
// metadata allocation. With the producer's 1 GiB devices an OSD went full; a
// full OSD discards write-ordered ops submitted before the full transition
// without a reply (ceph/ceph/blob/v20.2.4/src/osd/PrimaryLogPG.cc), and the
// workers then end unknown. Sparse files reserve no RAM or disk in advance.
// The soak monitor ends a workload
// with a capacity verdict before an OSD reaches 70% of this size. Zero leaves
// the producer's default untouched for every other profile.
func fixtureOSDBlockSize(p profile) int64 {
	if p.osd && p.osdStore == "bluestore" && p.osdReplicas == "3" && p.osdSoak != "" {
		if duration, err := time.ParseDuration(p.osdSoak); err == nil && duration > soakShortDevicesMax {
			return soakLongOSDBlockSize
		}
		return soakOSDBlockSize
	}
	return 0
}

// The soak OSDs' sparse device sizes. Under the steady workload BlueStore
// metadata (BlueFS/RocksDB) grew by about 100 MiB a minute per OSD until
// compaction, and in a 30-minute measurement peaked at 1.83 GiB per OSD
// while object bytes stayed below 1 MiB: 45% of a 4 GiB device, too
// close to the soak monitor's 70% limit for a workload of an hour. The
// short runs keep 4 GiB through ten minutes and longer runs get 16 GiB. The files
// stay sparse, but freed extents are not returned to the host, so the
// host allocation grows with the blocks BlueStore has touched (about
// 150 MiB a minute for the steady workload), which the monitor's host
// disk floor bounds.
const (
	soakOSDBlockSize     = 4 << 30
	soakLongOSDBlockSize = 16 << 30
	soakShortDevicesMax  = 10 * time.Minute
)

func startCluster(ctx context.Context, p profile, out string) (*fixtureCluster, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out, err := filepath.Abs(out)
	if err != nil {
		return nil, err
	}
	info, err := os.Stat(out)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, errors.New("fixture output must be a directory")
	}
	authTTL, ttl := fixtureTicketTTLs(p)
	cfgPath := filepath.Join(out, "bootstrap.conf")
	if err = os.WriteFile(cfgPath, []byte(fixtureBootstrapConfig(p)), 0600); err != nil {
		return nil, err
	}
	mode := ceph.MessengerSecure
	if p.connectionMode == "crc" {
		mode = ceph.MessengerCRC
	}
	monMode, mgrMode := mode, mode
	if p.modeRejection == "mon" {
		monMode = ceph.MessengerCRC
	}
	if p.modeRejection == "mgr" {
		mgrMode = ceph.MessengerCRC
	}
	policy := ceph.MessengerPolicy{Monitors: []ceph.MessengerConnectionMode{monMode}, Managers: []ceph.MessengerConnectionMode{mgrMode}, OSDs: []ceph.MessengerConnectionMode{mode}}
	clusterConfig := ceph.ClusterConfig{}.WithMonitorCount(3)
	networkConfig := ceph.NetworkConfig{}.WithMessengerMode(ceph.MessengerV2Only).WithMessengerPolicy(policy)
	opts := []testcontainers.ContainerCustomizer{ceph.WithStartupTimeout(fixtureStartupTimeout), ceph.WithAuthConfig(ceph.AuthConfig{KeyType: ceph.CephxCipher(p.keyType), ServiceCipher: ceph.CephxCipher(p.serviceCipher), MonTicketTTL: authTTL, ServiceTicketTTL: ttl}), ceph.WithConfigFile(cfgPath)}
	boot := p.roleRelease(osdCeph)
	delayedManagers := p.mgrCount == "2" && p.roleRelease(mgrCeph) != boot
	if boot != p.release() || p.rolling() {
		opts = append(opts, ceph.WithMonitorStorage(ceph.MonitorStorage{}.WithVolume()))
	}
	if mds := p.roleRelease(mdsCeph); mds != boot {
		opts = append(opts, ceph.WithImageOptions(ceph.ImageOptions{}.WithCephFSImage(mds.Image)))
	}
	if p.mgrCount == "0" || delayedManagers {
		clusterConfig = clusterConfig.WithNoInitialManagers()
	} else {
		clusterConfig = clusterConfig.WithManagerCount(2)
	}
	if p.admits(capOSDHeartbeat) || p.admits(capOSDRoleNetwork) || p.admits(capOSDClientNetworks) {
		// The heartbeat fault isolates the cluster endpoint. The Go
		// replica instead keeps both planes up and attributes traffic. The
		// client networks test connects from both.
		networkConfig = networkConfig.WithSeparateClusterNetwork()
	}
	if p.mappedIPv6 {
		networkConfig = networkConfig.WithAddressFamily(ceph.AddressIPv4MappedIPv6)
	} else if p.ipFamily == "6" {
		networkConfig = networkConfig.WithAddressFamily(ceph.AddressIPv6)
	}
	if p.osd {
		// Daemon capacity and replicated pool defaults come from separate
		// topology fields; an erasure-capacity daemon does not widen them.
		topology := p.osdTopology()
		if topology.daemons == 0 {
			return nil, fmt.Errorf("unvalidated OSD topology %q", p.osdReplicas)
		}
		clusterConfig = clusterConfig.WithOSDCount(topology.daemons).WithPoolDefaults(topology.poolSize, topology.poolMinSize)
		storage := ceph.OSDStorage{}.WithObjectStore(ceph.OSDObjectStore(p.osdStore))
		if p.rolling() {
			storage = storage.WithVolume()
		}
		if size := fixtureOSDBlockSize(p); size != 0 {
			storage = storage.WithBlockSize(size)
		}
		opts = append(opts, ceph.WithOSDStorage(storage))
	} else {
		clusterConfig = clusterConfig.WithNoInitialOSDs()
	}
	opts = append(opts, ceph.WithClusterConfig(clusterConfig), ceph.WithNetworkConfig(networkConfig))
	cluster, err := ceph.Run(ctx, boot.Image, opts...)
	if cluster == nil {
		return nil, err
	}
	c := &fixtureCluster{cluster: cluster, profile: p}
	if err != nil {
		return c, err
	}
	if boot != p.release() {
		if err = c.upgradeMonitors(ctx); err != nil {
			return c, err
		}
	}
	if delayedManagers {
		for _, name := range []string{"a", "b"} {
			if _, err = cluster.AddManager(ctx, name, ceph.DaemonOptions{}.WithImage(p.roleRelease(mgrCeph).Image)); err != nil {
				return c, err
			}
		}
	}
	if err = c.waitReady(ctx, p.mgrCount == "2"); err != nil {
		return c, err
	}
	addresses, err := observe(cluster).DaemonAddresses(ctx)
	if err != nil {
		return c, err
	}
	status, err := observe(cluster).Status(ctx)
	if err != nil {
		return c, err
	}
	p.fsid = status.FSID
	peers := make(map[string]string)
	var monitors []string
	for _, mon := range addresses.Monitors {
		for _, addr := range mon.Addrs {
			if addr.Type == "v2" {
				peers["mon."+mon.Name] = addr.Addr
				monitors = append(monitors, addr.Addr)
			}
		}
	}
	managers, err := cluster.Managers(ctx)
	if err != nil {
		return c, err
	}
	for _, mgr := range managers {
		ip, e := mgr.ContainerIP(ctx)
		if p.ipFamily == "6" && !p.mappedIPv6 {
			inspected, inspectErr := mgr.Inspect(ctx)
			if inspectErr != nil {
				return c, inspectErr
			}
			if inspected.NetworkSettings == nil || inspected.NetworkSettings.Networks[clusterNetworkName(cluster)] == nil {
				return c, errors.New("MGR has no fixture network endpoint")
			}
			addr := inspected.NetworkSettings.Networks[clusterNetworkName(cluster)].GlobalIPv6Address
			if !addr.Is6() || addr.Is4In6() {
				return c, errors.New("MGR has no native IPv6 address")
			}
			ip = addr.String()
		}
		if e != nil || ip == "" {
			return c, errors.New("MGR has no selected native IP address")
		}
		peers["mgr."+mgr.DaemonName] = ip
	}
	if addresses.ActiveManager != nil {
		for _, addr := range addresses.ActiveManager.Addrs {
			if addr.Type == "v2" {
				peers["mgr."+addresses.ActiveManager.Name] = addr.Addr
			}
		}
	}
	for _, osd := range addresses.OSDs {
		for _, addr := range osd.Public {
			if addr.Type == "v2" {
				peers[fmt.Sprintf("osd.%d", osd.ID)] = addr.Addr
			}
		}
	}
	encoded, _ := json.Marshal(peers)
	p.peers = string(encoded)
	p.monAddresses = strings.Join(monitors, ",")
	c.profile = p
	if len(monitors) != 3 {
		return c, errors.New("native map must advertise three v2 MONs")
	}
	if err = os.WriteFile(filepath.Join(out, "fsid"), []byte(p.fsid), 0600); err != nil {
		return c, err
	}
	if err = os.WriteFile(filepath.Join(out, "peers.json"), encoded, 0600); err != nil {
		return c, err
	}
	nativeMonitors, err := observe(cluster).MonitorBootstrapAddresses(ctx)
	if err != nil {
		return c, err
	}
	// Consumer identities and native text-keyring oracle inputs stay private.
	all := []struct {
		name, file string
		caps       ceph.ClientCaps
	}{
		{"test", "admin", ceph.ClientCaps{Mon: "allow *", MGR: "allow *", OSD: "allow *"}},
		{"readonly", "readonly", ceph.ClientCaps{Mon: "allow r", MGR: "allow r", OSD: "allow r"}},
		{"revocable", "revocable", ceph.ClientCaps{Mon: "allow *", MGR: "allow *"}},
		{"configwatch", "configwatch", ceph.ClientCaps{Mon: `allow command "fsid"`, MGR: "allow r"}},
	}
	var clients []byte
	for _, entry := range all {
		if p.rolling() && entry.name == "test" {
			entry.caps.MDS = "allow r fsname=" + rollingFS
		}
		client, e := cluster.CreateClient(ctx, entry.name, entry.caps)
		if e != nil {
			return c, e
		}
		connection, e := client.ConnectionConfig()
		if e != nil {
			return c, e
		}
		keyring := connection.Keyring
		if e = os.WriteFile(filepath.Join(out, entry.file+".keyring"), keyring, 0600); e != nil {
			return c, e
		}
		for _, line := range strings.Split(string(keyring), "\n") {
			k, v, ok := strings.Cut(line, "=")
			if ok && strings.TrimSpace(k) == "key" {
				name := entry.file + ".key"
				if entry.name == "test" {
					name = "key"
				}
				if e = os.WriteFile(filepath.Join(out, name), []byte(strings.TrimSpace(v)+"\n"), 0600); e != nil {
					return c, e
				}
			}
		}
		if entry.name == "test" || entry.name == "readonly" {
			clients = append(clients, keyring...)
		}
	}
	if err = os.WriteFile(filepath.Join(out, "clients.keyring"), clients, 0600); err != nil {
		return c, err
	}
	env := p.containerEnvironment()
	env["CEPH_MSGR_NATIVE_MONITORS"] = nativeMonitors
	// The oracles run from the bind-mounted private directory as root, and a
	// root-owned __pycache__ there would keep the runner from removing the
	// directory after the run.
	env["PYTHONDONTWRITEBYTECODE"] = "1"
	monHost, _, err := net.SplitHostPort(peers["mon.a"])
	if err != nil {
		return c, fmt.Errorf("mon.a endpoint %q: %w", peers["mon.a"], err)
	}
	ip, err := netip.ParseAddr(monHost)
	if err != nil {
		return c, fmt.Errorf("mon.a address %q: %w", monHost, err)
	}
	clientOpts := []testcontainers.ContainerCustomizer{cluster.WithClient(ceph.ClientContainerOptions{}.WithMessengerPolicy(ceph.ClientMessengerPolicy{MonitorsAndManagers: []ceph.MessengerConnectionMode{ceph.MessengerSecure, ceph.MessengerCRC}, OtherDaemons: []ceph.MessengerConnectionMode{ceph.MessengerSecure, ceph.MessengerCRC}})), ceph.WithIdleEntrypoint(), testcontainers.WithEnv(env), testcontainers.WithLabels(map[string]string{"ceph-msgr-go.integration": "true"}), testcontainers.WithHostConfigModifier(func(host *container.HostConfig) {
		host.ExtraHosts = append(host.ExtraHosts, "fixture-mon-a:"+ip.Unmap().String())
		host.Mounts = append(host.Mounts, mount.Mount{Type: mount.TypeBind, Source: out, Target: "/out"})
		host.PortBindings = relayPortBindings()
	})}
	if p.runtime == "host" {
		clientOpts = append(clientOpts, testcontainers.WithExposedPorts(relayContainerPort))
	}
	if p.admits(capOSDRoleNetwork) || p.admits(capOSDClientNetworks) {
		attach, err := osdReplicaNetwork(cluster)
		if err != nil {
			return c, err
		}
		clientOpts = append(clientOpts, attach)
	}
	err = c.adoptClient(testcontainers.Run(ctx, p.roleRelease(oracleCeph).Image, clientOpts...))
	if err != nil {
		return c, err
	}
	if err = cluster.RefreshClientMonitorConfig(ctx, c.Container); err != nil {
		return c, err
	}
	return c, c.startControls(ctx, p, out)
}

// Keep partial clients for teardown without boxing a nil pointer.
func (c *fixtureCluster) adoptClient(client *testcontainers.DockerContainer, err error) error {
	if client != nil {
		c.Container = client
	}
	return err
}

func (c *fixtureCluster) startControls(ctx context.Context, p profile, out string) error {
	var err error
	if p.monPing {
		if err = c.prepareMonPing(ctx, out); err != nil {
			return err
		}
	}
	if p.osd {
		if err = c.prepareOSD(ctx, out); err != nil {
			return err
		}
	}
	if p.rolling() {
		if err = c.startRollingFS(ctx); err != nil {
			return err
		}
	}
	if p.mdsFresh {
		// prepareOSD installs the fixture CRUSH hierarchy first. CephFS then
		// adds its owned pool rules; a later CRUSH overwrite would lose them.
		if err = c.prepareMDSFresh(ctx, out); err != nil {
			return err
		}
	}
	if p.mdsCommands {
		if err = c.prepareMDSCommands(ctx, out); err != nil {
			return err
		}
	}
	if p.mdsSessions {
		if err = c.prepareMDSSessions(ctx, out); err != nil {
			return err
		}
	}
	if p.mdsCephFS {
		if err = c.prepareMDSCephFS(ctx, out); err != nil {
			return err
		}
	}
	if p.mdsCephFSRanks {
		if err = c.prepareMDSCephFSRanks(ctx, out); err != nil {
			return err
		}
	}
	if p.mdsCephFSCompletion {
		if err = c.prepareMDSCephFSCompletion(ctx, out); err != nil {
			return err
		}
	}
	if p.mdsCephFSData {
		if err = c.prepareMDSCephFSData(ctx, out); err != nil {
			return err
		}
	}
	if err = c.observeReleases(ctx, out); err != nil {
		return err
	}
	if err = c.launch(ctx, "sh", "-c", "sh /out/cluster.sh > /out/native-oracles.log 2>&1 &"); err != nil {
		return err
	}
	if err = wait.ForExec([]string{"test", "-f", "/out/ready"}).WithStartupTimeout(fixtureStartupTimeout).WaitUntilReady(ctx, c.Container); err != nil {
		return fmt.Errorf("native oracle startup: %w", err)
	}
	if p.runtime == "host" {
		if err = c.launch(ctx, "sh", "-c", "/out/relay -listen :"+relayListenPort+" -peers /out/peers.json -ready /out/relay.ready > /out/relay.log 2>&1 &"); err != nil {
			return err
		}
		if err = waitRelay(ctx, out, relayStartupTimeout); err != nil {
			return err
		}
	}
	if p.rbdBase {
		// After the oracle worker: the base OSD fixture is settled and the
		// native driver's configuration copy exists.
		if err = c.prepareRBDBase(ctx, out); err != nil {
			return err
		}
	}
	if p.osdCachePools {
		if err = c.prepareOSDCachePools(ctx, out); err != nil {
			return err
		}
	}
	controlCtx, cancel := context.WithCancel(ctx)
	c.cancel = cancel
	c.done = make(chan struct{})
	c.leaseDone = make(chan struct{})
	c.leases = c.fixtureDaemonLeases()
	go c.controlLoop(controlCtx, out)
	leaseTick := time.NewTicker(100 * time.Millisecond)
	go func() {
		defer leaseTick.Stop()
		c.leaseLoop(controlCtx, out, c.leases, leaseTick.C)
	}()
	return nil
}
func (c *fixtureCluster) exec(ctx context.Context, args ...string) error {
	result, err := c.cluster.RunNativeCommand(ctx, c.Container, ceph.NativeCommand{Argv: args, Timeout: fixtureStartupTimeout, MaxStdout: 16 << 20, MaxStderr: 64 << 10, Label: "fixture native recipe"})
	return recipeError("fixture native recipe "+strings.Join(args[:min(2, len(args))], " "), result, err)
}

func recipeError(label string, result ceph.NativeCommandResult, err error) error {
	if err == nil && result.Complete() && result.ExitCode == 0 {
		return nil
	}
	first, _, _ := strings.Cut(strings.TrimSpace(string(result.Stderr)), "\n")
	return errors.Join(err, fmt.Errorf("%s exit=%d complete=%t timed_out=%t: %.200s", label, result.ExitCode, result.Complete(), result.TimedOut, first))
}

func (c *fixtureCluster) waitReady(ctx context.Context, managers bool) error {
	return waitFixtureReady(ctx, func(call context.Context) error {
		q, err := observe(c.cluster).QuorumStatus(call)
		if err != nil {
			err = fmt.Errorf("quorum status: %w", err)
		} else if len(q.QuorumNames) != 3 {
			err = fmt.Errorf("quorum members: %v", q.QuorumNames)
		}
		if !managers {
			return err
		}
		m, e := observe(c.cluster).ManagerStatus(call)
		if e != nil {
			e = fmt.Errorf("manager status: %w", e)
		} else if !m.Available || len(m.Standbys) != 1 {
			e = fmt.Errorf("manager available=%t standbys=%d", m.Available, len(m.Standbys))
		}
		return errors.Join(err, e)
	})
}

// A supervised command can time out before the polling context ends.
// Keep one interruption alongside the last completed observation until
// a newer observation supersedes both.
type pollFailures struct {
	observation, interruption error
}

func (p *pollFailures) record(err error) {
	if errors.Is(err, ceph.ErrNativeCommandIncomplete) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		p.interruption = err
		return
	}
	p.observation, p.interruption = err, nil
}

func waitFixtureReady(ctx context.Context, probe func(context.Context) error) error {
	deadline, cancel := context.WithTimeout(ctx, fixtureStartupTimeout)
	defer cancel()
	var last pollFailures
	for {
		err := probe(deadline)
		if deadline.Err() != nil {
			return errors.Join(deadline.Err(), last.observation, last.interruption, err)
		}
		if err == nil {
			return nil
		}
		last.record(err)
		select {
		case <-deadline.Done():
			return errors.Join(deadline.Err(), last.observation, last.interruption)
		case <-time.After(250 * time.Millisecond):
		}
	}
}

// Persistent test services belong to the owned client container. A supervised
// RunNativeCommand deliberately kills descendants at completion, so it cannot
// launch the oracle worker or relay. Container termination bounds their life.
func (c *fixtureCluster) launch(ctx context.Context, args ...string) error {
	code, output, err := c.Exec(ctx, args)
	if output != nil {
		_, readErr := io.Copy(io.Discard, output)
		err = errors.Join(err, readErr)
	}
	if err != nil {
		return err
	}
	if code != 0 {
		return fmt.Errorf("fixture worker launch exit=%d", code)
	}
	return nil
}

// saveMetadata collects these public receipts when they
// exist. The native oracle worker (the cluster runner) and the relay that
// launch starts write them; each oracle's files are declared on their own.
var _ = collectDiagnosticFiles(
	"command-oracle-mgr.json",
	"command-oracle-mon.json",
	"command-oracle-summary.json",
)

var _ = collectDiagnosticFiles(
	"config-oracle-history.jsonl",
	"config-oracle.json",
)

var _ = collectDiagnosticFiles(
	"digest-oracle.json",
)

var _ = collectDiagnosticFiles(
	"hostname-config-oracle.json",
)

var _ = collectDiagnosticFiles(
	"log-oracle-sentinel.txt",
	"log-oracle.json",
)

var _ = collectDiagnosticFiles(
	"manager-oracle.json",
)

var _ = collectDiagnosticFiles(
	"mapped-oracle-mgr.json",
	"mapped-oracle-mon.json",
	"mapped-oracle-pg.json",
	"mapped-oracle-status.json",
	"mapped-oracle-summary.json",
)

var _ = collectDiagnosticFiles(
	"mgr-command-outcome-identity.json",
	"mgr-command-outcome-native.jsonl",
)

var _ = collectDiagnosticFiles(
	"mon-command-outcome-identity.json",
	"mon-command-outcome-native.jsonl",
)

var _ = collectDiagnosticFiles(
	"mon-current-tell-outcome-identity.json",
)

var _ = collectDiagnosticFiles(
	"mon-tell-outcome-identity.json",
	"mon-tell-outcome-native.jsonl",
)

var _ = collectDiagnosticFiles(
	"monitor-oracle.json",
)

var _ = collectDiagnosticFiles(
	"named-mon-b.json",
)

var _ = collectDiagnosticFiles(
	"native-oracles.error",
	"native-oracles.log",
)

var _ = collectDiagnosticFiles(
	"peers.json",
)

var _ = collectDiagnosticFiles(
	"relay.log",
)

var _ = collectDiagnosticFiles(
	"service-holder-native.jsonl",
)

var _ = collectDiagnosticFiles(
	"service-keys-history.jsonl",
)

var _ = collectDiagnosticFiles(
	"tell-command-oracle-mgr.json",
	"tell-command-oracle-mon-a.json",
	"tell-command-oracle-mon-b.json",
	"tell-command-oracle-mon-c.json",
	"tell-command-oracle-summary.json",
)

var _ = collectDiagnosticFiles(
	"tell-oracle-mgr-map.json",
	"tell-oracle-mgr.json",
	"tell-oracle-mon.json",
)

func removalFailure(kind, id string, err error) error {
	if err == nil {
		return fmt.Errorf("%s %s still exists", kind, id)
	}
	return fmt.Errorf("%s %s removal not independently confirmed: %w", kind, id, err)
}
