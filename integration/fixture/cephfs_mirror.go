package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	cephfsmirror "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// The CephFS mirror path-recovery checkpoint (issue #14, task T3) runs the
// provider's released cephfs/mirror recipe (ceph-testcontainers-go v1.2.1)
// with the fixture's single-BlueStore cluster as the source: an owned source
// filesystem there, an owned destination cluster with its own filesystem, and
// one native cephfs-mirror daemon for one mirrored directory. The provider
// has no fault on the daemon's path to a source OSD (its InterruptPeerLink
// cuts the destination side), so the fault is the public
// fault.ApplyNetworkProfile shape of the RBD mirror checkpoint: the source
// OSD drops every packet it sends to the daemon's source-network address.
//
// Requests are "<id> <action>", served strictly in this order and once each:
//
//	admission  answer whether this run admits the checkpoint; reads nothing
//	start      start both filesystems and the mirror, seed the directory,
//	           take checkpoint c1 and wait until the daemon synced it
//	cut        apply the directed fault, change the source natively, take
//	           checkpoint c2, sample the daemon's status for a window and
//	           read the source's blocklist entries of the daemon's address
//	restore    restore the fault once and wait until the daemon synced c2
//	finish     remove the peer, terminate the daemon and the destination
//	           cluster, remove the source filesystem, confirm the removals
//
// finish is admitted once after any earlier phase, so a failed checkpoint
// still releases what it owns; the fixture's termination finishes a scope the
// test left unfinished. Every mutation is issued once and never retried.
// Each request replaces cephfs-mirror-receipt.json. The control records what
// it observed and refuses only what makes a later phase meaningless; the
// test judges the receipt.
var capCephFSMirror = defineCapability("cephfs-mirror",
	"start an owned source filesystem, a second disposable destination cluster with a filesystem and a cephfs-mirror daemon for one test",
	"OSD=1 OSD_STORE=bluestore OSD_REPLICAS=1 OSD_PROFILE=legacy-v6 IP_FAMILY=4 MAPPED_IPV6=0 RBD=0 MDS_FRESH=0 OSD_CACHE_POOLS=0 MGR_SERVICE=0 OSD_SOAK= !rbd-mirror",
	func(p profile) bool { return p.rbdMirrorFixture() })

const (
	cephFSMirrorReceipt   = "cephfs-mirror-receipt.json"
	cephFSMirrorAdmission = "cephfs-mirror-admission.json"
	// cephFSMirrorSource and cephFSMirrorDestination name the owned
	// filesystems, cephFSMirrorDirectory the one mirrored directory.
	cephFSMirrorSource      = "msgr-mirror-src"
	cephFSMirrorDestination = "msgr-mirror-dst"
	cephFSMirrorDirectory   = "/msgr-mirror"
	// cephFSMirrorFirst and cephFSMirrorSecond are the two checkpoints:
	// the first synced without a fault, the second taken during the cut.
	cephFSMirrorFirst  = "c1"
	cephFSMirrorSecond = "c2"
	// cephFSMirrorCutWindow is how long the cut daemon is sampled,
	// cephFSMirrorSampleEvery the sampling interval.
	cephFSMirrorCutWindow   = 45 * time.Second
	cephFSMirrorSampleEvery = 5 * time.Second
	cephFSMirrorJSONLimit   = 64 << 10
)

// cephFSMirrorPython is the native libcephfs driver of the checkpoint,
// run once per call in a cluster's client container as client.admin. The
// payload restates rbdMirrorPayload's formula; the Go test derives the
// expected digests itself. Sources (v20.2.4): pybind/cephfs/cephfs.pyx
// (mount, open, write, fsync, sync_fs, mkdir, opendir, readdir, snap_info) and
// tools/cephfs_mirror/PeerReplayer.cc, which stores the source snapshot's ID
// as the "primary_snap_id" metadata of the snapshot it creates on the peer.
//
//	seed <fs> <dir>        create <dir>, payload.bin (4 MiB, seed 17) and
//	                       checkpoint.txt "c1"
//	patch <fs> <dir>       overwrite 1 MiB of payload.bin at 2 MiB (seed 99)
//	                       and checkpoint.txt with "c2"
//	snap <fs> <dir> <name> sync, create <dir>/.snap/<name>, print its ID
//	files <fs> <dir> <name> list the regular files of <dir>/.snap/<name>
//	                       with size and SHA-256, its ID and metadata, or
//	                       present=false when the snapshot does not exist
const cephFSMirrorPython = `import cephfs, hashlib, json, os, sys
action, filesystem, directory, *args = sys.argv[1:]
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.conf_set('client_mount_timeout', '30')
fs.mount(filesystem_name=filesystem.encode())

def payload(size, seed):
    period = bytes((i * 37 + seed) % 251 + 1 for i in range(251))
    return (period * (size // 251 + 1))[:size]

def write(path, data, offset, create):
    flags = os.O_WRONLY | (os.O_CREAT | os.O_TRUNC if create else 0)
    fd = fs.open(path, flags, 0o644)
    try:
        step = 1 << 20
        for at in range(0, len(data), step):
            chunk = data[at:at + step]
            assert fs.write(fd, chunk, offset + at) == len(chunk), 'short write: ' + path
        fs.fsync(fd, False)
    finally:
        fs.close(fd)

def read(path, size):
    fd = fs.open(path, os.O_RDONLY)
    try:
        data = b''
        while len(data) < size + 1:
            chunk = fs.read(fd, len(data), min(1 << 20, size + 1 - len(data)))
            if not chunk:
                break
            data += chunk
        assert len(data) == size, 'short read: ' + path
        return data
    finally:
        fs.close(fd)

try:
    if action == 'seed':
        fs.mkdir(directory, 0o755)
        write(directory + '/payload.bin', payload(4 << 20, 17), 0, True)
        write(directory + '/checkpoint.txt', b'c1\n', 0, True)
        fs.sync_fs()
        print(json.dumps({}))
    elif action == 'patch':
        write(directory + '/payload.bin', payload(1 << 20, 99), 2 << 20, False)
        write(directory + '/checkpoint.txt', b'c2\n', 0, True)
        fs.sync_fs()
        print(json.dumps({}))
    elif action == 'snap':
        name, = args
        fs.sync_fs()
        path = directory + '/.snap/' + name
        fs.mkdir(path, 0o755)
        print(json.dumps({'id': fs.snap_info(path)['id'], 'name': name}))
    elif action == 'files':
        name, = args
        path = directory + '/.snap/' + name
        try:
            fs.stat(path)
        except cephfs.ObjectNotFound:
            print(json.dumps({'present': False}))
            sys.exit(0)
        info = fs.snap_info(path)
        names = []
        with fs.opendir(path) as listing:
            while True:
                entry = fs.readdir(listing)
                if entry is None:
                    break
                if entry.d_name not in (b'.', b'..'):
                    names.append(entry.d_name.decode('utf-8'))
        files = []
        for entry in sorted(names):
            st = fs.stat(path + '/' + entry)
            data = read(path + '/' + entry, st.st_size)
            files.append({'name': entry, 'size': st.st_size, 'sha256': hashlib.sha256(data).hexdigest()})
        print(json.dumps({'present': True, 'id': info['id'], 'metadata': info['metadata'], 'files': files}))
    else:
        raise AssertionError('unknown action ' + action)
finally:
    fs.shutdown()
`

// cephFSMirrorSnap is one snapshot identity: the native source ID and name.
type cephFSMirrorSnap struct {
	ID   uint64 `json:"id"`
	Name string `json:"name"`
}

// cephFSMirrorFile is one regular file of a snapshot.
type cephFSMirrorFile struct {
	Name   string `json:"name"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

// cephFSMirrorListing is the native listing of one snapshot of the mirrored
// directory on one side.
type cephFSMirrorListing struct {
	Present  bool               `json:"present"`
	ID       uint64             `json:"id,omitempty"`
	Metadata map[string]string  `json:"metadata,omitempty"`
	Files    []cephFSMirrorFile `json:"files,omitempty"`
}

// cephFSMirrorStatus projects one provider DirectoryStatus, which reads the
// daemon's native "fs mirror peer status" (PeerReplayer::peer_status).
type cephFSMirrorStatus struct {
	At             float64           `json:"seconds"`
	Error          string            `json:"error,omitempty"`
	Ready          bool              `json:"ready"`
	MappingState   string            `json:"mapping_state"`
	InstanceID     string            `json:"instance_id"`
	Daemon         string            `json:"daemon"`
	PeerID         string            `json:"peer_id"`
	State          string            `json:"state"`
	FailureReason  string            `json:"failure_reason,omitempty"`
	Current        *cephFSMirrorSnap `json:"current_syncing_snap"`
	LastSynced     *cephFSMirrorSnap `json:"last_synced_snap"`
	SnapsSynced    uint64            `json:"snaps_synced"`
	SnapsDeleted   uint64            `json:"snaps_deleted"`
	SnapsRenamed   uint64            `json:"snaps_renamed"`
	DaemonProblems map[string]string `json:"daemon_problems,omitempty"`
}

func projectCephFSMirrorStatus(status cephfsmirror.DirectoryStatus, err error, at float64) cephFSMirrorStatus {
	p := cephFSMirrorStatus{At: at, Ready: status.Ready, MappingState: status.MappingState, InstanceID: status.InstanceID, Daemon: status.DaemonName,
		PeerID: status.PeerID, State: status.State, FailureReason: status.FailureReason, SnapsSynced: status.SnapshotsSynced, SnapsDeleted: status.SnapshotsDeleted,
		SnapsRenamed: status.SnapsRenamed, DaemonProblems: status.DaemonProblems}
	if err != nil {
		p.Error = err.Error()
	}
	if status.CurrentSnapshot != nil {
		p.Current = &cephFSMirrorSnap{ID: status.CurrentSnapshot.ID, Name: status.CurrentSnapshot.Name}
	}
	if status.LastSyncedSnapshot != nil {
		p.LastSynced = &cephFSMirrorSnap{ID: status.LastSyncedSnapshot.ID, Name: status.LastSyncedSnapshot.Name}
	}
	return p
}

type cephFSMirrorFixtureReceipt struct {
	Schema       int    `json:"schema_version"`
	Selector     string `json:"selector"`
	Phase        string `json:"phase"`
	Error        string `json:"error"`
	CephImage    string `json:"ceph_image"`
	NetemImage   string `json:"netem_image"`
	NetemImageID string `json:"netem_image_id"`
	Directory    string `json:"directory"`
	Source       struct {
		FSID         string `json:"fsid"`
		Version      string `json:"ceph_version"`
		Network      string `json:"network"`
		OSD          int    `json:"osd"`
		OSDAddress   string `json:"osd_address"`
		Filesystem   string `json:"filesystem"`
		FilesystemID int64  `json:"filesystem_id"`
		KeyType      string `json:"key_type"`
		Messenger    string `json:"connection_mode"`
	} `json:"source"`
	Destination struct {
		FSID         string `json:"fsid"`
		Version      string `json:"ceph_version"`
		Network      string `json:"network"`
		Monitors     int    `json:"monitors"`
		OSDs         int    `json:"osds"`
		Filesystem   string `json:"filesystem"`
		FilesystemID int64  `json:"filesystem_id"`
	} `json:"destination"`
	Mirror struct {
		Daemons           int    `json:"daemons"`
		Daemon            string `json:"daemon"`
		SourceEntity      string `json:"source_client_entity"`
		DestinationEntity string `json:"destination_client_entity"`
		PeerID            string `json:"peer_id"`
		InstanceID        string `json:"instance_id"`
		DaemonAddress     string `json:"daemon_source_address"`
		DaemonNetworks    int    `json:"daemon_networks"`
	} `json:"mirror"`
	Initial struct {
		Checkpoint  cephFSMirrorSnap      `json:"checkpoint"`
		SyncSeconds float64               `json:"sync_seconds"`
		Status      cephFSMirrorStatus    `json:"status"`
		Source      cephFSMirrorListing   `json:"source_snapshot"`
		Destination cephFSMirrorListing   `json:"destination_snapshot"`
		Sessions    []rbdMirrorSession    `json:"source_osd_sessions"`
		MonSessions []rbdMirrorMonSession `json:"source_mon_sessions"`
	} `json:"initial"`
	Cut struct {
		Peer             string               `json:"peer"`
		Interface        string               `json:"interface"`
		HelperContainers int                  `json:"helper_containers"`
		Applied          bool                 `json:"applied"`
		Loss             float64              `json:"loss"`
		Packets          uint64               `json:"packets"`
		Drops            uint64               `json:"drops"`
		Checkpoint       cephFSMirrorSnap     `json:"checkpoint"`
		WindowSeconds    float64              `json:"window_seconds"`
		SampleSeconds    float64              `json:"sample_seconds"`
		Samples          []cephFSMirrorStatus `json:"samples"`
		Source           cephFSMirrorListing  `json:"source_snapshot"`
		Destination      cephFSMirrorListing  `json:"destination_snapshot"`
		Sessions         []rbdMirrorSession   `json:"source_osd_sessions"`
		// Blocklist is the source's blocklist entries of the daemon's
		// address after the window.
		Blocklist []string `json:"daemon_blocklist"`
	} `json:"cut"`
	Restore struct {
		DropsBeforeRestore uint64              `json:"drops_before_restore"`
		AppliedBefore      bool                `json:"applied_before_restore"`
		Restored           bool                `json:"restored"`
		StatusAfter        string              `json:"lease_status_after_restore"`
		HelperContainers   int                 `json:"helper_containers_after_restore"`
		CatchUpSeconds     float64             `json:"catch_up_seconds"`
		Status             cephFSMirrorStatus  `json:"status"`
		Source             cephFSMirrorListing `json:"source_snapshot"`
		Destination        cephFSMirrorListing `json:"destination_snapshot"`
		EarlierDestination cephFSMirrorListing `json:"earlier_destination_snapshot"`
		Sessions           []rbdMirrorSession  `json:"source_osd_sessions"`
		Blocklist          []string            `json:"daemon_blocklist"`
	} `json:"restore"`
	Cleanup struct {
		Attempted             bool     `json:"attempted"`
		PeerRemoved           bool     `json:"peer_removed"`
		PeersAfter            []string `json:"peers_after"`
		Containers            int      `json:"containers"`
		Confirmed             bool     `json:"confirmed"`
		Network               bool     `json:"destination_network_removed"`
		SourceFilesystem      bool     `json:"source_filesystem_removed"`
		PoolDeletionAfter     string   `json:"pool_deletion_after"`
		SourcePoolsRemaining  []string `json:"source_pools_remaining"`
		SourceFilesystemsLeft []string `json:"source_filesystems_remaining"`
	} `json:"cleanup"`
}

// cephFSMirrorScope owns the source filesystem, the destination cluster, the
// mirror and the fault.
type cephFSMirrorScope struct {
	out         string
	source      *cephfs.Filesystem
	destination *ceph.Container
	mirror      *cephfsmirror.Container
	daemon      *cephfsmirror.Daemon
	osd         *ceph.OSDContainer
	lease       *fault.NetworkProfileLease
	peer        netip.Addr
	first       cephFSMirrorSnap
	receipt     cephFSMirrorFixtureReceipt
	// issued names the teardown phases already issued, owned the Docker
	// containers whose removal the teardown confirms.
	issued   map[string]bool
	owned    map[string]bool
	finished bool
}

func (s *cephFSMirrorScope) save() error {
	raw, err := json.MarshalIndent(s.receipt, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(s.out, cephFSMirrorReceipt), append(raw, '\n'), 0o644)
}

// cephFSMirrorPhases are the checkpoint's phases, each admitted once and
// only after the one before it completed without error.
var cephFSMirrorPhases = []string{"start", "cut", "restore"}

// cephFSMirrorAdmitted reports whether the action may run after the scope's
// recorded phase: finish once after any phase, every other phase only after
// the one before it succeeded.
func cephFSMirrorAdmitted(s *cephFSMirrorScope, action string) bool {
	if action == "finish" {
		return s != nil && !s.finished
	}
	at := slices.Index(cephFSMirrorPhases, action)
	switch {
	case at == 0:
		return s == nil
	case at > 0:
		return s != nil && !s.receipt.Cleanup.Attempted && s.receipt.Error == "" && s.receipt.Phase == cephFSMirrorPhases[at-1]
	}
	return false
}

// controlCephFSMirror serves "cephfs-mirror <action>".
func (c *fixtureCluster) controlCephFSMirror(ctx context.Context, out string, fields []string) error {
	if len(fields) != 2 {
		return errors.New("invalid CephFS mirror checkpoint request")
	}
	if fields[1] == "admission" {
		data, err := json.Marshal(map[string]any{"capability": capCephFSMirror.name, "admitted": c.profile.admits(capCephFSMirror)})
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(out, cephFSMirrorAdmission), data, 0o644)
	}
	if !c.profile.admits(capCephFSMirror) {
		return errors.New("CephFS mirror checkpoint requires its exclusive single-BlueStore IPv4 selector")
	}
	if fields[1] != "finish" && !slices.Contains(cephFSMirrorPhases, fields[1]) {
		return errors.New("invalid CephFS mirror checkpoint action")
	}
	if !cephFSMirrorAdmitted(c.cephFSMirror, fields[1]) {
		phase := ""
		if c.cephFSMirror != nil {
			phase = c.cephFSMirror.receipt.Phase
		}
		return fmt.Errorf("CephFS mirror checkpoint action %s is not admitted after phase %q", fields[1], phase)
	}
	if c.cephFSMirror == nil {
		c.cephFSMirror = &cephFSMirrorScope{out: out}
	}
	s := c.cephFSMirror
	bounds := map[string]time.Duration{"start": 12 * time.Minute, "cut": 3 * time.Minute, "restore": 7 * time.Minute, "finish": 5 * time.Minute}
	actionCtx, stop := context.WithTimeout(ctx, bounds[fields[1]])
	defer stop()
	var err error
	switch fields[1] {
	case "start":
		err = c.cephFSMirrorStart(actionCtx, s)
	case "cut":
		err = c.cephFSMirrorCut(actionCtx, s)
	case "restore":
		err = c.cephFSMirrorRestore(actionCtx, s)
	case "finish":
		err = c.cephFSMirrorFinish(actionCtx, s)
	}
	if err == nil {
		s.receipt.Phase = fields[1]
	} else if s.receipt.Error == "" {
		s.receipt.Error = fields[1] + ": " + err.Error()
	}
	if saveErr := s.save(); saveErr != nil {
		return errors.Join(err, saveErr)
	}
	if err != nil && fields[1] == "finish" {
		return fmt.Errorf("CephFS mirror checkpoint cleanup: %w", err)
	}
	// A failed phase is acknowledged with its error in the receipt, so the
	// control stays available for the test's finish request; the test fails
	// on the recorded error.
	return nil
}

var _ = defineRequestControl("cephfs-mirror", controlAfterRanked, (*fixtureCluster).controlCephFSMirror)

// cephFSMirrorFilesystem is the configuration of one owned filesystem: one
// active MDS, one-replica pools, no HASHPSPOOL like the fixture's other
// pools.
func cephFSMirrorFilesystem(name string) cephfs.Config {
	return cephfs.Config{Name: name, ActiveMDS: 1,
		MetadataPool: ceph.PoolConfig{Name: name + "-meta", PGNum: 8, Replicas: 1, MinSize: 1, NoHashPSPool: true},
		DataPool:     ceph.PoolConfig{Name: name + "-data", PGNum: 8, Replicas: 1, MinSize: 1, NoHashPSPool: true}}
}

func (c *fixtureCluster) cephFSMirrorStart(ctx context.Context, s *cephFSMirrorScope) error {
	p := c.profile
	r := &s.receipt
	r.Schema, r.Selector, r.CephImage, r.NetemImage, r.Directory = 1, p.testRun, p.image, rbdMirrorNetemImage, cephFSMirrorDirectory
	r.Source.KeyType, r.Source.Messenger = p.keyType, p.connectionMode
	osds, err := c.cluster.OSDs(ctx)
	if err != nil {
		return err
	}
	if len(osds) != 1 {
		return errors.New("CephFS mirror checkpoint requires exactly one source OSD")
	}
	s.osd = osds[0]
	r.Source.OSD = s.osd.ID
	sourceFacts, err := ceph.FactsOf(c.cluster)
	if err != nil {
		return err
	}
	r.Source.Network, r.Source.Version = sourceFacts.NetworkName, sourceFacts.CephVersion
	status, err := observe(c.cluster).Status(ctx)
	if err != nil {
		return err
	}
	r.Source.FSID = status.FSID
	if r.Source.OSDAddress, err = osdPublicAddress(ctx, c.cluster, s.osd.ID); err != nil {
		return err
	}

	// The source filesystem goes on the fixture's own cluster, which the Go
	// client reaches; it is removed again in finish.
	r.Source.Filesystem = cephFSMirrorSource
	if s.source, err = cephfs.Start(ctx, c.cluster, cephFSMirrorFilesystem(cephFSMirrorSource)); err != nil {
		return fmt.Errorf("start source filesystem: %w", err)
	}
	if err := s.source.WaitReady(ctx); err != nil {
		return fmt.Errorf("source filesystem ready: %w", err)
	}
	sourceStatus, err := s.source.MDSStatus(ctx)
	if err != nil {
		return err
	}
	r.Source.FilesystemID = sourceStatus.FilesystemID

	// The destination mirrors the source's authentication and Messenger
	// policy with one MON, MGR and BlueStore OSD.
	mode := ceph.MessengerSecure
	if p.connectionMode == "crc" {
		mode = ceph.MessengerCRC
	}
	policy := ceph.MessengerPolicy{Monitors: []ceph.MessengerConnectionMode{mode}, Managers: []ceph.MessengerConnectionMode{mode}, OSDs: []ceph.MessengerConnectionMode{mode}}
	s.destination, err = ceph.Run(ctx, p.image, ceph.WithStartupTimeout(fixtureStartupTimeout),
		ceph.WithAuth(ceph.AuthConfig{KeyType: ceph.CephxCipher(p.keyType), ServiceCipher: ceph.CephxCipher(p.serviceCipher)}),
		ceph.WithClusterConfig(ceph.ClusterConfig{}.WithMonitorCount(1).WithManagerCount(1).WithOSDCount(1).WithPoolDefaults(1, 1)),
		ceph.WithOSDStorage(ceph.OSDStorage{}.WithObjectStore(ceph.OSDBlueStore)),
		ceph.WithNetworkConfig(ceph.NetworkConfig{}.WithMessengerMode(ceph.MessengerV2Only).WithMessengerPolicy(policy)))
	if err != nil {
		return fmt.Errorf("start destination cluster: %w", err)
	}
	destinationFacts, err := ceph.FactsOf(s.destination)
	if err != nil {
		return err
	}
	r.Destination.Network, r.Destination.Version = destinationFacts.NetworkName, destinationFacts.CephVersion
	destinationStatus, err := observe(s.destination).Status(ctx)
	if err != nil {
		return err
	}
	r.Destination.FSID = destinationStatus.FSID
	if r.Destination.FSID == "" || r.Destination.FSID == r.Source.FSID || r.Destination.Network == r.Source.Network {
		return errors.New("destination cluster is not independent of the source")
	}
	monitors, err := s.destination.Monitors(ctx)
	if err != nil {
		return err
	}
	destinationOSDs, err := s.destination.OSDs(ctx)
	if err != nil {
		return err
	}
	r.Destination.Monitors, r.Destination.OSDs = len(monitors), len(destinationOSDs)
	r.Destination.Filesystem = cephFSMirrorDestination
	destinationFS, err := cephfs.Start(ctx, s.destination, cephFSMirrorFilesystem(cephFSMirrorDestination))
	if err != nil {
		return fmt.Errorf("start destination filesystem: %w", err)
	}
	if err := destinationFS.WaitReady(ctx); err != nil {
		return fmt.Errorf("destination filesystem ready: %w", err)
	}
	destinationFSStatus, err := destinationFS.MDSStatus(ctx)
	if err != nil {
		return err
	}
	r.Destination.FilesystemID = destinationFSStatus.FilesystemID

	// The directory exists with its first data before the mirror starts.
	if _, err := c.cephFSMirrorSourceRun(ctx, "seed"); err != nil {
		return fmt.Errorf("native seed: %w", err)
	}
	s.mirror, err = cephfsmirror.Run(ctx, sourceFacts.Images.CephFS, cephfsmirror.WithConfig(cephfsmirror.Config{
		Source: c.cluster, Destination: s.destination, SourceFilesystem: cephFSMirrorSource, DestinationFilesystem: cephFSMirrorDestination,
		Directories: []string{cephFSMirrorDirectory}}))
	if err != nil {
		return fmt.Errorf("start CephFS mirror: %w", err)
	}
	daemons := s.mirror.Daemons()
	r.Mirror.Daemons = len(daemons)
	if len(daemons) != 1 {
		return fmt.Errorf("CephFS mirror owns %d daemons, want 1", len(daemons))
	}
	s.daemon = daemons[0]
	r.Mirror.Daemon, r.Mirror.SourceEntity, r.Mirror.DestinationEntity = s.daemon.DaemonName, s.mirror.SourceClientEntity, s.mirror.DestinationClientEntity
	inspected, err := s.daemon.Inspect(ctx)
	if err != nil {
		return err
	}
	if inspected.NetworkSettings == nil {
		return errors.New("CephFS mirror daemon has no network settings")
	}
	r.Mirror.DaemonNetworks = len(inspected.NetworkSettings.Networks)
	endpoint := inspected.NetworkSettings.Networks[r.Source.Network]
	if endpoint == nil || !endpoint.IPAddress.IsValid() || !endpoint.IPAddress.Is4() {
		return errors.New("CephFS mirror daemon has no IPv4 endpoint on the source network")
	}
	s.peer = endpoint.IPAddress
	r.Mirror.DaemonAddress = s.peer.String()
	ready, err := s.mirror.WaitDirectoryReady(ctx, cephFSMirrorDirectory)
	if err != nil {
		return fmt.Errorf("mirrored directory ready: %w", err)
	}
	r.Mirror.PeerID, r.Mirror.InstanceID = ready.PeerID, ready.InstanceID

	// The first checkpoint syncs without a fault: the reference for the
	// cut's window.
	if s.first, err = c.cephFSMirrorSnapshot(ctx, cephFSMirrorFirst); err != nil {
		return err
	}
	r.Initial.Checkpoint = s.first
	started := time.Now()
	synced, err := s.mirror.WaitSnapshotSynced(ctx, cephFSMirrorDirectory, cephfsmirror.Snapshot{ID: s.first.ID, Name: s.first.Name})
	r.Initial.SyncSeconds = time.Since(started).Seconds()
	r.Initial.Status = projectCephFSMirrorStatus(synced, err, r.Initial.SyncSeconds)
	if err != nil {
		return fmt.Errorf("first checkpoint synced: %w", err)
	}
	if r.Initial.Source, err = c.cephFSMirrorSourceFiles(ctx, cephFSMirrorFirst); err != nil {
		return err
	}
	if r.Initial.Destination, err = s.cephFSMirrorDestinationFiles(ctx, cephFSMirrorFirst); err != nil {
		return err
	}
	if r.Initial.Sessions, err = c.cephFSMirrorSessions(ctx, s); err != nil {
		return err
	}
	if r.Initial.MonSessions, err = c.rbdMirrorMonSessions(ctx, s.peer); err != nil {
		return err
	}
	return nil
}

func (c *fixtureCluster) cephFSMirrorCut(ctx context.Context, s *cephFSMirrorScope) error {
	r := &s.receipt
	r.Cut.Peer = s.peer.String()
	// The source OSD drops every packet it sends to the daemon's address on
	// the source network, and only those.
	var err error
	s.lease, err = fault.ApplyNetworkProfile(ctx, c.cluster, s.osd.Container, fault.NetworkProfile{HelperImage: rbdMirrorNetemImage, Plane: ceph.PublicNetworkPlane, Peer: s.peer, Loss: 100})
	if s.lease != nil {
		r.NetemImageID, r.Cut.Interface = s.lease.HelperImageID, s.lease.Interface
	}
	if err != nil {
		return fmt.Errorf("apply directed source OSD fault: %w", err)
	}
	if s.lease.ContainerID != s.osd.GetContainerID() {
		return fmt.Errorf("netem lease targets %s, not the source OSD container", s.lease.ContainerID)
	}
	if r.Cut.HelperContainers, err = rbdMirrorHelperContainers(ctx, s.lease.HelperImageID, s.lease.ContainerID); err != nil {
		return err
	}
	if r.Cut.HelperContainers == 0 {
		return errors.New("no netem helper shares the source OSD's network namespace while the fault holds")
	}
	// The native client changes the source through the same OSD while the
	// cut holds, then takes the second checkpoint.
	if _, err := c.cephFSMirrorSourceRun(ctx, "patch"); err != nil {
		return fmt.Errorf("native patch: %w", err)
	}
	if r.Cut.Checkpoint, err = c.cephFSMirrorSnapshot(ctx, cephFSMirrorSecond); err != nil {
		return err
	}
	// Sample at least every cephFSMirrorSampleEvery, and once more after
	// the whole window has elapsed. A failed read is kept as a sample.
	r.Cut.WindowSeconds = cephFSMirrorCutWindow.Seconds()
	started := time.Now()
	for {
		status, err := s.mirror.DirectoryStatus(ctx, cephFSMirrorDirectory)
		r.Cut.Samples = append(r.Cut.Samples, projectCephFSMirrorStatus(status, err, time.Since(started).Seconds()))
		remaining := cephFSMirrorCutWindow - time.Since(started)
		if remaining <= 0 {
			break
		}
		if err := sleepContext(ctx, min(remaining, cephFSMirrorSampleEvery)); err != nil {
			return err
		}
	}
	r.Cut.SampleSeconds = time.Since(started).Seconds()
	if r.Cut.Source, err = c.cephFSMirrorSourceFiles(ctx, cephFSMirrorSecond); err != nil {
		return err
	}
	if r.Cut.Destination, err = s.cephFSMirrorDestinationFiles(ctx, cephFSMirrorSecond); err != nil {
		return err
	}
	cut, err := s.lease.Status(ctx)
	if err != nil {
		return err
	}
	r.Cut.Applied, r.Cut.Loss, r.Cut.Packets, r.Cut.Drops = cut.Applied, cut.Loss, cut.Packets, cut.Drops
	if !cut.Applied || cut.Drops == 0 {
		return fmt.Errorf("netem status during the cut: applied=%t drops=%d", cut.Applied, cut.Drops)
	}
	if r.Cut.Sessions, err = c.cephFSMirrorSessions(ctx, s); err != nil {
		return err
	}
	if r.Cut.Blocklist, err = c.cephFSMirrorBlocklist(ctx, s.peer); err != nil {
		return err
	}
	return nil
}

func (c *fixtureCluster) cephFSMirrorRestore(ctx context.Context, s *cephFSMirrorScope) error {
	r := &s.receipt
	held, err := s.lease.Status(ctx)
	if err != nil {
		return err
	}
	r.Restore.DropsBeforeRestore, r.Restore.AppliedBefore = held.Drops, held.Applied
	if !held.Applied || held.Drops < r.Cut.Drops {
		return fmt.Errorf("netem status before the restore: applied=%t drops=%d", held.Applied, held.Drops)
	}
	if err := s.lease.Restore(ctx); err != nil {
		return fmt.Errorf("restore directed source OSD fault: %w", err)
	}
	r.Restore.Restored = true
	// A restored lease refuses further status reads; the absent helpers
	// and the catch-up below are the independent evidence.
	if _, statusErr := s.lease.Status(ctx); statusErr == nil {
		return errors.New("netem lease still reports status after the restore")
	} else {
		r.Restore.StatusAfter = statusErr.Error()
	}
	if r.Restore.HelperContainers, err = rbdMirrorHelperContainers(ctx, s.lease.HelperImageID, s.lease.ContainerID); err != nil {
		return err
	}
	if r.Restore.HelperContainers != 0 {
		return fmt.Errorf("%d netem helper containers remain after the restore", r.Restore.HelperContainers)
	}
	started := time.Now()
	synced, err := s.mirror.WaitSnapshotSynced(ctx, cephFSMirrorDirectory, cephfsmirror.Snapshot{ID: r.Cut.Checkpoint.ID, Name: r.Cut.Checkpoint.Name})
	r.Restore.CatchUpSeconds = time.Since(started).Seconds()
	r.Restore.Status = projectCephFSMirrorStatus(synced, err, r.Restore.CatchUpSeconds)
	if err != nil {
		return fmt.Errorf("second checkpoint synced after the restore: %w", err)
	}
	if r.Restore.Source, err = c.cephFSMirrorSourceFiles(ctx, cephFSMirrorSecond); err != nil {
		return err
	}
	if r.Restore.Destination, err = s.cephFSMirrorDestinationFiles(ctx, cephFSMirrorSecond); err != nil {
		return err
	}
	if r.Restore.EarlierDestination, err = s.cephFSMirrorDestinationFiles(ctx, cephFSMirrorFirst); err != nil {
		return err
	}
	if r.Restore.Sessions, err = c.cephFSMirrorSessions(ctx, s); err != nil {
		return err
	}
	if r.Restore.Blocklist, err = c.cephFSMirrorBlocklist(ctx, s.peer); err != nil {
		return err
	}
	return nil
}

// cephFSMirrorFinish restores a held fault, removes the peer, terminates the
// mirror and the destination cluster, removes the source filesystem with its
// pools, and confirms the removals independently through the Docker engine and
// the source cluster's own listings. The mirror's CephX principals, the
// blocklist entries of the cut daemon and the source MGR's mirroring module
// stay in the disposable source cluster, which the fixture removes as a whole.
func (c *fixtureCluster) cephFSMirrorFinish(ctx context.Context, s *cephFSMirrorScope) error {
	if s.finished {
		return nil
	}
	r := &s.receipt
	r.Cleanup.Attempted = true
	if s.issued == nil {
		s.issued = map[string]bool{}
	}
	if s.owned == nil {
		s.owned = map[string]bool{}
	}
	var errs []error
	pending := 0
	issue := func(name string, run func(context.Context) error) {
		if s.issued[name] {
			return
		}
		if err := ctx.Err(); err != nil {
			pending++
			errs = append(errs, fmt.Errorf("%s not reached: %w", name, err))
			return
		}
		s.issued[name] = true
		if err := run(ctx); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", name, err))
		}
	}
	engine, err := rbdMirrorDockerEngine(ctx)
	if err != nil {
		errs = append(errs, fmt.Errorf("open the Docker inventory: %w", err))
		engine = nil
	} else {
		defer func() { _ = engine.Close() }()
	}
	if s.lease != nil && !r.Restore.Restored {
		issue("directed fault restore", s.lease.Restore)
	}
	if s.mirror != nil {
		for _, daemon := range s.mirror.Daemons() {
			if daemon != nil && daemon.Container != nil && daemon.GetContainerID() != "" {
				s.owned[daemon.GetContainerID()] = true
			}
		}
		if peer := r.Mirror.PeerID; peer != "" {
			issue("peer removal", func(ctx context.Context) error {
				if err := s.mirror.RemovePeer(ctx, peer); err != nil {
					return err
				}
				r.Cleanup.PeerRemoved = true
				peers, err := s.mirror.PeerIDs(ctx)
				r.Cleanup.PeersAfter = peers
				if err == nil && len(peers) != 0 {
					err = fmt.Errorf("source filesystem still lists peers %v", peers)
				}
				return err
			})
		}
		issue("CephFS mirror termination", func(ctx context.Context) error { return s.mirror.Terminate(ctx) })
	}
	network := r.Destination.Network
	if engine != nil && network != "" && s.destination != nil && !s.issued["destination cluster termination"] {
		// After the mirror's termination detached the source managers, the
		// destination network holds the destination cluster's containers;
		// one also on the source network is not the destination's.
		inspected, err := engine.NetworkInspect(ctx, network, client.NetworkInspectOptions{})
		if err != nil {
			errs = append(errs, fmt.Errorf("inspect destination network before cleanup: %w", err))
		} else {
			for id := range inspected.Network.Containers {
				member, err := engine.ContainerInspect(ctx, id, client.ContainerInspectOptions{})
				if err != nil {
					errs = append(errs, fmt.Errorf("inspect destination network member: %w", err))
					continue
				}
				if member.Container.NetworkSettings == nil || member.Container.NetworkSettings.Networks[r.Source.Network] == nil {
					s.owned[id] = true
				}
			}
		}
	}
	if s.destination != nil {
		issue("destination cluster termination", func(ctx context.Context) error { return s.destination.Terminate(ctx) })
	}
	if s.source != nil {
		for _, mds := range s.source.MDSs() {
			if mds != nil && mds.Container != nil && mds.GetContainerID() != "" {
				s.owned[mds.GetContainerID()] = true
			}
		}
		issue("source filesystem removal", func(ctx context.Context) error {
			// The provider enables mon_allow_pool_delete in the central
			// database only while it removes each owned pool, and restores
			// it; the setting is read back independently afterwards.
			if err := s.source.Remove(ctx); err != nil {
				return err
			}
			setting, err := c.cluster.Ceph(ctx, "config", "get", "mon", "mon_allow_pool_delete")
			r.Cleanup.PoolDeletionAfter = strings.TrimSpace(string(setting))
			if err != nil || r.Cleanup.PoolDeletionAfter != "false" {
				return errors.Join(err, fmt.Errorf("pool deletion setting after the removal is %q", r.Cleanup.PoolDeletionAfter))
			}
			left, pools, err := c.cephFSMirrorSourceLeft(ctx)
			r.Cleanup.SourceFilesystemsLeft, r.Cleanup.SourcePoolsRemaining = left, pools
			if err != nil {
				return err
			}
			if len(left) != 0 || len(pools) != 0 {
				return fmt.Errorf("source filesystem %v or pools %v remain", left, pools)
			}
			r.Cleanup.SourceFilesystem = true
			return nil
		})
	}
	s.finished = pending == 0
	if engine == nil {
		return errors.Join(append(errs, errors.New("owned container removal cannot be independently confirmed"))...)
	}
	if err := errors.Join(errs...); err != nil {
		return err
	}
	r.Cleanup.Containers = len(s.owned)
	for id := range s.owned {
		if _, err := engine.ContainerInspect(ctx, id, client.ContainerInspectOptions{}); !errdefs.IsNotFound(err) {
			errs = append(errs, fmt.Errorf("owned container removal not independently confirmed: %v", err))
		}
	}
	if network != "" {
		if _, err := engine.NetworkInspect(ctx, network, client.NetworkInspectOptions{}); !errdefs.IsNotFound(err) {
			errs = append(errs, fmt.Errorf("destination network removal not independently confirmed: %v", err))
		} else {
			r.Cleanup.Network = true
		}
	}
	if err := errors.Join(errs...); err != nil {
		return err
	}
	r.Cleanup.Confirmed = len(s.owned) != 0 && r.Cleanup.Network && (s.source == nil || r.Cleanup.SourceFilesystem)
	if !r.Cleanup.Confirmed {
		return errors.New("CephFS mirror cleanup inventory is incomplete")
	}
	return nil
}

// cephFSMirrorSourceLeft lists the source cluster's filesystems and the pools
// of the owned source filesystem that remain.
func (c *fixtureCluster) cephFSMirrorSourceLeft(ctx context.Context) ([]string, []string, error) {
	raw, err := c.cluster.Ceph(ctx, "fs", "ls", "--format", "json")
	if err != nil {
		return nil, nil, err
	}
	var filesystems []struct {
		Name string `json:"name"`
	}
	if len(raw) > cephFSMirrorJSONLimit || json.Unmarshal(raw, &filesystems) != nil {
		return nil, nil, fmt.Errorf("source fs ls is malformed: %q", raw)
	}
	left := []string{}
	for _, fs := range filesystems {
		if fs.Name == cephFSMirrorSource {
			left = append(left, fs.Name)
		}
	}
	raw, err = c.cluster.Ceph(ctx, "osd", "pool", "ls", "--format", "json")
	if err != nil {
		return nil, nil, err
	}
	var pools []string
	if len(raw) > cephFSMirrorJSONLimit || json.Unmarshal(raw, &pools) != nil {
		return nil, nil, fmt.Errorf("source pool listing is malformed: %q", raw)
	}
	remaining := []string{}
	for _, pool := range pools {
		if strings.HasPrefix(pool, cephFSMirrorSource+"-") {
			remaining = append(remaining, pool)
		}
	}
	return left, remaining, nil
}

// cephFSMirrorBlocklist returns the source cluster's blocklist entries for
// peer's address. The source MGR's mirroring module blocklists an instance
// whose acknowledgements of its one-second notifies stop for 30 seconds
// (pybind/mgr/mirroring/fs/notify.py InstanceWatcher and
// snapshot_mirror.py update_instances at v20.2.4).
func (c *fixtureCluster) cephFSMirrorBlocklist(ctx context.Context, peer netip.Addr) ([]string, error) {
	raw, err := c.cluster.Ceph(ctx, "osd", "blocklist", "ls", "--format", "json")
	if err != nil {
		return nil, err
	}
	return parseCephFSMirrorBlocklist(raw, peer)
}

// parseCephFSMirrorBlocklist reads "osd blocklist ls --format json", which
// prints the address entries and then the range entries as two JSON arrays
// (mon/OSDMonitor.cc at v20.2.4).
func parseCephFSMirrorBlocklist(raw []byte, peer netip.Addr) ([]string, error) {
	type entry struct {
		Addr  string `json:"addr"`
		Range string `json:"range"`
	}
	var entries []entry
	decoder := json.NewDecoder(bytes.NewReader(raw))
	for arrays := 0; ; arrays++ {
		var listed []entry
		err := decoder.Decode(&listed)
		if errors.Is(err, io.EOF) && arrays > 0 {
			break
		}
		if err != nil || len(raw) > cephFSMirrorJSONLimit || arrays == 2 {
			return nil, fmt.Errorf("source blocklist is malformed: %q", raw)
		}
		entries = append(entries, listed...)
	}
	found := []string{}
	for _, entry := range entries {
		host, _, _ := strings.Cut(entry.Addr, "/")
		if parsed, err := netip.ParseAddrPort(host); err == nil && parsed.Addr().Unmap() == peer {
			found = append(found, entry.Addr)
		}
	}
	slices.Sort(found)
	return found, nil
}

// cephFSMirrorSessions reads the source OSD's public ("client") messenger
// sessions from its admin socket, which the fault does not affect, and
// requires one from the daemon's address.
func (c *fixtureCluster) cephFSMirrorSessions(ctx context.Context, s *cephFSMirrorScope) ([]rbdMirrorSession, error) {
	raw, err := s.osd.AdminSocket(ctx, "messenger", "dump", "client")
	if err != nil {
		return nil, fmt.Errorf("source OSD messenger dump: %w", err)
	}
	sessions, err := parseRBDMirrorSessions(raw)
	if err != nil {
		return nil, err
	}
	if !rbdMirrorPeerSession(sessions, s.peer.String()) {
		return sessions, fmt.Errorf("source osd.%d has no session with the CephFS mirror daemon at %s", s.osd.ID, s.peer)
	}
	return sessions, nil
}

// cephFSMirrorNative runs one action of cephFSMirrorPython in target.
func cephFSMirrorNative(ctx context.Context, cluster *ceph.Container, target testcontainers.Container, label, action, filesystem string, args ...string) ([]byte, error) {
	argv := append([]string{"python3", "-c", cephFSMirrorPython, action, filesystem, cephFSMirrorDirectory}, args...)
	result, err := cluster.RunNativeCommand(ctx, target, ceph.NativeCommand{Argv: argv, Timeout: 2 * time.Minute, MaxStdout: cephFSMirrorJSONLimit, MaxStderr: 16 << 10,
		Label: "CephFS mirror " + label + " " + action})
	if err != nil {
		return nil, err
	}
	if !result.Complete() || result.ExitCode != 0 {
		return nil, fmt.Errorf("CephFS mirror %s %s exit=%d complete=%t: %s", label, action, result.ExitCode, result.Complete(), bytes.TrimSpace(result.Stderr))
	}
	return bytes.TrimSpace(result.Stdout), nil
}

func (c *fixtureCluster) cephFSMirrorSourceRun(ctx context.Context, action string, args ...string) ([]byte, error) {
	target, err := c.cluster.ClientContainer(ctx)
	if err != nil {
		return nil, err
	}
	return cephFSMirrorNative(ctx, c.cluster, target, "source", action, cephFSMirrorSource, args...)
}

// cephFSMirrorSnapshot takes one checkpoint of the source directory and
// returns the source's own snapshot ID for it.
func (c *fixtureCluster) cephFSMirrorSnapshot(ctx context.Context, name string) (cephFSMirrorSnap, error) {
	out, err := c.cephFSMirrorSourceRun(ctx, "snap", name)
	if err != nil {
		return cephFSMirrorSnap{}, fmt.Errorf("native checkpoint %s: %w", name, err)
	}
	var snap cephFSMirrorSnap
	if json.Unmarshal(out, &snap) != nil || snap.ID == 0 || snap.Name != name {
		return cephFSMirrorSnap{}, fmt.Errorf("native checkpoint %s is malformed: %q", name, out)
	}
	return snap, nil
}

func parseCephFSMirrorListing(out []byte) (cephFSMirrorListing, error) {
	var listing cephFSMirrorListing
	if json.Unmarshal(out, &listing) != nil || listing.Present && (listing.ID == 0 || len(listing.Files) == 0) || !listing.Present && (listing.ID != 0 || len(listing.Files) != 0) {
		return cephFSMirrorListing{}, fmt.Errorf("native snapshot listing is malformed: %q", out)
	}
	return listing, nil
}

func (c *fixtureCluster) cephFSMirrorSourceFiles(ctx context.Context, name string) (cephFSMirrorListing, error) {
	out, err := c.cephFSMirrorSourceRun(ctx, "files", name)
	if err != nil {
		return cephFSMirrorListing{}, err
	}
	return parseCephFSMirrorListing(out)
}

// cephFSMirrorDestinationFiles lists a snapshot through the destination's own
// client container.
func (s *cephFSMirrorScope) cephFSMirrorDestinationFiles(ctx context.Context, name string) (cephFSMirrorListing, error) {
	target, err := s.destination.ClientContainer(ctx)
	if err != nil {
		return cephFSMirrorListing{}, err
	}
	out, err := cephFSMirrorNative(ctx, s.destination, target, "destination", "files", cephFSMirrorDestination, name)
	if err != nil {
		return cephFSMirrorListing{}, err
	}
	return parseCephFSMirrorListing(out)
}

// saveMetadata (diagnostics.go) collects these public receipts of this
// file's control and of the test when they exist.
var _ = collectDiagnosticFiles(
	cephFSMirrorAdmission,
	cephFSMirrorReceipt,
	"cephfs-mirror-results.json",
)
