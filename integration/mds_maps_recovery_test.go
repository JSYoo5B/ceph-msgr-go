package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"net"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// TestCephMDSMapsRecoveryIntegration keeps one FSMapUser watch and one MDSMap
// watch of an explicitly selected filesystem across an authentication renewal
// and the loss of the client's MON, against a live MON with one empty
// filesystem and no MDS daemon (the disposable filesystem of
// tools/mds_maps_oracle.py).
//
// The client is given only the fixture's first MON. After the renewal, one
// `fs set max_file_size` publishes a new FSMap and MDSMap epoch; then only
// this client's TCP path to that MON is cut and kept unavailable, so the
// client recovers through a MON it learned from the MonMap, while the daemons
// and the quorum stay up. A second `fs set` is sent once after the recovery.
// The same two watches must deliver it from a newer local source, with the
// FSID, strictly increasing epochs and raw envelopes, and with the same
// identity, epochs, pools and max_file_size as the native `fs dump` and
// `fs get` read independently. The filesystem removal is then delivered on
// the recovered FSMapUser watch, and closing the MDSMap watch drains to its
// stable cause. Each mutation is sent once and never retried.
//
// Not covered: the loss of a MON daemon or of the quorum, overflow of these
// watches against a live MON (synthetic only), populated ranks (native codec
// vectors only), and every epoch between two observations: the watches
// promise no history.
//
//scenario:row osd.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-1.osd-profile-replicated-pg-v8.t-mdsmapsrecovery key=aes service=aes mode=crc family=4 stress= runtime=host osd=1 osd_store=bluestore osd_replicas=1 osd_profile=replicated-pg-v8
//scenario:row osd.aes256k.ip6.container.osd-store-memstore.osd-replicas-1.osd-profile-replicated-pg-v8.t-mdsmapsrecovery key=aes256k service=aes256k family=6 stress= runtime=container osd=1 osd_store=memstore osd_replicas=1 osd_profile=replicated-pg-v8
//scenario:covers CLIENT to MON/MGR
//fixture:isolated creates a filesystem and two pools and changes its max_file_size; removes the filesystem but keeps the pools
func TestCephMDSMapsRecoveryIntegration(t *testing.T) {
	dir := ordinaryLogFixture(t)
	if os.Getenv("CEPH_MSGR_TEST_OSD") != "1" || !isReplicatedPGFixtureProfile() || os.Getenv("CEPH_MSGR_TEST_OSD_REPLICAS") != "1" {
		t.Skip("MDS map recovery requires the disposable single-OSD fixture with no MDS daemon")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()
	options := integrationOptions(t)
	options.EnableMDSMaps = true
	// As in TestCephMDSMapsIntegration, the fixture's profile needs
	// replicated-PG admission; this test never opens an OSD connection.
	options.EnableOSD = true
	options.OSDProfile = replicatedPGFixtureOSDProfile(t)
	admin, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(admin)
	options.Monitors = options.Monitors[:1]
	options.ConnectTimeout = 2 * time.Second
	options.KeepaliveInterval, options.KeepaliveTimeout = 200*time.Millisecond, 2*time.Second
	var osdDials atomic.Uint32
	dial := options.DialContext
	options.DialContext = func(call context.Context, network, endpoint string) (net.Conn, error) {
		if _, role, _ := testcluster.SplitPeer(endpoint); strings.HasPrefix(role, "osd.") {
			osdDials.Add(1)
		}
		return dial(call, network, endpoint)
	}
	fault := installSeedPathFault(&options)
	c, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	fault.cleanupAfterClientClose(t, c)
	initial := c.Snapshot()

	fs, err := mds.WatchFSMapUser(ctx, c, mds.FSMapUserOptions{MaxBufferedBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(fs)
	empty, err := fs.Next(ctx)
	if err != nil || len(empty.Filesystems) != 0 {
		t.Fatal("native initial filesystem directory is not empty", err)
	}
	mdsMapsRawFS(t, empty)
	started, finished := false, false
	defer func() {
		if started && !finished {
			cleanup, stop := context.WithTimeout(context.Background(), 60*time.Second)
			defer stop()
			if _, err := mdsMapsControl(cleanup, dir, "finish"); err != nil {
				t.Error("native MDS map cleanup", err)
			}
		}
	}()
	started = true // Cleanup must inspect the ownership journal even if start times out.
	native, err := mdsMapsControl(ctx, dir, "start")
	if err != nil {
		t.Fatal("create disposable native filesystem", err)
	}
	if native.FSCID < 0 || native.FSCID == 1<<31-1 || native.FSMapEpoch <= empty.Epoch || native.FSName == "" || native.MDSMapEpoch == 0 {
		t.Fatal("invalid native filesystem creation receipt", native)
	}
	fsCursor := mdsRecoveryCursor{last: empty.Epoch}
	created := fsCursor.fsMap(t, ctx, fs, native.FSMapEpoch)
	mdsStream, err := mds.WatchMaps(ctx, c, native.FSCID, mds.MapOptions{MaxBufferedBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(mdsStream)
	var mdsCursor mdsRecoveryCursor
	first := mdsCursor.mdsMap(t, ctx, mdsStream, native.MDSMapEpoch)
	mdsMapsCompare(t, native, created, first)

	// A renewal may move the client to another MON session. The watches must
	// stay registered across it; the next publication proves the delivery.
	previous := c.Snapshot()
	renewal, stopRenewal := context.WithDeadline(ctx, previous.AuthTicket.Expires)
	renewed := waitClientState(t, c, renewal, func(s control.State) bool {
		return s.Monitor.Ready && s.AuthTicket.Expires.After(previous.AuthTicket.Expires)
	})
	stopRenewal()
	if !time.Now().Before(previous.AuthTicket.Expires) || renewed.GlobalID != initial.GlobalID {
		t.Fatal("MDS map watch renewal crossed expiry or changed identity")
	}
	const tebibyte = uint64(1) << 40
	beforeFS, beforeMDS := mdsRecoveryPublish(t, ctx, admin, dir, native.FSName, 2*tebibyte, &fsCursor, fs, &mdsCursor, mdsStream)

	if _, role, err := testcluster.SplitPeer(c.Snapshot().Monitor.Endpoint); err != nil || role != "mon.a" {
		t.Fatal("MDS map watches did not stay on the sole MON a seed before the fault", role, err)
	}
	if err := fault.interrupt(); err != nil {
		t.Fatal(err)
	}
	recovered := waitClientState(t, c, ctx, func(s control.State) bool {
		return s.Monitor.Ready && s.Monitor.Endpoint != renewed.Monitor.Endpoint
	})
	afterFS, afterMDS := mdsRecoveryPublish(t, ctx, admin, dir, native.FSName, 3*tebibyte, &fsCursor, fs, &mdsCursor, mdsStream)
	if afterFS.SourceGeneration <= beforeFS.SourceGeneration || afterMDS.SourceGeneration <= beforeMDS.SourceGeneration {
		t.Fatal("recovered maps did not come from a newer MON source", beforeFS.SourceGeneration, afterFS.SourceGeneration, beforeMDS.SourceGeneration, afterMDS.SourceGeneration)
	}

	finish, err := mdsMapsControl(ctx, dir, "finish")
	if err != nil {
		t.Fatal("remove disposable native filesystem", err)
	}
	if !finish.Finished || finish.Token != native.Token || finish.UnresolvedMutation != nil || finish.FSMapEpoch <= afterFS.Epoch {
		t.Fatal("native filesystem cleanup was not confirmed", finish)
	}
	finished = true
	removed := fsCursor.fsMap(t, ctx, fs, finish.FSMapEpoch)
	mdsMapsRawFS(t, removed)
	if len(removed.Filesystems) != 0 || removed.LegacyClientFSCID != finish.DefaultFSCID || removed.SourceGeneration < afterFS.SourceGeneration {
		t.Fatal("recovered watch did not deliver the native filesystem removal", removed)
	}
	if err := mdsStream.Close(); err != nil {
		t.Fatal(err)
	}
	for n := 0; ; n++ {
		if n > 64 {
			t.Fatal("closed MDS map queue did not terminate within its bound")
		}
		update, err := mdsStream.Next(ctx)
		if errors.Is(err, mds.ErrMapStreamClosed) {
			break
		}
		if err != nil || update.Epoch <= afterMDS.Epoch {
			t.Fatal("closed MDS map watch", update.Epoch, err)
		}
	}
	state := c.Snapshot()
	if state.GlobalID != initial.GlobalID || state.FSID != initial.FSID || !state.Monitor.Ready || state.Manager.Ready || osdDials.Load() != 0 {
		t.Fatalf("map recovery identity/service boundary: global_id=%d/%d fsid=%s/%s mon_ready=%t mgr_ready=%t osd_dials=%d", initial.GlobalID, state.GlobalID, initial.FSID, state.FSID, state.Monitor.Ready, state.Manager.Ready, osdDials.Load())
	}
	if err := fs.Close(); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	stats := fault.assertHeld(t)
	t.Logf("FSMapUser/MDSMap watches of FSCID %d survived a renewal and the sole-seed TCP loss, recovered through %s; epochs FSMap %d->%d->%d MDSMap %d->%d->%d, sources %d->%d; blocked seed dials=%d", native.FSCID, recovered.Monitor.Endpoint, created.Epoch, beforeFS.Epoch, afterFS.Epoch, first.Epoch, beforeMDS.Epoch, afterMDS.Epoch, beforeMDS.SourceGeneration, afterMDS.SourceGeneration, stats.Rejected)
}

// mdsRecoveryCursor requires the epochs one watch delivers to increase.
type mdsRecoveryCursor struct{ last uint32 }

func (c *mdsRecoveryCursor) next(t *testing.T, epoch uint32) {
	t.Helper()
	if epoch <= c.last {
		t.Fatal("watch delivered a duplicate or decreasing epoch", c.last, epoch)
	}
	c.last = epoch
}

func (c *mdsRecoveryCursor) fsMap(t *testing.T, ctx context.Context, s *mds.FSMapUserStream, epoch uint32) mds.FSMapUserUpdate {
	t.Helper()
	for {
		update, err := s.Next(ctx)
		if err != nil {
			t.Fatal("receive FSMapUser epoch", epoch, err)
		}
		c.next(t, update.Epoch)
		if update.Epoch >= epoch {
			return update
		}
	}
}

func (c *mdsRecoveryCursor) mdsMap(t *testing.T, ctx context.Context, s *mds.MapStream, epoch uint32) mds.MapUpdate {
	t.Helper()
	for {
		update, err := s.Next(ctx)
		if err != nil {
			t.Fatal("receive MDSMap epoch", epoch, err)
		}
		c.next(t, update.Epoch)
		if update.Epoch >= epoch {
			return update
		}
	}
}

// mdsRecoveryPublish sends one `fs set max_file_size` (never retried), reads
// the resulting native maps independently and returns the watches' maps at
// those epochs, compared with them.
func mdsRecoveryPublish(t *testing.T, ctx context.Context, admin *control.Client, dir, name string, size uint64, fsCursor *mdsRecoveryCursor, fs *mds.FSMapUserStream, mdsCursor *mdsRecoveryCursor, mdsStream *mds.MapStream) (mds.FSMapUserUpdate, mds.MapUpdate) {
	t.Helper()
	command, err := newCommand("fs set", map[string]any{"fs_name": name, "var": "max_file_size", "val": strconv.FormatUint(size, 10)})
	if err != nil {
		t.Fatal(err)
	}
	if result, err := admin.MonCommand(ctx, command); err != nil || result.Code != 0 {
		t.Fatal("once-only disposable max_file_size change", result.Code, err)
	}
	native, err := mdsMapsControl(ctx, dir, "observe")
	if err != nil {
		t.Fatal("independent native filesystem observation", err)
	}
	var f struct {
		Map struct {
			MaxFileSize uint64 `json:"max_file_size"`
		} `json:"mdsmap"`
	}
	if err := json.Unmarshal(native.Filesystem, &f); err != nil || f.Map.MaxFileSize != size {
		t.Fatal("native fs get does not hold the new max_file_size", f.Map.MaxFileSize, size, err)
	}
	fsUpdate := fsCursor.fsMap(t, ctx, fs, native.FSMapEpoch)
	mdsUpdate := mdsCursor.mdsMap(t, ctx, mdsStream, native.MDSMapEpoch)
	mdsMapsCompare(t, native, fsUpdate, mdsUpdate)
	if mdsUpdate.Map.MaxFileSize != size {
		t.Fatal("received MDSMap max_file_size differs from native fs get", mdsUpdate.Map.MaxFileSize, size)
	}
	return fsUpdate, mdsUpdate
}
