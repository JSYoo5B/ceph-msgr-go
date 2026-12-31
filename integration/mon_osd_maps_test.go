package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

func monMapEpoch(batch osd.MapBatch) uint32 {
	var epoch uint32
	for _, blobs := range [][]cephmaps.OSDBlob{batch.FullMaps, batch.IncrementalMaps} {
		for _, blob := range blobs {
			epoch = max(epoch, blob.Epoch)
		}
	}
	return epoch
}

func verifyNativeMonMaps(t *testing.T, ctx context.Context, controlDir string, batches ...osd.MapBatch) {
	t.Helper()
	var records []map[string]any
	var fsid string
	seen := make(map[string]bool)
	for _, batch := range batches {
		if fsid != "" && fsid != batch.FSID.String() {
			t.Fatal("map FSID changed")
		}
		fsid = batch.FSID.String()
		for _, set := range []struct {
			kind  string
			blobs []cephmaps.OSDBlob
		}{{"full", batch.FullMaps}, {"incremental", batch.IncrementalMaps}} {
			for _, blob := range set.blobs {
				name := fmt.Sprintf("osd-map-%s-%d.bin", set.kind, blob.Epoch)
				if seen[name] {
					continue
				}
				seen[name] = true
				if err := os.WriteFile(filepath.Join(controlDir, name), blob.Data, 0644); err != nil {
					t.Fatal(err)
				}
				records = append(records, map[string]any{"kind": set.kind, "epoch": blob.Epoch})
			}
		}
	}
	manifest, err := json.Marshal(map[string]any{"fsid": fsid, "source": "mon", "blobs": records})
	if err != nil {
		t.Fatal(err)
	}
	verify, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	if err := testcluster.ControlDaemonInput(verify, controlDir, "verify", "osd-maps", "received", testcluster.ControlInput{Name: "osd-map-manifest.json", Data: manifest}); err != nil {
		t.Fatal("native MON map decoder and negotiated-feature encoder", err)
	}
}

func changeMonMapOnce(t *testing.T, ctx context.Context, c *control.Client, set bool) uint32 {
	t.Helper()
	prefix := "osd unset"
	if set {
		prefix = "osd set"
	}
	command, _ := json.Marshal(map[string]string{"prefix": prefix, "key": "noout"})
	if _, err := c.MonCommand(ctx, ceph.Command{JSON: command}); err != nil {
		t.Fatal("once-only disposable map update", err)
	}
	result, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"osd dump","format":"json"}`)})
	var current struct {
		Epoch uint32 `json:"epoch"`
	}
	if err != nil || json.Unmarshal(result.Data, &current) != nil || current.Epoch == 0 {
		t.Fatal("read confirmed native map epoch", err)
	}
	return current.Epoch
}

func waitMonOSDEpoch(t *testing.T, ctx context.Context, s *osd.MapStream, epoch uint32) osd.MapBatch {
	t.Helper()
	for {
		batch, err := s.Next(ctx)
		if err != nil {
			t.Fatal("wait MON map epoch", epoch, err)
		}
		if monMapEpoch(batch) >= epoch {
			return batch
		}
	}
}

// TestCephMonOSDMapsIntegration compares fixed and continuous map delivery
// with native full maps at the sampled epochs.
//
//scenario:covers CLIENT to MON/MGR
func TestCephMonOSDMapsIntegration(t *testing.T) {
	testcluster.NeedsCeph(t, 18) // the image of Quincy 17.2.8 has no ceph-dencoder, which encodes the native maps
	controlDir := ordinaryLogFixture(t)
	c, ctx := fixtureClient(t, 60*time.Second)
	initial := c.Snapshot()
	latest, err := osd.RequestMaps(ctx, c, osd.MapRequest{})
	if err != nil || latest.FSID != initial.FSID || len(latest.FullMaps) != 1 || len(latest.IncrementalMaps) != 0 {
		t.Fatal("native latest full map", err, len(latest.FullMaps))
	}
	epoch := latest.FullMaps[0].Epoch
	full, err := osd.RequestMaps(ctx, c, osd.MapRequest{FullFirst: epoch, FullLast: epoch})
	if err != nil || len(full.FullMaps) != 1 || full.FullMaps[0].Epoch != epoch || !bytes.Equal(full.FullMaps[0].Data, latest.FullMaps[0].Data) {
		t.Fatal("native fixed-epoch full request", err)
	}
	stream, err := osd.WatchMaps(ctx, c, osd.MapOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(stream)
	baseline := waitMonOSDEpoch(t, ctx, stream, epoch)
	if len(baseline.FullMaps) != 1 {
		t.Fatal("continuous zero cursor did not provide full baseline")
	}
	newEpoch := changeMonMapOnce(t, ctx, c, true)
	defer func() {
		restore, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		changeMonMapOnce(t, restore, c, false)
	}()
	publication := waitMonOSDEpoch(t, ctx, stream, newEpoch)
	incremental, err := osd.RequestMaps(ctx, c, osd.MapRequest{IncrementalFirst: newEpoch, IncrementalLast: newEpoch})
	if err != nil || len(incremental.IncrementalMaps) != 1 || incremental.IncrementalMaps[0].Epoch != newEpoch || len(incremental.FullMaps) != 0 {
		t.Fatal("native fixed-epoch incremental request", err)
	}
	// This live watch and two concurrent private requests must not steal each
	// other's uncorrelated replies or change the main CephX identity.
	type received struct {
		batch osd.MapBatch
		err   error
	}
	results := make(chan received, 2)
	for _, request := range []osd.MapRequest{{FullFirst: newEpoch, FullLast: newEpoch}, {IncrementalFirst: newEpoch, IncrementalLast: newEpoch}} {
		go func(r osd.MapRequest) { b, e := osd.RequestMaps(ctx, c, r); results <- received{b, e} }(request)
	}
	var fullSeen, incSeen bool
	for range 2 {
		got := <-results
		if got.err != nil {
			t.Fatal(got.err)
		}
		fullSeen = fullSeen || len(got.batch.FullMaps) == 1
		incSeen = incSeen || len(got.batch.IncrementalMaps) == 1
	}
	if !fullSeen || !incSeen {
		t.Fatal("concurrent range replies crossed")
	}
	empty, err := osd.RequestMaps(ctx, c, osd.MapRequest{FullFirst: math.MaxUint32, FullLast: math.MaxUint32})
	if err != nil || len(empty.FullMaps)+len(empty.IncrementalMaps) != 0 || empty.NewestMap < newEpoch {
		t.Fatal("future epoch did not return empty native envelope", err)
	}
	if empty.OldestMap > 1 {
		// The opt-in OSD fixture has independently trimmed early history. A
		// direct range request reports absence, unlike subscription fallback.
		trimmed, err := osd.RequestMaps(ctx, c, osd.MapRequest{FullFirst: 1, FullLast: 1})
		if err != nil || len(trimmed.FullMaps)+len(trimmed.IncrementalMaps) != 0 || trimmed.OldestMap <= 1 {
			t.Fatal("trimmed exact range manufactured a full fallback", err)
		}
		t.Logf("trimmed epoch 1 returned an empty envelope with native retained boundary %d", trimmed.OldestMap)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := stream.Next(canceled); !errors.Is(err, context.Canceled) {
		t.Fatal("local Next cancellation", err)
	}
	state := c.Snapshot()
	if state.GlobalID != initial.GlobalID || state.Manager.Ready || !state.OSDTicket.Expires.IsZero() {
		t.Fatal("MON maps changed shared identity or opened data service", state)
	}
	verifyNativeMonMaps(t, ctx, controlDir, latest, full, incremental, publication)
	t.Logf("MON latest full, exact full/incremental ranges, future empty reply, concurrent private requests and live subscription verified at epoch %d without OSD ticket/connection", newEpoch)
}

// TestCephMonOSDMapsRecoveryIntegration checks map watch progress and session
// identity across renewal and recovery without assuming all epochs arrive.
//
//scenario:covers CLIENT to MON/MGR
func TestCephMonOSDMapsRecoveryIntegration(t *testing.T) {
	testcluster.NeedsCeph(t, 18) // the image of Quincy 17.2.8 has no ceph-dencoder, which encodes the native maps
	controlDir := ordinaryLogFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	options := integrationOptions(t)
	options.Monitors = options.Monitors[:1]
	options.ConnectTimeout = 2 * time.Second
	options.KeepaliveInterval, options.KeepaliveTimeout = 200*time.Millisecond, 2*time.Second
	fault := installSeedPathFault(&options)
	c, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	fault.cleanupAfterClientClose(t, c)
	admin, err := control.Dial(ctx, integrationOptions(t))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(admin)
	stream, err := osd.WatchMaps(ctx, c, osd.MapOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(stream)
	initial, err := stream.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	previous := c.Snapshot()
	var batches = []osd.MapBatch{initial}
	for cycle := 1; cycle <= 2; cycle++ {
		deadline := previous.AuthTicket.Expires
		renewal, stop := context.WithDeadline(ctx, deadline)
		updated := waitClientState(t, c, renewal, func(s control.State) bool {
			return s.Monitor.Ready && s.AuthTicket.Expires.After(previous.AuthTicket.Expires)
		})
		stop()
		if !time.Now().Before(deadline) || updated.GlobalID != previous.GlobalID {
			t.Fatal("map watch renewal crossed expiry or changed identity")
		}
		epoch := changeMonMapOnce(t, ctx, admin, cycle == 1)
		batches = append(batches, waitMonOSDEpoch(t, ctx, stream, epoch))
		previous = updated
	}
	if err := fault.interrupt(); err != nil {
		t.Fatal(err)
	}
	recovered := waitClientState(t, c, ctx, func(s control.State) bool { return s.Monitor.Ready && s.Monitor.Endpoint != previous.Monitor.Endpoint })
	epoch := changeMonMapOnce(t, ctx, admin, true)
	defer func() {
		restore, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		changeMonMapOnce(t, restore, admin, false)
	}()
	batches = append(batches, waitMonOSDEpoch(t, ctx, stream, epoch))
	if recovered.GlobalID != previous.GlobalID || recovered.FSID != initial.FSID || recovered.Manager.Ready || !recovered.OSDTicket.Expires.IsZero() {
		t.Fatal("map recovery changed identity or opened data connection")
	}
	verifyNativeMonMaps(t, ctx, controlDir, batches...)
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	if err := fixtureRecoveryRead(ctx, c, false); err != nil {
		t.Fatal("MON command after watch close", err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	fault.assertHeld(t)
	t.Logf("raw map FIFO survived two pre-expiry renewals and sole-seed TCP loss, recovered through %s; all blobs matched native map encoder", recovered.Monitor.Endpoint)
}
