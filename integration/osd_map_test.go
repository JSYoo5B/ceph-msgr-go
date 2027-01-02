package integration_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

// TestCephOSDMapDeliveryIntegration advances the map and checks the observed
// epoch against the native OSD for the selected change.
//
// It starts with Reef: the maps are compared with those that ceph-dencoder
// encodes, and the image of Quincy 17.2.8 does not have it.
//
//spec:live OSD operations
//ceph:cluster osd=1 osd_store=bluestore run=^TestCeph(MonOSDMaps|OSDMapDelivery)Integration$ since=18
//scenario:covers CLIENT to OSD
func TestCephOSDMapDeliveryIntegration(t *testing.T) {
	testcluster.NeedsCeph(t, 18) // the image of Quincy 17.2.8 has no ceph-dencoder, which encodes the native maps
	c, ctx, oracle, data := osdFixture(t)
	directory := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	if _, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"osd set","key":"noout"}`)}); err != nil {
		t.Fatal("advance disposable map epoch", err)
	}
	t.Cleanup(func() {
		restore, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := c.MonCommand(restore, ceph.Command{JSON: []byte(`{"prefix":"osd unset","key":"noout"}`)}); err != nil {
			t.Error("restore disposable map option", err)
		}
	})
	if err := testcluster.ControlDaemon(ctx, directory, "verify", "osd-epoch", "advance "+strconv.Itoa(int(oracle.ID))); err != nil {
		t.Fatal("native OSD applied epoch", err)
	}
	encoded, err := os.ReadFile(filepath.Join(directory, "osd-map-epoch.json"))
	if err != nil {
		t.Fatal(err)
	}
	var current struct {
		Epoch uint32 `json:"epoch"`
		FSID  string `json:"fsid"`
	}
	if err := json.Unmarshal(encoded, &current); err != nil || current.Epoch <= oracle.Epoch {
		t.Fatal("native map epoch did not advance", err)
	}
	encoded, err = os.ReadFile(filepath.Join(directory, "osd-map-applied.json"))
	if err != nil {
		t.Fatal(err)
	}
	var applied struct {
		Who    *int32      `json:"whoami"`
		FSID   string      `json:"cluster_fsid"`
		Newest json.Number `json:"newest_map"` // a string since Squid, a number before
		Trim   uint32      `json:"cluster_osdmap_trim_lower_bound"`
	}
	if err := json.Unmarshal(encoded, &applied); err != nil {
		t.Fatal(err)
	}
	newest, err := strconv.ParseUint(applied.Newest.String(), 10, 32)
	if err != nil || applied.Who == nil || *applied.Who != oracle.ID || applied.FSID != current.FSID || current.FSID == "" || newest < uint64(current.Epoch) || applied.Trim < 2 || uint64(applied.Trim) > newest {
		t.Fatalf("native selected OSD applied-map receipt: target=%d who=%v fsid=%s newest=%s trim=%d error=%v", oracle.ID, applied.Who, applied.FSID, applied.Newest, applied.Trim, err)
	}
	target := osd.Target{ID: oracle.ID, Address: oracle.Address}
	var blobs []map[string]any
	received := make(map[string][sha256.Size]byte)
	for phase, epoch := range []uint32{oracle.Epoch, 1} {
		phaseName := []string{"incremental", "full"}[phase]
		// Fresh sessions are necessary: OSD projected_epoch suppresses maps it
		// already sent, regardless of a later request's older epoch.
		o, err := osd.Open(ctx, c, target)
		if err != nil {
			t.Fatal(err)
		}
		defer cleanuptest.Close(o)
		request := osdObjectRequest(oracle, osd.Operation{Code: osd.Read, Length: 127})
		request.MapEpoch = epoch
		call, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		mapContext, cancelMap := context.WithTimeout(ctx, 5*time.Second)
		defer cancelMap()
		completed := make(chan error, 1)
		go func() {
			reply, err := o.Request(call, request)
			if err == nil && !bytes.Equal(reply.Operations[0].Data, data[:127]) {
				err = fmt.Errorf("stale read bytes differ from native object")
			}
			completed <- err
		}()
		mapResult := make(chan osdMapWaitResult, 1)
		go func() { batch, err := o.NextMap(mapContext); mapResult <- osdMapWaitResult{batch, err} }()
		batch, readError, err := waitOSDMapAndRead(mapContext, completed, mapResult, phase == 1)
		cancelMap()
		if err != nil {
			cancel()
			t.Fatalf("native OSD map delivery: phase=%s target=%d request-epoch=%d newest=%d trim=%d read=%v error=%v", phaseName, oracle.ID, epoch, newest, applied.Trim, readError, err)
		}
		if batch.FSID.String() != current.FSID || batch.Version != 4 || batch.CompatVersion != 3 || batch.OldestMap < applied.Trim || batch.NewestMap < current.Epoch {
			cancel()
			t.Fatal("negotiated native map envelope metadata", batch.Version, batch.CompatVersion, batch.OldestMap, batch.NewestMap)
		}
		// OSDService::send_incremental_map limits the requested history to
		// osd_map_share_max_epochs (40) before checking the trim boundary.
		// Only a gap after that adjustment requires a full map at the boundary.
		// The window is the OSD's own newest 40 epochs, which may trail the MON's
		// current epoch by a map or two: require 40 contiguous ascending epochs
		// that start well after the requested one.
		sharedRecent := phase == 1 && len(batch.FullMaps) == 0 && len(batch.IncrementalMaps) == 40 && batch.IncrementalMaps[0].Epoch > epoch+1
		for i := 1; sharedRecent && i < len(batch.IncrementalMaps); i++ {
			sharedRecent = batch.IncrementalMaps[i].Epoch == batch.IncrementalMaps[i-1].Epoch+1
		}
		if sharedRecent {
			t.Logf("ancient request answered with the newest 40 incrementals (epochs %d..%d)", batch.IncrementalMaps[0].Epoch, batch.IncrementalMaps[39].Epoch)
		}
		if phase == 0 && len(batch.IncrementalMaps) == 0 || phase == 1 && len(batch.FullMaps) == 0 && !sharedRecent {
			cancel()
			var epochs []uint32
			for _, m := range batch.IncrementalMaps {
				epochs = append(epochs, m.Epoch)
			}
			t.Fatalf("native map history: phase=%d request epoch=%d trim=%d full=%d incremental=%d epochs=%v current=%d", phase, epoch, applied.Trim, len(batch.FullMaps), len(batch.IncrementalMaps), epochs, current.Epoch)
		}
		for _, set := range []struct {
			kind string
			maps []cephmaps.OSDBlob
		}{{"full", batch.FullMaps}, {"incremental", batch.IncrementalMaps}} {
			for _, blob := range set.maps {
				if blob.Epoch == 0 || len(blob.Data) == 0 {
					t.Fatal("invalid map blob epoch/bytes")
				}
				first, err := preserveOSDMapEvidence(directory, set.kind, blob, received)
				if err != nil {
					t.Fatal(err)
				}
				if first {
					blobs = append(blobs, map[string]any{"kind": set.kind, "epoch": blob.Epoch})
				}
			}
		}
		cancel()
		if phase == 0 && readError != nil {
			t.Fatal("stale read was not completed", readError)
		}
		// Ancient placement may be refused or dropped by the server. Map receipt
		// never makes that request successful or causes an automatic replay.
		request.MapEpoch = current.Epoch
		if reply, err := o.Request(ctx, request); err != nil || !bytes.Equal(reply.Operations[0].Data, data[:127]) {
			t.Fatal("explicit current-epoch read after map delivery", err)
		}
		if err := o.Close(); err != nil {
			t.Fatal(err)
		}
	}
	manifest, err := json.Marshal(map[string]any{"fsid": current.FSID, "blobs": blobs})
	if err != nil {
		t.Fatal(err)
	}
	// Non-secret fixture evidence must also be readable by the host runner
	// when this test binary runs as root inside its disposable container
	// (a public request-scoped input, testcluster.ControlInput).
	if err := testcluster.ControlDaemonInput(ctx, directory, "verify", "osd-maps", "received", testcluster.ControlInput{Name: "osd-map-manifest.json", Data: manifest}); err != nil {
		t.Fatal("independent native map decoder and negotiated-feature encoding", err)
	}
	t.Logf("received full/incremental native OSD maps (%d blobs), matched native decoder/encoder; explicit epoch reads preserved object bytes", len(blobs))
}

// Fresh sessions can receive the same latest-40 window for both stale epochs.
// Retain one native-oracle record per blob, but verify repeated bytes before
// deduplication: overwriting a same-epoch mismatch would erase wire evidence.
func preserveOSDMapEvidence(directory, kind string, blob cephmaps.OSDBlob, received map[string][sha256.Size]byte) (bool, error) {
	name := fmt.Sprintf("osd-map-%s-%d.bin", kind, blob.Epoch)
	digest := sha256.Sum256(blob.Data)
	if previous, ok := received[name]; ok {
		if previous != digest {
			return false, fmt.Errorf("repeated %s map epoch %d has different wire bytes", kind, blob.Epoch)
		}
		return false, nil
	}
	if err := os.WriteFile(filepath.Join(directory, name), blob.Data, 0644); err != nil {
		return false, err
	}
	received[name] = digest
	return true, nil
}

func TestOSDMapEvidenceKeepsDistinctMapsAndRejectsChangedDuplicates(t *testing.T) {
	directory := t.TempDir()
	received := make(map[string][sha256.Size]byte)
	for _, kind := range []string{"full", "incremental"} {
		for epoch := uint32(1); epoch <= 40; epoch++ {
			blob := cephmaps.OSDBlob{Epoch: epoch, Data: []byte{byte(epoch), 0, 255}}
			for attempt := 0; attempt < 2; attempt++ {
				first, err := preserveOSDMapEvidence(directory, kind, blob, received)
				if err != nil || first != (attempt == 0) {
					t.Fatal("repeated map evidence", kind, epoch, first, err)
				}
			}
			blob.Data = []byte("different bytes")
			if _, err := preserveOSDMapEvidence(directory, kind, blob, received); err == nil {
				t.Fatal("same-epoch different bytes were silently deduplicated")
			}
			retained, err := os.ReadFile(filepath.Join(directory, fmt.Sprintf("osd-map-%s-%d.bin", kind, epoch)))
			if err != nil || !bytes.Equal(retained, []byte{byte(epoch), 0, 255}) {
				t.Fatal("original map evidence was overwritten", kind, epoch, err)
			}
		}
	}
	if len(received) != 80 {
		t.Fatal("different kinds and epochs were collapsed", len(received))
	}
}

type osdMapWaitResult struct {
	batch osd.MapBatch
	err   error
}

func waitOSDMapAndRead(ctx context.Context, read <-chan error, maps <-chan osdMapWaitResult, ancient bool) (osd.MapBatch, error, error) {
	var batch osd.MapBatch
	var readError, mapError error
	for read != nil || maps != nil {
		select {
		case <-ctx.Done():
			// Results already completed at the boundary still carry independent
			// causes, even if cancellation wins the outer select first.
			select {
			case err := <-read:
				readError = err
			default:
			}
			select {
			case result := <-maps:
				batch, mapError = result.batch, result.err
			default:
			}
			return batch, readError, errors.Join(ctx.Err(), mapError, readError)
		case err := <-read:
			readError, read = err, nil
			if err != nil && !ancient {
				// Report this RPC immediately, but retain a map result that is
				// already available regardless of which ready channel won select.
				select {
				case result := <-maps:
					batch, mapError = result.batch, result.err
				default:
				}
				return batch, err, errors.Join(fmt.Errorf("stale read failed: %w", err), mapError)
			}
		case result := <-maps:
			batch, mapError, maps = result.batch, result.err, nil
			// Keep observing the bounded RPC when map delivery fails first.
			// Returning here would discard an already buffered RPC refusal.
		}
	}
	if mapError != nil {
		return batch, readError, errors.Join(mapError, readError)
	}
	return batch, readError, nil
}
