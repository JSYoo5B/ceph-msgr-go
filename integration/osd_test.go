package integration_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

type osdFixtureOracle struct {
	Up          []int32 `json:"up"`
	Acting      []int32 `json:"acting"`
	Replicas    int     `json:"replicas"`
	MinSize     int     `json:"min_size"`
	Pool        int64   `json:"pool_id"`
	Name        string  `json:"object"`
	Namespace   string  `json:"namespace"`
	ID          int32   `json:"osd_id"`
	PrimaryID   int32   `json:"primary_id"`
	Shard       int8    `json:"pg_shard"`
	PoolType    int     `json:"pool_type"`
	PGTemp      bool    `json:"pg_temp"`
	Nonprimary  int     `json:"nonprimary_shard_count"`
	Epoch       uint32  `json:"epoch"`
	Hash        uint32  `json:"hash"`
	PG          uint32  `json:"pg_seed"`
	RawPGID     string  `json:"raw_pgid"`
	PGID        string  `json:"pgid"`
	Address     string  `json:"address"`
	Size        uint64  `json:"size"`
	Seconds     uint32  `json:"mtime_seconds"`
	Nanoseconds uint32  `json:"mtime_nanoseconds"`
}

func osdFixture(t *testing.T) (*control.Client, context.Context, osdFixtureOracle, []byte) {
	t.Helper()
	if nativeProfile().OSD != "1" || os.Getenv("CEPH_MSGR_CONTROL_DIR") == "" {
		t.Skip("requires the opt-in disposable OSD fixture")
	}
	if isReplicatedPGFixtureProfile() {
		t.Skip("legacy-v6 OSD acceptance requires its own request and reply contract")
	}
	directory := os.Getenv("CEPH_MSGR_CONTROL_DIR")
	metadata, err := os.ReadFile(filepath.Join(directory, "osd-oracle.json"))
	if err != nil {
		t.Fatal(err)
	}
	var oracle osdFixtureOracle
	if err := json.Unmarshal(metadata, &oracle); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(directory, "osd-native-read.bin"))
	if err != nil || uint64(len(data)) != oracle.Size {
		t.Fatal("native read oracle", err)
	}
	options := integrationOptions(t)
	options.EnableOSD = true
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	t.Cleanup(cancel)
	if oracle.Replicas == 3 {
		waitOSDFixtureClean(t, ctx, oracle)
	}
	// Earlier tests can mark the cluster full even with one OSD. Tentacle
	// discards writes from before that transition after FULL has cleared, so
	// prepare current caller-owned routing before submitting any operation.
	// This is a native placement read, never a retry of a subject request.
	fresh := nativeMutation(t, ctx, map[string]any{
		"compare": false, "placement": true, "object": oracle.Name, "namespace": oracle.Namespace,
	}).Placement
	oracle = adoptMutationPlacement(t, oracle, fresh)
	publishReplicaOSDRouting(t, directory, oracle)
	c, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if c.Snapshot().OSDTicket.Expires.IsZero() {
		t.Fatal("OSD service ticket missing")
	}
	return c, ctx, oracle, data
}

func osdObjectRequest(oracle osdFixtureOracle, operations ...osd.Operation) osd.Request {
	return osd.Request{MapEpoch: oracle.Epoch, Object: osd.Object{Pool: oracle.Pool, Name: oracle.Name, Namespace: oracle.Namespace, Hash: oracle.Hash}, Operations: operations}
}

func checkOSDMetadata(t *testing.T, reply osd.Reply, oracle osdFixtureOracle) {
	t.Helper()
	// Tentacle's v6 reply retains raw pg_t: its seed is the object's original
	// placement hash. The actual mapped PG in the native map oracle is separate.
	if reply.Code != 0 || reply.Transaction == 0 || reply.GlobalID == 0 || reply.Object != oracle.Name || reply.PG.Pool != uint64(oracle.Pool) || reply.PG.Seed != oracle.Hash || reply.RetryAttempt != 0 || reply.MapEpoch < oracle.Epoch {
		t.Fatalf("OSD metadata: code=%d tid=%d gid=%d pool=%d seed=%x epoch=%d attempt=%d", reply.Code, reply.Transaction, reply.GlobalID, reply.PG.Pool, reply.PG.Seed, reply.MapEpoch, reply.RetryAttempt)
	}
}

// TestCephOSDIOIntegration compares a stat and a read of the fixture object
// with the native client. Its suite rows run the broad OSD selection; each
// sets osd_native_clients=1, so the native workflow stages the native OSD
// clients (tools/osd_native_clients.py) for the tests of
// native_test_results.STAGED_CLIENT_TESTS that the row selects, and the
// result gate requires each of them to pass.
//
//scenario:suite osd.aes.ip4 key=aes service=aes family=4 stress= osd=1 osd_native_clients=1
//scenario:suite osd.aes.ip4.crc key=aes service=aes mode=crc family=4 stress= osd=1 osd_native_clients=1
//scenario:suite osd.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-3.suite-part-1-of-3 key=aes service=aes mode=crc family=4 stress= runtime=host osd=1 osd_store=bluestore osd_replicas=3 suite_part=1/3 osd_native_clients=1
//scenario:suite osd.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-3.suite-part-2-of-3 key=aes service=aes mode=crc family=4 stress= runtime=host osd=1 osd_store=bluestore osd_replicas=3 suite_part=2/3 osd_native_clients=1
//scenario:suite osd.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-3.suite-part-3-of-3 key=aes service=aes mode=crc family=4 stress= runtime=host osd=1 osd_store=bluestore osd_replicas=3 suite_part=3/3 osd_native_clients=1
//scenario:suite osd.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-3.race-1.suite-part-1-of-3 key=aes service=aes mode=crc family=4 stress= runtime=host osd=1 osd_store=bluestore osd_replicas=3 race=1 suite_part=1/3 osd_native_clients=1
//scenario:suite osd.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-3.race-1.suite-part-2-of-3 key=aes service=aes mode=crc family=4 stress= runtime=host osd=1 osd_store=bluestore osd_replicas=3 race=1 suite_part=2/3 osd_native_clients=1
//scenario:suite osd.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-3.race-1.suite-part-3-of-3 key=aes service=aes mode=crc family=4 stress= runtime=host osd=1 osd_store=bluestore osd_replicas=3 race=1 suite_part=3/3 osd_native_clients=1
//scenario:suite osd.aes256k.ip4.crc.host key=aes256k service=aes256k mode=crc family=4 stress= runtime=host osd=1 osd_native_clients=1
//scenario:suite osd.aes256k.ip4.host key=aes256k service=aes256k family=4 stress= runtime=host osd=1 osd_native_clients=1
//scenario:suite osd.aes256k.ip4.osd-store-bluestore key=aes256k service=aes256k family=4 stress= osd=1 osd_store=bluestore osd_native_clients=1
//scenario:suite osd.aes256k.ip4.osd-store-bluestore.osd-replicas-3.suite-part-1-of-3 key=aes256k service=aes256k family=4 stress= osd=1 osd_store=bluestore osd_replicas=3 suite_part=1/3 osd_native_clients=1
//scenario:suite osd.aes256k.ip4.osd-store-bluestore.osd-replicas-3.suite-part-2-of-3 key=aes256k service=aes256k family=4 stress= osd=1 osd_store=bluestore osd_replicas=3 suite_part=2/3 osd_native_clients=1
//scenario:suite osd.aes256k.ip4.osd-store-bluestore.osd-replicas-3.suite-part-3-of-3 key=aes256k service=aes256k family=4 stress= osd=1 osd_store=bluestore osd_replicas=3 suite_part=3/3 osd_native_clients=1
//scenario:suite osd.aes256k.ip6.osd-store-bluestore.osd-replicas-3.suite-part-1-of-3 key=aes256k service=aes256k family=6 stress= osd=1 osd_store=bluestore osd_replicas=3 suite_part=1/3 osd_native_clients=1
//scenario:suite osd.aes256k.ip6.osd-store-bluestore.osd-replicas-3.suite-part-2-of-3 key=aes256k service=aes256k family=6 stress= osd=1 osd_store=bluestore osd_replicas=3 suite_part=2/3 osd_native_clients=1
//scenario:suite osd.aes256k.ip6.osd-store-bluestore.osd-replicas-3.suite-part-3-of-3 key=aes256k service=aes256k family=6 stress= osd=1 osd_store=bluestore osd_replicas=3 suite_part=3/3 osd_native_clients=1
//scenario:row osd.aes.ip4.ceph-squid.t-osdio key=aes service=aes family=4 ceph=squid mode=crc runtime=host osd=1 osd_store=bluestore osd_replicas=1 osd_profile=legacy-v6
//scenario:row osd.aes.ip4.ceph-reef.t-osdio key=aes service=aes family=4 ceph=reef mode=crc runtime=host osd=1 osd_store=bluestore osd_replicas=1 osd_profile=legacy-v6
//scenario:row osd.aes.ip4.ceph-umbrella.t-osdio key=aes service=aes family=4 ceph=umbrella mode=crc runtime=host osd=1 osd_store=bluestore osd_replicas=1 osd_profile=legacy-v6
//scenario:covers CLIENT to OSD
//fixture:shareable reads the fixture object and opens and closes client and OSD sessions only
func TestCephOSDIOIntegration(t *testing.T) {
	c, ctx, oracle, data := osdFixture(t)
	o, err := osd.Open(ctx, c, osd.Target{ID: oracle.ID, Address: oracle.Address})
	if err != nil {
		t.Fatal("OSD service connection", err)
	}
	request := osdObjectRequest(oracle, osd.Operation{Code: osd.Stat}, osd.Operation{Code: osd.Read, Length: oracle.Size})
	reply, err := o.Request(ctx, request)
	if err != nil {
		t.Fatal("native stat/read", err)
	}
	checkOSDMetadata(t, reply, oracle)
	if len(reply.Operations) != 2 || len(reply.Operations[0].Data) != 16 || reply.Operations[0].Result != 0 || reply.Operations[1].Result != 0 || !bytes.Equal(reply.Operations[1].Data, data) {
		t.Fatal("per-operation stat/read differs from native client", reply.Operations)
	}
	stat := reply.Operations[0].Data
	if binary.LittleEndian.Uint64(stat[:8]) != oracle.Size || binary.LittleEndian.Uint32(stat[8:12]) != oracle.Seconds || binary.LittleEndian.Uint32(stat[12:]) != oracle.Nanoseconds {
		t.Fatal("size or nanosecond mtime differs from native stat2", stat)
	}
	partial := osdObjectRequest(oracle, osd.Operation{Code: osd.Read, Offset: 4093, Length: 731})
	reply, err = o.Request(ctx, partial)
	if err != nil || !bytes.Equal(reply.Operations[0].Data, data[4093:4824]) {
		t.Fatal("offset read differs from native bytes", err)
	}
	reply, err = o.Request(ctx, osdObjectRequest(oracle, osd.Operation{Code: osd.Read, Offset: oracle.Size + 7, Length: 32}))
	if err != nil || len(reply.Operations[0].Data) != 0 {
		t.Fatal("EOF read", err)
	}
	missing := osdObjectRequest(oracle, osd.Operation{Code: osd.Stat})
	missing.Object.Name += "-absent"
	reply, err = o.Request(ctx, missing)
	var serverError *osd.Error
	// This native missing-object refusal occurs before evaluating the vector:
	// the aggregate is ENOENT while its unexecuted stat retains rval zero.
	if !errors.As(err, &serverError) || serverError.Code != -2 || reply.Code != -2 || len(reply.Operations) != 1 || reply.Operations[0].Result != 0 || len(reply.Operations[0].Data) != 0 {
		t.Fatalf("missing-object error: aggregate=%d operations=%v error=%v", reply.Code, reply.Operations, err)
	}
	var wg sync.WaitGroup
	results := make(chan error, 8)
	ids := make(chan uint64, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			reply, err := o.Request(ctx, osdObjectRequest(oracle, osd.Operation{Code: osd.Read, Offset: uint64(i), Length: 97}))
			if err == nil && !bytes.Equal(reply.Operations[0].Data, data[i:i+97]) {
				err = errors.New("concurrent raw read changed bytes")
			}
			ids <- reply.Transaction
			results <- err
		}(i)
	}
	wg.Wait()
	close(results)
	close(ids)
	for err := range results {
		if err != nil {
			t.Fatal("concurrent OSD request", err)
		}
	}
	seen := make(map[uint64]bool)
	for id := range ids {
		if id == 0 || seen[id] {
			t.Fatal("duplicate OSD request identity", id)
		}
		seen[id] = true
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := o.Request(canceled, request); !errors.Is(err, context.Canceled) {
		t.Fatal("pre-transmission cancel", err)
	}
	t.Logf("native stat2 and %d binary bytes matched; partial/EOF/ENOENT and eight concurrent requests passed", len(data))
}

// TestCephOSDRenewalIntegration checks an object read after ticket renewal and
// the shutdown outcome on that OSD session.
//
//scenario:covers Messenger/CephX
//fixture:shareable reads the fixture object and renews and closes client sessions only
func TestCephOSDRenewalIntegration(t *testing.T) {
	c, ctx, oracle, data := osdFixture(t)
	target := osd.Target{ID: oracle.ID, Address: oracle.Address}
	o, err := osd.Open(ctx, c, target)
	if err != nil {
		t.Fatal(err)
	}
	request := osdObjectRequest(oracle, osd.Operation{Code: osd.Read, Length: 127})
	first, err := o.Request(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	before := c.Snapshot().OSDTicket
	waitClientState(t, c, ctx, func(s control.State) bool { return s.OSDTicket.Expires.After(before.Expires) && s.Monitor.Ready })
	if err := o.Close(); err != nil {
		t.Fatal(err)
	}
	o, err = osd.Open(ctx, c, target)
	if err != nil {
		t.Fatal("renewed OSD authorizer", err)
	}
	second, err := o.Request(ctx, request)
	if err != nil || second.Transaction <= first.Transaction || !bytes.Equal(second.Operations[0].Data, data[:127]) {
		t.Fatal("read using renewed ticket", err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := o.Request(ctx, request); !errors.Is(err, messenger.ErrClosed) {
		t.Fatal("OSD operation after parent shutdown", err)
	}
	t.Log("OSD service ticket renewed; new session kept request identity and native read bytes; parent shutdown rejected later I/O")
}

// TestCephOSDUnsupportedFeaturesIntegration requires refusal of the injected
// CRUSH requirement on the isolated legacy profile.
//
//scenario:covers Messenger/CephX
//fixture:isolated sets crush tunables optimal and back to legacy without waiting for clean PGs or proving the baseline
func TestCephOSDUnsupportedFeaturesIntegration(t *testing.T) {
	c, ctx, oracle, _ := osdFixture(t)
	// Disposable configuration changes belong to the test consumer. The product
	// neither chooses a CRUSH profile nor advertises unimplemented algorithms.
	command := ceph.Command{JSON: []byte(`{"prefix":"osd crush tunables","profile":"optimal"}`)}
	if _, err := c.MonCommand(ctx, command); err != nil {
		t.Fatal("prepare unsupported CRUSH gate", err)
	}
	defer func() {
		restore, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := c.MonCommand(restore, ceph.Command{JSON: []byte(`{"prefix":"osd crush tunables","profile":"legacy"}`)}); err != nil {
			t.Error("restore isolated legacy fixture", err)
		}
	}()
	target := osd.Target{ID: oracle.ID, Address: oracle.Address}
	for {
		o, err := osd.Open(ctx, c, target)
		if errors.Is(err, ceph.ErrFeatures) {
			t.Log("native OSD rejected unsupported CRUSH requirements before object request")
			return
		}
		if err != nil {
			t.Fatal("unexpected OSD gate error", err)
		}
		_ = o.Close() // The daemon can receive the changed map after this setup.
		select {
		case <-time.After(100 * time.Millisecond):
		case <-ctx.Done():
			t.Fatal("OSD did not enforce required CRUSH feature", ctx.Err())
		}
	}
}

func waitOSDFixtureClean(t *testing.T, ctx context.Context, oracle osdFixtureOracle) {
	t.Helper()
	if oracle.Replicas != 3 {
		return
	}
	if err := testcluster.ControlDaemon(ctx, os.Getenv("CEPH_MSGR_CONTROL_DIR"), "verify", "osd-ready", "clean"); err != nil {
		t.Fatal("restore three-OSD clean fixture before selecting routing", err)
	}
}
