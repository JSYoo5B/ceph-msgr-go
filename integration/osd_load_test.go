package integration_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"runtime/metrics"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

const (
	osdLoadObject  = 4 << 20
	osdLoadPerOSD  = 4
	osdLoadMaximum = 20
	osdLoadSmall   = 4 << 10
	osdLoadLarge   = 1 << 20
)

// loadPercentiles returns the latency percentiles that sorted supports. A
// percentile needs at least ten samples beyond it, so a short phase reports
// fewer of them instead of an estimate from one or two requests.
func loadPercentiles(sorted []time.Duration) map[string]int64 {
	result := map[string]int64{"max": 0}
	n := len(sorted)
	if n == 0 {
		return result
	}
	result["max"] = sorted[n-1].Nanoseconds()
	for _, p := range []struct {
		name     string
		perMille int
	}{{"p50", 500}, {"p90", 900}, {"p99", 990}, {"p999", 999}} {
		rank := (n*p.perMille + 999) / 1000
		if n-rank >= 10 {
			result[p.name] = sorted[rank-1].Nanoseconds()
		}
	}
	return result
}

func TestLoadPercentilesNeedTenSamplesBeyond(t *testing.T) {
	for _, tc := range []struct {
		samples int
		want    map[string]int64
	}{
		{0, map[string]int64{"max": 0}},
		{19, map[string]int64{"max": 19}},
		{20, map[string]int64{"max": 20, "p50": 10}},
		{100, map[string]int64{"max": 100, "p50": 50, "p90": 90}},
		{999, map[string]int64{"max": 999, "p50": 500, "p90": 900}},
		{1000, map[string]int64{"max": 1000, "p50": 500, "p90": 900, "p99": 990}},
		{10000, map[string]int64{"max": 10000, "p50": 5000, "p90": 9000, "p99": 9900, "p999": 9990}},
	} {
		sorted := make([]time.Duration, tc.samples)
		for i := range sorted {
			sorted[i] = time.Duration(i + 1)
		}
		if got := loadPercentiles(sorted); fmt.Sprint(got) != fmt.Sprint(tc.want) {
			t.Errorf("%d samples: got %v, want %v", tc.samples, got, tc.want)
		}
	}
}

// osdLoadCounters are cumulative costs of the client process.
type osdLoadCounters struct {
	bytes, objects, cycles uint64
	cpu, gc, assist        float64
}

func readOSDLoadCounters(t *testing.T) osdLoadCounters {
	t.Helper()
	samples := []metrics.Sample{
		{Name: "/gc/heap/allocs:bytes"}, {Name: "/gc/heap/allocs:objects"}, {Name: "/gc/cycles/total:gc-cycles"},
		{Name: "/cpu/classes/gc/total:cpu-seconds"}, {Name: "/cpu/classes/gc/mark/assist:cpu-seconds"},
	}
	metrics.Read(samples)
	cpu, err := processCPU()
	if err != nil {
		t.Fatal(err)
	}
	return osdLoadCounters{
		bytes: samples[0].Value.Uint64(), objects: samples[1].Value.Uint64(), cycles: samples[2].Value.Uint64(),
		cpu: cpu, gc: samples[3].Value.Float64(), assist: samples[4].Value.Float64(),
	}
}

func osdLoadMemory(t *testing.T) map[string]uint64 {
	t.Helper()
	samples := []metrics.Sample{{Name: "/gc/heap/live:bytes"}, {Name: "/memory/classes/heap/objects:bytes"}}
	metrics.Read(samples)
	rss, peak, err := processMemory()
	if err != nil {
		t.Fatal(err)
	}
	return map[string]uint64{"live_after_last_gc": samples[0].Value.Uint64(), "heap_objects": samples[1].Value.Uint64(), "rss": rss, "rss_peak": peak}
}

type osdLoadWorker struct {
	route  osdFixtureOracle
	conn   *osd.Connection
	random *rand.Rand
	// want is the expected content of the object from offset base on. The
	// worker is the only writer of that range.
	want []byte
	base int
	next int
	// calibration replaces the peer's bytes when there is no connection.
	calibration []byte
}

type osdLoadPhase struct {
	name   string
	size   int
	count  int
	write  bool
	random bool
}

func (p osdLoadPhase) offset(w *osdLoadWorker) int {
	slots := len(w.want) / p.size
	if p.random {
		return w.random.IntN(slots) * p.size
	}
	w.next++
	return (w.next - 1) % slots * p.size
}

// source returns the write payload of one request, a window of shared random
// bytes, so consecutive writes of a range differ without generating data.
func (p osdLoadPhase) source(w *osdLoadWorker, shared []byte) []byte {
	start := w.random.IntN(len(shared) - p.size)
	return shared[start : start+p.size]
}

// split gives every aligned range of size bytes a worker of its own, so one
// object takes several requests at once.
func (w *osdLoadWorker) split(size int) []*osdLoadWorker {
	var parts []*osdLoadWorker
	for base := 0; base < len(w.want); base += size {
		parts = append(parts, &osdLoadWorker{
			route: w.route, conn: w.conn, want: w.want[base : base+size], base: base,
			random: rand.New(rand.NewPCG(w.random.Uint64(), uint64(base))),
		})
	}
	return parts
}

// step sends one request and checks its result. Without a connection it does
// only the harness work of a request, which calibrates that share.
func (p osdLoadPhase) step(ctx context.Context, w *osdLoadWorker, shared []byte) (time.Duration, error) {
	offset := p.offset(w)
	want := w.want[offset : offset+p.size]
	op := osd.Operation{Code: osd.Read, Offset: uint64(w.base + offset), Length: uint64(p.size)}
	if p.write {
		op.Code, op.Data = osd.Write, p.source(w, shared)
	}
	got := w.calibration
	var elapsed time.Duration
	if w.conn != nil {
		request := replicatedPGRequest(w.route, op)
		if p.write {
			request.ModificationTime = osd.Time{Seconds: 1700200000}
		}
		started := time.Now()
		reply, err := w.conn.Request(ctx, request)
		elapsed = time.Since(started)
		if err != nil {
			return 0, err
		}
		if reply.Code != 0 || len(reply.Operations) != 1 || reply.Operations[0].Result != 0 {
			return 0, fmt.Errorf("unexpected reply: code %d with %d operations", reply.Code, len(reply.Operations))
		}
		got = reply.Operations[0].Data
	}
	if p.write {
		copy(want, op.Data)
		return elapsed, nil
	}
	if !bytes.Equal(got, want) {
		return 0, fmt.Errorf("read of %d+%d differs from the written bytes", w.base+offset, p.size)
	}
	return elapsed, nil
}

// harnessCPU estimates the CPU seconds one request of p costs outside the
// client: choosing the range and comparing or recording its bytes.
func (p osdLoadPhase) harnessCPU(t *testing.T, shared []byte) float64 {
	t.Helper()
	w := &osdLoadWorker{random: rand.New(rand.NewPCG(1, 1)), want: make([]byte, osdLoadObject), calibration: make([]byte, p.size)}
	n := 200000
	if p.size == osdLoadLarge {
		n = 1000
	}
	before, err := processCPU()
	if err != nil {
		t.Fatal(err)
	}
	for range n {
		if _, err := p.step(t.Context(), w, shared); err != nil {
			t.Fatal(err)
		}
	}
	after, err := processCPU()
	if err != nil {
		t.Fatal(err)
	}
	return (after - before) / float64(n)
}

func (p osdLoadPhase) run(t *testing.T, ctx context.Context, workers []*osdLoadWorker, shared []byte) map[string]any {
	t.Helper()
	latency := make([]time.Duration, p.count*len(workers))
	failures := make([]error, len(workers))
	start := make(chan struct{})
	var group sync.WaitGroup
	for i, w := range workers {
		group.Go(func() {
			<-start
			for n := range p.count {
				elapsed, err := p.step(ctx, w, shared)
				if err != nil {
					failures[i] = fmt.Errorf("worker %d request %d: %w", i, n, err)
					return
				}
				latency[i*p.count+n] = elapsed
			}
		})
	}
	before := readOSDLoadCounters(t)
	started := time.Now()
	close(start)
	group.Wait()
	seconds := time.Since(started).Seconds()
	after := readOSDLoadCounters(t)
	memory := osdLoadMemory(t)
	if err := errors.Join(failures...); err != nil {
		t.Fatal(p.name, err)
	}
	slices.Sort(latency)
	n := float64(len(latency))
	gib := n * float64(p.size) / (1 << 30)
	allocated := float64(after.bytes - before.bytes)
	cpu := after.cpu - before.cpu
	return map[string]any{
		"phase": p.name, "request_bytes": p.size, "write": p.write, "random": p.random,
		"outstanding": len(workers), "samples": len(latency), "seconds": seconds,
		"iops": n / seconds, "mib_per_s": gib * 1024 / seconds, "latency_ns": loadPercentiles(latency),
		"cpu_ns_per_op": cpu * 1e9 / n, "cpu_s_per_gib": cpu / gib,
		"allocated_bytes_per_op":  allocated / n,
		"allocated_bytes_per_gib": allocated / gib,
		"allocations_per_op":      float64(after.objects-before.objects) / n,
		"gc_cycles":               after.cycles - before.cycles, "gc_cpu_s": after.gc - before.gc, "gc_assist_cpu_s": after.assist - before.assist,
		"memory_end": memory,
	}
}

// TestCephOSDLoadIntegration measures the Go client against stock OSDs under
// a bounded closed-loop load and checks every byte. Four workers per primary
// on three OSDs keep one request outstanding each, twelve in all, through one
// client with one connection per OSD. Placement comes from the native map of
// an owned pool. The workload is sequential 1 MiB and random 4 KiB writes and
// reads, a burst of 48 concurrent 1 MiB writes, an idle interval, and the
// random reads again to compare with those before the burst.
//
// Each phase records request rate, throughput, latency percentiles with at
// least ten samples beyond them, and the CPU, allocation and GC costs of this
// process. The daemons run in other processes, so their costs are excluded.
// The harness keeps the expected object content and compares or records each
// request's bytes. harness_cpu_ns_per_op estimates that share of
// cpu_ns_per_op from a separate loop, which runs after the last measurement
// because it allocates and copies itself. Allocated bytes count allocation, not
// copying: neither copies into existing storage nor kernel socket copies
// appear in them.
//
// The test passes on correct results alone. No measurement has a threshold.
// The workers wait for each reply, so a stalled OSD lowers the request rate
// and hides the requests that would have arrived meanwhile. All OSDs and the
// client share one host, so results compare revisions on the same host and do
// not describe a deployed cluster. Not measured: more than one client,
// erasure-coded pools, recovery and rates limited by separate hosts.
//
// osd_load multiplies the operation counts, from 1 to 20.
//
//scenario:row osd.aes256k.ip4.container.osd-store-bluestore.osd-replicas-3.osd-profile-replicated-pg-reply-v8.osd-load-1.t-osdload key=aes256k service=aes256k family=4 stress= runtime=container osd=1 osd_store=bluestore osd_replicas=3 osd_profile=replicated-pg-reply-v8 osd_load=1
//scenario:row osd.aes256k.ip4.crc.container.osd-store-bluestore.osd-replicas-3.osd-profile-replicated-pg-reply-v8.osd-load-1.t-osdload key=aes256k service=aes256k mode=crc family=4 stress= runtime=container osd=1 osd_store=bluestore osd_replicas=3 osd_profile=replicated-pg-reply-v8 osd_load=1
//scenario:covers CLIENT to OSD
//fixture:shareable creates one owned pool whose checked cleanup, registered first, removes it
func TestCephOSDLoadIntegration(t *testing.T) {
	value := os.Getenv("CEPH_MSGR_TEST_OSD_LOAD")
	if value == "" {
		t.Skip("set CEPH_MSGR_TEST_OSD_LOAD on the disposable three-OSD fixture")
	}
	scale, err := strconv.Atoi(value)
	if err != nil || scale < 1 || scale > osdLoadMaximum {
		t.Fatalf("CEPH_MSGR_TEST_OSD_LOAD=%q is not 1 through %d", value, osdLoadMaximum)
	}
	if nativeProfile().OSDReplicas != "3" {
		t.Fatal("the load needs the three-OSD fixture")
	}
	base, _, _, _ := replicatedPGFixture(t)
	if err := base.Close(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(4+scale)*time.Minute)
	defer cancel()
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 90*time.Second)
		defer stop()
		if r := nativePool(t, cleanup, "cleanup", nil); !r.PoolsRemoved {
			t.Error("owned pools were not removed")
		}
	})
	pool := nativePool(t, ctx, "create", map[string]any{"slot": 1, "pg_num": 32, "size": 3, "min_size": 2, "hashpspool": isReplicatedPGFixtureProfile()})
	if pool.PoolID <= 0 {
		t.Fatal("owned load pool", pool)
	}
	routes := map[int32][]osdFixtureOracle{}
	placed := 0
	for i := 0; placed < 3*osdLoadPerOSD; i++ {
		if i == 60 {
			t.Fatal("60 objects do not give every OSD its share of primaries", routes)
		}
		route := poolPlace(t, ctx, 1, fmt.Sprintf("load-%02d", i), "")
		if len(routes[route.ID]) < osdLoadPerOSD {
			routes[route.ID] = append(routes[route.ID], route)
			placed++
		}
	}
	if len(routes) != 3 {
		t.Fatal("the load needs a primary on each of three OSDs", routes)
	}

	baseline := runtime.NumGoroutine()
	options := integrationOptions(t)
	options.EnableOSD, options.OSDProfile = true, replicatedPGFixtureOSDProfile(t)
	mode := integrationConnectionMode(t)
	options.ConnectionMode = mode
	c, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	source := rand.NewChaCha8([32]byte{9, 0, 1})
	shared := make([]byte, 2*osdLoadLarge)
	_, _ = source.Read(shared)
	var workers []*osdLoadWorker
	for id, objects := range routes {
		conn, err := osd.Open(ctx, c, osd.Target{ID: id, Address: objects[0].Address})
		if err != nil {
			t.Fatal("open", id, err)
		}
		for _, route := range objects {
			workers = append(workers, &osdLoadWorker{
				route: route, conn: conn, want: make([]byte, osdLoadObject),
				random: rand.New(rand.NewPCG(901, uint64(len(workers)))),
			})
		}
	}
	// Fill every object first. Later phases then overwrite and read existing
	// extents, and the first connection use is outside the measurements.
	fill := osdLoadPhase{name: "fill", size: osdLoadLarge, count: osdLoadObject / osdLoadLarge, write: true}
	fill.run(t, ctx, workers, shared)
	runtime.GC()
	result := map[string]any{
		"schema_version": 1, "peer": "stock Ceph OSD", "ceph_commit": testcluster.FixtureRelease(t).Commit,
		"connection_mode": map[messenger.ConnectionMode]string{messenger.SecureMode: "secure", messenger.CRCMode: "crc"}[mode],
		"osd_profile":     nativeProfile().OSDProfile, "osd_store": nativeProfile().OSDStore, "replicas": 3, "osds": len(routes),
		// The expected contents and write source are live in every reading.
		"harness_retained_bytes": len(workers)*osdLoadObject + len(shared),
		"workers_per_osd":        osdLoadPerOSD, "object_bytes": osdLoadObject, "scale": scale, "loop": "closed",
		"go": runtime.Version(), "goos": runtime.GOOS, "goarch": runtime.GOARCH, "cpus": runtime.NumCPU(), "gomaxprocs": runtime.GOMAXPROCS(0),
		"gogc": os.Getenv("GOGC"), "gomemlimit": os.Getenv("GOMEMLIMIT"), "memory_connected": osdLoadMemory(t),
	}
	var measured []osdLoadPhase
	var phases []map[string]any
	measure := func(p osdLoadPhase, workers []*osdLoadWorker) {
		measured = append(measured, p)
		phases = append(phases, p.run(t, ctx, workers, shared))
	}
	reads := osdLoadPhase{name: "random_read", size: osdLoadSmall, count: 5000 * scale, random: true}
	for _, p := range []osdLoadPhase{
		{name: "sequential_write", size: osdLoadLarge, count: 96 * scale, write: true},
		{name: "sequential_read", size: osdLoadLarge, count: 128 * scale},
		{name: "random_write", size: osdLoadSmall, count: 1000 * scale, write: true, random: true},
		reads,
	} {
		measure(p, workers)
	}
	var crowd []*osdLoadWorker
	for _, w := range workers {
		crowd = append(crowd, w.split(osdLoadLarge)...)
	}
	measure(osdLoadPhase{name: "burst_write", size: osdLoadLarge, count: 4, write: true}, crowd)
	select {
	case <-time.After(2 * time.Second):
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	result["memory_idle"] = osdLoadMemory(t)
	runtime.GC()
	result["memory_idle_after_gc"] = osdLoadMemory(t)
	reads.name = "random_read_after_burst"
	measure(reads, workers)

	names := make([]string, len(workers))
	want := make([]string, len(workers))
	for i, w := range workers {
		sum := sha256.Sum256(w.want)
		names[i], want[i] = w.route.Name, hex.EncodeToString(sum[:])
	}
	var native struct {
		SHA256 []string `json:"sha256"`
	}
	nativePoolResult(t, ctx, "loaddigest", map[string]any{"objects": names, "size": osdLoadObject}, &native)
	if !slices.Equal(native.SHA256, want) {
		t.Fatal("native objects differ from the bytes the load wrote", names, native.SHA256, want)
	}
	result["native_objects_verified"] = len(names)
	if err := c.Close(); err != nil {
		t.Fatal("close after the load", err)
	}
	for _, w := range workers {
		w.conn, w.want = nil, nil
	}
	deadline := time.Now().Add(10 * time.Second)
	for runtime.NumGoroutine() > baseline && pollAgain(deadline, 50*time.Millisecond) {
	}
	if after := runtime.NumGoroutine(); after > baseline {
		t.Fatalf("goroutines did not return: before=%d after=%d", baseline, after)
	}
	runtime.GC()
	result["memory_closed_after_gc"] = osdLoadMemory(t)
	// The calibration would change the memory and the recovery time above.
	for i, p := range measured {
		phases[i]["harness_cpu_ns_per_op"] = p.harnessCPU(t, shared) * 1e9
	}
	result["phases"] = phases
	data, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	// The fixture collects the file as another user than this container's.
	if err := os.WriteFile(filepath.Join(os.Getenv("CEPH_MSGR_CONTROL_DIR"), "osd-load-results.json"), append(data, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Logf("osd load results: %s", data)
}
