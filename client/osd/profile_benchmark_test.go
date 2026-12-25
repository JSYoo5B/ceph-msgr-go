//go:build linux || darwin

package osd

import (
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"runtime/metrics"
	"runtime/pprof"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

const loadWorkers = 2

type loadCounters struct {
	allocated, cycles      uint64
	cpu, gc, assist, total float64
}

func counters(b *testing.B) loadCounters {
	samples := []metrics.Sample{
		{Name: "/gc/heap/allocs:bytes"}, {Name: "/gc/cycles/total:gc-cycles"},
		{Name: "/cpu/classes/gc/total:cpu-seconds"}, {Name: "/cpu/classes/gc/mark/assist:cpu-seconds"},
		{Name: "/cpu/classes/total:cpu-seconds"},
	}
	metrics.Read(samples)
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		b.Fatal(err)
	}
	return loadCounters{samples[0].Value.Uint64(), samples[1].Value.Uint64(),
		float64(usage.Utime.Nano()+usage.Stime.Nano()) / 1e9, samples[2].Value.Float64(), samples[3].Value.Float64(), samples[4].Value.Float64()}
}

func footprint(b *testing.B) map[string]uint64 {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	out, err := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(os.Getpid())).Output()
	if err != nil {
		b.Fatal(err)
	}
	rss, err := strconv.ParseUint(strings.TrimSpace(string(out)), 10, 64)
	if err != nil {
		b.Fatal(err)
	}
	return map[string]uint64{"heap_inuse": m.HeapInuse, "heap_alloc": m.HeapAlloc,
		"runtime_bytes": m.Sys - m.HeapReleased, "rss": rss * 1024}
}

type loadPhase struct {
	name        string
	size, count int
	write       bool
}

func (p loadPhase) measure(b *testing.B, op func(int, int, int, bool) error) map[string]any {
	latency := make([]time.Duration, p.count*loadWorkers)
	var failures [loadWorkers]error
	var group sync.WaitGroup
	start := make(chan struct{})
	for worker := range loadWorkers {
		group.Go(func() {
			<-start
			for i := range p.count {
				then := time.Now()
				err := op(worker, i, p.size, p.write)
				latency[worker*p.count+i] = time.Since(then)
				if err != nil {
					failures[worker] = err
					return
				}
			}
		})
	}
	before := counters(b)
	then := time.Now()
	close(start)
	group.Wait()
	seconds := time.Since(then).Seconds()
	after := counters(b)
	if err := errors.Join(failures[:]...); err != nil {
		b.Fatal(p.name, err)
	}
	slices.Sort(latency)
	n := len(latency)
	allocated := after.allocated - before.allocated
	row := map[string]any{
		"size": p.size, "samples": n, "seconds": seconds, "ops_s": float64(n) / seconds,
		"MiB_s":  float64(n*p.size) / (1 << 20) / seconds,
		"p99_ns": latency[(99*n-1)/100], "cpu_s": after.cpu - before.cpu,
		"allocated_bytes_s": float64(allocated) / seconds, "bytes_op": float64(allocated) / float64(n),
		"gc_cycles": after.cycles - before.cycles, "runtime_total_cpu_s": after.total - before.total,
		"runtime_gc_cpu_s":     after.gc - before.gc,
		"runtime_assist_cpu_s": after.assist - before.assist, "end": footprint(b),
	}
	if n >= 10000 {
		row["p999_ns"] = latency[(999*n-1)/1000]
	}
	return row
}

func saveLoadProfile(b *testing.B, dir, name, kind string) {
	f, err := os.Create(filepath.Join(dir, name+".pprof"))
	if err != nil {
		b.Fatal(err)
	}
	if err := errors.Join(pprof.Lookup(kind).WriteTo(f, 0), f.Close()); err != nil {
		b.Fatal(err)
	}
}

// BenchmarkClientLoad runs one fixed trace per process. Use the phase
// records for timing. The Go benchmark iteration includes setup and idle.
func BenchmarkClientLoad(b *testing.B) {
	dir := os.Getenv("CEPH_MSGR_LOAD_DIR")
	if dir == "" {
		b.Skip("requires a private output directory")
	}
	if b.N != 1 {
		b.Fatal("use -benchtime=1x")
	}
	mode := os.Getenv("CEPH_MSGR_LOAD_TRANSPORT")
	op, disconnect := newLoadClient(b, mode, loadWorkers)
	runtime.GC()
	result := map[string]any{"mode": mode, "peer": "synthetic TCP subprocess", "workers": loadWorkers,
		"osd_connections": loadWorkers, "idle_ms": 500, "start": footprint(b)}
	for _, p := range []loadPhase{
		{"control", 0, 5000, false},
		{"random_read", 4096, 1000, false}, {"random_write", 4096, 1000, true},
		{"sequential_read", 1 << 20, 64, false}, {"sequential_write", 1 << 20, 64, true},
		{"burst_write", 1 << 20, 16, true},
	} {
		result[p.name] = p.measure(b, op)
	}
	time.Sleep(500 * time.Millisecond)
	result["idle"] = footprint(b)
	runtime.GC()
	result["idle_after_gc"] = footprint(b)
	saveLoadProfile(b, dir, "connected", "heap")
	saveLoadProfile(b, dir, "allocs", "allocs")
	runtime.KeepAlive(op)
	if err := disconnect(); err != nil {
		b.Fatal(err)
	}
	runtime.GC()
	result["disconnected_after_gc"] = footprint(b)
	saveLoadProfile(b, dir, "heap", "heap")
	result["cleanup"] = "client closed and peer reaped"
	data, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		b.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "trace.json"), data, 0600); err != nil {
		b.Fatal(err)
	}
}

// BenchmarkObjectRequest measures the client process of a complete request,
// including call admission, cancellation wiring, framing, socket I/O and
// completion. The peer runs in another process. Its latency is part of ns/op
// but its allocations are not. Compare revisions at one iteration count.
func BenchmarkObjectRequest(b *testing.B) {
	for _, mode := range []string{"crc", "secure"} {
		b.Run(mode, func(b *testing.B) {
			op, disconnect := newLoadClient(b, mode, 1)
			for _, tc := range []struct {
				name  string
				size  int
				write bool
			}{
				{"read/4096", 4096, false}, {"write/4096", 4096, true},
				{"compound/4096x2", loadCompound, false},
				{"read/1048576", 1 << 20, false}, {"write/1048576", 1 << 20, true},
			} {
				b.Run(tc.name, func(b *testing.B) {
					b.ReportAllocs()
					cpu := counters(b).cpu
					for i := 0; b.Loop(); i++ {
						if err := op(0, i, tc.size, tc.write); err != nil {
							b.Fatal(err)
						}
					}
					b.ReportMetric((counters(b).cpu-cpu)*1e9/float64(b.N), "cpu-ns/op")
				})
			}
			if err := disconnect(); err != nil {
				b.Fatal(err)
			}
		})
	}
}
