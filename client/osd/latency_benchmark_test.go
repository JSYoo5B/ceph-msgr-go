//go:build linux || darwin

package osd

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime/trace"
	"strconv"
	"sync"
	"testing"
	"time"
)

const (
	latencyRequests = 6000
	latencyInterval = time.Millisecond
	latencyBurst    = 32
	latencySize     = 4096
)

// latencyDue is the arrival schedule of one worker's requests, relative to
// the start. A burst schedule has the steady schedule's average rate and
// delivers it in groups that arrive at one instant.
func latencyDue(load string, index int) time.Duration {
	if load == "burst" {
		index -= index % latencyBurst
	}
	return time.Duration(index) * latencyInterval
}

// latencyNode has a pointer so that the collector must trace it.
type latencyNode struct {
	next *latencyNode
	_    [6]uint64
}

// allocateUnrelated allocates about 256 MB/s in small linked objects and
// retains the last 256 lists, about 64 MiB, until stop closes. The client
// under test never sees them.
func allocateUnrelated(stop <-chan struct{}) {
	var retained [256]*latencyNode
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for i := 0; ; i++ {
		select {
		case <-stop:
			return
		case <-tick.C:
		}
		var list *latencyNode
		for range (256 << 10) / 64 {
			list = &latencyNode{next: list}
		}
		retained[i%len(retained)] = list
	}
}

// BenchmarkClientLatency sends 4 KiB requests on a fixed arrival schedule to
// the synthetic peer, one connection and one outstanding request per worker.
// A request that is due while its worker still waits for an earlier reply
// queues, and its record keeps the time it was due. tools/client_latency.py
// runs one process per configuration and relates the records to the
// execution trace. The Go benchmark iteration has no meaning of its own.
func BenchmarkClientLatency(b *testing.B) {
	dir := os.Getenv("CEPH_MSGR_LATENCY_DIR")
	if dir == "" {
		b.Skip("run through tools/client_latency.py")
	}
	if b.N != 1 {
		b.Fatal("use -benchtime=1x")
	}
	load := os.Getenv("CEPH_MSGR_LATENCY_LOAD")
	if load != "steady" && load != "burst" && load != "allocating" {
		b.Fatal("unknown load", load)
	}
	op, disconnect := newLoadClient(b, os.Getenv("CEPH_MSGR_LOAD_TRANSPORT"), loadWorkers)
	// Connection setup and first use stay outside the records.
	for worker := range loadWorkers {
		for i := range 100 {
			if err := op(worker, i, latencySize, i%4 == 0); err != nil {
				b.Fatal(err)
			}
		}
	}
	stop := make(chan struct{})
	var unrelated sync.WaitGroup
	if load == "allocating" {
		unrelated.Go(func() { allocateUnrelated(stop) })
		// Let the retained lists reach their steady size.
		time.Sleep(500 * time.Millisecond)
	}
	var output *os.File
	if os.Getenv("CEPH_MSGR_LATENCY_TRACE") == "1" {
		var err error
		if output, err = os.Create(filepath.Join(dir, "runtime.trace")); err != nil {
			b.Fatal(err)
		}
		if err := trace.Start(output); err != nil {
			b.Fatal(err)
		}
	}
	// Due, submitted and completed nanoseconds since the common start.
	var records [loadWorkers][][3]int64
	var failures [loadWorkers]error
	var group sync.WaitGroup
	before := counters(b)
	start := time.Now().Add(10 * time.Millisecond)
	for worker := range loadWorkers {
		records[worker] = make([][3]int64, 0, latencyRequests)
		group.Go(func() {
			ctx := context.Background()
			for i := range latencyRequests {
				due := latencyDue(load, i)
				time.Sleep(time.Until(start.Add(due)))
				name := ""
				if trace.IsEnabled() {
					name = strconv.Itoa(worker) + " " + strconv.Itoa(i)
				}
				submitted := time.Since(start)
				trace.Log(ctx, "submit", name)
				err := op(worker, i, latencySize, i%4 == 0)
				trace.Log(ctx, "done", name)
				if err != nil {
					failures[worker] = err
					return
				}
				records[worker] = append(records[worker], [3]int64{due.Nanoseconds(), submitted.Nanoseconds(), time.Since(start).Nanoseconds()})
			}
		})
	}
	group.Wait()
	after := counters(b)
	if output != nil {
		trace.Stop()
		if err := output.Close(); err != nil {
			b.Fatal(err)
		}
	}
	close(stop)
	unrelated.Wait()
	if err := errors.Join(append(failures[:], disconnect())...); err != nil {
		b.Fatal(err)
	}
	data, err := json.Marshal(map[string]any{
		"load": load, "peer": "synthetic TCP subprocess", "request_bytes": latencySize,
		"cpu_s": after.cpu - before.cpu, "allocated_bytes": after.allocated - before.allocated,
		"gc_cycles": after.cycles - before.cycles, "runtime_gc_cpu_s": after.gc - before.gc,
		"runtime_assist_cpu_s": after.assist - before.assist, "requests": records,
	})
	if err != nil {
		b.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "requests.json"), data, 0600); err != nil {
		b.Fatal(err)
	}
}
