package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/cephmsgr"
)

// The soak monitor watches a workload's measured interval from a goroutine
// of its own. It keeps two records that the workload receipts lacked:
//
//   - Ticket renewal. Every second it reads each worker client's Snapshot and
//     follows the expiry of its AUTH and OSD tickets. A renewal is an
//     observed change to a later expiry while the worker runs; a sample whose
//     ticket is already expired, or empty after the first ticket, means the
//     client fell behind its own renewal. The soak fixture issues 12 s AUTH
//     and service tickets (fixtureTicketTTLs), so a client renews both about
//     every 9 s, and every OSD session a worker opens after a renewal
//     authenticates with the renewed ticket.
//   - Resources. Every soakSampleInterval, and once at each end of the
//     interval, it asks the native MGR for `osd df` (BlueStore allocation per
//     OSD, data, omap and metadata), and reads the host's available memory and
//     the free space of the filesystem that holds the control directory, and
//     this process's goroutines and heap. An OSD at soakOSDUtilizationLimit
//     or more, or a host below soakHostMemoryFloor or soakHostDiskFloor, ends
//     the workload with a capacity verdict before the OSD reaches its nearfull
//     ratio: a full OSD discards ordered writes without a reply, which would
//     otherwise surface as unknown outcomes rather than as a capacity limit.
//
// Its receipt (osd-soak-v1-<label>-monitor.json) is written when the
// workload ends, before the owned-object cleanup, so a failed interval keeps
// its samples even when the cleanup fails or the test binary is stopped
// later. Each resource sample is also logged.
const (
	soakSampleInterval      = 30 * time.Second
	soakTicketInterval      = time.Second
	soakOSDUtilizationLimit = 70.0
	soakHostMemoryFloor     = 512 << 20
	soakHostDiskFloor       = 2 << 30
)

// soakTicket follows one ticket of one worker client.
type soakTicket struct {
	Samples     int   `json:"samples"`
	Empty       int   `json:"empty_samples"`
	Expired     int   `json:"expired_samples"`
	Renewals    int   `json:"renewals"`
	Regressions int   `json:"regressions"`
	MinMarginNS int64 `json:"min_margin_ns"`
	MaxGapNS    int64 `json:"max_renewal_gap_ns"`
	FirstNS     int64 `json:"first_expiry_after_workload_start_ns"`
	LastNS      int64 `json:"last_expiry_after_workload_start_ns"`
	expires     time.Time
	changed     time.Time
}

func (k *soakTicket) observe(state cephmsgr.TicketState, now, start time.Time) {
	k.Samples++
	if state.Expires.IsZero() {
		if !k.expires.IsZero() {
			k.Empty++
		}
		return
	}
	if !state.Expires.After(now) {
		k.Expired++
	}
	margin := state.Expires.Sub(now).Nanoseconds()
	switch {
	case k.expires.IsZero():
		k.FirstNS, k.MinMarginNS, k.changed = state.Expires.Sub(start).Nanoseconds(), margin, now
	case state.Expires.After(k.expires):
		k.Renewals++
		k.MaxGapNS = max(k.MaxGapNS, now.Sub(k.changed).Nanoseconds())
		k.changed = now
	case state.Expires.Before(k.expires):
		k.Regressions++
	}
	k.MinMarginNS = min(k.MinMarginNS, margin)
	k.expires = state.Expires
	k.LastNS = state.Expires.Sub(start).Nanoseconds()
}

// soakRenewal is one worker's AUTH and OSD ticket record.
type soakRenewal struct {
	Worker int        `json:"worker"`
	Auth   soakTicket `json:"auth"`
	OSD    soakTicket `json:"osd"`
	client *cephmsgr.Client
}

// soakOSDUsage is one OSD's row of the native `osd df`, in KiB as reported.
type soakOSDUsage struct {
	ID          int     `json:"id"`
	KB          uint64  `json:"kb"`
	KBUsed      uint64  `json:"kb_used"`
	KBUsedData  uint64  `json:"kb_used_data"`
	KBUsedOmap  uint64  `json:"kb_used_omap"`
	KBUsedMeta  uint64  `json:"kb_used_meta"`
	KBAvail     uint64  `json:"kb_avail"`
	Utilization float64 `json:"utilization"`
}

// soakSample is one resource sample. A failed native or host read keeps its
// error and leaves its values zero.
type soakSample struct {
	AfterStartNS     int64          `json:"after_workload_start_ns"`
	OSDs             []soakOSDUsage `json:"osds"`
	NativeError      string         `json:"native_error"`
	HostDiskFree     uint64         `json:"host_disk_free_bytes"`
	HostDiskTotal    uint64         `json:"host_disk_total_bytes"`
	HostMemAvailable uint64         `json:"host_memory_available_bytes"`
	HostError        string         `json:"host_error"`
	Goroutines       int            `json:"goroutines"`
	HeapBytes        uint64         `json:"heap_bytes"`
}

type soakMonitor struct {
	t        *testing.T
	receipts *soakReceipts
	stopWork func()
	sampler  *cephmsgr.Client
	done     chan struct{}
	wg       sync.WaitGroup
	once     sync.Once

	mu       sync.Mutex
	start    time.Time
	renewals []*soakRenewal
	samples  []soakSample
	capacity string
	problems []string
}

// newSoakMonitor dials the sampler's own client before the workload starts.
func newSoakMonitor(t *testing.T, ctx context.Context, receipts *soakReceipts, workers int) *soakMonitor {
	t.Helper()
	sampler, err := cephmsgr.Dial(ctx, integrationOptions(t))
	if err != nil {
		t.Fatal("soak monitor dial", err)
	}
	m := &soakMonitor{t: t, receipts: receipts, sampler: sampler, done: make(chan struct{})}
	for w := 0; w < workers; w++ {
		m.renewals = append(m.renewals, &soakRenewal{Worker: w})
	}
	receipts.monitor = m
	return m
}

// begin starts sampling at the workload's start; stopWork ends the workload
// on a capacity verdict.
func (m *soakMonitor) begin(ctx context.Context, start time.Time, stopWork func()) {
	m.start, m.stopWork = start, stopWork
	m.sample(ctx)
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		tickets := time.NewTicker(soakTicketInterval)
		defer tickets.Stop()
		resources := time.NewTicker(soakSampleInterval)
		defer resources.Stop()
		for {
			select {
			case <-m.done:
				return
			case <-ctx.Done():
				return
			case now := <-tickets.C:
				m.tickets(now)
			case <-resources.C:
				m.sample(ctx)
			}
		}
	}()
}

// attach starts following a worker's client; release stops before the
// worker closes it, so a closed client is never read as a lost ticket.
func (m *soakMonitor) attach(worker int, c *cephmsgr.Client) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.renewals[worker].client = c
}

func (m *soakMonitor) release(worker int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.renewals[worker].client = nil
}

func (m *soakMonitor) tickets(now time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, r := range m.renewals {
		if r.client == nil {
			continue
		}
		state := r.client.Snapshot()
		r.Auth.observe(state.AuthTicket, now, m.start)
		r.OSD.observe(state.OSDTicket, now, m.start)
	}
}

func (m *soakMonitor) sample(ctx context.Context) {
	s := soakSample{AfterStartNS: time.Since(m.start).Nanoseconds(), Goroutines: runtime.NumGoroutine()}
	var memory runtime.MemStats
	runtime.ReadMemStats(&memory)
	s.HeapBytes = memory.HeapAlloc
	call, cancel := context.WithTimeout(ctx, 20*time.Second)
	s.OSDs, s.NativeError = nativeOSDUsage(call, m.sampler)
	cancel()
	var hostErr error
	s.HostDiskFree, s.HostDiskTotal, hostErr = hostDisk(os.Getenv("CEPH_MSGR_CONTROL_DIR"))
	available, err := hostMemoryAvailable()
	s.HostMemAvailable = available
	if hostErr = errors.Join(hostErr, err); hostErr != nil {
		s.HostError = hostErr.Error()
	}
	verdict := ""
	for _, osd := range s.OSDs {
		if osd.Utilization >= soakOSDUtilizationLimit {
			verdict = fmt.Sprintf("capacity: osd.%d utilization %.1f%% reached the %.0f%% limit", osd.ID, osd.Utilization, soakOSDUtilizationLimit)
		}
	}
	if s.HostError == "" && s.HostMemAvailable < soakHostMemoryFloor {
		verdict = fmt.Sprintf("capacity: host memory available %d bytes below %d", s.HostMemAvailable, soakHostMemoryFloor)
	}
	if s.HostError == "" && s.HostDiskFree < soakHostDiskFloor {
		verdict = fmt.Sprintf("capacity: host filesystem free %d bytes below %d", s.HostDiskFree, soakHostDiskFloor)
	}
	m.mu.Lock()
	m.samples = append(m.samples, s)
	first := verdict != "" && m.capacity == ""
	if first {
		m.capacity = verdict
	}
	m.mu.Unlock()
	used := make([]string, 0, len(s.OSDs))
	for _, osd := range s.OSDs {
		used = append(used, fmt.Sprintf("osd.%d=%dKiB/%.1f%%", osd.ID, osd.KBUsed, osd.Utilization))
	}
	m.t.Logf("soak sample elapsed=%s %v native_error=%q host_disk_free=%d host_memory_available=%d host_error=%q goroutines=%d heap=%d",
		time.Duration(s.AfterStartNS).Round(time.Second), used, s.NativeError, s.HostDiskFree, s.HostMemAvailable, s.HostError, s.Goroutines, s.HeapBytes)
	if first {
		m.receipts.failure(verdict)
		m.t.Error(verdict)
		if m.stopWork != nil {
			m.stopWork()
		}
	}
}

// nativeOSDUsage reads the MGR's `osd df`.
func nativeOSDUsage(ctx context.Context, c *cephmsgr.Client) ([]soakOSDUsage, string) {
	result, err := c.MgrCommand(ctx, cephmsgr.Command{JSON: []byte(`{"prefix":"osd df","format":"json"}`)})
	if err != nil {
		return nil, err.Error()
	}
	var report struct {
		Nodes []soakOSDUsage `json:"nodes"`
	}
	if err := json.Unmarshal(result.Data, &report); err != nil {
		return nil, "osd df output: " + err.Error()
	}
	if len(report.Nodes) == 0 {
		return nil, "osd df reported no OSD"
	}
	return report.Nodes, ""
}

// finish stops the monitor once, takes the final samples and writes the
// receipt. It returns the interval's renewal and sampling problems, the same
// on every call; the caller fails the test with them on the success path.
func (m *soakMonitor) finish(ctx context.Context, duration time.Duration) []string {
	m.once.Do(func() {
		close(m.done)
		m.wg.Wait()
		m.tickets(time.Now())
		if ctx.Err() == nil {
			m.sample(ctx)
		}
		m.sampler.Close()
		m.mu.Lock()
		defer m.mu.Unlock()
		// Never null in the receipt: the validator requires an empty list.
		m.problems = append([]string{}, soakMonitorProblems(m.renewals, m.samples, duration)...)
		renewals := make([]soakRenewal, 0, len(m.renewals))
		for _, r := range m.renewals {
			renewals = append(renewals, *r)
		}
		m.receipts.write(m.t, "monitor", map[string]any{"sample_interval_ns": int64(soakSampleInterval), "ticket_interval_ns": int64(soakTicketInterval),
			"osd_utilization_limit": soakOSDUtilizationLimit, "host_memory_floor_bytes": soakHostMemoryFloor, "host_disk_floor_bytes": soakHostDiskFloor,
			"samples": m.samples, "renewals": renewals, "capacity_verdict": m.capacity, "problems": m.problems})
	})
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.problems
}

// soakMonitorProblems is the monitor's oracle: every worker renewed both
// tickets at least once and never held an expired or lost one, and at least
// half of the planned resource samples read the native OSD usage.
func soakMonitorProblems(renewals []*soakRenewal, samples []soakSample, duration time.Duration) []string {
	var problems []string
	for _, r := range renewals {
		for _, ticket := range []struct {
			name string
			k    soakTicket
		}{{"AUTH", r.Auth}, {"OSD", r.OSD}} {
			if ticket.k.Renewals < 1 || ticket.k.Expired != 0 || ticket.k.Empty != 0 {
				problems = append(problems, fmt.Sprintf("worker %d %s ticket: renewals=%d expired_samples=%d empty_samples=%d", r.Worker, ticket.name, ticket.k.Renewals, ticket.k.Expired, ticket.k.Empty))
			}
		}
	}
	native := 0
	for _, s := range samples {
		if s.NativeError == "" {
			native++
		}
	}
	if planned := int(duration / soakSampleInterval); native*2 < planned {
		problems = append(problems, fmt.Sprintf("only %d of %d planned resource samples read the native OSD usage", native, planned))
	}
	return problems
}

func TestSoakTicketRenewalTracking(t *testing.T) {
	start := time.Unix(1000, 0)
	var k soakTicket
	k.observe(cephmsgr.TicketState{}, start, start)
	if k.Samples != 1 || k.Empty != 0 {
		t.Fatal("a ticket not yet issued counted as lost", k)
	}
	issued := start.Add(12 * time.Second)
	k.observe(cephmsgr.TicketState{Expires: issued}, start.Add(time.Second), start)
	k.observe(cephmsgr.TicketState{Expires: issued}, start.Add(2*time.Second), start)
	if k.Renewals != 0 || k.FirstNS != int64(12*time.Second) || k.MinMarginNS != int64(10*time.Second) {
		t.Fatal("first ticket", k)
	}
	k.observe(cephmsgr.TicketState{Expires: issued.Add(9 * time.Second)}, start.Add(10*time.Second), start)
	if k.Renewals != 1 || k.MaxGapNS != int64(9*time.Second) || k.LastNS != int64(21*time.Second) {
		t.Fatal("renewal", k)
	}
	k.observe(cephmsgr.TicketState{Expires: issued}, start.Add(11*time.Second), start)
	k.observe(cephmsgr.TicketState{Expires: issued}, start.Add(13*time.Second), start)
	k.observe(cephmsgr.TicketState{}, start.Add(14*time.Second), start)
	if k.Regressions != 1 || k.Expired != 1 || k.Empty != 1 || k.MinMarginNS != -int64(time.Second) {
		t.Fatal("regression, expiry and loss", k)
	}
	healthy := &soakRenewal{Auth: soakTicket{Renewals: 3}, OSD: soakTicket{Renewals: 3}}
	samples := []soakSample{{}, {}, {NativeError: "timeout"}}
	if problems := soakMonitorProblems([]*soakRenewal{healthy}, samples, 2*time.Minute); len(problems) != 0 {
		t.Fatal("healthy interval refused", problems)
	}
	stale := &soakRenewal{Worker: 1, Auth: soakTicket{Renewals: 3}, OSD: soakTicket{Renewals: 0}}
	if problems := soakMonitorProblems([]*soakRenewal{healthy, stale}, samples, 2*time.Minute); len(problems) != 1 {
		t.Fatal("a worker without OSD renewal passed", problems)
	}
	if problems := soakMonitorProblems([]*soakRenewal{healthy}, samples, 10*time.Minute); len(problems) != 1 {
		t.Fatal("missing native samples passed", problems)
	}
}
