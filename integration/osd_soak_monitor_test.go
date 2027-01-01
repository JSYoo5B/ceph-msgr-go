package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
)

// The soak monitor watches a workload's measured interval. It keeps two
// records that the workload receipts lacked, each from a goroutine of its
// own, so a slow native read never delays a ticket observation:
//
//   - Ticket renewal. Every second it reads each worker client's Snapshot and
//     follows the expiry of its AUTH and OSD tickets, judged against the time
//     the Snapshot was actually read. A renewal is an observed change to a
//     later expiry while the worker runs. A sample whose ticket is already
//     expired, or empty after the first ticket, means the client fell behind
//     its own renewal. A lapse between two observations is caught without
//     relying on the sampling: a renewed ticket's receipt time (its expiry
//     less four times the quarter validity that separates expiry from
//     RenewAfter) must not be later than the expiry
//     of the ticket it replaced. The longest interval between two
//     observations of one worker is recorded and bounded by
//     soakTicketGapLimit. The soak fixture issues 12 s AUTH and service
//     tickets (fixtureTicketTTLs), so a client renews both about every 9 s,
//     and every OSD session a worker opens after a renewal authenticates with
//     the renewed ticket.
//   - Resources. Every soakSampleInterval, and once at each end of the
//     interval, it asks the native MGR for `osd df` (BlueStore allocation per
//     OSD, data, omap and metadata), and reads the host's available memory and
//     the free space of the filesystem that holds the control directory, and
//     this process's goroutines and heap. A sample is stamped when its reads
//     have completed, and records how long they took; consecutive samples may
//     be at most soakSampleGapLimit apart. An OSD at soakOSDUtilizationLimit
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
	soakSampleGapLimit      = 2 * soakSampleInterval
	soakNativeReadTimeout   = 20 * time.Second
	soakTicketInterval      = time.Second
	soakTicketGapLimit      = 3 * soakTicketInterval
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
	Lapses      int   `json:"lapses"`
	Regressions int   `json:"regressions"`
	MinMarginNS int64 `json:"min_margin_ns"`
	MaxGapNS    int64 `json:"max_renewal_gap_ns"`
	MaxObsGapNS int64 `json:"max_observation_gap_ns"`
	FirstNS     int64 `json:"first_expiry_after_workload_start_ns"`
	LastNS      int64 `json:"last_expiry_after_workload_start_ns"`
	expires     time.Time
	changed     time.Time
	observed    time.Time
}

// observe records one Snapshot of the ticket read at now, the actual time
// of the read, never a scheduled one.
func (k *soakTicket) observe(state control.TicketState, now, start time.Time) {
	k.Samples++
	if !k.observed.IsZero() {
		k.MaxObsGapNS = max(k.MaxObsGapNS, now.Sub(k.observed).Nanoseconds())
	}
	k.observed = now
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
		// The client set Expires and RenewAfter from one receipt time:
		// validity after it, and three quarters of validity after it.
		received := state.Expires.Add(-4 * state.Expires.Sub(state.RenewAfter))
		if received.After(k.expires) {
			k.Lapses++
		}
	case state.Expires.Before(k.expires):
		k.Regressions++
	}
	k.MinMarginNS = min(k.MinMarginNS, margin)
	k.expires = state.Expires
	k.LastNS = state.Expires.Sub(start).Nanoseconds()
}

// soakSnapshotter is a worker's client as the monitor reads it.
type soakSnapshotter interface {
	Snapshot() control.State
}

// soakRenewal is one worker's AUTH and OSD ticket record.
type soakRenewal struct {
	Worker int        `json:"worker"`
	Auth   soakTicket `json:"auth"`
	OSD    soakTicket `json:"osd"`
	client soakSnapshotter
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

// soakSample is one resource sample, stamped when its reads completed. A
// failed native or host read keeps its error and leaves its values zero.
type soakSample struct {
	AfterStartNS     int64          `json:"after_workload_start_ns"`
	ReadElapsedNS    int64          `json:"read_elapsed_ns"`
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
	sampler  *control.Client
	done     chan struct{}
	wg       sync.WaitGroup
	once     sync.Once
	// clock, the intervals and readNative are fixed for a native run; a
	// cluster-free test replaces them (TestSoakMonitorObservesTickets...).
	clock            func() time.Time
	ticketInterval   time.Duration
	resourceInterval time.Duration
	readNative       func(context.Context) ([]soakOSDUsage, string)

	// ticketMu guards renewals and is held across each Snapshot, so a
	// worker's release waits for a read in progress and a closed client is
	// never read. mu guards the resource record.
	ticketMu sync.Mutex
	renewals []*soakRenewal
	mu       sync.Mutex
	start    time.Time
	samples  []soakSample
	capacity string
	problems []string
}

// newSoakMonitor dials the sampler's own client before the workload starts.
func newSoakMonitor(t *testing.T, ctx context.Context, receipts *soakReceipts, workers int) *soakMonitor {
	t.Helper()
	sampler, err := control.Dial(ctx, integrationOptions(t))
	if err != nil {
		t.Fatal("soak monitor dial", err)
	}
	m := newSoakMonitorWith(t, receipts, workers)
	m.sampler = sampler
	m.readNative = func(ctx context.Context) ([]soakOSDUsage, string) { return nativeOSDUsage(ctx, sampler) }
	receipts.monitor = m
	return m
}

func newSoakMonitorWith(t *testing.T, receipts *soakReceipts, workers int) *soakMonitor {
	m := &soakMonitor{t: t, receipts: receipts, done: make(chan struct{}), clock: time.Now,
		ticketInterval: soakTicketInterval, resourceInterval: soakSampleInterval}
	for w := 0; w < workers; w++ {
		m.renewals = append(m.renewals, &soakRenewal{Worker: w})
	}
	return m
}

// begin starts sampling at the workload's start; stopWork ends the workload
// on a capacity verdict. Tickets and resources are read by separate
// goroutines.
func (m *soakMonitor) begin(ctx context.Context, start time.Time, stopWork func()) {
	m.start, m.stopWork = start, stopWork
	m.sample(ctx)
	every := func(interval time.Duration, read func()) {
		m.wg.Add(1)
		go func() {
			defer m.wg.Done()
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			for {
				select {
				case <-m.done:
					return
				case <-ctx.Done():
					return
				case <-ticker.C:
					read()
				}
			}
		}()
	}
	every(m.ticketInterval, m.tickets)
	every(m.resourceInterval, func() { m.sample(ctx) })
}

// attach starts following a worker's client; release stops before the
// worker closes it, so a closed client is never read as a lost ticket.
func (m *soakMonitor) attach(worker int, c soakSnapshotter) {
	m.ticketMu.Lock()
	defer m.ticketMu.Unlock()
	m.renewals[worker].client = c
}

func (m *soakMonitor) release(worker int) {
	m.ticketMu.Lock()
	defer m.ticketMu.Unlock()
	m.renewals[worker].client = nil
}

// tickets reads every attached client's Snapshot, each against the time it
// was read.
func (m *soakMonitor) tickets() {
	m.ticketMu.Lock()
	defer m.ticketMu.Unlock()
	for _, r := range m.renewals {
		if r.client == nil {
			continue
		}
		state := r.client.Snapshot()
		now := m.clock()
		r.Auth.observe(state.AuthTicket, now, m.start)
		r.OSD.observe(state.OSDTicket, now, m.start)
	}
}

func (m *soakMonitor) sample(ctx context.Context) {
	began := m.clock()
	var s soakSample
	call, cancel := context.WithTimeout(ctx, soakNativeReadTimeout)
	s.OSDs, s.NativeError = m.readNative(call)
	cancel()
	var hostErr error
	s.HostDiskFree, s.HostDiskTotal, hostErr = hostDisk(os.Getenv("CEPH_MSGR_CONTROL_DIR"))
	available, err := hostMemoryAvailable()
	s.HostMemAvailable = available
	if hostErr = errors.Join(hostErr, err); hostErr != nil {
		s.HostError = hostErr.Error()
	}
	var memory runtime.MemStats
	runtime.ReadMemStats(&memory)
	s.Goroutines, s.HeapBytes = runtime.NumGoroutine(), memory.HeapAlloc
	// Stamped when the reads completed: a native read can take up to
	// soakNativeReadTimeout.
	now := m.clock()
	s.AfterStartNS, s.ReadElapsedNS = now.Sub(m.start).Nanoseconds(), now.Sub(began).Nanoseconds()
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
	m.t.Logf("soak sample elapsed=%s read=%s %v native_error=%q host_disk_free=%d host_memory_available=%d host_error=%q goroutines=%d heap=%d",
		time.Duration(s.AfterStartNS).Round(time.Second), time.Duration(s.ReadElapsedNS).Round(time.Millisecond), used, s.NativeError, s.HostDiskFree, s.HostMemAvailable, s.HostError, s.Goroutines, s.HeapBytes)
	if first {
		m.receipts.failure(verdict)
		m.t.Error(verdict)
		if m.stopWork != nil {
			m.stopWork()
		}
	}
}

// nativeOSDUsage reads the MGR's `osd df`.
func nativeOSDUsage(ctx context.Context, c *control.Client) ([]soakOSDUsage, string) {
	result, err := c.MgrCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"osd df","format":"json"}`)})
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

// stop ends both readers and takes the last ticket observation.
func (m *soakMonitor) stop() {
	close(m.done)
	m.wg.Wait()
	m.tickets()
}

// finish stops the monitor once, takes the final samples and writes the
// receipt. It returns the interval's renewal and sampling problems, the same
// on every call; the caller fails the test with them on the success path.
func (m *soakMonitor) finish(ctx context.Context, duration time.Duration) []string {
	m.once.Do(func() {
		m.stop()
		if ctx.Err() == nil {
			m.sample(ctx)
		}
		if m.sampler != nil {
			_ = m.sampler.Close()
		}
		m.ticketMu.Lock()
		renewals := make([]soakRenewal, 0, len(m.renewals))
		for _, r := range m.renewals {
			renewals = append(renewals, *r)
		}
		m.ticketMu.Unlock()
		m.mu.Lock()
		defer m.mu.Unlock()
		// Never null in the receipt: the validator requires an empty list.
		m.problems = append([]string{}, soakMonitorProblems(renewals, m.samples, duration)...)
		m.receipts.write(m.t, "monitor", map[string]any{"sample_interval_ns": int64(soakSampleInterval), "ticket_interval_ns": int64(soakTicketInterval),
			"sample_gap_limit_ns": int64(soakSampleGapLimit), "ticket_gap_limit_ns": int64(soakTicketGapLimit),
			"osd_utilization_limit": soakOSDUtilizationLimit, "host_memory_floor_bytes": soakHostMemoryFloor, "host_disk_floor_bytes": soakHostDiskFloor,
			"samples": m.samples, "renewals": renewals, "capacity_verdict": m.capacity, "problems": m.problems})
	})
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.problems
}

// soakMonitorProblems is the monitor's oracle: every worker renewed both
// tickets at least once, never held an expired or lost one, never received
// a renewal after its previous ticket expired and was observed at least
// every soakTicketGapLimit; at least half of the planned resource samples
// read the native OSD usage, and no two samples are more than
// soakSampleGapLimit apart.
func soakMonitorProblems(renewals []soakRenewal, samples []soakSample, duration time.Duration) []string {
	var problems []string
	for _, r := range renewals {
		for _, ticket := range []struct {
			name string
			k    soakTicket
		}{{"AUTH", r.Auth}, {"OSD", r.OSD}} {
			k := ticket.k
			if k.Renewals < 1 || k.Expired != 0 || k.Empty != 0 || k.Lapses != 0 || k.MaxObsGapNS > int64(soakTicketGapLimit) {
				problems = append(problems, fmt.Sprintf("worker %d %s ticket: renewals=%d expired_samples=%d empty_samples=%d lapses=%d max_observation_gap=%s",
					r.Worker, ticket.name, k.Renewals, k.Expired, k.Empty, k.Lapses, time.Duration(k.MaxObsGapNS)))
			}
		}
	}
	native := 0
	for i, s := range samples {
		if s.NativeError == "" {
			native++
		}
		if i > 0 && s.AfterStartNS-samples[i-1].AfterStartNS > int64(soakSampleGapLimit) {
			problems = append(problems, fmt.Sprintf("resource samples %s apart after %s", time.Duration(s.AfterStartNS-samples[i-1].AfterStartNS), time.Duration(samples[i-1].AfterStartNS)))
		}
	}
	if planned := int(duration / soakSampleInterval); native*2 < planned {
		problems = append(problems, fmt.Sprintf("only %d of %d planned resource samples read the native OSD usage", native, planned))
	}
	return problems
}

func TestSoakTicketRenewalTracking(t *testing.T) {
	start := time.Unix(1000, 0)
	ticket := func(expires time.Time) control.TicketState {
		return control.TicketState{Expires: expires, RenewAfter: expires.Add(-3 * time.Second)}
	}
	var k soakTicket
	k.observe(control.TicketState{}, start, start)
	if k.Samples != 1 || k.Empty != 0 {
		t.Fatal("a ticket not yet issued counted as lost", k)
	}
	issued := start.Add(12 * time.Second)
	k.observe(ticket(issued), start.Add(time.Second), start)
	k.observe(ticket(issued), start.Add(2*time.Second), start)
	if k.Renewals != 0 || k.FirstNS != int64(12*time.Second) || k.MinMarginNS != int64(10*time.Second) || k.MaxObsGapNS != int64(time.Second) {
		t.Fatal("first ticket", k)
	}
	k.observe(ticket(issued.Add(9*time.Second)), start.Add(10*time.Second), start)
	if k.Renewals != 1 || k.Lapses != 0 || k.MaxGapNS != int64(9*time.Second) || k.LastNS != int64(21*time.Second) || k.MaxObsGapNS != int64(8*time.Second) {
		t.Fatal("renewal", k)
	}
	k.observe(ticket(issued), start.Add(11*time.Second), start)
	k.observe(ticket(issued), start.Add(13*time.Second), start)
	k.observe(control.TicketState{}, start.Add(14*time.Second), start)
	if k.Regressions != 1 || k.Expired != 1 || k.Empty != 1 || k.MinMarginNS != -int64(time.Second) {
		t.Fatal("regression, expiry and loss", k)
	}
	healthy := soakRenewal{Auth: soakTicket{Renewals: 3, MaxObsGapNS: int64(time.Second)}, OSD: soakTicket{Renewals: 3, MaxObsGapNS: int64(time.Second)}}
	samples := []soakSample{{}, {AfterStartNS: int64(30 * time.Second)}, {AfterStartNS: int64(60 * time.Second), NativeError: "timeout"}}
	if problems := soakMonitorProblems([]soakRenewal{healthy}, samples, 2*time.Minute); len(problems) != 0 {
		t.Fatal("healthy interval refused", problems)
	}
	for name, bad := range map[string]func(*soakRenewal){
		"no OSD renewal":   func(r *soakRenewal) { r.OSD.Renewals = 0 },
		"lapsed renewal":   func(r *soakRenewal) { r.Auth.Lapses = 1 },
		"observation gap":  func(r *soakRenewal) { r.OSD.MaxObsGapNS = int64(soakTicketGapLimit) + 1 },
		"expired observed": func(r *soakRenewal) { r.Auth.Expired = 1 },
	} {
		stale := healthy
		stale.Worker = 1
		bad(&stale)
		if problems := soakMonitorProblems([]soakRenewal{healthy, stale}, samples, 2*time.Minute); len(problems) != 1 {
			t.Fatal(name, "passed", problems)
		}
	}
	if problems := soakMonitorProblems([]soakRenewal{healthy}, samples, 10*time.Minute); len(problems) != 1 {
		t.Fatal("missing native samples passed", problems)
	}
	late := append([]soakSample{}, samples...)
	late[2].AfterStartNS = int64(30*time.Second+soakSampleGapLimit) + 1
	if problems := soakMonitorProblems([]soakRenewal{healthy}, late, 2*time.Minute); len(problems) != 1 {
		t.Fatal("a resource sample gap passed", problems)
	}
}

// fakeTickets is a worker client whose ticket the test sets.
type fakeTickets struct {
	mu    sync.Mutex
	state control.TicketState
	reads atomic.Int64
}

func (f *fakeTickets) Snapshot() control.State {
	f.reads.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	return control.State{AuthTicket: f.state, OSDTicket: f.state}
}

func (f *fakeTickets) set(state control.TicketState) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.state = state
}

// A ticket read late is judged at the time it was read: a ticket that
// expired at t=40 s and is read at t=50 s is expired by 10 s, and the
// renewal received after it is a lapse even when no read saw the gap.
func TestSoakMonitorObservesTicketsWhenRead(t *testing.T) {
	start := time.Unix(1000, 0)
	now := start
	m := newSoakMonitorWith(t, nil, 1)
	m.start, m.clock = start, func() time.Time { return now }
	client := &fakeTickets{}
	m.attach(0, client)
	ticket := func(received time.Time) control.TicketState {
		return control.TicketState{Expires: received.Add(12 * time.Second), RenewAfter: received.Add(9 * time.Second)}
	}
	client.set(ticket(start.Add(28 * time.Second)))
	now = start.Add(31 * time.Second)
	m.tickets()
	// A blocked resource read delays the next read to t=50 s.
	now = start.Add(50 * time.Second)
	m.tickets()
	k := m.renewals[0].OSD
	if k.Expired != 1 || k.MinMarginNS != -int64(10*time.Second) || k.MaxObsGapNS != int64(19*time.Second) {
		t.Fatalf("late read judged at the scheduled time: expired=%d margin=%s gap=%s", k.Expired, time.Duration(k.MinMarginNS), time.Duration(k.MaxObsGapNS))
	}
	// The client renews at t=52 s, twelve seconds after its ticket expired,
	// and the next read sees only the new ticket.
	client.set(ticket(start.Add(52 * time.Second)))
	now = start.Add(53 * time.Second)
	m.tickets()
	k = m.renewals[0].OSD
	if k.Renewals != 1 || k.Lapses != 1 {
		t.Fatalf("lapse between reads not recorded: renewals=%d lapses=%d", k.Renewals, k.Lapses)
	}
	problems := soakMonitorProblems([]soakRenewal{*m.renewals[0]}, nil, 0)
	if len(problems) != 2 { // AUTH and OSD
		t.Fatal("expired, lapsed and gapped tickets passed", problems)
	}
}

// A resource read that blocks longer than a ticket's lifetime does not
// delay the ticket reads, and the late sample is stamped when it completed.
func TestSoakMonitorReadsTicketsDuringABlockedResourceRead(t *testing.T) {
	synctest.Test(t, testSoakMonitorReadsTicketsDuringABlockedResourceRead)
}

func testSoakMonitorReadsTicketsDuringABlockedResourceRead(t *testing.T) {
	m := newSoakMonitorWith(t, &soakReceipts{}, 1)
	m.ticketInterval, m.resourceInterval = 5*time.Millisecond, 50*time.Millisecond
	blocked, unblock := make(chan struct{}), make(chan struct{})
	var reads atomic.Int64
	m.readNative = func(ctx context.Context) ([]soakOSDUsage, string) {
		if reads.Add(1) == 2 {
			close(blocked)
			select {
			case <-unblock:
			case <-ctx.Done():
			}
		}
		return []soakOSDUsage{{ID: 0, KB: 1, Utilization: 1}}, ""
	}
	client := &fakeTickets{}
	client.set(control.TicketState{Expires: time.Now().Add(time.Hour), RenewAfter: time.Now().Add(45 * time.Minute)})
	m.attach(0, client)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m.begin(ctx, time.Now(), cancel)
	select {
	case <-blocked:
	case <-time.After(time.Second):
		t.Fatal("resource read did not start")
	}
	during := client.reads.Load()
	time.Sleep(300 * time.Millisecond)
	// Lenient counts: a ticket reader that waited for the resource read
	// would make none, and its longest gap would exceed the 300 ms block.
	if read := client.reads.Load() - during; read < 3 {
		t.Fatalf("only %d ticket reads while a resource read was blocked", read)
	}
	close(unblock)
	synctest.Wait()
	m.stop()
	k := m.renewals[0].OSD
	if k.MaxObsGapNS >= int64(250*time.Millisecond) {
		t.Fatalf("ticket reads waited for the resource read: longest gap %s", time.Duration(k.MaxObsGapNS))
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.samples) < 2 || m.samples[1].ReadElapsedNS < int64(250*time.Millisecond) || m.samples[1].AfterStartNS < m.samples[1].ReadElapsedNS {
		t.Fatalf("the blocked sample is not stamped when its read completed: %+v", m.samples[:min(2, len(m.samples))])
	}
}
