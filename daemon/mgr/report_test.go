package mgr

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"github.com/JSYoo5B/ceph-msgr-go/internal/alloctest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
	"net"
	"net/netip"
	"os"

	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	cephmaps "github.com/JSYoo5B/ceph-msgr-go/ceph/maps"
	cephmgr "github.com/JSYoo5B/ceph-msgr-go/ceph/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemontest"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/daemon"
	mgrproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/mgr"
	"github.com/JSYoo5B/ceph-msgr-go/message"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"

	"github.com/JSYoo5B/ceph-msgr-go/internal/proto/maps"
)

// nativeTestDigest returns one natively encoded PGMapDigest of
// internal/proto/mgr/testdata/mgr-report-native-provenance.json; the synthetic
// MON here only carries it.
func nativeTestDigest(t *testing.T, name string) []byte {
	t.Helper()
	raw, err := os.ReadFile("../../internal/proto/mgr/testdata/mgr-report-native-provenance.json")
	var proof struct {
		Fixtures map[string]struct {
			Bytes string `json:"bytes_hex"`
		} `json:"fixtures"`
	}
	if err != nil || json.Unmarshal(raw, &proof) != nil {
		t.Fatal("native report provenance", err)
	}
	b, err := hex.DecodeString(proof.Fixtures[name].Bytes)
	if err != nil || len(b) == 0 {
		t.Fatal("native digest", name, err)
	}
	return b
}

func waitReports(t *testing.T, f *daemontest.FakeMon, n int) []message.Message {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if r := f.ReceivedReports(); len(r) >= n {
			return r
		}
		if time.Now().After(deadline) {
			t.Fatalf("the MON received %d of %d reports", len(f.ReceivedReports()), n)
		}
	}
}

func TestMgrMonitorReportCarriesConsumerContentAndOwnGlobalID(t *testing.T) {
	f := daemontest.NewFakeMon(t)
	d, err := Dial(context.Background(), mgrOptions(f))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(d)
	f.Next(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	h, err := d.Monitor(ctx)
	if err != nil || h.Generation() != 1 || h.Endpoint() == "" {
		t.Fatal("handle", h, err)
	}
	digest := nativeTestDigest(t, "digest-a")
	report := MonReport{
		HealthChecks:   []cephmgr.HealthCheck{{Code: "GOTEST", Severity: cephmgr.HealthWarn, Summary: "s", Detail: []string{"d"}, Count: 2}},
		ProgressEvents: []cephmgr.ProgressEvent{{ID: "p", Message: "m", Progress: 0.5, AddToStatus: true}},
		Digest:         digest,
	}
	if err := h.SendReport(ctx, report); err != nil {
		t.Fatal(err)
	}
	got := waitReports(t, f, 1)[0]
	want, err := mgrproto.EncodeMonMgrReport(cephmgr.MonMgrReport{
		HealthChecks: []cephmgr.HealthCheck{{Code: "GOTEST", Severity: cephmgr.HealthWarn, Summary: "s", Detail: []string{"d"}, Count: 2}},
		Progress:     []cephmgr.ProgressEvent{{ID: "p", Message: "m", Progress: 0.5, AddToStatus: true}},
		GlobalID:     4242, Digest: digest,
	}, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if got.Type != ceph.MonMgrReportMessage || got.Version != 3 || got.CompatVersion != 1 || !bytes.Equal(got.Front, want.Front) || !bytes.Equal(got.Data, digest) {
		t.Fatalf("received report %+v", got)
	}
	// Content the MON could not decode never leaves the daemon.
	if err := h.SendReport(ctx, MonReport{}); !errors.Is(err, cephmgr.ErrMgrReportContent) {
		t.Fatal("report without a digest", err)
	}
	canceled, stop := context.WithCancel(context.Background())
	stop()
	if err := h.SendReport(canceled, report); !errors.Is(err, messenger.ErrNotSent) || errors.Is(err, ErrMonitorExpired) || !errors.Is(err, context.Canceled) {
		t.Fatal("canceled report", err)
	}
	if err := h.SendBeacon(ctx, Beacon{}); err != nil {
		t.Fatal(err)
	}
	waitBeaconCount(t, f, 1)
	if n := len(f.ReceivedReports()); n != 1 {
		t.Fatal("refused reports reached the MON", n)
	}
}

// TestMgrMonitorHandleExpiresWithItsSession ends the MON session a handle is
// bound to. The daemon reconnects; the old handle's Done closes and its
// report is refused before anything is queued, and never appears on the
// replacement session, which a new handle reaches.
func TestMgrMonitorHandleExpiresWithItsSession(t *testing.T) {
	f := daemontest.NewFakeMon(t)
	d, err := Dial(context.Background(), mgrOptions(f))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(d)
	first := f.Next(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	old, err := d.Monitor(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Push(daemontest.MgrMap(2, 99, false, nil, 4242)); err != nil {
		t.Fatal(err)
	}
	event, err := old.Next(ctx)
	if err != nil || event.MgrMap == nil || event.Generation != old.Generation() {
		t.Fatal(event, err)
	}
	_ = first.Conn.Close()
	f.Next(t)
	select {
	case <-old.Done():
	case <-ctx.Done():
		t.Fatal("handle Done stayed open")
	}
	waitDaemon(t, d, func(s State) bool { return s.Monitor.Ready && s.Monitor.Generation == 2 })
	report := MonReport{Digest: nativeTestDigest(t, "digest-empty")}
	if err := old.SendReport(ctx, report); !errors.Is(err, ErrMonitorExpired) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("report through the replaced session's handle", err)
	}
	current, err := d.Monitor(ctx)
	if err != nil || current.Generation() != 2 {
		t.Fatal("new handle", current, err)
	}
	if _, err := old.Next(ctx); !errors.Is(err, ErrMonitorExpired) {
		t.Fatal("expired map wait", err)
	}
	if err := old.SendBeacon(ctx, Beacon{Available: event.MgrMap.Role == RoleActive}); !errors.Is(err, ErrMonitorExpired) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("stale beacon", err)
	}
	if err := current.SendReport(ctx, report); err != nil {
		t.Fatal(err)
	}
	waitReports(t, f, 1)
	if err := current.SendBeacon(ctx, Beacon{}); err != nil {
		t.Fatal(err)
	}
	waitBeaconCount(t, f, 1)
	if n := len(f.ReceivedReports()); n != 1 {
		t.Fatal("the expired handle's report was sent", n)
	}
	_ = d.Close()
	if _, err := old.Next(ctx); !errors.Is(err, ErrMonitorExpired) {
		t.Fatal("expired map wait", err)
	}
	if err := old.SendBeacon(ctx, Beacon{Available: event.MgrMap.Role == RoleActive}); !errors.Is(err, ErrMonitorExpired) || !errors.Is(err, messenger.ErrNotSent) {
		t.Fatal("stale beacon", err)
	}
	if err := current.SendReport(ctx, report); !errors.Is(err, ErrMonitorExpired) || !errors.Is(err, messenger.ErrClosed) {
		t.Fatal("report after Close", err)
	}
	if _, err := d.Monitor(ctx); !errors.Is(err, messenger.ErrClosed) {
		t.Fatal("Monitor after Close", err)
	}
}

// stallConn stops the MON side's reads while stalled, so the daemon's
// writer blocks inside a frame and later sends stay queued.
type stallConn struct {
	net.Conn
	gate *stallGate
}

type stallGate struct {
	mu      sync.Mutex
	stalled bool
	release chan struct{}
	entered chan struct{}
	once    sync.Once
}

func (g *stallGate) stall() { g.mu.Lock(); g.stalled = true; g.mu.Unlock() }

func (c stallConn) Read(p []byte) (int, error) {
	c.gate.mu.Lock()
	stalled, release := c.gate.stalled, c.gate.release
	c.gate.mu.Unlock()
	if stalled {
		c.gate.once.Do(func() { close(c.gate.entered) })
		<-release
	}
	return c.Conn.Read(p)
}

// TestMgrMonitorQueuedReportIsWithdrawnOnClose stalls the MON's reads, so
// the writer blocks inside one frame (a report, beacon or keepalive) and at least
// two of the three large sends wait unstarted. Close records the end under the
// daemon lock and withdraws it there: while Close is held after that record
// and before any session fails, each unstarted send has already returned
// ErrMonitorExpired wrapping messenger.ErrNotSent and messenger.ErrClosed, and a new report
// is refused. A started one ends as a messenger.OutcomeUnknownError, never nil, and
// the MON receives no report.
func TestMgrMonitorQueuedReportIsWithdrawnOnClose(t *testing.T) {
	f := daemontest.NewFakeMon(t)
	gate := &stallGate{entered: make(chan struct{}), release: make(chan struct{})}
	defer close(gate.release)
	f.Wrap = func(c net.Conn) net.Conn { return stallConn{Conn: c, gate: gate} }
	results := make(chan error, 3)
	var h *MonitorSession
	var early []error
	var late error
	hooks := &daemon.Hooks{CloseRecorded: func() {
		for range 3 {
			select {
			case err := <-results:
				early = append(early, err)
			case <-time.After(2 * time.Second):
				early = append(early, errors.New("a send did not end before the sessions failed"))
			}
		}
		late = h.SendReport(context.Background(), MonReport{Digest: nativeTestDigest(t, "digest-empty")})
	}}
	d, err := Dial(daemon.WithHooks(context.Background(), hooks), mgrOptions(f))
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(d)
	f.Next(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if h, err = d.Monitor(ctx); err != nil {
		t.Fatal(err)
	}
	big := MonReport{HealthChecks: []cephmgr.HealthCheck{{Code: "BIG", Summary: strings.Repeat("x", 512<<10)}}, Digest: nativeTestDigest(t, "digest-empty")}
	gate.stall()
	for range 2 {
		go func() { results <- h.SendReport(ctx, big) }()
	}
	// A beacon must register and be withdrawn just like a report.
	go func() {
		results <- h.SendBeacon(ctx, Beacon{Metadata: map[string]string{"large": strings.Repeat("x", 512<<10)}})
	}()
	waitFor := func(ok func() bool) {
		for deadline := time.Now().Add(5 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatal("reports did not reach the writer")
			}
		}
	}
	waitFor(func() bool { return hooks.PendingSends() == 3 })
	select {
	case <-gate.entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	_ = d.Close()
	if len(early) != 3 || !errors.Is(late, ErrMonitorExpired) || !errors.Is(late, messenger.ErrNotSent) || !errors.Is(late, messenger.ErrClosed) {
		t.Fatal("Close hook", early, late)
	}
	withdrawn := 0
	for _, err := range early {
		var unknown *messenger.OutcomeUnknownError
		switch {
		case errors.Is(err, ErrMonitorExpired) && errors.Is(err, messenger.ErrNotSent) && errors.Is(err, messenger.ErrClosed):
			withdrawn++
		case errors.As(err, &unknown) && !errors.Is(err, messenger.ErrNotSent) && errors.Is(err, messenger.ErrClosed):
		default:
			t.Fatal("report outcome across Close", err)
		}
	}
	if withdrawn < 2 {
		t.Fatal("queued sends were not withdrawn")
	}
	left := hooks.PendingSends()
	if left != 0 {
		t.Fatal("sends left registered", left)
	}
	if n := len(f.ReceivedReports()); n != 0 {
		t.Fatal("the MON received a report across Close", n)
	}
}

// TestMgrMonitorWaitsForAdmissionAndHonorsContext: Monitor returns a ctx
// error without consuming anything when no session is admitted in time.
func TestMgrMonitorWaitsForAdmissionAndHonorsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := daemontest.NewFakeMon(t)
		opts := mgrOptions(f)
		dial := opts.DialContext
		var connected atomic.Bool
		opts.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			if connected.Swap(true) {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return dial(ctx, network, addr)
		}
		d, err := Dial(context.Background(), opts)
		if err != nil {
			t.Fatal(err)
		}
		defer cleanuptest.Close(d)
		c := f.Next(t)
		first, err := d.Monitor(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		canceled, stop := context.WithCancel(context.Background())
		stop()
		if _, err := d.Monitor(canceled); !errors.Is(err, context.Canceled) {
			t.Fatal("canceled Monitor", err)
		}
		_ = c.Conn.Close()
		<-first.Done()
		// With redial blocked, Monitor must wait until its caller cancels.
		waiting, cancel := context.WithCancel(context.Background())
		defer cancel()
		result := make(chan error, 1)
		go func() { _, err := d.Monitor(waiting); result <- err }()
		synctest.Wait()
		select {
		case err := <-result:
			t.Fatal("Monitor returned before admission or cancellation", err)
		default:
		}
		cancel()
		synctest.Wait()
		select {
		case err := <-result:
			if !errors.Is(err, context.Canceled) {
				t.Fatal("waiting Monitor", err)
			}
		default:
			t.Fatal("cancellation did not release Monitor")
		}
	})
}

// TestCallerContentIsBoundedBeforeCopying walks the field list of the two
// MON send paths (SendBeacon and SendReport; see beaconLowerBound and
// mgr.MonMgrReportFrameSize) under a 64 KiB frame limit. Each collection
// gets 65,536 minimal elements and each byte field 8 MiB; every row must be
// refused as messenger.ErrLimitExceeded within its allocation bound, measured as heap
// bytes per call, so a collection the preflight does not count fails its
// row. A deduplicated option set is bounded by its distinct entries: 65,536
// or 1,048,576 distinct tags are refused within a bound set by the frame
// limit, not by their number, and 65,536 repeats of one tag are sent as the
// single tag at about the cost of one. Nothing refused reaches the MON.
func TestCallerContentIsBoundedBeforeCopying(t *testing.T) {
	f := daemontest.NewFakeMon(t)
	options := mgrOptions(f)
	options.MaxFrameSize = 64 << 10
	d, err := Dial(context.Background(), options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(d)
	f.Next(t)
	setup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	h, err := d.Monitor(setup)
	if err != nil {
		t.Fatal(err)
	}
	const many = 1 << 16
	big := strings.Repeat("x", 8<<20)
	digest := nativeTestDigest(t, "digest-empty")
	strs := func(n int, distinct bool) []string {
		out := make([]string, n)
		for i := range out {
			out[i] = "t"
			if distinct {
				out[i] = strconv.Itoa(i)
			}
		}
		return out
	}
	pairs := func(n int) map[string]string {
		m := make(map[string]string, n)
		for i := range n {
			m[strconv.Itoa(i)] = ""
		}
		return m
	}
	ipv4 := ceph.Address{Type: 2, Endpoint: netip.MustParseAddrPort("192.0.2.1:6800")}
	addresses := func(a ceph.Address) []ceph.Address {
		out := make([]ceph.Address, many)
		for i := range out {
			out[i] = a
		}
		return out
	}
	optionWith := func(o cephmaps.ModuleOption) []cephmaps.ModuleInfo {
		return []cephmaps.ModuleInfo{{Name: "m", Options: map[string]cephmaps.ModuleOption{"o": o}}}
	}
	options64k := make(map[string]cephmaps.ModuleOption, many)
	for i := range many {
		options64k[strconv.Itoa(i)] = cephmaps.ModuleOption{}
	}
	const small, setScratch = 64 << 10, 2 << 20
	type row struct {
		field    string
		send     func() error
		maxBytes uint64
	}
	beacon := func(b Beacon) func() error { return func() error { return h.SendBeacon(t.Context(), b) } }
	report := func(r MonReport) func() error { return func() error { return h.SendReport(t.Context(), r) } }
	rows := []row{
		{"beacon Addresses (no endpoint)", beacon(Beacon{Addresses: addresses(ceph.Address{Type: 2})}), small},
		{"beacon Addresses (IPv4)", beacon(Beacon{Addresses: addresses(ipv4)}), small},
		{"beacon Commands", beacon(Beacon{Commands: make([]cephmaps.MgrCommand, many)}), small},
		{"beacon Commands[].Help", beacon(Beacon{Commands: []cephmaps.MgrCommand{{Help: big}}}), small},
		{"beacon Metadata", beacon(Beacon{Metadata: pairs(many)}), small},
		{"beacon Metadata value", beacon(Beacon{Metadata: map[string]string{"k": big}}), small},
		{"beacon Services", beacon(Beacon{Services: pairs(many)}), small},
		{"beacon Modules", beacon(Beacon{Modules: make([]cephmaps.ModuleInfo, many)}), small},
		{"beacon Modules[].Name", beacon(Beacon{Modules: []cephmaps.ModuleInfo{{Name: big}}}), small},
		{"beacon Modules[].Options", beacon(Beacon{Modules: []cephmaps.ModuleInfo{{Name: "m", Options: options64k}}}), small},
		{"beacon option Description", beacon(Beacon{Modules: optionWith(cephmaps.ModuleOption{Description: big})}), small},
		{"beacon option EnumAllowed (distinct)", beacon(Beacon{Modules: optionWith(cephmaps.ModuleOption{EnumAllowed: strs(many, true)})}), setScratch},
		{"beacon option Tags (distinct)", beacon(Beacon{Modules: optionWith(cephmaps.ModuleOption{Tags: strs(many, true)})}), setScratch},
		{"beacon option Tags (1,048,576 distinct)", beacon(Beacon{Modules: optionWith(cephmaps.ModuleOption{Tags: strs(1<<20, true)})}), setScratch},
		{"beacon option SeeAlso (distinct)", beacon(Beacon{Modules: optionWith(cephmaps.ModuleOption{SeeAlso: strs(many, true)})}), setScratch},
		{"beacon option Tags entry", beacon(Beacon{Modules: optionWith(cephmaps.ModuleOption{Tags: []string{big}})}), small},
		{"beacon Clients", beacon(Beacon{Clients: make([]cephmaps.MgrClient, many)}), small},
		{"beacon Clients[].Name", beacon(Beacon{Clients: []cephmaps.MgrClient{{Name: big}}}), small},
		{"beacon Clients[].Addresses", beacon(Beacon{Clients: []cephmaps.MgrClient{{Name: "c", Addresses: addresses(ipv4)}}}), small},
		{"report HealthChecks", report(MonReport{Digest: digest, HealthChecks: make([]cephmgr.HealthCheck, many)}), small},
		{"report HealthChecks[].Summary", report(MonReport{Digest: digest, HealthChecks: []cephmgr.HealthCheck{{Code: "A", Summary: big}}}), small},
		{"report HealthChecks[].Detail", report(MonReport{Digest: digest, HealthChecks: []cephmgr.HealthCheck{{Code: "A", Detail: make([]string, many)}}}), small},
		{"report HealthChecks[].Detail line", report(MonReport{Digest: digest, HealthChecks: []cephmgr.HealthCheck{{Code: "A", Detail: []string{big}}}}), small},
		{"report ProgressEvents", report(MonReport{Digest: digest, ProgressEvents: make([]cephmgr.ProgressEvent, many)}), small},
		{"report ProgressEvents[].Message", report(MonReport{Digest: digest, ProgressEvents: []cephmgr.ProgressEvent{{ID: "p", Message: big}}}), small},
		{"report ServiceMap", report(MonReport{Digest: digest, ServiceMap: []byte(big)}), small},
		{"report Digest", report(MonReport{Digest: []byte(big)}), small},
	}
	for _, r := range rows {
		var err error
		bytes := alloctest.Bytes(10, func() { err = r.send() })
		if !errors.Is(err, messenger.ErrLimitExceeded) || !errors.Is(err, messenger.ErrNotSent) || strings.Count(err.Error(), messenger.ErrNotSent.Error()) != 1 {
			t.Errorf("%s: %v", r.field, err)
		}
		if bytes > r.maxBytes {
			t.Errorf("%s: refusing allocated %d bytes per call, bound %d", r.field, bytes, r.maxBytes)
		}
		t.Logf("%s: refused with %d bytes per call", r.field, bytes)
	}
	// Repeats of one tag fit after deduplication and are sent as that tag.
	repeated := Beacon{Modules: optionWith(cephmaps.ModuleOption{Tags: strs(many, false)})}
	ctx, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	bytes := alloctest.Bytes(10, func() {
		if err := h.SendBeacon(ctx, repeated); err != nil {
			t.Error("repeated tag beacon", err)
		}
	})
	if bytes > small {
		t.Errorf("65,536 repeats of one tag allocated %d bytes per call", bytes)
	}
	t.Logf("65,536 repeats of one tag: sent with %d bytes per call", bytes)
	single, err := maps.EncodeMgrBeacon(cephmaps.MgrBeacon{Modules: optionWith(cephmaps.ModuleOption{Tags: []string{"t"}})[:1]}, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	deduplicated, err := maps.EncodeMgrBeacon(cephmaps.MgrBeacon{Modules: repeated.Modules[:1]}, 1<<20)
	if err != nil || !slices.Equal(single.Front, deduplicated.Front) {
		t.Fatal("65,536 repeats of one tag did not encode as the single tag", err)
	}
	// A distinct final beacon fences every earlier send on this session.
	if err := h.SendBeacon(ctx, Beacon{Available: true}); err != nil {
		t.Fatal(err)
	}
	clienttest.WaitFor(t, ctx, "ordered final beacon", func() bool {
		f.Mu.Lock()
		defer f.Mu.Unlock()
		return len(f.Beacons) > 0 && f.Beacons[len(f.Beacons)-1].Available
	})
	f.Mu.Lock()
	n := len(f.Beacons)
	f.Mu.Unlock()
	if n != 11 {
		t.Fatalf("received %d beacons, want ten repeated-tag beacons and one marker", n)
	}
	if len(f.ReceivedReports()) != 0 {
		t.Fatal("refused report reached the MON")
	}
}
func waitBeaconCount(t *testing.T, f *daemontest.FakeMon, want int) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		f.Mu.Lock()
		n := len(f.Beacons)
		f.Mu.Unlock()
		if n >= want {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("received %d beacons, want at least %d", n, want)
		}
	}
}

// TestMgrBeaconLowerBoundNeverExceedsTheFrame: the early beacon bound
// never refuses a beacon whose encoding fits, duplicated set entries
// included.
func TestMgrBeaconLowerBoundNeverExceedsTheFrame(t *testing.T) {
	address := ceph.Address{Type: 2, Nonce: 7, Endpoint: netip.MustParseAddrPort("192.0.2.1:6800")}
	option := cephmaps.ModuleOption{Name: "o", DefaultValue: "d", EnumAllowed: []string{"a", "a", "bb"}, Tags: []string{"t", "t"}, SeeAlso: []string{"s"}}
	for name, b := range map[string]Beacon{
		"empty":     {},
		"populated": {Available: true, Addresses: []ceph.Address{address, address, {Type: 2}, {Type: 2, Endpoint: netip.MustParseAddrPort("[fd00::1]:6800")}}, Metadata: map[string]string{"a": "b"}, Services: map[string]string{"x": "y"}, Features: 9},
		"modules": {Modules: []cephmaps.ModuleInfo{{Name: "m", ErrorString: "e", Options: map[string]cephmaps.ModuleOption{"o": option, "p": {}}}, {Name: "m"}},
			Commands: []cephmaps.MgrCommand{{Command: "c", Help: "h", Module: "m", Permissions: "r", Flags: 1}},
			Clients:  []cephmaps.MgrClient{{Name: "c", Addresses: []ceph.Address{address}}, {Name: "b"}}},
	} {
		content := cephmaps.MgrBeacon{Available: b.Available, ServerAddresses: slices.Clone(b.Addresses), Features: b.Features, Metadata: b.Metadata, Services: b.Services, Name: "x", Modules: b.Modules, Commands: b.Commands}
		for _, c := range b.Clients {
			content.Clients = append(content.Clients, cephmaps.MgrClient{Name: c.Name, Addresses: slices.Clone(c.Addresses)})
		}
		m, err := maps.EncodeMgrBeacon(content, 1<<20)
		if err != nil {
			t.Fatal(name, err)
		}
		if bound, front := beaconLowerBound(b, len(content.Name)), uint64(len(m.Front)); bound > front {
			t.Errorf("%s: bound %d exceeds the %d-byte front", name, bound, front)
		}
	}
}
