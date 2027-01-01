package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
)

// These are observation intervals, not simultaneous cluster snapshots. MgrMap
// availability advertises a manager; it does not prove digest delivery or commit.
type pruneMgrState struct {
	Epoch      uint64 `json:"epoch"`
	ActiveName string `json:"active_name"`
	ActiveGID  uint64 `json:"active_gid"`
	Available  *bool  `json:"available"`
}
type pruneObservation struct {
	Kind     string               `json:"kind"`
	Started  time.Time            `json:"started"`
	Ended    time.Time            `json:"ended"`
	Deadline time.Time            `json:"deadline"`
	Error    string               `json:"error,omitempty"`
	Canceled bool                 `json:"canceled,omitempty"`
	Timeout  bool                 `json:"timeout"`
	Manager  *pruneMgrState       `json:"manager,omitempty"`
	Trim     *copyPurgedTrimState `json:"trim,omitempty"`
	// Daemon is the MGR a stop or start control named.
	Daemon string `json:"daemon,omitempty"`
	// PGMap, Status and Code are an active-MGR pg dump; Raw is its
	// unparsed reply, kept for the terminal sample and an undecodable one.
	PGMap  *prunePGMapState `json:"pgmap,omitempty"`
	Status string           `json:"status,omitempty"`
	Code   int32            `json:"code,omitempty"`
	Raw    json.RawMessage  `json:"raw,omitempty"`
}

// pruneTimeline retains all observations in completion order. Compare
// start, end and effective deadline to identify overlap and timeouts.
// Each start and stop identifies the MGR. A failed read has no manager
// state and cannot be interpreted as available=false. Manager, PG and
// OSDMap epochs are independent. Later cleanup and retry errors cannot
// replace the first failure.
//
// The prune verdict, pool cleanup receipt, fresh MON observation after
// restart, fixture teardown and readiness for a later test each need
// separate evidence. If the PGMap shows a purge while the snapshot stays
// queued, inspect the MON's digest commit and prune decision directly.
type pruneTimeline struct {
	Deadline     time.Time          `json:"deadline"`
	Observations []pruneObservation `json:"observations"`
	FirstFailure *pruneObservation  `json:"first_failure,omitempty"`
	// PGMaps are the bracketed active-MGR PGMap samples (pruneSamplePGMap),
	// apart from Observations; their errors do not set FirstFailure.
	PGMaps  []prunePGMapSample `json:"pgmap_samples"`
	Verdict string             `json:"verdict"`
	Cleanup *poolReceipt       `json:"pool_cleanup,omitempty"`
	mu      sync.Mutex
}

func (p *pruneTimeline) record(o pruneObservation) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.Observations = append(p.Observations, o)
	if o.Error != "" && p.FirstFailure == nil {
		p.FirstFailure = &o
	}
}
func pruneRead(ctx context.Context, kind string, bound time.Duration, read func(context.Context, *pruneObservation) error) pruneObservation {
	ctx, cancel := context.WithTimeout(ctx, bound)
	defer cancel()
	o := pruneObservation{Kind: kind, Started: time.Now().UTC()}
	o.Deadline, _ = ctx.Deadline()
	err := read(ctx, &o)
	o.Ended = time.Now().UTC()
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		o.Error = err.Error()
		o.Manager = nil
		o.Canceled = errors.Is(err, context.Canceled)
	}
	o.Timeout = ctx.Err() == context.DeadlineExceeded
	return o
}

// The sampler is independent of the PG oracle, so a slow or failed PG read
// cannot suppress MgrMap observations. stop joins it before receipt serialization.
func (p *pruneTimeline) sampleManagers(ctx context.Context, bound, cadence time.Duration, read func(context.Context, *pruneObservation) error) func() {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			o := pruneRead(ctx, "mgr-map", bound, read)
			// A caller stopping the sampler is not a new diagnostic failure.
			if ctx.Err() == context.Canceled && o.Canceled {
				return
			}
			p.record(o)
			timer := time.NewTimer(cadence)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	}()
	return func() { cancel(); <-done }
}
func readPruneManager(ctx context.Context, c *control.Client, o *pruneObservation) error {
	raw, err := c.MonCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"mgr dump","format":"json"}`)})
	if err != nil {
		return err
	}
	var state pruneMgrState
	if err := json.Unmarshal(raw.Data, &state); err != nil {
		return err
	}
	if state.Epoch == 0 || state.Available == nil || (*state.Available && (state.ActiveName == "" || state.ActiveGID == 0)) {
		return fmt.Errorf("mgr dump lacks epoch or advertised availability")
	}
	o.Manager = &state
	return nil
}

// prunePGMapState is the active MGR's PGMap as `pg dump` with dumpcontents
// "all" returns it (pinned Ceph v20.2.4): DaemonServer::_handle_command wraps
// the dump in an object with "pg_ready", PGMap::dump_basic gives version,
// stamp and last_osdmap_epoch, and PGMap::dump_pg_stats gives one row per PG
// with pg_stat_t::dump's fields (src/mgr/DaemonServer.cc, src/mon/PGMap.cc,
// src/osd/osd_types.cc). The dump is the MGR's own map: it is not the MON's
// committed MgrStat digest, and neither a row nor pg_ready=true proves that
// the newest OSD report reached it.
//
// Asking for both summary and pgs would return only the summary. A brief
// dump omits the purge intervals. ClusterState::ingest_pgstats stages OSD
// reports and send_report applies them before encoding the digest. Compare
// the owned PG's reported_seq and reported_epoch across samples, alongside
// its state, acting primary and purged_snaps expanded to snapshot IDs.
type prunePGMapState struct {
	Ready           bool   `json:"pg_ready"`
	Version         uint64 `json:"version"`
	Stamp           string `json:"stamp"`
	LastOSDMapEpoch uint64 `json:"last_osdmap_epoch"`
	// PG is the owned PG's row, nil when the PGMap has none.
	PG *prunePGStat `json:"pg"`
}
type prunePGStat struct {
	PGID          string   `json:"pgid"`
	State         string   `json:"state"`
	ReportedEpoch uint64   `json:"reported_epoch"`
	ReportedSeq   uint64   `json:"reported_seq"`
	ActingPrimary int64    `json:"acting_primary"`
	PurgedSnaps   []uint64 `json:"purged_snaps"`
}

// prunePGMapSnapLimit bounds the snap ids one purged interval may expand to;
// the owned pool allocates two.
const prunePGMapSnapLimit = 4096

// parsePrunePGMap decodes a JSON pg dump and selects the row of pgid. A
// missing pg_ready, version or pg_stats array, a repeated PG row or an
// undecodable purged interval is an error, never an empty map.
func parsePrunePGMap(raw []byte, pgid string) (prunePGMapState, error) {
	var doc struct {
		Ready *bool `json:"pg_ready"`
		Map   *struct {
			Version         *uint64 `json:"version"`
			Stamp           string  `json:"stamp"`
			LastOSDMapEpoch uint64  `json:"last_osdmap_epoch"`
			Stats           *[]struct {
				PGID          string `json:"pgid"`
				State         string `json:"state"`
				ReportedEpoch uint64 `json:"reported_epoch"`
				ReportedSeq   uint64 `json:"reported_seq"`
				ActingPrimary int64  `json:"acting_primary"`
				Purged        []struct {
					Start  string `json:"start"`
					Length string `json:"length"`
				} `json:"purged_snaps"`
			} `json:"pg_stats"`
		} `json:"pg_map"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return prunePGMapState{}, err
	}
	if doc.Ready == nil || doc.Map == nil || doc.Map.Version == nil || doc.Map.Stats == nil {
		return prunePGMapState{}, errors.New("pg dump lacks pg_ready, the PGMap version or its pg_stats")
	}
	state := prunePGMapState{Ready: *doc.Ready, Version: *doc.Map.Version, Stamp: doc.Map.Stamp, LastOSDMapEpoch: doc.Map.LastOSDMapEpoch}
	for _, row := range *doc.Map.Stats {
		if row.PGID != pgid {
			continue
		}
		if state.PG != nil {
			return prunePGMapState{}, fmt.Errorf("pg dump repeats PG %s", pgid)
		}
		stat := &prunePGStat{PGID: row.PGID, State: row.State, ReportedEpoch: row.ReportedEpoch, ReportedSeq: row.ReportedSeq, ActingPrimary: row.ActingPrimary, PurgedSnaps: []uint64{}}
		for _, interval := range row.Purged {
			// snapid_t streams in hexadecimal (src/include/object.h).
			start, err := strconv.ParseUint(interval.Start, 16, 64)
			if err != nil {
				return prunePGMapState{}, fmt.Errorf("purged interval start %q: %w", interval.Start, err)
			}
			length, err := strconv.ParseUint(interval.Length, 16, 64)
			if err != nil || length == 0 || length > prunePGMapSnapLimit-uint64(len(stat.PurgedSnaps)) || start+length < start {
				return prunePGMapState{}, fmt.Errorf("purged interval %q~%q is not a bounded interval", interval.Start, interval.Length)
			}
			for id := start; id < start+length; id++ {
				stat.PurgedSnaps = append(stat.PurgedSnaps, id)
			}
		}
		state.PG = stat
	}
	return state, nil
}

// prunePGMapSample is one active-MGR pg dump bracketed by MON MgrMap reads.
// The client does not report which MGR answered, so the read is attributed
// to an MGR only when both brackets read the same available map: the same
// epoch and active GID. A failed bracket, a map change or an unavailable map
// leaves it unattributed. Before an available map, no pg dump is sent, so a
// stopped or starting MGR is not reported as a failed read.
type prunePGMapSample struct {
	Label      string            `json:"label"`
	Before     pruneObservation  `json:"before"`
	Read       *pruneObservation `json:"read,omitempty"`
	After      *pruneObservation `json:"after,omitempty"`
	Attributed bool              `json:"attributed"`
}

func (p *pruneTimeline) recordPGMap(s prunePGMapSample) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.PGMaps = append(p.PGMaps, s)
}

// pruneSamplePGMap takes one bracketed sample. manager reads the MgrMap and
// dump sends the pg dump; keepRaw keeps the reply of a decodable dump too.
func pruneSamplePGMap(ctx context.Context, label, pgid string, keepRaw bool, manager func(context.Context, *pruneObservation) error, dump func(context.Context) (ceph.Result, error)) prunePGMapSample {
	s := prunePGMapSample{Label: label, Before: pruneRead(ctx, "mgr-map", 2*time.Second, manager)}
	if s.Before.Manager == nil || !*s.Before.Manager.Available {
		return s
	}
	read := pruneRead(ctx, "mgr-pgmap", 5*time.Second, func(ctx context.Context, o *pruneObservation) error {
		r, err := dump(ctx)
		o.Status, o.Code = r.Message, r.Code
		if err != nil {
			return err
		}
		state, err := parsePrunePGMap(r.Data, pgid)
		if err != nil || keepRaw {
			o.Raw = json.RawMessage(r.Data)
			if !json.Valid(r.Data) {
				o.Raw, _ = json.Marshal(string(r.Data))
			}
		}
		if err != nil {
			return err
		}
		o.PGMap = &state
		return nil
	})
	if read.Error != "" {
		read.PGMap = nil
	}
	after := pruneRead(ctx, "mgr-map", 2*time.Second, manager)
	s.Read, s.After = &read, &after
	b, a := s.Before.Manager, after.Manager
	s.Attributed = a != nil && *a.Available && a.Epoch == b.Epoch && a.ActiveGID == b.ActiveGID
	return s
}

// samplePGMaps records a bracketed sample at each cadence until stop, like
// sampleManagers and independent of the PG oracle.
func (p *pruneTimeline) samplePGMaps(ctx context.Context, cadence time.Duration, sample func(context.Context) prunePGMapSample) func() {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			s := sample(ctx)
			// A sample cut short by stop is not retained as a failed read.
			if ctx.Err() == context.Canceled {
				return
			}
			p.recordPGMap(s)
			timer := time.NewTimer(cadence)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	}()
	return func() { cancel(); <-done }
}

func readPrunePGMap(ctx context.Context, c *control.Client) (ceph.Result, error) {
	return c.MgrCommand(ctx, ceph.Command{JSON: []byte(`{"prefix":"pg dump","dumpcontents":["all"],"format":"json"}`)})
}

// A delayed/missing reply must not outlive its per-read or enclosing deadline.
// An explicit unavailable map is data, whereas a timeout has no map at all.
func TestPruneTimelineBoundsAndRetainsFirstFailure(t *testing.T) {
	synctest.Test(t, testPruneTimelineBoundsAndRetainsFirstFailure)
}

func testPruneTimelineBoundsAndRetainsFirstFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	p := &pruneTimeline{}
	unavailable := false
	p.record(pruneRead(ctx, "mgr-map", time.Second, func(ctx context.Context, o *pruneObservation) error {
		o.Manager = &pruneMgrState{Epoch: 7, Available: &unavailable}
		return nil
	}))
	blocked := func(ctx context.Context, o *pruneObservation) error { <-ctx.Done(); return ctx.Err() }
	p.record(pruneRead(ctx, "mgr-map", 5*time.Millisecond, blocked))
	p.record(pruneRead(ctx, "pruned", time.Second, func(ctx context.Context, o *pruneObservation) error {
		<-ctx.Done()
		o.Manager = &pruneMgrState{Epoch: 8, Available: &unavailable}
		return nil // a late successful callback is still past the read deadline.
	}))
	if len(p.Observations) != 3 || p.Observations[0].Error != "" || p.Observations[0].Manager == nil || *p.Observations[0].Manager.Available || p.Observations[1].Manager != nil || !p.Observations[1].Timeout || !p.Observations[2].Timeout || p.Observations[2].Manager != nil || p.FirstFailure.Kind != "mgr-map" {
		t.Fatalf("lost explicit unavailable, timeout or first failure: %+v", p)
	}
	parentDeadline, _ := ctx.Deadline()
	if p.Observations[2].Deadline.After(parentDeadline) {
		t.Fatal("read exceeded enclosing deadline")
	}
	if _, err := json.Marshal(p); err != nil {
		t.Fatal(err)
	}
}
func TestPruneManagerSamplerRunsDuringBlockedTrim(t *testing.T) {
	synctest.Test(t, testPruneManagerSamplerRunsDuringBlockedTrim)
}

func testPruneManagerSamplerRunsDuringBlockedTrim(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	p := &pruneTimeline{}
	observed := make(chan struct{}, 8)
	stop := p.sampleManagers(ctx, 20*time.Millisecond, time.Millisecond, func(ctx context.Context, o *pruneObservation) error {
		select {
		case observed <- struct{}{}:
		default:
		}
		return nil
	})
	trim := pruneRead(ctx, "pruned", 100*time.Millisecond, func(ctx context.Context, o *pruneObservation) error {
		for i := 0; i < 3; i++ {
			select {
			case <-observed:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	})
	stop()
	stop() // cleanup may join an already stopped sampler.
	if trim.Error != "" || len(p.Observations) < 2 {
		t.Fatalf("MGR sampling blocked behind trim: %+v", p)
	}
	for _, o := range p.Observations {
		if o.Error != "" {
			t.Fatal("normal stop became a failure", o)
		}
	}
}

// The PGMap sample keeps the owned PG's row of a full dump and refuses the
// shapes that would read as an empty or partial map.
func TestParsePrunePGMap(t *testing.T) {
	row := func(pgid, purged string) string {
		return `{"pgid":"` + pgid + `","version":"9'4","reported_seq":41,"reported_epoch":268,"state":"active+clean","up":[1,0,2],"acting":[1,0,2],"up_primary":1,"acting_primary":1,"purged_snaps":[` + purged + `]}`
	}
	dump := func(ready string, rows ...string) []byte {
		return []byte(`{"pg_ready":` + ready + `,"pg_map":{"version":604,"stamp":"2026-11-22T22:17:47.014+0000","last_osdmap_epoch":268,"last_pg_scan":0,"pg_stats_sum":{},"pg_stats":[` + strings.Join(rows, ",") + `],"pool_stats":[],"osd_stats":[]}}`)
	}
	got, err := parsePrunePGMap(dump("true", row("1.0", ""), row("32.0", `{"start":"2","length":"1"},{"start":"a","length":"2"}`)), "32.0")
	want := prunePGMapState{Ready: true, Version: 604, Stamp: "2026-11-22T22:17:47.014+0000", LastOSDMapEpoch: 268, PG: &prunePGStat{PGID: "32.0", State: "active+clean", ReportedEpoch: 268, ReportedSeq: 41, ActingPrimary: 1, PurgedSnaps: []uint64{2, 10, 11}}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("owned row %+v %+v, want %+v", got, got.PG, want.PG)
	}
	if got, err := parsePrunePGMap(dump("false", row("1.0", "")), "32.0"); err != nil || got.Ready || got.PG != nil || got.Version != 604 {
		t.Fatalf("a map without the owned row must decode with no row: %+v %v", got, err)
	}
	if got, err := parsePrunePGMap(dump("true", row("32.0", "")), "32.0"); err != nil || got.PG == nil || got.PG.PurgedSnaps == nil || len(got.PG.PurgedSnaps) != 0 {
		t.Fatalf("an empty purge set must stay an empty list: %+v %v", got, err)
	}
	for name, raw := range map[string][]byte{
		"no pg_ready":   []byte(`{"pg_map":{"version":1,"pg_stats":[]}}`),
		"summary only":  []byte(`{"pg_ready":true,"pg_map":{"version":1,"stamp":"x","last_osdmap_epoch":3,"pg_stats_sum":{}}}`),
		"no version":    []byte(`{"pg_ready":true,"pg_map":{"pg_stats":[]}}`),
		"no pg_map":     []byte(`{"pg_ready":true}`),
		"repeated row":  dump("true", row("32.0", ""), row("32.0", "")),
		"bad start":     dump("true", row("32.0", `{"start":"head","length":"1"}`)),
		"empty length":  dump("true", row("32.0", `{"start":"2","length":"0"}`)),
		"unbounded":     dump("true", row("32.0", `{"start":"2","length":"100000"}`)),
		"wrapping":      dump("true", row("32.0", `{"start":"ffffffffffffffff","length":"2"}`)),
		"not json":      []byte(`pg dump`),
		"plain listing": []byte(`version 604`),
	} {
		if got, err := parsePrunePGMap(raw, "32.0"); err == nil {
			t.Errorf("%s: decoded %+v", name, got)
		}
	}
}

// A sample sends the dump only under an advertised available MGR, is
// attributed only when both brackets read the same available map, and keeps
// the raw reply of the terminal or an undecodable read.
func TestPruneSamplePGMapBracketsAndAttribution(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	yes, no := true, false
	maps := func(states ...pruneMgrState) func(context.Context, *pruneObservation) error {
		i := 0
		return func(ctx context.Context, o *pruneObservation) error {
			s := states[min(i, len(states)-1)]
			i++
			if s.Epoch == 0 {
				return errors.New("mon read failed")
			}
			o.Manager = &s
			return nil
		}
	}
	active := pruneMgrState{Epoch: 7, ActiveName: "a", ActiveGID: 4100, Available: &yes}
	other := pruneMgrState{Epoch: 8, ActiveName: "b", ActiveGID: 4200, Available: &yes}
	down := pruneMgrState{Epoch: 9, Available: &no}
	good := []byte(`{"pg_ready":true,"pg_map":{"version":5,"stamp":"s","last_osdmap_epoch":3,"pg_stats":[{"pgid":"3.0","state":"active+clean","reported_seq":2,"reported_epoch":3,"acting_primary":0,"purged_snaps":[{"start":"4","length":"1"}]}]}}`)
	sent := 0
	dump := func(data []byte, err error) func(context.Context) (ceph.Result, error) {
		return func(context.Context) (ceph.Result, error) {
			sent++
			return ceph.Result{Data: data, Message: "status"}, err
		}
	}

	if s := pruneSamplePGMap(ctx, "prune", "3.0", false, maps(down), dump(good, nil)); s.Read != nil || s.After != nil || s.Attributed || sent != 0 {
		t.Fatalf("an unavailable map must not send a dump: %+v", s)
	}
	if s := pruneSamplePGMap(ctx, "prune", "3.0", false, maps(pruneMgrState{}), dump(good, nil)); s.Read != nil || s.Before.Error == "" || sent != 0 {
		t.Fatalf("a failed bracket must not send a dump: %+v", s)
	}
	s := pruneSamplePGMap(ctx, "prune", "3.0", false, maps(active, active), dump(good, nil))
	if !s.Attributed || s.Read == nil || s.Read.Error != "" || s.Read.PGMap == nil || s.Read.PGMap.PG == nil || !reflect.DeepEqual(s.Read.PGMap.PG.PurgedSnaps, []uint64{4}) || s.Read.Raw != nil || s.Read.Status != "status" {
		t.Fatalf("a stable bracket must attribute the decoded dump without its raw reply: %+v %+v", s, s.Read)
	}
	if s := pruneSamplePGMap(ctx, "terminal", "3.0", true, maps(active, active), dump(good, nil)); !json.Valid(s.Read.Raw) || len(s.Read.Raw) != len(good) {
		t.Fatalf("the terminal sample must keep the raw reply: %+v", s.Read)
	}
	for name, after := range map[string]pruneMgrState{"changed": other, "unavailable": down, "failed": {}} {
		if s := pruneSamplePGMap(ctx, "prune", "3.0", false, maps(active, after), dump(good, nil)); s.Attributed || s.Read.PGMap == nil {
			t.Fatalf("%s closing bracket must leave the decoded dump unattributed: %+v", name, s)
		}
	}
	s = pruneSamplePGMap(ctx, "prune", "3.0", false, maps(active, active), dump([]byte("not json"), nil))
	if s.Read.Error == "" || s.Read.PGMap != nil || !json.Valid(s.Read.Raw) || string(s.Read.Raw) != `"not json"` {
		t.Fatalf("an undecodable reply must be an error that keeps the reply: %+v", s.Read)
	}
	s = pruneSamplePGMap(ctx, "prune", "3.0", false, maps(active, active), dump(nil, errors.New("mgr session refused")))
	if s.Read.Error != "mgr session refused" || s.Read.PGMap != nil || s.After == nil {
		t.Fatalf("a failed dump must keep its error and still close the bracket: %+v", s)
	}
}

// Stopping the PGMap sampler joins it, and a sample cut short by the stop is
// not recorded.
func TestPrunePGMapSamplerStops(t *testing.T) {
	synctest.Test(t, testPrunePGMapSamplerStops)
}

func testPrunePGMapSamplerStops(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	p := &pruneTimeline{}
	taken := make(chan struct{})
	calls := 0
	stop := p.samplePGMaps(ctx, time.Millisecond, func(ctx context.Context) prunePGMapSample {
		// The sampler calls sample from its one goroutine only.
		if calls++; calls == 1 {
			return prunePGMapSample{Label: "prune"}
		}
		close(taken)
		<-ctx.Done()
		return prunePGMapSample{Label: "cut"}
	})
	select {
	case <-taken:
	case <-ctx.Done():
		t.Fatal("sampler did not start another read", ctx.Err())
	}
	stop()
	stop()
	if len(p.PGMaps) != 1 || p.PGMaps[0].Label != "prune" {
		t.Fatalf("sampler records %+v", p.PGMaps)
	}
}
