package main

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

const (
	rbdJournalFencedHoldSelector        = "^TestCephRBDJournalFencedHoldIntegration$"
	rbdJournalErasureFencedHoldSelector = "^TestCephRBDJournalErasureFencedHoldIntegration$"
	rbdJournalRestartBeforeDownSelector = "^TestCephRBDJournalPrimaryRestartBeforeDownIntegration$"

	rbdJournalFencedPendingSelector            = "^TestCephRBDJournalFencedPendingHoldIntegration$"
	rbdJournalErasureFencedPendingSelector     = "^TestCephRBDJournalErasureFencedPendingHoldIntegration$"
	rbdJournalErasureRestartBeforeDownSelector = "^TestCephRBDJournalErasurePrimaryRestartBeforeDownIntegration$"

	rbdJournalErasureRollbackSelector      = "^TestCephRBDJournalErasureRollbackIntegration$"
	rbdJournalErasureFencedSpreadSelector  = "^TestCephRBDJournalErasureFencedSpreadIntegration$"
	rbdJournalFencedBetweenSelector        = "^TestCephRBDJournalFencedBetweenIntegration$"
	rbdJournalErasureFencedBetweenSelector = "^TestCephRBDJournalErasureFencedBetweenIntegration$"
)

// The fenced-hold, fenced pending and pre-down restart sequences are
// admitted only under their exact selectors on three BlueStore OSDs, each
// with its own actions; only the erasure-coded cells get the erasure-coded
// journal pool, and their fixture-own actions are admitted in no other
// sequence.
func TestRBDJournalFencedSelectorsAreExclusive(t *testing.T) {
	three := map[string]string{"CEPH_MSGR_TEST_OSD": "1", "CEPH_MSGR_TEST_RBD": "1", "CEPH_MSGR_TEST_OSD_REPLICAS": "3", "CEPH_MSGR_TEST_OSD_STORE": "bluestore"}
	one := map[string]string{"CEPH_MSGR_TEST_OSD": "1", "CEPH_MSGR_TEST_RBD": "1"}
	token := strings.Repeat("a1", 16)
	for selector, want := range map[string][]string{rbdJournalFencedHoldSelector: rbdJournalFencedHoldActions, rbdJournalErasureFencedHoldSelector: rbdJournalErasureFencedHoldActions,
		rbdJournalRestartBeforeDownSelector: rbdJournalPrimaryRestartBeforeDownActions, rbdJournalFencedPendingSelector: rbdJournalFencedHoldActions,
		rbdJournalErasureFencedPendingSelector: rbdJournalErasureFencedHoldActions, rbdJournalErasureRestartBeforeDownSelector: rbdJournalPrimaryRestartBeforeDownActions,
		rbdJournalFencedBetweenSelector: rbdJournalFencedHoldActions, rbdJournalErasureFencedBetweenSelector: rbdJournalErasureFencedHoldActions,
		rbdJournalErasureRollbackSelector: rbdJournalPrimaryRestartBeforeDownActions, rbdJournalErasureFencedSpreadSelector: rbdJournalErasureFencedHoldActions} {
		p, err := rbdJournalProfile(t, three, selector)
		if err != nil || p.testRun != selector || p.rbdReplicas() != "3" || p.osdTopology().poolSize != 3 || !slices.Equal(rbdJournalActionsFor(p), want) ||
			!slices.Equal(rbdLockActionsFor(p), rbdLockActions) {
			t.Fatal("selector admission differs", selector, p.testRun, err)
		}
		erasure := selector == rbdJournalErasureFencedHoldSelector || selector == rbdJournalErasureFencedPendingSelector || selector == rbdJournalErasureRestartBeforeDownSelector ||
			selector == rbdJournalErasureFencedBetweenSelector || selector == rbdJournalErasureRollbackSelector || selector == rbdJournalErasureFencedSpreadSelector
		if p.rbdJournalErasure() != erasure || (rbdJournalPlanOf(token, p).JournalPool != "") != erasure {
			t.Fatal("erasure-coded journal pool selection differs", selector)
		}
		beforeDown := selector == rbdJournalRestartBeforeDownSelector || selector == rbdJournalErasureRestartBeforeDownSelector || selector == rbdJournalErasureRollbackSelector
		if p.rbdJournalFencedSequence() == beforeDown || p.rbdJournalBeforeDownSequence() != beforeDown ||
			p.rbdJournalAlignedSequence() != (erasure && !beforeDown) {
			t.Fatal("fenced-sequence classification differs", selector)
		}
		if _, err := rbdJournalProfile(t, one, selector); err == nil {
			t.Fatal("selector admitted on one OSD", selector)
		}
		if _, err := rbdJournalProfile(t, three, strings.TrimSuffix(selector, "$")); err == nil {
			t.Fatal("widened selector admitted", selector)
		}
	}
	for selector, want := range map[string][]rbdJournalHeldAwait{
		rbdJournalFencedHoldSelector:               {{"journal_data.3.ab.0", true}},
		rbdJournalErasureFencedHoldSelector:        {{"journal_data.3.ab.0", true}},
		rbdJournalRestartBeforeDownSelector:        {{"journal_data.3.ab.0", true}, {"journal_data.3.ab.1", false}},
		rbdJournalErasureRestartBeforeDownSelector: {{"journal_data.3.ab.0", true}, {"journal_data.3.ab.1", false}},
		rbdJournalFencedPendingSelector:            {{"journal_data.3.ab.0", true}, {"journal_data.3.ab.1", true}, {"journal_data.3.ab.2", true}},
		rbdJournalErasureFencedPendingSelector:     {{"journal_data.3.ab.0", true}, {"journal_data.3.ab.1", true}, {"journal_data.3.ab.2", true}},
		rbdJournalErasureRollbackSelector:          {{"journal_data.3.ab.0", true}, {"journal_data.3.ab.1", false}},
		rbdJournalErasureFencedSpreadSelector:      {{"journal_data.3.ab.0", true}},
		rbdJournalFencedBetweenSelector:            {{"journal_data.3.ab.0", true}},
		rbdJournalErasureFencedBetweenSelector:     {{"journal_data.3.ab.0", true}},
	} {
		p, err := rbdJournalProfile(t, three, selector)
		if got := rbdJournalHeldAwaited(p, 3, "ab"); err != nil || !slices.Equal(got, want) {
			t.Fatal("awaited held operations differ", selector, got, err)
		}
	}
	for _, action := range []string{"fence", "align-primary", "keep-up", "observe-primary-dead"} {
		for _, actions := range [][]string{rbdJournalActions, rbdJournalLostAppendActions, rbdJournalForcedBreakActions, rbdJournalReplicaHoldActions, rbdJournalPrimaryRestartActions,
			rbdJournalDeadPrimaryActions, rbdJournalPendingHoldActions} {
			for next := 0; next <= len(actions); next++ {
				if _, _, err := parseRBDJournalRequest(actions, []string{"7", token, action}, token, 6, next); err == nil {
					t.Fatal("fixture-own action admitted in another sequence", action, next)
				}
			}
		}
	}
	if rbdJournalReadOnly("fence") || rbdJournalReadOnly("align-primary") || rbdJournalReadOnly("keep-up") || !rbdJournalReadOnly("observe-primary-dead") ||
		rbdJournalBlocklisted("fence") || !rbdJournalBlocklisted("observe-fenced") {
		t.Fatal("action classification differs")
	}
	plan := rbdJournalPlan{Image: "img", Pool: "pool", JournalPool: "pool2"}
	for action, want := range map[string]string{"fence": "img:osd-blocklist", "align-primary": "pool2:primary-temp,acting-primary", "keep-up": "pool:osd-nodown"} {
		if got := rbdJournalTarget(plan, action); got != want {
			t.Fatal("action target differs", action, got)
		}
	}
}

func TestRBDJournalOSDInfoDecoder(t *testing.T) {
	dump := `{"fsid":"f","epoch":41,"osds":[{"osd":0,"up":1,"state":["exists","up","nodown"],"up_from":38,"down_at":37,` +
		`"public_addrs":{"addrvec":[{"type":"v2","addr":"10.0.0.10:6802","nonce":3400},{"type":"v1","addr":"10.0.0.10:6803","nonce":3400}]}},` +
		`{"osd":1,"up":0,"state":["exists"],"up_from":5,"down_at":40,"public_addrs":{"addrvec":[]}}]}`
	info, err := decodeRBDJournalOSDInfo("f", 0, []byte(dump))
	if err != nil || info.Epoch != 41 || info.OSD != 0 || !info.Up || !slices.Equal(info.State, []string{"exists", "up", "nodown"}) || info.UpFrom != 38 || info.DownAt != 37 ||
		info.Address != "v2:10.0.0.10:6802/3400" || !slices.Equal(info.Down, []int{1}) {
		t.Fatal("OSDMap entry projection differs", info, err)
	}
	for name, data := range map[string]string{"another cluster": strings.Replace(dump, `"fsid":"f"`, `"fsid":"g"`, 1), "no epoch": strings.Replace(dump, `"epoch":41`, `"epoch":0`, 1),
		"not JSON": "{", "no OSDs": `{"fsid":"f","epoch":41,"osds":[]}`} {
		if _, err := decodeRBDJournalOSDInfo("f", 0, []byte(data)); err == nil {
			t.Fatal("OSDMap entry accepted:", name)
		}
	}
	if _, err := decodeRBDJournalOSDInfo("f", 2, []byte(dump)); err == nil {
		t.Fatal("an OSD the map does not list accepted")
	}
}

// fakeRBDJournalFence is a cluster whose MON lists blocks and whose OSDMap is
// at epoch. The primary of each PG in pgs has the map of that epoch, and gets
// the newest one only when it is made to fetch it.
type fakeRBDJournalFence struct {
	blocks  []mdsSessionsBlock
	epoch   uint32
	pgs     map[string]uint32
	added   []string
	refuse  bool
	ignored bool
	// fetching replaces the effect of a map request.
	fetching func(ctx context.Context, pgid string) error
	// begun is the time of the blocklist command. steps are what followed
	// it, each with the time since then.
	begun time.Time
	steps []string
}

func (f *fakeRBDJournalFence) step(what string) {
	f.steps = append(f.steps, what+" "+time.Since(f.begun).String())
}

func (f *fakeRBDJournalFence) ops() rbdJournalFenceOps {
	return rbdJournalFenceOps{
		blocklist: func(context.Context) ([]mdsSessionsBlock, error) { return slices.Clone(f.blocks), nil },
		add: func(_ context.Context, address string) error {
			if f.refuse {
				return errors.New("refused")
			}
			f.begun = time.Now()
			f.added = append(f.added, address)
			if !f.ignored {
				f.blocks = append(f.blocks, mdsSessionsBlock{Address: address, Until: "later"})
				f.epoch++
			}
			return nil
		},
		fetch: func(ctx context.Context, pgid string) error {
			f.step("fetch " + pgid)
			if f.fetching != nil {
				return f.fetching(ctx, pgid)
			}
			f.pgs[pgid] = f.epoch
			return nil
		},
		held: rbdJournalHeldOps{
			down: func(context.Context) (uint32, []int, error) { return f.epoch, []int{}, nil },
			query: func(_ context.Context, pgid string) (rbdJournalPGQuery, error) {
				f.step("query " + pgid)
				return rbdJournalPGQuery{State: "active+clean", Epoch: f.pgs[pgid]}, nil
			},
			inFlight: func(_ context.Context, osd int) ([]rbdJournalHeldOp, error) {
				f.step("ops")
				return []rbdJournalHeldOp{{OSD: osd, Client: "client.9", Transaction: 4}}, nil
			},
		},
		bound: 50 * time.Millisecond, pause: time.Millisecond,
	}
}

func TestRBDJournalFenceAddress(t *testing.T) {
	synctest.Test(t, testRBDJournalFenceAddress)
}

func testRBDJournalFenceAddress(t *testing.T) {
	ctx := context.Background()
	f := &fakeRBDJournalFence{epoch: 30, pgs: map[string]uint32{"3.0": 30}}
	r, err := rbdJournalFenceAddress(ctx, "10.0.0.11:0/7", 0, "3.0", nil, f.ops())
	if err != nil || !slices.Equal(f.added, []string{"10.0.0.11:0/7"}) || !slices.Equal(r.Commands, []string{"osd blocklist add 10.0.0.11:0/7"}) || len(r.BlocklistBefore) != 0 ||
		len(r.Blocklist) != 1 || r.Epoch != 31 || r.PGEpoch != 31 || r.Polls != 2 || len(r.Ops) != 1 || r.Ops[0].OSD != 0 {
		t.Fatal("fence differs", r, err)
	}
	for name, f := range map[string]*fakeRBDJournalFence{
		"blocklisted before":   {blocks: []mdsSessionsBlock{{Address: "10.0.0.11:0/7"}}, epoch: 30, pgs: map[string]uint32{"3.0": 31}},
		"command refused":      {epoch: 30, pgs: map[string]uint32{"3.0": 31}, refuse: true},
		"MON lists no entry":   {epoch: 30, pgs: map[string]uint32{"3.0": 31}, ignored: true},
		"PG never has the map": {epoch: 30, pgs: map[string]uint32{"3.0": 30}, fetching: func(context.Context, string) error { return nil }},
	} {
		if _, err := rbdJournalFenceAddress(ctx, "10.0.0.11:0/7", 0, "3.0", nil, f.ops()); err == nil {
			t.Fatal("fence accepted:", name)
		}
		if name == "blocklisted before" && len(f.added) != 0 {
			t.Fatal("an address blocklisted before was blocklisted again")
		}
	}
	if _, err := rbdJournalFenceAddress(ctx, "", 0, "3.0", nil, (&fakeRBDJournalFence{}).ops()); err == nil {
		t.Fatal("a fence without an address accepted")
	}
}

// The primary of each PG that has an older map is asked to fetch the new one
// before the fence pauses, and one that has it is not asked.
func TestRBDJournalFenceRequestsTheMapBeforeItWaits(t *testing.T) {
	for name, c := range map[string]struct {
		journal, other uint32
		want           []string
	}{
		"both have an older map": {30, 30, []string{"query 3.0 0s", "fetch 3.0 0s", "query 3.0 1ms", "query 4.1 1ms", "fetch 4.1 1ms", "query 4.1 2ms", "ops 2ms"}},
		"only the journal PG":    {30, 31, []string{"query 3.0 0s", "fetch 3.0 0s", "query 3.0 1ms", "query 4.1 1ms", "ops 1ms"}},
		"only the other PG":      {31, 30, []string{"query 3.0 0s", "query 4.1 0s", "fetch 4.1 0s", "query 4.1 1ms", "ops 1ms"}},
		"both have the map":      {31, 31, []string{"query 3.0 0s", "query 4.1 0s", "ops 0s"}},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := &fakeRBDJournalFence{epoch: 30, pgs: map[string]uint32{"3.0": c.journal, "4.1": c.other}}
				r, err := rbdJournalFenceAddress(t.Context(), "10.0.0.11:0/7", 0, "3.0", []string{"4.1"}, f.ops())
				if err != nil || r.PGEpoch != 31 || !slices.Equal(r.Also, []rbdJournalFencePG{{PGID: "4.1", Epoch: 31, State: "active+clean"}}) {
					t.Fatal("fence differs", r, err)
				}
				if !slices.Equal(f.steps, c.want) {
					t.Fatalf("the fence took the steps %q, want %q", f.steps, c.want)
				}
			})
		})
	}
}

// A failed request ends the fence at once, whichever PG it was for.
func TestRBDJournalFenceEndsWithAFailedMapRequest(t *testing.T) {
	for pgid, want := range map[string][]string{
		"3.0": {"query 3.0 0s", "fetch 3.0 0s"},
		"4.1": {"query 3.0 0s", "fetch 3.0 0s", "query 3.0 1ms", "query 4.1 1ms", "fetch 4.1 1ms"},
	} {
		t.Run(pgid, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				failure := errors.New("synthetic request failure")
				f := &fakeRBDJournalFence{epoch: 30, pgs: map[string]uint32{"3.0": 30, "4.1": 30}}
				f.fetching = func(_ context.Context, asked string) error {
					if asked == pgid {
						return failure
					}
					f.pgs[asked] = f.epoch
					return nil
				}
				_, err := rbdJournalFenceAddress(t.Context(), "10.0.0.11:0/7", 0, "3.0", []string{"4.1"}, f.ops())
				if !errors.Is(err, failure) || !slices.Equal(f.steps, want) {
					t.Fatalf("the fence took the steps %q, want %q: %v", f.steps, want, err)
				}
			})
		})
	}
}

// The PGs share one bound, which also ends a request that does not return.
func TestRBDJournalFenceBoundCoversItsMapRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeRBDJournalFence{epoch: 30, pgs: map[string]uint32{"3.0": 30, "4.1": 30}}
		f.fetching = func(ctx context.Context, asked string) error {
			if asked == "3.0" {
				time.Sleep(30 * time.Millisecond)
				f.pgs[asked] = f.epoch
				return nil
			}
			<-ctx.Done()
			return ctx.Err()
		}
		_, err := rbdJournalFenceAddress(t.Context(), "10.0.0.11:0/7", 0, "3.0", []string{"4.1"}, f.ops())
		if took := time.Since(f.begun); !errors.Is(err, context.DeadlineExceeded) || took != 50*time.Millisecond {
			t.Fatal("the fence did not end at its bound", took, err)
		}
	})
}

func TestRBDJournalAlignPrimary(t *testing.T) {
	synctest.Test(t, testRBDJournalAlignPrimary)
}
func testRBDJournalAlignPrimary(t *testing.T) {
	ctx := context.Background()
	placement := func(pool, object string, epoch uint32, acting []int, primary int) rbdJournalPlacement {
		return rbdJournalPlacement{Epoch: epoch, Pool: pool, Object: object, PGID: map[string]string{"p": "3.0", "ec": "4.0"}[pool], Up: slices.Clone(acting), UpPrimary: acting[0],
			Acting: slices.Clone(acting), ActingPrimary: primary}
	}
	run := func(header, before rbdJournalPlacement, moves, clean bool, apart ...bool) (rbdJournalAlign, []string, error) {
		var commands []string
		current := before
		ops := rbdJournalAlignOps{bound: 50 * time.Millisecond, pause: time.Millisecond,
			place: func(_ context.Context, object string) (rbdJournalPlacement, error) {
				if object == "rbd_header.ab" {
					return header, nil
				}
				return current, nil
			},
			query: func(context.Context, string) (rbdJournalPGQuery, error) {
				state := "peering"
				if clean {
					state = "active+clean"
				}
				return rbdJournalPGQuery{State: state, Acting: slices.Clone(before.Acting), Up: slices.Clone(before.Up)}, nil
			},
			primaryTemp: func(_ context.Context, pgid string, osd int) error {
				commands = append(commands, pgid)
				if moves {
					current = placement("ec", before.Object, before.Epoch+1, before.Acting, osd)
				}
				return nil
			}}
		r, err := rbdJournalAlignPrimary(ctx, "p", "ec", "rbd_header.ab", "journal_data.3.ab.0", len(apart) != 0 && apart[0], ops)
		return r, commands, err
	}
	header := placement("p", "rbd_header.ab", 30, []int{0, 1, 2}, 0)
	// Already led by the header's primary: no command.
	r, commands, err := run(header, placement("ec", "journal_data.3.ab.0", 30, []int{0, 2, 1}, 0), false, true)
	if err != nil || len(commands) != 0 || len(r.Commands) != 0 || r.Query == nil || r.After.ActingPrimary != 0 {
		t.Fatal("aligned PG differs", r, commands, err)
	}
	// Led by another member: one override to the header's primary, shards
	// in place.
	r, commands, err = run(header, placement("ec", "journal_data.3.ab.0", 30, []int{1, 0, 2}, 1), true, true)
	if err != nil || !slices.Equal(commands, []string{"4.0"}) || !slices.Equal(r.Commands, []string{"osd primary-temp 4.0 0"}) || r.After.ActingPrimary != 0 ||
		!slices.Equal(r.After.Acting, []int{1, 0, 2}) || r.Query == nil {
		t.Fatal("overridden PG differs", r, commands, err)
	}
	// Kept apart: a PG led by the header's primary moves to its first other
	// member, shards in place; one led by another member stays.
	r, commands, err = run(header, placement("ec", "journal_data.3.ab.0", 30, []int{0, 2, 1}, 0), true, true, true)
	if err != nil || !slices.Equal(commands, []string{"4.0"}) || !slices.Equal(r.Commands, []string{"osd primary-temp 4.0 2"}) || r.After.ActingPrimary != 2 ||
		!slices.Equal(r.After.Acting, []int{0, 2, 1}) || r.Query == nil {
		t.Fatal("PG kept apart differs", r, commands, err)
	}
	r, commands, err = run(header, placement("ec", "journal_data.3.ab.0", 30, []int{1, 0, 2}, 1), false, true, true)
	if err != nil || len(commands) != 0 || len(r.Commands) != 0 || r.After.ActingPrimary != 1 {
		t.Fatal("PG already apart differs", r, commands, err)
	}
	for name, c := range map[string]struct {
		before       rbdJournalPlacement
		moves, clean bool
	}{
		"override not applied": {placement("ec", "journal_data.3.ab.0", 30, []int{1, 0, 2}, 1), false, true},
		"PG never clean":       {placement("ec", "journal_data.3.ab.0", 30, []int{1, 0, 2}, 1), true, false},
		"PG not settled":       {placement("ec", "journal_data.3.ab.0", 30, []int{1, 1, 2}, 1), true, true},
	} {
		if _, sent, err := run(header, c.before, c.moves, c.clean); err == nil || name == "PG not settled" && len(sent) != 0 {
			t.Fatal("alignment accepted:", name)
		}
	}
}

func TestRBDJournalObservePrimaryDead(t *testing.T) {
	synctest.Test(t, testRBDJournalObservePrimaryDead)
}

func testRBDJournalObservePrimaryDead(t *testing.T) {
	ctx := context.Background()
	reads := 0
	info := func(down int) func(context.Context, int) (rbdJournalOSDInfo, error) {
		return func(_ context.Context, osd int) (rbdJournalOSDInfo, error) {
			reads++
			return rbdJournalOSDInfo{Epoch: uint32(30 + reads), OSD: osd, Up: reads != down, Address: "v2:10.0.0.10:6802/1200", State: []string{"exists", "up", "nodown"}, Down: []int{}}, nil
		}
	}
	place := func(_ context.Context, object string) (rbdJournalPlacement, error) {
		return rbdJournalPlacement{Object: object, Acting: []int{0, 1, 2}, ActingPrimary: 0}, nil
	}
	objects := []string{"rbd_header.ab", "journal_data.3.ab.0", "journal.ab"}
	r, err := rbdJournalObservePrimaryDead(ctx, 0, "v2:10.0.0.10:6802/1200", objects, info(-1), place, 20*time.Millisecond, time.Millisecond)
	if err != nil || len(r.Samples) < 2 || r.Samples[0].Info.Epoch != 31 {
		t.Fatal("primary-dead window differs", r, err)
	}
	for i, sample := range r.Samples {
		if sample.Info.Epoch != uint32(31+i) || len(sample.Objects) != 3 || sample.UTC == "" {
			t.Fatal("a sample of the window was not kept as read", i, sample)
		}
	}
	// A sample that differs and recovers stays in the receipt.
	reads = 0
	r, err = rbdJournalObservePrimaryDead(ctx, 0, "v2:10.0.0.10:6802/1200", objects, info(2), place, 20*time.Millisecond, time.Millisecond)
	if err != nil || len(r.Samples) < 3 || !r.Samples[0].Info.Up || r.Samples[1].Info.Up || !r.Samples[len(r.Samples)-1].Info.Up {
		t.Fatal("an intermediate down sample was not kept", r, err)
	}
	// The sample bound is an error, not a truncation.
	reads = 0
	if r, err := rbdJournalObservePrimaryDead(ctx, 0, "v2:10.0.0.10:6802/1200", objects, info(-1), place, time.Hour, 0); err == nil || len(r.Samples) != rbdJournalPrimaryDeadSamples {
		t.Fatal("a window past its sample bound accepted", len(r.Samples), err)
	}
	if _, err := rbdJournalObservePrimaryDead(ctx, -1, "a", objects, info(-1), place, time.Millisecond, time.Millisecond); err == nil {
		t.Fatal("a window without a primary accepted")
	}
}
