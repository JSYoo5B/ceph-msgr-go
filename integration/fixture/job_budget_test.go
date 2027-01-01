package main

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"
)

func budgetEnv(values map[string]string) func(string) string {
	return func(name string) string { return values[name] }
}

func deadlineIn(now time.Time, left time.Duration) string {
	return strconv.FormatInt(now.Add(left).Unix(), 10)
}

// Without a job deadline every suite keeps the profile's static timeout,
// verbatim.
func TestSuiteTimeoutWithoutJobDeadlineIsTheStaticTimeout(t *testing.T) {
	b, err := loadJobBudget(budgetEnv(nil))
	if err != nil || !b.deadline.IsZero() || b.explicit {
		t.Fatal("an empty environment gave", b, err)
	}
	for _, static := range []string{"10m", "30m", "0", "500ms", " invalid-timeout "} {
		if got, err := b.suiteTimeout(profile{testTimeout: static}, time.Now()); err != nil || got != static {
			t.Errorf("static %q: %q, %v", static, got, err)
		}
	}
}

// With a job deadline the default selection may use all the time before the
// reserves, also past the static default; an explicit timeout and an
// explicit selection keep the shorter static bound.
func TestSuiteTimeoutIsBoundedByTheJobDeadline(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	osd := profile{osd: true, testTimeout: "30m"}
	if reserve := teardownReserve(osd); reserve != diagnosticsReserve+osd.cleanupBudget()+2*removalBudget || reserve != 5*time.Minute || afterSuiteReserve(osd) != 0 {
		t.Fatal("OSD reserves", reserve, afterSuiteReserve(osd))
	}
	for _, test := range []struct {
		name     string
		left     time.Duration
		explicit bool
		selected bool
		want     string
	}{
		{"default selection gets the job's remainder", 40 * time.Minute, false, false, "35m0s"},
		{"remainder below the static default", 20 * time.Minute, false, false, "15m0s"},
		{"explicit timeout is shorter", 40 * time.Minute, true, false, "30m0s"},
		{"explicit timeout is longer than the remainder", 25 * time.Minute, true, false, "20m0s"},
		{"explicit selection keeps the static bound", 40 * time.Minute, false, true, "30m0s"},
		{"explicit selection near the deadline", 12 * time.Minute, false, true, "7m0s"},
	} {
		env := map[string]string{jobDeadlineEnv: deadlineIn(now, test.left)}
		if test.explicit {
			env[timeoutEnv] = "30m"
		}
		if test.selected {
			env[runEnv] = "^TestCephOSDWriteSameFailoverIntegration$"
		}
		b, err := loadJobBudget(budgetEnv(env))
		if err != nil {
			t.Fatal(test.name, err)
		}
		got, err := b.suiteTimeout(osd, now)
		if err != nil || got != test.want {
			t.Errorf("%s: %q, %v; want %q", test.name, got, err, test.want)
		}
	}
}

// A static timeout of zero or less disables Go's alarm, so under a job
// deadline it never replaces the job's bound; a positive sub-second static
// timeout is given verbatim, never rounded to the disabling 0s.
func TestSuiteTimeoutNeverDisablesTheAlarmUnderADeadline(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	b, err := loadJobBudget(budgetEnv(map[string]string{jobDeadlineEnv: deadlineIn(now, 25*time.Minute), timeoutEnv: "set"}))
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct{ static, want string }{
		{"0", "20m0s"},
		{"0s", "20m0s"},
		{"-1s", "20m0s"},
		{"500ms", "500ms"},
		{"1500ms", "1.5s"},
		{"90s", "1m30s"},
	} {
		got, err := b.suiteTimeout(profile{osd: true, testTimeout: test.static}, now)
		if err != nil || got != test.want {
			t.Errorf("static %q: %q, %v; want %q", test.static, got, err, test.want)
			continue
		}
		if d, err := time.ParseDuration(got); err != nil || d <= 0 {
			t.Errorf("static %q: %q would disable the alarm", test.static, got)
		}
	}
}

// The reserves count every bounded step after the tests: the finish steps of
// the fixtures that have one and the cold-bootstrap removal proof.
func TestJobBudgetReservesTheWorkAfterTheTests(t *testing.T) {
	if got := afterSuiteReserve(profile{mdsFresh: true}); got != mdsFreshFinishBase {
		t.Error("MDS fresh finish reserve", got)
	}
	if got := afterSuiteReserve(profile{rbdBase: true}); got != rbdBaseFinishBudget {
		t.Error("RBD finish reserve", got)
	}
	if got := afterSuiteReserve(profile{osdCachePools: true}); got != cachePoolsFinishReserve {
		t.Error("cache-pool finish reserve", got)
	}
	cold := profile{mgrService: true, mgrCount: "0", osd: false, defaultRun: "^x$", testRun: "^x$"}
	if !cold.mgrServiceColdBootstrap() {
		t.Fatal("the cold-bootstrap profile of this test is not one")
	}
	if teardownReserve(cold) != diagnosticsReserve+cold.cleanupBudget()+2*removalBudget+coldBootstrapProofBudget {
		t.Error("cold-bootstrap teardown reserve", teardownReserve(cold))
	}
	now := time.Unix(1_800_000_000, 0)
	rbd := profile{rbdBase: true, testTimeout: "10m"}
	b, _ := loadJobBudget(budgetEnv(map[string]string{jobDeadlineEnv: deadlineIn(now, 30*time.Minute)}))
	want := (30*time.Minute - teardownReserve(rbd) - rbdBaseFinishBudget).Truncate(time.Second).String()
	if got, err := b.suiteTimeout(rbd, now); err != nil || got != want {
		t.Errorf("RBD suite timeout %q, %v; want %q", got, err, want)
	}
	ctx, stop := b.workContext(context.Background(), rbd)
	defer stop()
	if end, ok := ctx.Deadline(); !ok || !end.Equal(b.deadline.Add(-teardownReserve(rbd))) {
		t.Error("finish steps are not cut at the teardown reserve:", end, ok)
	}
	if _, ok := (jobBudget{}).workContextDeadline(); ok {
		t.Error("a local run bounded the finish steps")
	}
}

func (b jobBudget) workContextDeadline() (time.Time, bool) {
	ctx, stop := b.workContext(context.Background(), profile{})
	defer stop()
	return ctx.Deadline()
}

// A suite is not started when the job leaves less than a minute before the
// reserves, or after the deadline; a malformed deadline is refused.
func TestSuiteTimeoutRefusesAnExhaustedOrMalformedDeadline(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	p := profile{testTimeout: "10m"}
	for _, left := range []time.Duration{teardownReserve(p) + minimumSuiteBudget - time.Second, 0, -time.Hour} {
		b, err := loadJobBudget(budgetEnv(map[string]string{jobDeadlineEnv: deadlineIn(now, left)}))
		if err != nil {
			t.Fatal(err)
		}
		if got, err := b.suiteTimeout(p, now); err == nil || !strings.Contains(err.Error(), "reserves") {
			t.Errorf("%s left: %q, %v", left, got, err)
		}
	}
	for _, value := range []string{"soon", "-5", "0", "1.5", "17e8"} {
		if _, err := loadJobBudget(budgetEnv(map[string]string{jobDeadlineEnv: value})); err == nil {
			t.Errorf("deadline %q was admitted", value)
		}
	}
	b, _ := loadJobBudget(budgetEnv(map[string]string{jobDeadlineEnv: deadlineIn(now, time.Hour), timeoutEnv: "soon"}))
	if _, err := b.suiteTimeout(profile{testTimeout: "soon"}, now); err == nil {
		t.Error("an unparsable explicit timeout was used")
	}
}

// The derived timeout is reported only under a job deadline, on a line that
// tests.py does not read as a suite boundary.
func TestSuiteTimeoutReportNamesTheDeadline(t *testing.T) {
	var none, some strings.Builder
	jobBudget{}.report(&none, "api", "10m")
	jobBudget{deadline: time.Unix(1_800_000_000, 0)}.report(&some, "api", "36m0s")
	if none.Len() != 0 {
		t.Error("a local run reported a deadline:", none.String())
	}
	if want := "Ceph test suite api: -test.timeout 36m0s, job deadline 2027-01-15T08:00:00Z\n"; some.String() != want {
		t.Errorf("report %q, want %q", some.String(), want)
	}
}

func TestMDSFinishBudgetsIncludeReadbackAndRemoval(t *testing.T) {
	for _, tc := range []struct {
		p     profile
		extra time.Duration
	}{
		{profile{mdsFresh: true, mdsCephFSRanks: true}, time.Minute + 2*mdsRestoreBound + 2*mdsCheckBound + 3*90*time.Second + 2*identityRemoveBound},
		{profile{mdsFresh: true, mdsCephFSRanks: true, mdsCephFSRanksReplay: true}, time.Minute + 2*mdsRestoreBound + 2*mdsCheckBound + 5*90*time.Second + 2*identityRemoveBound},
		{profile{mdsFresh: true, mdsCephFS: true}, 3*30*time.Second + 2*mdsRestoreBound + 2*mdsCheckBound + 4*identityRemoveBound},
		{profile{mdsFresh: true, mdsCephFSData: true}, mdsCephFSDataOSDRestartWait + mdsReaderBound + 3*mdsRestoreBound + 2*mdsCheckBound + 2*identityRemoveBound},
		{profile{mdsFresh: true, mdsSessions: true}, 4*mdsRestoreBound + 2*mdsCheckBound + identityRemoveBound},
		{profile{mdsFresh: true, mdsCephFSCompletion: true}, time.Minute + 2*mdsRestoreBound + 2*mdsCheckBound + 4*identityRemoveBound},
	} {
		want := mdsFilesystemBound + 2*cephCommandBound + 2*identityRemoveBound + tc.extra
		if afterSuiteReserve(tc.p) < want || tc.p.cleanupBudget() < want {
			t.Fatalf("finish %v, fallback %v, want at least %v", afterSuiteReserve(tc.p), tc.p.cleanupBudget(), want)
		}
	}
}

func TestRanksReplayFitsCaseDeadlineWithFallback(t *testing.T) {
	p := profile{mdsFresh: true, mdsCephFSRanks: true, mdsCephFSRanksReplay: true}
	now := time.Now()
	b := jobBudget{deadline: now.Add(40 * time.Minute)}
	// Spend five minutes on provisioning before asking for the suite.
	start := now.Add(5 * time.Minute)
	timeout, err := b.suiteTimeout(p, start)
	if err != nil {
		t.Fatal(err)
	}
	duration, err := time.ParseDuration(timeout)
	if err != nil {
		t.Fatal(err)
	}
	end := start.Add(duration)
	if left := b.deadline.Sub(end); left != teardownReserve(p)+mdsFinishLockBound {
		t.Fatalf("after suite %v, need one fallback plus lock wait", left)
	}
	finish, stop := b.finishContext(t.Context(), p)
	defer stop()
	deadline, ok := finish.Deadline()
	if !ok || deadline.Sub(end) != p.mdsFinishBudget() {
		t.Fatalf("finish has %v, want %v", deadline.Sub(end), p.mdsFinishBudget())
	}
	if left := b.deadline.Sub(deadline); left < diagnosticsReserve+2*removalBudget+time.Minute {
		t.Fatalf("only %v left for diagnostics and removal", left)
	}
}
