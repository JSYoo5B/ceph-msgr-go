package main

import (
	"context"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"
)

// A native CI job has one time budget, its timeout-minutes. The runner of
// the job's tests must exit inside it with every selected test's verdict
// printed and the failure diagnostics saved, because the job's own kill
// leaves neither. .github/scripts/tests.py
// therefore gives the runner the time by which it must have exited as
// jobDeadlineEnv. The fixture keeps the rest
// of the time after the tests for its own work, every part of it bounded:
//
//   - the success path's finish steps before termination (afterSuiteReserve),
//     reserved for every suite run and run under jobBudget.finishContext;
//   - failure diagnostics and termination with the checks after it
//     (teardownReserve).
//
// Each suite binary's -test.timeout is what remains (jobBudget.suiteTimeout).
// Setup the job spent before the fixture started (checkout, image pulls, the
// cluster start) is subtracted by the clock, not estimated; the cluster start
// itself keeps the provider's own bounds and is not cut by the deadline,
// whose first suite then refuses to start (minimumSuiteBudget).
//
// The deadline is not a fixture input: it configures no daemon and selects no
// test, it is not part of the profile, and a row cannot set it. Without it (a
// local run) every suite keeps the profile's static timeout unchanged.

// jobDeadlineEnv is the Unix time in seconds by which the runner must have
// exited.
const jobDeadlineEnv = "CEPH_MSGR_JOB_DEADLINE"

// timeoutEnv and runEnv are the pinned variables of the profile's static
// timeout and of an explicit test selection. Either keeps the static timeout
// as a bound under a job deadline.
const (
	timeoutEnv = "CEPH_MSGR_TEST_TIMEOUT"
	runEnv     = "CEPH_MSGR_TEST_RUN"
)

const (
	// diagnosticsReserve covers the failure path after a suite binary ends:
	// the Go timeout report and its stream copy, saveMetadata and the two
	// 30-second provider collections of collectDiagnostics.
	diagnosticsReserve = 2 * time.Minute
	// minimumSuiteBudget is the least time a suite run is started with; less
	// than this cannot give the suite's tests a verdict and only shortens the
	// teardown.
	minimumSuiteBudget = time.Minute
)

// jobBudget is the runner's view of the job's deadline.
type jobBudget struct {
	// deadline is zero when no job deadline was given.
	deadline time.Time
	// explicit reports a CEPH_MSGR_TEST_TIMEOUT or a CEPH_MSGR_TEST_RUN the
	// runner was given.
	explicit bool
}

// loadJobBudget reads the job deadline. An unset deadline is a local run; a
// set one must be a positive integer.
func loadJobBudget(getenv func(string) string) (jobBudget, error) {
	b := jobBudget{explicit: getenv(timeoutEnv) != "" || getenv(runEnv) != ""}
	value := strings.TrimSpace(getenv(jobDeadlineEnv))
	if value == "" {
		return b, nil
	}
	seconds, err := strconv.ParseInt(value, 10, 64)
	if err != nil || seconds <= 0 {
		return jobBudget{}, fmt.Errorf("%s=%q is not a Unix time in seconds", jobDeadlineEnv, value)
	}
	b.deadline = time.Unix(seconds, 0)
	return b, nil
}

// teardownReserve is the time the runner keeps after its last suite run for
// diagnostics on failure, the fixture's bounded termination and the
// read-only removal proof of the cold-bootstrap fixture after it.
func teardownReserve(p profile) time.Duration {
	reserve := diagnosticsReserve + p.cleanupBudget() + 2*removalBudget
	if p.mgrServiceColdBootstrap() {
		reserve += coldBootstrapProofBudget
	}
	return reserve
}

// afterSuiteReserve is the time the success path needs after the last test
// and before termination: the bounded finish steps of the fixtures that have
// one (finishMDSFresh, finishRBDBase, finishOSDCachePools).
func afterSuiteReserve(p profile) time.Duration {
	var reserve time.Duration
	if p.mdsFresh {
		reserve += p.mdsFinishBudget()
	}
	if p.rbdBase {
		reserve += rbdBaseFinishBudget
	}
	if p.osdCachePools {
		reserve += cachePoolsFinishReserve
	}
	return reserve
}

// Once finishMDSFresh acquires its lock, teardown reuses the recorded
// result, even for an uncertain removal. Only a failed lock acquisition
// can leave the whole finish to teardown. Count the lock twice and the
// resource operations once. Diagnostics and container removal are separate.
func remainingAfterFinish(p profile) time.Duration {
	reserve := teardownReserve(p)
	if p.mdsFresh {
		reserve -= p.mdsFinishBudget() - mdsFinishLockBound
	}
	return reserve
}

// workLeft is the time before the reserves of the work after the tests.
func (b jobBudget) workLeft(p profile, now time.Time) time.Duration {
	return b.deadline.Sub(now) - remainingAfterFinish(p) - afterSuiteReserve(p)
}

// suiteTimeout is the -test.timeout of one suite binary started at now.
//
// Without a job deadline it is the profile's static timeout, verbatim, as
// before. With one, the run may use the time left before the reserves of the
// work after it (workLeft). A suite run of the fixture's default selection (a
// //ceph:suite line) gets all of it, so the size of that
// selection is bounded by the job and not by an estimate of it. An explicit
// selection or CEPH_MSGR_TEST_TIMEOUT keeps the static timeout as its hang bound when that is shorter. A static
// timeout of zero or less disables Go's alarm, so it never replaces the
// job's bound; a positive one shorter than the remainder is given verbatim,
// never rounded (a sub-second value would otherwise become 0s, which also
// disables the alarm). A run that would start with less than
// minimumSuiteBudget is refused, so tests.py reports its tests
// missing while the reserves are kept.
func (b jobBudget) suiteTimeout(p profile, now time.Time) (string, error) {
	if b.deadline.IsZero() {
		return p.testTimeout, nil
	}
	left := b.workLeft(p, now)
	if left < minimumSuiteBudget {
		return "", fmt.Errorf("the job deadline leaves %s before the reserves of the work after the tests (%s), less than the %s a suite run needs",
			max(left, 0).Round(time.Second), b.deadline.Sub(now)-left, minimumSuiteBudget)
	}
	// left is at least a minute, so whole seconds are never zero.
	left = left.Truncate(time.Second)
	if b.explicit {
		static, err := time.ParseDuration(strings.TrimSpace(p.testTimeout))
		if err != nil {
			return "", fmt.Errorf("%s %q: %w", timeoutEnv, p.testTimeout, err)
		}
		if static > 0 && static < left {
			return static.String(), nil
		}
	}
	return left.String(), nil
}

// finishContext lets the successful suite use the MDS finish reserve.
// A failed suite goes straight to teardown with that same reserve intact.
func (b jobBudget) finishContext(ctx context.Context, p profile) (context.Context, context.CancelFunc) {
	if b.deadline.IsZero() {
		return context.WithCancel(ctx)
	}
	return context.WithDeadline(ctx, b.deadline.Add(-remainingAfterFinish(p)))
}

// Listing tests must leave the full fallback cleanup available.
func (b jobBudget) workContext(ctx context.Context, p profile) (context.Context, context.CancelFunc) {
	if b.deadline.IsZero() {
		return context.WithCancel(ctx)
	}
	return context.WithDeadline(ctx, b.deadline.Add(-teardownReserve(p)))
}

// report prints, under a job deadline, the timeout a suite run was given, so
// a log shows how much of the job the run could use.
func (b jobBudget) report(w io.Writer, suite, timeout string) {
	if b.deadline.IsZero() {
		return
	}
	_, _ = fmt.Fprintf(w, "Ceph test suite %s: -test.timeout %s, job deadline %s\n", suite, timeout, b.deadline.UTC().Format(time.RFC3339))
}
