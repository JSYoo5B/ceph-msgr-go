package main

import (
	"context"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
)

// A suite (//ceph:suite) runs every test its fixture configuration enables,
// the api, daemon and client package in this order. When that takes too long
// for one job, the suite is declared as several lines that differ only in
// suite_part=K/N. Part K runs the K-th of N slices of the selection, in the
// order that -test.list prints it (suitePartTests). A new test joins the part
// that its place in the listing gives it. The client package's final recovery
// test, which leaves a MON down, stays the last test of its part.
// TestSuitePartsAreDeclaredCompletely requires the parts 1..N of every
// partitioned suite.
//
// Before the first package runs, runSuites announces the tests of each one
// ("Ceph test suite <suite> selects ..."). A run fails when an announced test
// printed no verdict, and tests.py reads the same lines, so a run that was cut
// off reports the tests it did not reach.

// suitePartInput is the word suite_part=K/N; empty runs the whole
// selection.
var suitePartInput = defineInput("suite_part", "")

// suitePartMaxParts bounds N.
const suitePartMaxParts = 8

var suitePartSyntax = regexp.MustCompile(`^([1-9][0-9]*)/([1-9][0-9]*)$`)

// suitePart is the profile's part (K, N), or (0, 0) for the whole selection.
func (p profile) suitePart() (int, int, error) {
	return parseSuitePart(p.input(suitePartInput))
}

func parseSuitePart(value string) (int, int, error) {
	if value == "" {
		return 0, 0, nil
	}
	match := suitePartSyntax.FindStringSubmatch(value)
	if match == nil {
		return 0, 0, fmt.Errorf("%s=%q is not K/N", suitePartInput.variable, value)
	}
	k, errK := strconv.Atoi(match[1])
	n, errN := strconv.Atoi(match[2])
	if errK != nil || errN != nil || n < 2 || n > suitePartMaxParts || k > n {
		return 0, 0, fmt.Errorf("%s=%q needs 2 <= N <= %d and 1 <= K <= N", suitePartInput.variable, value, suitePartMaxParts)
	}
	return k, n, nil
}

// suitePartProblem admits a part only of a run of the fixture's own default
// selection: not with an explicit or capability-admitted selection, a soak or a routed RGW checkpoint, whose selections are already
// one test or fixed.
func suitePartProblem(p profile) error {
	k, _, err := p.suitePart()
	if err != nil || k == 0 {
		return err
	}
	if p.rgwNative || p.osdSoak != "" || !p.runsDefault() || p.capabilities != "" {
		return fmt.Errorf("%s partitions only a fixture's default selection, without CEPH_MSGR_TEST_RUN, a capability, a soak or %s", suitePartInput.variable, rgwNativeEnv)
	}
	return nil
}

// suitePartTests is part k of n of the selection (one listing per suite, in
// suiteNames order), per suite; k == 0 is the whole selection. A name listed
// twice in one suite counts once.
func suitePartTests(selection [][]string, k, n int) [][]string {
	type entry struct {
		suite int
		name  string
	}
	var all []entry
	for suite, names := range selection {
		seen := map[string]bool{}
		for _, name := range names {
			if !seen[name] {
				seen[name] = true
				all = append(all, entry{suite, name})
			}
		}
	}
	first, last := 0, len(all)
	if k != 0 {
		first, last = (k-1)*len(all)/n, k*len(all)/n
	}
	part := make([][]string, len(selection))
	for suite := range part {
		part[suite] = []string{}
	}
	for _, e := range all[first:last] {
		part[e.suite] = append(part[e.suite], e.name)
	}
	return part
}

// suiteSelectionLine announces the tests a suite run selects; the result
// gate reads it.
func suiteSelectionLine(suite string, tests []string) string {
	line := fmt.Sprintf("Ceph test suite %s selects %d top-level tests", suite, len(tests))
	if len(tests) != 0 {
		line += ": " + strings.Join(tests, " ")
	}
	return line
}

// exactSelector selects exactly the named top-level tests.
func exactSelector(tests []string) string {
	return "^(" + strings.Join(tests, "|") + ")$"
}

// suiteSteps are the fixture operations the default path uses.
type suiteSteps struct {
	// alive reports a failed fixture control loop.
	alive func() error
	// list prints the suite's top-level tests that selector selects.
	list func(ctx context.Context, suite, selector string) (string, error)
	// run runs the suite's tests that selector selects, verbosely, to w.
	run    func(ctx context.Context, suite, selector string, w io.Writer) error
	stdout io.Writer
}

// listedTest is a top-level test name as -test.list prints it (any Go
// identifier).
var listedTest = regexp.MustCompile(`^Test[\p{L}\p{N}_]*$`)

// runSuites runs the fixture's selection: each suite in order, the whole selection or the
// profile's part of it, after announcing the tests of every suite run.
func runSuites(ctx context.Context, p profile, steps suiteSteps) error {
	k, n, err := p.suitePart()
	if err != nil {
		return err
	}
	selection := make([][]string, len(suiteNames))
	for i, suite := range suiteNames {
		if err := steps.alive(); err != nil {
			return err
		}
		listing, err := steps.list(ctx, suite, p.testRun)
		if err != nil {
			return fmt.Errorf("%s native suite listing: %w", suite, err)
		}
		selection[i] = []string{}
		for _, line := range strings.Split(listing, "\n") {
			if test := strings.TrimSpace(line); listedTest.MatchString(test) {
				selection[i] = append(selection[i], test)
			}
		}
	}
	selected := suitePartTests(selection, k, n)
	if k != 0 && !slices.ContainsFunc(selected, func(tests []string) bool { return len(tests) != 0 }) {
		return fmt.Errorf("suite part %d/%d selects no test", k, n)
	}
	// Every suite's selection is announced before any suite runs, so a suite
	// that exits early still leaves the tests of the later suites required.
	for i, suite := range suiteNames {
		_, _ = fmt.Fprintln(steps.stdout, suiteSelectionLine(suite, selected[i]))
	}
	for i, suite := range suiteNames {
		selector := p.testRun
		if k != 0 {
			if len(selected[i]) == 0 {
				continue
			}
			selector = exactSelector(selected[i])
		}
		if err := steps.alive(); err != nil {
			return err
		}
		verdicts := &verdictRecorder{}
		if err := steps.run(ctx, suite, selector, io.MultiWriter(steps.stdout, verdicts)); err != nil {
			return err
		}
		if missing := verdicts.missing(selected[i]); len(missing) != 0 {
			return fmt.Errorf("%s native suite printed no verdict of %s", suite, strings.Join(missing, ", "))
		}
	}
	return nil
}

// topLevelVerdict is a complete, unindented Go verbose result line, as
// tests.py reads it.
var topLevelVerdict = regexp.MustCompile(`^--- (?:PASS|FAIL|SKIP): (Test\w*) \(`)

// verdictRecorder records the top-level verdicts of a suite run's output.
type verdictRecorder struct {
	mu      sync.Mutex
	partial []byte
	seen    map[string]bool
}

func (r *verdictRecorder) Write(data []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.partial = append(r.partial, data...)
	for {
		end := slices.Index(r.partial, '\n')
		if end < 0 {
			break
		}
		if match := topLevelVerdict.FindSubmatch(r.partial[:end]); match != nil {
			if r.seen == nil {
				r.seen = map[string]bool{}
			}
			r.seen[string(match[1])] = true
		}
		r.partial = r.partial[end+1:]
	}
	return len(data), nil
}

// missing is the tests without a recorded verdict.
func (r *verdictRecorder) missing(tests []string) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var missing []string
	for _, test := range tests {
		if !r.seen[test] {
			missing = append(missing, test)
		}
	}
	return missing
}
