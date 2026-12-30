package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
)

func TestSuitePartsCoverTheirSelectionOnce(t *testing.T) {
	// A name listed twice in one suite (an internal and an external test
	// package) is one test of one part.
	listing := [][]string{{"TestStat", "TestFailover", "TestStat", "TestFullPool", "TestList"}, {"TestDial", "TestRecovery"}}
	for part, want := range map[string][][]string{
		"":             {{"TestStat", "TestFailover", "TestFullPool", "TestList"}, {"TestDial", "TestRecovery"}},
		failuresPart:   {{"TestFailover", "TestFullPool"}, {"TestRecovery"}},
		operationsPart: {{"TestStat", "TestList"}, {"TestDial"}},
	} {
		if got := suitePartTests(listing, part); !reflect.DeepEqual(got, want) {
			t.Errorf("part %q: %v, want %v", part, got, want)
		}
	}
}

func TestSuitePartIsAdmittedOnlyForTheDefaultSelection(t *testing.T) {
	threeOSD := func(change map[string]string) func(string) string {
		env := map[string]string{
			"CEPH_MSGR_TEST_KEY_TYPE": "aes256k", "CEPH_MSGR_TEST_SERVICE_CIPHER": "aes256k", "CEPH_MSGR_TEST_IP_FAMILY": "4",
			"CEPH_MSGR_TEST_OSD": "1", "CEPH_MSGR_TEST_OSD_STORE": "bluestore", "CEPH_MSGR_TEST_OSD_REPLICAS": "3",
		}
		maps.Copy(env, change)
		return func(name string) string { return env[name] }
	}
	whole, err := loadProfile(threeOSD(nil))
	if err != nil {
		t.Fatal(err)
	}
	for _, value := range []string{failuresPart, operationsPart} {
		p, err := loadProfile(threeOSD(map[string]string{suitePartInput.variable: value}))
		if err != nil {
			t.Fatalf("suite_part=%s refused: %v", value, err)
		}
		if p.testRun != whole.testRun || !p.runsDefault() {
			t.Fatalf("suite_part=%s changed the selection to %s", value, p.testRun)
		}
	}
	for name, change := range map[string]map[string]string{
		"a number":          {suitePartInput.variable: "1/2"},
		"two parts":         {suitePartInput.variable: failuresPart + "," + operationsPart},
		"explicit selector": {suitePartInput.variable: failuresPart, "CEPH_MSGR_TEST_RUN": "^TestCephOSDIOIntegration$"},
		"soak":              {suitePartInput.variable: failuresPart, "CEPH_MSGR_TEST_OSD_SOAK": "4m"},
	} {
		if p, err := loadProfile(threeOSD(change)); err == nil || p != (profile{}) {
			t.Errorf("%s: admitted %+v", name, p)
		}
	}
	routed := map[string]string{rgwNativeEnv: "1", "CEPH_MSGR_TEST_RUN": "^TestRGWNativeCheckpointIntegration$", "CEPH_MSGR_TEST_KEY_TYPE": "aes256k", "CEPH_MSGR_TEST_IP_FAMILY": "4"}
	if _, err := loadProfile(func(name string) string { return routed[name] }); err != nil {
		t.Fatal("routed checkpoint refused", err)
	}
	routed[suitePartInput.variable] = failuresPart
	if _, err := loadProfile(func(name string) string { return routed[name] }); err == nil {
		t.Error("a routed checkpoint admitted a suite part")
	}
}

// fakeSuites is a fixture whose suites list and run the named tests,
// printing a verdict of each test a run selects except those in silent; a
// suite in fails then exits with its error.
type fakeSuites struct {
	tests  map[string][]string
	silent map[string]bool
	fails  map[string]error
	runs   []string
	out    bytes.Buffer
}

func (f *fakeSuites) steps() suiteSteps {
	return suiteSteps{
		alive: func() error { return nil },
		list: func(_ context.Context, suite, selector string) (string, error) {
			return strings.Join(append(slices.Clone(f.tests[suite]), "ok  \tpackage\t0.1s"), "\n") + "\n", nil
		},
		run: func(_ context.Context, suite, selector string, w io.Writer) error {
			f.runs = append(f.runs, suite+" "+selector)
			_, _ = fmt.Fprintf(w, "Running Ceph test suite: %s\n", suite)
			selects := regexp.MustCompile(selector)
			for _, test := range f.tests[suite] {
				if !selects.MatchString(test) {
					continue
				}
				_, _ = fmt.Fprintf(w, "=== RUN   %s\n", test)
				if !f.silent[test] {
					// Split the verdict over two writes.
					_, _ = fmt.Fprintf(w, "--- PASS: %s", test)
					_, _ = fmt.Fprintf(w, " (0.01s)\n")
				}
			}
			return f.fails[suite]
		},
		stdout: &f.out,
	}
}

func suitePartProfile(t *testing.T, value string) profile {
	t.Helper()
	p := profile{testRun: "^Test"}
	p.inputs = suitePartInput.variable + "=" + value
	return p
}

func TestRunSuitesAnnouncesAndRunsOnlyThePart(t *testing.T) {
	tests := map[string][]string{"api": {"TestA", "TestBCrash", "TestC"}, "client": {"TestDRecovery"}}
	for _, test := range []struct {
		part, wantRuns, wantAnnounced string
	}{
		{"", "api ^Test|daemon ^Test|client ^Test",
			"Ceph test suite api selects 3 top-level tests: TestA TestBCrash TestC\nCeph test suite daemon selects 0 top-level tests\nCeph test suite client selects 1 top-level tests: TestDRecovery\n"},
		{operationsPart, "api ^(TestA|TestC)$",
			"Ceph test suite api selects 2 top-level tests: TestA TestC\nCeph test suite daemon selects 0 top-level tests\nCeph test suite client selects 0 top-level tests\n"},
		{failuresPart, "api ^(TestBCrash)$|client ^(TestDRecovery)$",
			"Ceph test suite api selects 1 top-level tests: TestBCrash\nCeph test suite daemon selects 0 top-level tests\nCeph test suite client selects 1 top-level tests: TestDRecovery\n"},
	} {
		f := &fakeSuites{tests: tests}
		if err := runSuites(context.Background(), suitePartProfile(t, test.part), f.steps()); err != nil {
			t.Fatalf("part %q: %v", test.part, err)
		}
		if got := strings.Join(f.runs, "|"); got != test.wantRuns {
			t.Errorf("part %q ran %s, want %s", test.part, got, test.wantRuns)
		}
		var announced strings.Builder
		for _, line := range strings.SplitAfter(f.out.String(), "\n") {
			if strings.HasPrefix(line, "Ceph test suite ") {
				announced.WriteString(line)
			}
		}
		if announced.String() != test.wantAnnounced {
			t.Errorf("part %q announced\n%s\nwant\n%s", test.part, announced.String(), test.wantAnnounced)
		}
	}
}

func TestRunSuitesFailsWithoutAVerdictOfASelectedTest(t *testing.T) {
	f := &fakeSuites{tests: map[string][]string{"api": {"TestA", "TestB"}, "client": {"TestD"}}, silent: map[string]bool{"TestB": true}}
	err := runSuites(context.Background(), suitePartProfile(t, ""), f.steps())
	if err == nil || !strings.Contains(err.Error(), "api native suite printed no verdict of TestB") {
		t.Fatalf("missing verdict: %v", err)
	}
	if len(f.runs) != 1 {
		t.Fatalf("the client suite ran after the api suite failed: %v", f.runs)
	}
	f = &fakeSuites{tests: map[string][]string{"api": {"TestA"}, "client": {}}}
	if err := runSuites(context.Background(), suitePartProfile(t, failuresPart), f.steps()); err == nil || !strings.Contains(err.Error(), "selects no test") {
		t.Fatalf("an empty part: %v", err)
	}
	stopped := errors.New("control loop failed")
	f = &fakeSuites{tests: map[string][]string{"api": {"TestA"}, "client": {"TestD"}}}
	steps := f.steps()
	steps.alive = func() error { return stopped }
	if err := runSuites(context.Background(), suitePartProfile(t, ""), steps); !errors.Is(err, stopped) || len(f.runs) != 0 {
		t.Fatalf("a failed control loop: %v, runs %v", err, f.runs)
	}
}

func TestRunSuitesAnnouncesEverySuiteBeforeTheFirstRuns(t *testing.T) {
	failed := errors.New("api suite exited 1")
	// Part 2/2 of the five tests is TestC of the api suite and both client tests.
	for part, clientTests := range map[string]string{"": "TestD TestE", "2/2": "TestD TestE"} {
		f := &fakeSuites{tests: map[string][]string{"api": {"TestA", "TestB", "TestC"}, "client": {"TestD", "TestE"}}, fails: map[string]error{"api": failed}}
		if err := runSuites(context.Background(), suitePartProfile(t, part), f.steps()); !errors.Is(err, failed) {
			t.Fatalf("part %q: %v", part, err)
		}
		if len(f.runs) != 1 {
			t.Fatalf("part %q: the client suite ran after the api suite failed: %v", part, f.runs)
		}
		out := f.out.String()
		client, api := strings.Index(out, "Ceph test suite client selects "), strings.Index(out, "Running Ceph test suite: api")
		if client < 0 || api < 0 || client > api {
			t.Fatalf("part %q: the client selection was not announced before the api suite ran:\n%s", part, out)
		}
		if want := fmt.Sprintf("Ceph test suite client selects %d top-level tests: %s\n", len(strings.Fields(clientTests)), clientTests); !strings.Contains(out, want) {
			t.Fatalf("part %q: no announcement %q:\n%s", part, want, out)
		}
	}
}

func TestVerdictRecorderReadsOnlyTopLevelVerdicts(t *testing.T) {
	r := &verdictRecorder{}
	for _, chunk := range []string{"=== RUN   TestA\n    --- PASS: TestA/sub (0.00s)\n--- SKI", "P: TestA (0.00s)\n", "--- FAIL: TestB (1.00s)\n", "--- PASS: TestC"} {
		if _, err := io.WriteString(r, chunk); err != nil {
			t.Fatal(err)
		}
	}
	if missing := r.missing([]string{"TestA", "TestB", "TestC"}); !slices.Equal(missing, []string{"TestC"}) {
		t.Fatalf("missing %v", missing)
	}
}
