package main

import (
	"encoding/json"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
)

// declaredCluster is one //ceph: line of a native test. Params are the
// fixture inputs that .github/scripts/tests.py makes of it, without their
// CEPH_MSGR_TEST_ prefix and in lower case.
type declaredCluster struct {
	ID     string
	Test   string
	Since  int // the first Ceph release that runs it, or 0
	Params map[string]string
}

// declarations is what tests.py reads from the native tests.
type declarations struct {
	Clusters []declaredCluster
	// Others are the tests without a //ceph: line, each with the IDs of the
	// clusters that a pull request changing the test runs.
	Others map[string][]string
	// Needs are the native tests, each with the release that its
	// testcluster.NeedsCeph names, or 0.
	Needs map[string]int
}

var readDeclaredClusters = sync.OnceValues(func() ([]declaredCluster, error) {
	read, err := readDeclarations()
	return read.Clusters, err
})

var readDeclarations = sync.OnceValues(func() (declarations, error) {
	command := exec.Command("python3", filepath.Join(".github", "scripts", "tests.py"), "cases")
	command.Dir = filepath.Join("..", "..")
	command.Stderr = os.Stderr
	output, err := command.Output()
	if err != nil {
		return declarations{}, err
	}
	var printed struct {
		Cases []struct {
			Name, Test string
			Since      int
			Env        map[string]string
		}
		Others map[string][]string
		Needs  map[string]int
	}
	if err := json.Unmarshal(output, &printed); err != nil {
		return declarations{}, err
	}
	var clusters []declaredCluster
	for _, c := range printed.Cases {
		params := map[string]string{}
		for name, value := range c.Env {
			params[strings.ToLower(strings.TrimPrefix(name, profileInputPrefix))] = value
		}
		clusters = append(clusters, declaredCluster{ID: c.Name, Test: c.Test, Since: c.Since, Params: params})
	}
	return declarations{clusters, printed.Others, printed.Needs}, nil
})

func declaredClusters(t testing.TB) []declaredCluster {
	t.Helper()
	clusters, err := readDeclaredClusters()
	if err != nil || len(clusters) == 0 {
		t.Fatal("no declared cluster:", err)
	}
	return clusters
}

func (c declaredCluster) environment() map[string]string {
	env := map[string]string{}
	for name, value := range c.Params {
		env[profileInputPrefix+strings.ToUpper(name)] = value
	}
	return env
}

func (c declaredCluster) profile() (profile, error) {
	return loadEnvironmentProfile(envList(c.environment()))
}

// declaredCapabilities returns the capabilities of the clusters that run
// exactly this selector. All of them must agree.
func declaredCapabilities(t *testing.T, selector string) string {
	t.Helper()
	found, value := false, ""
	for _, cluster := range declaredClusters(t) {
		if cluster.Params["run"] != selector {
			continue
		}
		if found && cluster.Params["capabilities"] != value {
			t.Fatalf("clusters of %s declare different capabilities", selector)
		}
		found, value = true, cluster.Params["capabilities"]
	}
	return value
}

// clusterSelection is a declared cluster with the selection of another one.
type clusterSelection struct {
	cluster                declaredCluster
	selector, capabilities string
	profile                profile
	err                    error
}

// everySelection combines every declared cluster with no selection and with
// every declared selector, with its declared capabilities and without any.
var everySelection = sync.OnceValues(func() ([]clusterSelection, error) {
	clusters, err := readDeclaredClusters()
	if err != nil {
		return nil, err
	}
	type selection struct{ selector, capabilities string }
	selections := map[selection]bool{{}: true}
	for _, cluster := range clusters {
		selections[selection{cluster.Params["run"], cluster.Params["capabilities"]}] = true
		selections[selection{cluster.Params["run"], ""}] = true
	}
	var product []clusterSelection
	for _, cluster := range clusters {
		for s := range selections {
			changed := declaredCluster{ID: cluster.ID, Params: maps.Clone(cluster.Params)}
			changed.Params["run"], changed.Params["capabilities"] = s.selector, s.capabilities
			env := changed.environment()
			p, err := loadProfile(func(name string) string { return env[name] })
			product = append(product, clusterSelection{cluster, s.selector, s.capabilities, p, err})
		}
	}
	return product, nil
})

func clusterSelections(t *testing.T) []clusterSelection {
	t.Helper()
	product, err := everySelection()
	if err != nil || len(product) == 0 {
		t.Fatal("no declared cluster:", err)
	}
	return product
}

var (
	nativeTestDeclaration = regexp.MustCompile(`(?m)^func (Test(?:Ceph|RGWNative)\w*Integration)\(`)
	nativeTestPackages    = []string{"integration", "client/control", "daemon/mgr", "integration/fixture"}
)

// nativeTests are the names of the native tests, by package.
func nativeTests(t *testing.T) map[string][]string {
	t.Helper()
	tests := map[string][]string{}
	for _, pkg := range nativeTestPackages {
		files, err := filepath.Glob(filepath.Join("..", "..", filepath.FromSlash(pkg), "*_test.go"))
		if err != nil {
			t.Fatal(err)
		}
		for _, file := range files {
			source, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			for _, match := range nativeTestDeclaration.FindAllSubmatch(source, -1) {
				tests[pkg] = append(tests[pkg], string(match[1]))
			}
		}
	}
	return tests
}

// rgwNativeTests are the tests of this module, which start their own cluster.
func rgwNativeTests(t *testing.T) []string {
	t.Helper()
	tests := nativeTests(t)["integration/fixture"]
	if len(tests) == 0 {
		t.Fatal("the module declares no RGW checkpoint")
	}
	return tests
}

// Every declared cluster is one that the fixture can start, and it runs the
// test that declares it.
func TestEveryDeclaredClusterIsAdmitted(t *testing.T) {
	for _, problem := range admissionProblems(declaredClusters(t)) {
		t.Error(problem)
	}
}

// A cluster that names no key type gets AES keys and service tickets on Quincy and
// Reef, which have no other, and keeps the default of the reference on the other releases.
func TestEveryDeclaredClusterGetsAKeyTypeOfItsRelease(t *testing.T) {
	seen := 0
	for _, release := range cephReleases.Releases {
		for _, cluster := range declaredClusters(t) {
			if cluster.Since > int(release.Number) || cluster.Params["key_type"] != "" || cluster.Params["service_cipher"] != "" {
				continue
			}
			if strings.Contains(cluster.ID, " ceph=") && cluster.Params["ceph"] != release.Version {
				continue
			}
			on := declaredCluster{ID: cluster.ID, Params: maps.Clone(cluster.Params)}
			on.Params["ceph"] = release.Version
			p, err := on.profile()
			want := "aes256k"
			if oldest, e := p.checkReleases(); e == nil && oldest.Number < 19 {
				want = "aes"
			}
			env := p.containerEnvironment()
			if err != nil || p.keyType != want || p.serviceCipher != want || env["CEPH_MSGR_TEST_KEY_TYPE"] != want {
				t.Errorf("%s on %s: keys %q, service tickets %q, %v", cluster.ID, release.Version, p.keyType, p.serviceCipher, err)
			}
			seen++
		}
	}
	if seen == 0 {
		t.Fatal("every cluster names its key type")
	}
	for _, name := range []string{"CEPH_MSGR_TEST_KEY_TYPE", "CEPH_MSGR_TEST_SERVICE_CIPHER"} {
		for _, version := range []string{"17.2.8", "18.2.7", "18.2.8"} {
			env := map[string]string{cephEnv: version, name: "aes256k"}
			if _, err := loadProfile(func(name string) string { return env[name] }); err == nil || !strings.Contains(err.Error(), name) {
				t.Errorf("%s=aes256k is admitted on %s: %v", name, version, err)
			}
		}
	}
}

// Every native test runs on some cluster. A test without its own //ceph: line
// runs in the suites whose fixture selects it, and may skip in some of them.
func TestEveryNativeTestRunsSomewhere(t *testing.T) {
	type selection struct {
		run    *regexp.Regexp
		routed bool
	}
	selections := map[string]selection{}
	for _, cluster := range declaredClusters(t) {
		p, err := cluster.profile()
		if err != nil {
			continue // TestEveryDeclaredClusterIsAdmitted reports it
		}
		s := selection{regexp.MustCompile(p.testRun), p.rgwNative}
		selections[p.testRun] = s
		if !s.run.MatchString(cluster.Test) {
			t.Errorf("%s runs %s, without the test that declares it", cluster.ID, p.testRun)
		}
	}
	for pkg, tests := range nativeTests(t) {
		for _, test := range tests {
			routed := pkg == "integration/fixture"
			if !slices.ContainsFunc(slices.Collect(maps.Values(selections)), func(s selection) bool {
				return s.routed == routed && s.run.MatchString(test)
			}) {
				t.Errorf("%s %s runs on no cluster: give it a //ceph:cluster line", pkg, test)
			}
		}
	}
}

// A pull request that changes a test without its own //ceph: line runs a
// cluster whose fixture selects that test.
func TestAChangedTestRunsItself(t *testing.T) {
	read, err := readDeclarations()
	if err != nil || len(read.Others) == 0 {
		t.Fatal("no test without a //ceph: line:", err)
	}
	selected := map[string]*regexp.Regexp{}
	for _, cluster := range read.Clusters {
		if p, err := cluster.profile(); err == nil { // TestEveryDeclaredClusterIsAdmitted reports it
			selected[cluster.ID] = regexp.MustCompile(p.testRun)
		}
	}
	for test, clusters := range read.Others {
		if !slices.ContainsFunc(clusters, func(id string) bool { return selected[id] != nil && selected[id].MatchString(test) }) {
			t.Errorf("a change of %s runs %d clusters, and none selects it", test, len(clusters))
		}
	}
}

// A cluster is declared since the first release on which one of its tests runs.
// Before that every test skips, and tests.py reports a cluster without a passing
// test as a failure.
func TestEveryClusterHasATestOnItsFirstRelease(t *testing.T) {
	read, err := readDeclarations()
	if err != nil || len(read.Needs) == 0 {
		t.Fatal("no native test:", err)
	}
	for _, problem := range firstReleaseProblems(read) {
		t.Error(problem)
	}
	wrong := declarations{Needs: map[string]int{"TestCephAIntegration": 20, "TestCephBIntegration": 0}}
	for _, run := range []string{"^TestCephAIntegration$", "^TestCeph(A|B)Integration$"} {
		wrong.Clusters = append(wrong.Clusters, declaredCluster{ID: run, Since: 19, Params: map[string]string{"run": run}})
	}
	if problems := firstReleaseProblems(wrong); len(problems) != 1 || !strings.HasPrefix(problems[0], "^TestCephAIntegration$: ") {
		t.Error("only the cluster whose one test needs a later release is wrong:", problems)
	}
}

func firstReleaseProblems(read declarations) []string {
	var problems []string
	for _, cluster := range read.Clusters {
		p, err := cluster.profile()
		if err != nil {
			continue // TestEveryDeclaredClusterIsAdmitted reports it
		}
		run, runs := regexp.MustCompile(p.testRun), false
		for test, release := range read.Needs {
			runs = runs || release <= cluster.Since && run.MatchString(test)
		}
		if !runs {
			problems = append(problems, cluster.ID+": every test needs a later release than its first one: declare since=")
		}
	}
	return problems
}

// The parts of a partitioned suite are declared completely, without the whole
// suite beside them.
func TestSuitePartsAreDeclaredCompletely(t *testing.T) {
	parts := map[string][]string{}
	for _, cluster := range declaredClusters(t) {
		params := maps.Clone(cluster.Params)
		delete(params, suitePartInput.name)
		key := strings.Join(envList(params), " ")
		parts[key] = append(parts[key], cluster.Params[suitePartInput.name])
	}
	partitioned := 0
	for key, declared := range parts {
		if len(declared) == 1 && declared[0] == "" {
			continue
		}
		partitioned++
		slices.Sort(declared)
		if !slices.Equal(declared, []string{failuresPart, operationsPart}) {
			t.Errorf("%s: the parts are %v", key, declared)
		}
	}
	if partitioned == 0 {
		t.Fatal("no suite is partitioned")
	}
}
