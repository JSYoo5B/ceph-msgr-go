// Package workflowcheck checks the Actions documents as YAML, including
// composite steps, literal runner labels, and cache grants across local calls.
package workflowcheck

import (
	"fmt"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

type action struct {
	Uses string
	With map[string]string
}

type job struct {
	action `yaml:",inline"`
	Mode   string `yaml:"cache-mode"`
	Steps  []action
}

type trigger struct {
	Inputs map[string]struct{ Default string }
}

type workflow struct {
	On   map[string]yaml.Node
	Mode string `yaml:"cache-mode"`
	Jobs map[string]job
	Runs struct{ Steps []action }
}

const root = "../../.."

func workflows(t *testing.T) map[string]workflow {
	t.Helper()
	files := map[string]workflow{}
	for _, pattern := range []string{".github/workflows/*.y*ml", ".github/actions/*/action.y*ml"} {
		paths, err := filepath.Glob(filepath.Join(root, pattern))
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range paths {
			data, err := os.ReadFile(name)
			if err != nil {
				t.Fatal(err)
			}
			var w workflow
			if err := yaml.Unmarshal(data, &w); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			key, err := filepath.Rel(root, name)
			if err != nil {
				t.Fatal(err)
			}
			files["./"+filepath.ToSlash(key)] = w
		}
	}
	if len(files) == 0 {
		t.Fatal("no workflows")
	}
	return files
}

var sha = regexp.MustCompile(`@[0-9a-fA-F]{40}$`)
var floating = regexp.MustCompile(`\b(ubuntu|windows|macos)-latest\b`)

func pins(files map[string]workflow) []string {
	var problems []string
	seen := map[string]string{}
	for name, w := range files {
		check := func(a action) {
			if a.Uses == "" || strings.HasPrefix(a.Uses, "./") {
				return
			}
			if !sha.MatchString(a.Uses) {
				problems = append(problems, name+": unpinned "+a.Uses)
				return
			}
			owner, revision, _ := strings.Cut(a.Uses, "@")
			parts := strings.Split(owner, "/")
			if len(parts) < 2 {
				problems = append(problems, name+": invalid "+owner)
				return
			}
			repo := strings.ToLower(strings.Join(parts[:2], "/"))
			if pin, ok := seen[repo]; ok && pin != revision {
				problems = append(problems, "mixed pins for "+repo)
			}
			seen[repo] = revision
		}
		for _, j := range w.Jobs {
			check(j.action)
			for _, a := range j.Steps {
				check(a)
			}
		}
		for _, a := range w.Runs.Steps {
			check(a)
		}
	}
	return problems
}

func checkUpdateDirectories(t *testing.T, files map[string]workflow) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(root, ".github/dependabot.yml"))
	if err != nil {
		t.Fatal(err)
	}
	var config struct {
		Updates []struct {
			Ecosystem   string `yaml:"package-ecosystem"`
			Directories []string
		}
	}
	if err := yaml.Unmarshal(data, &config); err != nil {
		t.Fatal(err)
	}

	want := []string{"/"}
	for name := range files {
		if strings.HasPrefix(name, "./.github/actions/") {
			want = append(want, path.Dir(strings.TrimPrefix(name, ".")))
		}
	}
	slices.Sort(want)
	for _, update := range config.Updates {
		if update.Ecosystem == "github-actions" {
			slices.Sort(update.Directories)
			if !slices.Equal(update.Directories, want) {
				t.Errorf("Dependabot github-actions directories = %v, want %v", update.Directories, want)
			}
			return
		}
	}
	t.Error("missing Dependabot github-actions update")
}

func TestPins(t *testing.T) {
	files := workflows(t)
	checkUpdateDirectories(t, files)
	for _, problem := range pins(files) {
		t.Error(problem)
	}
	for name := range files {
		source, err := os.ReadFile(filepath.Join(root, name))
		if err != nil {
			t.Fatal(err)
		}
		if floating.Match(source) {
			t.Errorf("%s uses a floating runner", name)
		}
	}
}

func TestRefuseFloatingPinsAndPartialUpdates(t *testing.T) {
	for _, label := range []string{"ubuntu-latest", "macos-latest", "windows-latest"} {
		if !floating.MatchString("os: [" + label + "]") {
			t.Error(label)
		}
	}
	for _, revision := range []string{"v4", strings.Repeat("a", 39), strings.Repeat("f", 40)} {
		var w workflow
		w.Runs.Steps = []action{{Uses: "actions/cache/save@" + revision}, {Uses: "actions/cache/restore@" + strings.Repeat("a", 40)}}
		if len(pins(map[string]workflow{"action": w})) == 0 {
			t.Error(revision)
		}
	}
}

// Tokens inherit a caller's ceiling when the called job declares no mode.
// Only a call with the workflow's own revision may leave the token uncapped.
const (
	restore = 1
	save    = 2
	own     = "${{ github.workflow_sha }}"
	input   = "${{ inputs.ref }}"
)

var modes = map[string]int{"read": restore, "write": restore | save, "write-only": save, "none": 0}

func cacheProblems(files map[string]workflow) []string {
	var problems []string
	var visit func(string, int, bool, int)
	visit = func(name string, ceiling int, selected bool, depth int) {
		w, ok := files[name]
		if !ok || depth > len(files) {
			problems = append(problems, name+": unknown or recursive workflow")
			return
		}
		if _, valid := modes[w.Mode]; w.Mode != "" && !valid {
			problems = append(problems, name+": invalid workflow cache-mode")
		}
		for id, j := range w.Jobs {
			where := name + "/" + id
			mode := j.Mode
			if mode == "" {
				mode = w.Mode
			}
			access := ceiling
			if mode != "" {
				grant, valid := modes[mode]
				if !valid || grant & ^ceiling != 0 {
					problems = append(problems, where+": invalid or elevated cache-mode")
				}
				access = grant
			}
			check := func(ref string) bool {
				// Only automatic PR callers select their base, and a promotion's
				// qualification keeps its own revision. The automatic calls are
				// read-only. Writable periodic calls resolve to own.
				const automatic = "${{ github.event_name == 'pull_request' && !inputs.release_retry && github.event.pull_request.base.sha || github.workflow_sha }}"
				automaticGate := name == "./.github/workflows/native-scenarios.yml" && ref == automatic
				other := ref != "" && ref != own && !automaticGate && (ref != input || selected)
				if other && access&save != 0 {
					problems = append(problems, where+": selected revision needs cache-mode: read")
				}
				return other
			}
			if strings.HasPrefix(j.Uses, "./.github/workflows/") {
				visit(j.Uses, access, check(j.With["ref"]), depth+1)
			}
			for _, step := range j.Steps {
				if strings.HasPrefix(step.Uses, "actions/checkout@") {
					check(step.With["ref"])
				}
			}
		}
	}
	for name, w := range files {
		// Only a reusable-only workflow whose ref has no nonempty default
		// can delegate validation of inputs.ref to every call site. A manual
		// dispatch can supply an independent ref without such a caller.
		node, reusable := w.On["workflow_call"]
		var call trigger
		if reusable {
			if err := node.Decode(&call); err != nil {
				problems = append(problems, name+": invalid workflow_call")
				continue
			}
		}
		delegated := reusable && len(w.On) == 1 && call.Inputs["ref"].Default == ""
		visit(name, restore|save, !delegated, 0)
	}
	return problems
}

func TestCacheTokenPolicy(t *testing.T) {
	files := workflows(t)
	for _, problem := range cacheProblems(files) {
		t.Error(problem)
	}
	// The command can fetch blobs from another revision before it delegates.
	for _, id := range []string{"ci-command/serve", "ci-command-request/request", "ci-command-request/run", "ci-command-request/checks"} {
		file, key, _ := strings.Cut(id, "/")
		if files["./.github/workflows/"+file+".yml"].Jobs[key].Mode != "read" {
			t.Errorf("%s must cap the request", id)
		}
	}
	for _, id := range []string{"ceph", "checks"} {
		j := files["./.github/workflows/periodic.yml"].Jobs[id]
		if j.Mode != "" || j.With["ref"] != own {
			t.Errorf("periodic %s must use the workflow revision and retain its default token", id)
		}
	}
}

func TestRefuseInvalidCacheGrants(t *testing.T) {
	const child = "./.github/workflows/child.yml"
	for _, tt := range []struct {
		caller, callee string
		want           bool
	}{
		{"read", "", true}, {"read", "read", true}, {"read", "none", true}, {"", "", false},
		{"read", "write", false}, {"read", "write-only", false}, {"none", "read", false},
		{"${{ inputs.mode }}", "", false}, {"read", "${{ inputs.mode }}", false},
	} {
		t.Run(fmt.Sprintf("%s-%s", tt.caller, tt.callee), func(t *testing.T) {
			files := map[string]workflow{
				"caller": {Jobs: map[string]job{"call": {Mode: tt.caller, action: action{Uses: child, With: map[string]string{"ref": "other"}}}}},
				child:    {On: map[string]yaml.Node{"workflow_call": {}}, Jobs: map[string]job{"run": {Mode: tt.callee, Steps: []action{{Uses: "actions/checkout@v7", With: map[string]string{"ref": input}}}}}},
			}
			if got := cacheProblems(files); (len(got) == 0) != tt.want {
				t.Errorf("problems: %v", got)
			}
		})
	}
}

func TestDirectCheckoutNeedsItsOwnCap(t *testing.T) {
	for _, ref := range []string{"other", input} {
		j := job{Steps: []action{{Uses: "actions/checkout@v7", With: map[string]string{"ref": ref}}}}
		w := workflow{On: map[string]yaml.Node{"workflow_dispatch": {}}, Jobs: map[string]job{"run": j}}
		if len(cacheProblems(map[string]workflow{"manual": w})) == 0 {
			t.Fatalf("accepted writable checkout of %s", ref)
		}
		w.Mode = "read"
		if got := cacheProblems(map[string]workflow{"manual": w}); len(got) != 0 {
			t.Fatal(got)
		}
	}
}
