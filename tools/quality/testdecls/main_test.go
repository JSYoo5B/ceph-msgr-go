package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

var shapes = map[string]string{
	"doc.go": "package p\n",
	"shapes_test.go": `package p

import (
	"os"
	"testing"
)

type suite struct{}

func Test(t *testing.T) {}

func TestX(_ *testing.T) {}

func (s suite) TestY(t *testing.T) {}

func Testable(n int) bool { return n > 0 }

func TestMain(m *testing.M) { os.Exit(m.Run()) }

func TestResult(t *testing.T) error { return nil }

func TestTwo(a, b *testing.T) {}

func TestGeneric[P any](t *testing.T) {}

func TestÉcole(t *testing.T) {}

func Test_under(t *testing.T) {}
`,
	"alias_test.go": `package p

import testpkg "testing"

func TestAlias(t *testpkg.T) {}
`,
	"wrong_test.go": "package p\n\nconst doc = `\nfunc TestActual(t *testing.T) {}\n`\n",
	"right_test.go": "package p\n\nimport \"testing\"\n\nfunc TestActual(t *testing.T) {}\n",
	"external_test.go": `package p_test

import . "testing"

func TestDot(t *T) {}
`,
	"helper.go": "package p\n\nimport \"testing\"\n\nfunc TestInSource(t *testing.T) {}\n",
}

func writeTree(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, text := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// TestShapeMatchesGoTestList compares the test shape with go test's own
// listing for every shape go test compiles.
func TestShapeMatchesGoTestList(t *testing.T) {
	files := map[string]string{"go.mod": "module example.com/p\n\ngo 1.24\n"}
	for name, text := range shapes {
		files[name] = text
	}
	files["shapes_test.go"] = strings.NewReplacer(
		"func TestResult(t *testing.T) error { return nil }", "",
		"func TestTwo(a, b *testing.T) {}", "",
		"func TestGeneric[P any](t *testing.T) {}", "").Replace(shapes["shapes_test.go"])
	dir := writeTree(t, files)
	cmd := exec.Command("go", "test", "-list", "^Test", ".")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOFLAGS=-mod=mod")
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go test -list: %v\n%s", err, output)
	}
	listed := map[string]bool{}
	for _, line := range strings.Split(strings.TrimSpace(string(output)), "\n") {
		if strings.HasPrefix(line, "Test") {
			listed[line] = true
		}
	}
	shaped := map[string]bool{}
	for name, src := range files {
		if !strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), name, src, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range file.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok && fn.Recv == nil && isTest(fn) {
				shaped[fn.Name.Name] = true
			}
		}
	}
	if len(listed) == 0 || !maps.Equal(listed, shaped) {
		t.Fatalf("go test lists %v, the parser finds %v", listed, shaped)
	}
}
