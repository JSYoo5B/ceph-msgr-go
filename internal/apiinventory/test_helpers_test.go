package apiinventory

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path"
	"strconv"
	"strings"
	"testing"
)

// Keep testcluster's existing name. A helper's subpackages are also helpers.
func testHelperName(name string) bool {
	return name == "testcluster" || strings.HasSuffix(name, "test")
}

func testHelper(pkg string) bool {
	sub, ok := strings.CutPrefix(pkg, modulePath+"/internal/")
	if !ok {
		return false
	}
	for part := range strings.SplitSeq(sub, "/") {
		if testHelperName(part) {
			return true
		}
	}
	return false
}

func TestProductFilesKeepTestHelpersIsolated(t *testing.T) {
	walkProductFiles(t, true, func(fset *token.FileSet, rel string, f *ast.File) {
		pkg := path.Join(modulePath, path.Dir(rel))
		checkTestHelpers(pkg, f, func(pos token.Pos, problem string) {
			t.Errorf("%s: %s", fset.Position(pos), problem)
		})
	})
}

// Refuse references to the hook installer, including taking a function
// value and calling it indirectly. The daemon core may still read Hooks.
func checkTestHelpers(pkg string, f *ast.File, report func(token.Pos, string)) {
	const daemon = modulePath + "/internal/daemon"
	names := map[string]bool{".": pkg == daemon}
	for _, imp := range f.Imports {
		imported, err := strconv.Unquote(imp.Path.Value)
		if err != nil {
			report(imp.Pos(), err.Error())
			continue
		}
		if testHelper(imported) && !testHelper(pkg) {
			report(imp.Pos(), "test helper imported outside tests: "+imported)
		}
		if imported == daemon {
			name := "daemon"
			if imp.Name != nil {
				name = imp.Name.Name
			}
			names[name] = true
		}
	}
	ast.PreorderStack(f, nil, func(node ast.Node, stack []ast.Node) bool {
		id, ok := node.(*ast.Ident)
		if !ok || id.Name != "WithHooks" {
			return true
		}
		name := "."
		switch parent := stack[len(stack)-1].(type) {
		case *ast.FuncDecl:
			return true // The installer declaration itself.
		case *ast.SelectorExpr:
			if parent.Sel == id {
				alias, ok := ast.Unparen(parent.X).(*ast.Ident)
				if !ok {
					return true
				}
				name = alias.Name
			}
		}
		if names[name] {
			report(id.Pos(), "internal/daemon.WithHooks is reserved for _test.go files")
		}
		return true
	})
}

func TestTestHelperCheck(t *testing.T) {
	for _, tc := range []struct {
		dir, src, want string
	}{
		{"client/p", `import _ "M/internal/newtest"`, "test helper"},
		{"internal/core", `import support "M/internal/clienttest/sub"`, "test helper"},
		{"internal/core", `import _ "M/internal/testcluster"`, "test helper"},
		{"internal/daemontest", `import _ "M/internal/testcluster"`, ""},
		{"internal/core", `import _ "other/internal/clienttest"`, ""},
		{"client/p", `import "M/internal/daemon"
func f(){daemon.WithHooks()}`, "WithHooks"},
		{"internal/daemontest", `import d "M/internal/daemon"
var install = d.WithHooks`, "WithHooks"},
		{"client/p", `import . "M/internal/daemon"
func f(){WithHooks()}`, "WithHooks"},
		{"internal/daemon", `func f(){WithHooks()}`, "WithHooks"},
		{"internal/daemon", `func WithHooks(){}`, ""},
		{"internal/daemoncore", `import "M/internal/daemon"
func f(){daemon.HooksFrom(); other.WithHooks()}`, ""},
	} {
		src := "package p\n" + strings.ReplaceAll(tc.src, "M/", modulePath+"/")
		f, err := parser.ParseFile(token.NewFileSet(), "p.go", src, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		checkTestHelpers(modulePath+"/"+tc.dir, f, func(_ token.Pos, problem string) { got = append(got, problem) })
		if (tc.want == "" && len(got) != 0) || (tc.want != "" && (len(got) != 1 || !strings.Contains(got[0], tc.want))) {
			t.Errorf("%s: %s: got %q, want %q", tc.dir, tc.src, got, tc.want)
		}
	}
}
