package apiinventory

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// walkProductFiles visits non-test Go files in the product module,
// including files excluded by the host platform or build constraints.
// Paths passed to visit are slash-separated and relative to the module.
func walkProductFiles(t *testing.T, includeInternal bool, visit func(*token.FileSet, string, *ast.File)) *token.FileSet {
	t.Helper()
	return walkModuleFiles(t, includeInternal, false, visit)
}

func walkModuleFiles(t *testing.T, includeInternal, tests bool, visit func(*token.FileSet, string, *ast.File)) *token.FileSet {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	mod, err := os.ReadFile(filepath.Join(root, "go.mod"))
	if err != nil || !productModuleFile(mod) {
		t.Fatalf("module root not found at %s: %v", root, err)
	}
	fset := token.NewFileSet()
	err = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path == root {
				return nil
			}
			name := d.Name()
			if (!includeInternal && name == "internal") || name == "testdata" || strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") {
				return filepath.SkipDir
			}
			if _, err := os.Stat(filepath.Join(path, "go.mod")); err == nil {
				return filepath.SkipDir
			} else if !os.IsNotExist(err) {
				return err
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || (!tests && strings.HasSuffix(path, "_test.go")) {
			return nil
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		src, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		f, err := parser.ParseFile(fset, rel, src, parser.SkipObjectResolution|parser.ParseComments)
		if err != nil {
			return err
		}
		visit(fset, rel, f)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return fset
}
