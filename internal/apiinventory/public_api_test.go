package apiinventory

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// internalImport reports whether an import path names an internal package.
func internalImport(path string) bool {
	return strings.Contains("/"+path+"/", "/internal/")
}

// internalReexports lists the exported identifiers of f declared as a type
// alias of a type expression that names an internal package, or as a const or
// var whose value is an identifier of one. Such a declaration publishes an
// internal identifier under a public name. A public constant of a public type
// converted from an internal value (T(internal.X)) is a declaration of its
// own and is not reported. A const without values is checked against the
// expression list it inherits from its group.
func internalReexports(fset *token.FileSet, f *ast.File) []string {
	internal := map[string]bool{}
	for _, im := range f.Imports {
		path, err := strconv.Unquote(im.Path.Value)
		if err != nil || !internalImport(path) {
			continue
		}
		name := filepath.Base(path)
		if im.Name != nil {
			name = im.Name.Name
		}
		internal[name] = true
	}
	if len(internal) == 0 {
		return nil
	}
	names := func(e ast.Expr) bool {
		found := false
		ast.Inspect(e, func(n ast.Node) bool {
			if s, ok := n.(*ast.SelectorExpr); ok {
				if x, ok := s.X.(*ast.Ident); ok && internal[x.Name] {
					found = true
				}
			}
			return !found
		})
		return found
	}
	var out []string
	report := func(id *ast.Ident, kind string) {
		out = append(out, fset.Position(id.Pos()).String()+": "+kind+" "+id.Name)
	}
	for _, d := range f.Decls {
		g, ok := d.(*ast.GenDecl)
		if !ok {
			continue
		}
		// A const spec without values repeats the previous non-empty
		// expression list of its group, so it re-exports what that list names.
		var inherited []ast.Expr
		for _, s := range g.Specs {
			switch s := s.(type) {
			case *ast.TypeSpec:
				if s.Name.IsExported() && s.Assign.IsValid() && names(s.Type) {
					report(s.Name, "type alias")
				}
			case *ast.ValueSpec:
				values := s.Values
				if g.Tok == token.CONST {
					if len(values) == 0 {
						values = inherited
					} else {
						inherited = values
					}
				}
				for i, id := range s.Names {
					if !id.IsExported() || i >= len(values) {
						continue
					}
					if sel, ok := ast.Unparen(values[i]).(*ast.SelectorExpr); ok && names(sel) {
						report(id, g.Tok.String())
					}
				}
			}
		}
	}
	return out
}

// productModuleFile reports whether mod, the contents of a go.mod file,
// declares the product module on its first line. A Windows checkout may
// write the file with CRLF line endings, so a trailing carriage return of
// that line is ignored.
func productModuleFile(mod []byte) bool {
	line, _, found := strings.Cut(string(mod), "\n")
	return found && strings.TrimSuffix(line, "\r") == "module github.com/JSYoo5B/ceph-msgr-go"
}

// TestProductModuleFileAcceptsEitherLineEnding checks the module-root test
// above against both line endings and against other first lines.
func TestProductModuleFileAcceptsEitherLineEnding(t *testing.T) {
	for _, c := range []struct {
		mod  string
		want bool
	}{
		{"module github.com/JSYoo5B/ceph-msgr-go\n\ngo 1.25.0\n", true},
		{"module github.com/JSYoo5B/ceph-msgr-go\r\n\r\ngo 1.25.0\r\n", true},
		{"module github.com/JSYoo5B/ceph-msgr-go/integration/fixture\n", false},
		{"module github.com/JSYoo5B/ceph-msgr-go2\r\n", false},
		{"module github.com/JSYoo5B/ceph-msgr-go\r\r\n", false},
		{"module github.com/JSYoo5B/ceph-msgr-go", false},
		{"", false},
	} {
		if got := productModuleFile([]byte(c.mod)); got != c.want {
			t.Errorf("productModuleFile(%q) = %v, want %v", c.mod, got, c.want)
		}
	}
}

// TestPublicPackagesReexportNoInternalIdentifier walks every package of the
// product module outside internal/ (nested modules excluded) and fails on an
// exported type alias, const or var that re-exports an identifier of an
// internal package. Protocol data types are declared in the public ceph/*
// packages instead, and internal code uses them.
func TestPublicPackagesReexportNoInternalIdentifier(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	mod, err := os.ReadFile(filepath.Join(root, "go.mod"))
	if err != nil || !productModuleFile(mod) {
		t.Fatalf("module root not found at %s: %v", root, err)
	}
	fset := token.NewFileSet()
	files := 0
	err = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			name := d.Name()
			if path != root && (name == "internal" || name == "testdata" || strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_")) {
				return filepath.SkipDir
			}
			if path != root {
				if _, err := os.Stat(filepath.Join(path, "go.mod")); err == nil {
					return filepath.SkipDir
				}
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		f, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		files++
		for _, r := range internalReexports(fset, f) {
			t.Error(strings.TrimPrefix(r, root+string(filepath.Separator)))
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if files < 100 {
		t.Fatalf("walked only %d public files", files)
	}
}

// TestInternalReexportsRefusesEachForm checks the scanner itself: every form
// of re-export is reported, and public declarations that only use an internal
// package are not.
func TestInternalReexportsRefusesEachForm(t *testing.T) {
	const src = `package p

import (
	"errors"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	osdproto "github.com/JSYoo5B/ceph-msgr-go/internal/proto/osd"
	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
)

type (
	Reply      = osdproto.Reply
	Replies    = []osdproto.Reply
	Address    = ceph.Address
	unexported = osdproto.Reply
)

type Own struct{ R osdproto.Reply }

type Mode uint8

const (
	FlagAck        = osdproto.FlagAck
	Typed   uint64 = (osdproto.FlagOnDisk)
	Width          = 8
	Own     Mode   = Mode(osdproto.XattrCompareU64)
	private        = osdproto.FlagAck
)

const (
	hidden = osdproto.MaxPGListFilterName
	Repeated
	Counted = iota
	Next
)

var (
	ErrFeatures = transport.ErrFeatures
	ErrOwn      = errors.New("own")
	Wrapped     = (transport.ErrFeatures)
	Built       = osdproto.NewThing()
)
`
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "p.go", src, parser.SkipObjectResolution)
	if err != nil {
		t.Fatal(err)
	}
	got := internalReexports(fset, f)
	want := []string{"type alias Reply", "type alias Replies", "const FlagAck", "const Typed", "const Repeated", "var ErrFeatures", "var Wrapped"}
	if len(got) != len(want) {
		t.Fatalf("got %q, want %q", got, want)
	}
	for i := range want {
		if !strings.HasSuffix(got[i], ": "+want[i]) {
			t.Fatalf("got %q, want %q", got, want)
		}
	}
}
