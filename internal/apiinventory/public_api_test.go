package apiinventory

import (
	"fmt"
	"go/ast"
	"go/build"
	"go/parser"
	"go/token"
	"go/types"
	"path/filepath"
	"strings"
	"testing"
)

// internalImport reports whether an import path names an internal package.
func internalImport(path string) bool {
	return strings.Contains("/"+path+"/", "/internal/")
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

// Resolve package initializers by object identity across files, including
// dot imports, implicit const repetitions and instantiated functions.
func internalReexports(t *testing.T, path string, fs *token.FileSet, files []*ast.File, imp types.Importer) []string {
	t.Helper()
	info := &types.Info{Defs: map[*ast.Ident]types.Object{}, Uses: map[*ast.Ident]types.Object{}}
	conf := types.Config{Importer: imp}
	pkg, err := conf.Check(path, fs, files, info)
	if err != nil {
		t.Fatal(err)
	}
	defs := map[types.Object]ast.Expr{}
	for _, f := range files {
		for _, decl := range f.Decls {
			g, ok := decl.(*ast.GenDecl)
			if !ok {
				continue
			}
			var values []ast.Expr
			for _, sp := range g.Specs {
				switch s := sp.(type) {
				case *ast.TypeSpec:
					if s.Assign.IsValid() {
						defs[info.Defs[s.Name]] = s.Type
					}
				case *ast.ValueSpec:
					if len(s.Values) > 0 || g.Tok != token.CONST {
						values = s.Values
					}
					for i, id := range s.Names {
						if len(values) > 0 {
							defs[info.Defs[id]] = values[i%len(values)]
						}
					}
				}
			}
		}
	}
	seen := map[types.Object]bool{}
	var refers func(types.Object) bool
	refers = func(o types.Object) bool {
		if o == nil || o.Pkg() == nil {
			return false
		}
		if internalImport(o.Pkg().Path()) {
			return true
		}
		if seen[o] || defs[o] == nil {
			return false
		}
		seen[o] = true
		defer delete(seen, o)
		for n := range ast.Preorder(defs[o]) {
			if id, ok := n.(*ast.Ident); ok && refers(info.Uses[id]) {
				return true
			}
		}
		return false
	}
	var bad []string
	for _, name := range pkg.Scope().Names() {
		o := pkg.Scope().Lookup(name)
		if o.Exported() && refers(o) {
			bad = append(bad, fmt.Sprintf("%s: %s", fs.Position(o.Pos()), name))
		}
	}
	return bad
}

func TestPublicPackagesReexportNoInternalIdentifier(t *testing.T) {
	exports, public := moduleExports(t)
	fs := token.NewFileSet()
	imp := exportImporter(fs, exports)
	for _, path := range public {
		dir := filepath.Join("../..", strings.TrimPrefix(path, modulePath))
		p, err := build.Default.ImportDir(dir, 0)
		if err != nil {
			t.Fatal(err)
		}
		var files []*ast.File
		for _, name := range p.GoFiles {
			f, err := parser.ParseFile(fs, filepath.Join(dir, name), nil, parser.SkipObjectResolution)
			if err != nil {
				t.Fatal(err)
			}
			files = append(files, f)
		}
		for _, bad := range internalReexports(t, path, fs, files, imp) {
			t.Error(bad)
		}
	}
}

func TestInternalReexportsRefusesEachForm(t *testing.T) {
	exports, _ := moduleExports(t)
	fs := token.NewFileSet()
	var files []*ast.File
	for _, src := range []string{`package p
 import . "github.com/JSYoo5B/ceph-msgr-go/internal/proto/codec"
 var hidden=DecodeAddress
 var Dot=DecodeAddresses
 var Generic=Ascending[int]
 var Closure=func(){_ = DecodeAddress}
 `, `package p
 import tr "github.com/JSYoo5B/ceph-msgr-go/internal/transport"
 var Indirect=hidden
 type Alias=[]tr.Reader
 const (private=tr.Revision1; Repeated)
 var Wrapped=(tr.ReadBanner)
 const Converted=uint64(tr.Revision1)
 const Own=42
 var Local=Own
 `} {
		f, err := parser.ParseFile(fs, "p.go", src, 0)
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, f)
	}
	got := internalReexports(t, modulePath+"/p", fs, files, exportImporter(fs, exports))
	for i, s := range got {
		_, got[i], _ = strings.Cut(s, ": ")
	}
	if strings.Join(got, " ") != "Alias Closure Converted Dot Generic Indirect Repeated Wrapped" {
		t.Fatal(got)
	}
}
