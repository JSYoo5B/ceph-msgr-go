package apiinventory

import (
	"bufio"
	"bytes"
	"fmt"
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

const modulePath = "github.com/JSYoo5B/ceph-msgr-go"

// moduleExports lists, through the go command, the export data file of every
// package that the product module's packages import, and the import paths of
// the module's public packages (those outside internal/). Nested modules are
// not part of the pattern ./... and are left out, and so are packages
// that hold only tests.
func moduleExports(t *testing.T) (exports map[string]string, public []string) {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("go", "list", "-export", "-deps", "-f", "{{.ImportPath}}\t{{.Export}}\t{{.Module}}\t{{len .GoFiles}}", "./...")
	cmd.Dir = root
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list -export: %v\n%s", err, stderr.Bytes())
	}
	exports = map[string]string{}
	scan := bufio.NewScanner(bytes.NewReader(out))
	for scan.Scan() {
		f := strings.Split(scan.Text(), "\t")
		if len(f) != 4 {
			t.Fatalf("unexpected go list line %q", scan.Text())
		}
		exports[f[0]] = f[1]
		if f[2] == modulePath && f[3] != "0" && !internalImport(f[0]) {
			public = append(public, f[0])
		}
	}
	if err := scan.Err(); err != nil {
		t.Fatal(err)
	}
	if len(public) < 15 {
		t.Fatalf("found only %d public packages: %q", len(public), public)
	}
	sort.Strings(public)
	return exports, public
}

// exportImporter imports packages from the export data files go list named.
func exportImporter(fset *token.FileSet, exports map[string]string) types.Importer {
	return importer.ForCompiler(fset, "gc", func(path string) (io.ReadCloser, error) {
		file := exports[path]
		if file == "" {
			return nil, fmt.Errorf("no export data for %s", path)
		}
		return os.Open(file)
	})
}

// internalTypeUses lists the exported API of pkg that has a type declared in
// an internal package in its signature, its type or its fields: exported
// functions, variables and constants, and for every exported type its
// underlying type, its exported and promoted fields and its method set.
// Unexported types of the module reached from there are followed too, since
// a caller can use their exported fields and methods through a value it gets.
// A public type of another package is checked as part of that package.
func internalTypeUses(fset *token.FileSet, pkg *types.Package) []string {
	var out []string
	report := func(obj types.Object, what string, t types.Type) {
		out = append(out, fmt.Sprintf("%s: %s %s mentions %s", fset.Position(obj.Pos()), what, obj.Name(), types.TypeString(t, nil)))
	}
	seen := map[types.Type]bool{}
	// first returns the first internal named type that t mentions, if any.
	var first func(t types.Type) types.Type
	// owned reports whether n is an unexported type of a module package,
	// whose exported members a caller reaches only through n.
	owned := func(n *types.Named) bool {
		p := n.Obj().Pkg()
		return p != nil && !n.Obj().Exported() && (p.Path() == modulePath || strings.HasPrefix(p.Path(), modulePath+"/"))
	}
	var members func(n *types.Named) types.Type
	// typeParams checks the constraints of a type parameter list: of a
	// generic type, alias or function, used or not in what it declares.
	typeParams := func(list *types.TypeParamList) types.Type {
		for i := range list.Len() {
			if m := first(list.At(i)); m != nil {
				return m
			}
		}
		return nil
	}
	first = func(t types.Type) types.Type {
		switch t := t.(type) {
		case *types.Alias:
			if p := t.Obj().Pkg(); p != nil && internalImport(p.Path()) {
				return t
			}
			// The declared type parameters and the type arguments of a
			// generic alias need not appear in its right-hand side.
			if m := typeParams(t.TypeParams()); m != nil {
				return m
			}
			for i := range t.TypeArgs().Len() {
				if m := first(t.TypeArgs().At(i)); m != nil {
					return m
				}
			}
			return first(types.Unalias(t))
		case *types.Named:
			if p := t.Obj().Pkg(); p != nil && p.Path() == modulePath+"/wire" && pkg.Path() != p.Path() && (t.Obj().Name() == "Encoder" || t.Obj().Name() == "Decoder") {
				return t
			}
			if p := t.Obj().Pkg(); p != nil && internalImport(p.Path()) {
				return t
			}
			for i := range t.TypeArgs().Len() {
				if m := first(t.TypeArgs().At(i)); m != nil {
					return m
				}
			}
			if owned(t) {
				return members(t)
			}
		case *types.Pointer:
			return first(t.Elem())
		case *types.Slice:
			return first(t.Elem())
		case *types.Array:
			return first(t.Elem())
		case *types.Chan:
			return first(t.Elem())
		case *types.Map:
			if m := first(t.Key()); m != nil {
				return m
			}
			return first(t.Elem())
		case *types.Signature:
			// Type parameters of a generic function are part of its
			// signature even when no value parameter uses them.
			if m := typeParams(t.TypeParams()); m != nil {
				return m
			}
			if m := first(t.Params()); m != nil {
				return m
			}
			return first(t.Results())
		case *types.Tuple:
			for i := range t.Len() {
				if m := first(t.At(i).Type()); m != nil {
					return m
				}
			}
		case *types.Struct:
			for i := range t.NumFields() {
				if f := t.Field(i); f.Exported() || f.Embedded() {
					if m := first(f.Type()); m != nil {
						return m
					}
				}
			}
		case *types.Interface:
			for i := range t.NumMethods() {
				if m := first(t.Method(i).Type()); m != nil {
					return m
				}
			}
			// Embedded types carry the terms of a constraint such as
			// [T internal.Tag | uint8].
			for i := range t.NumEmbeddeds() {
				if m := first(t.EmbeddedType(i)); m != nil {
					return m
				}
			}
		case *types.TypeParam:
			// A constraint may mention its own parameter, as in
			// [T interface{ Next() T }]; visit each parameter once.
			if seen[t] {
				return nil
			}
			seen[t] = true
			return first(t.Constraint())
		case *types.Union:
			for i := range t.Len() {
				if m := first(t.Term(i).Type()); m != nil {
					return m
				}
			}
		}
		return nil
	}
	// members checks the fields and the method set of a named type once.
	members = func(n *types.Named) types.Type {
		if seen[n] {
			return nil
		}
		seen[n] = true
		if m := typeParams(n.TypeParams()); m != nil {
			return m
		}
		if m := first(n.Underlying()); m != nil {
			return m
		}
		set := types.NewMethodSet(types.NewPointer(n))
		if types.IsInterface(n) {
			set = types.NewMethodSet(n)
		}
		for i := range set.Len() {
			if f := set.At(i).Obj(); f.Exported() {
				if m := first(f.Type()); m != nil {
					return m
				}
			}
		}
		return nil
	}
	scope := pkg.Scope()
	for _, name := range scope.Names() {
		obj := scope.Lookup(name)
		if !obj.Exported() {
			continue
		}
		switch obj := obj.(type) {
		case *types.Func:
			if m := first(obj.Type()); m != nil {
				report(obj, "func", m)
			}
		case *types.Var:
			if m := first(obj.Type()); m != nil {
				report(obj, "var", m)
			}
		case *types.Const:
			if m := first(obj.Type()); m != nil {
				report(obj, "const", m)
			}
		case *types.TypeName:
			t := obj.Type()
			if a, ok := t.(*types.Alias); ok {
				if m := first(a); m != nil {
					report(obj, "type", m)
				}
				continue
			}
			n, ok := t.(*types.Named)
			if !ok {
				continue
			}
			if m := members(n); m != nil {
				report(obj, "type", m)
			}
		}
	}
	return out
}

// TestPublicPackagesExposeNoInternalType fails when an exported function,
// method, field, variable, constant or type of a public package of the
// product module has a type from an internal package in its signature or
// fields. A caller cannot name such a type, and its methods would still make
// the internal API part of the public one.
func TestPublicPackagesExposeNoInternalType(t *testing.T) {
	exports, public := moduleExports(t)

	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	imp := exportImporter(fset, exports)
	for _, path := range public {
		pkg, err := imp.Import(path)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range internalTypeUses(fset, pkg) {
			t.Errorf("%s: %s", path, strings.TrimPrefix(r, root+string(filepath.Separator)))
		}
	}
}

// TestInternalTypeUsesRefusesEachForm checks the scanner itself on a package
// that exposes internal types in each form it looks at, next to public
// declarations that only use them internally.
func TestInternalTypeUsesRefusesEachForm(t *testing.T) {
	const src = `package p

import (
	"net"
 "github.com/JSYoo5B/ceph-msgr-go/wire"

	"github.com/JSYoo5B/ceph-msgr-go/internal/transport"
)

type Field struct{ Reader *transport.Reader }

type Embedded struct{ *transport.Writer }

type hidden struct{ Compression transport.CompressionAlgorithm }

type Promoted struct{ hidden }

type Method struct{ r *transport.Reader }

func (Method) Frame() transport.Frame { return transport.Frame{} }

type conn struct{}

func (conn) Writer() *transport.Writer { return nil }

func Open() conn { return conn{} }

type Callback func(*transport.Reader) error

type Slice []transport.Tag

type Iface interface{ Read() (transport.Frame, error) }

type Generic[T transport.Tag | uint8] struct{}

func Encode(*wire.Encoder){}
func (Method) Decode(*wire.Decoder){}
func Param(map[string]*transport.Reader) {}

var Inferred = transport.NewWriter(nil, 0)

const Typed transport.Tag = 1

type Own struct {
	Conn   net.Conn
	reader *transport.Reader
}

func (Own) read() transport.Frame { return transport.Frame{} }

func Plain(net.Conn) error { return nil }

type Compression uint8

const Zstd = Compression(transport.CompAlgZstd)

func GenericFunc[T transport.Tag]() {}

type Recursive[T interface{ Next() T }] struct{}

type RecursiveInternal[T interface {
	Next() T
	Frame() transport.Frame
}] struct{}

func RecursiveFunc[T interface{ Next() T }](T) {}

type GenericAlias[T transport.Tag] = struct{}

type Drop[T any] = struct{}

type Elements[T any] = []T

var AliasArg Drop[transport.Tag]

var AliasPlain Elements[uint8]

type hiddenGeneric[T transport.Tag | uint8] struct{}

func OpenGeneric() hiddenGeneric[uint8] { return hiddenGeneric[uint8]{} }
`
	exports, _ := moduleExports(t)
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "p.go", src, 0)
	if err != nil {
		t.Fatal(err)
	}
	conf := types.Config{Importer: exportImporter(fset, exports)}
	pkg, err := conf.Check(modulePath+"/p", fset, []*ast.File{f}, nil)
	if err != nil {
		t.Fatal(err)
	}
	got := internalTypeUses(fset, pkg)
	want := []string{"func Encode", "type Callback", "type Embedded", "type Field", "type Generic", "type Iface", "type Method", "func Open", "func Param", "type Promoted", "type Slice", "const Typed", "var Inferred", "func GenericFunc", "type RecursiveInternal", "type GenericAlias", "var AliasArg", "func OpenGeneric"}
	sort.Strings(want)
	var names []string
	for _, g := range got {
		_, rest, _ := strings.Cut(g, ": ")
		what, _, _ := strings.Cut(rest, " mentions ")
		names = append(names, what)
	}
	sort.Strings(names)
	if strings.Join(names, "\n") != strings.Join(want, "\n") {
		t.Fatalf("got\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}
