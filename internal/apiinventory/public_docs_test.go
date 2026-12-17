package apiinventory

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path"
	"strings"
	"testing"
	"unicode"
)

func TestGodocDocumentsEveryExport(t *testing.T) {
	// Named types may be documented in another file in the same package.
	packages := make(map[string][]*ast.File)
	positions := walkProductFiles(t, false, func(_ *token.FileSet, rel string, f *ast.File) {
		key := path.Dir(rel)
		packages[key] = append(packages[key], f)
	})
	for _, files := range packages {
		checkExportDocs(files, func(id *ast.Ident, problem string) {
			t.Errorf("%s: %s %s", positions.Position(id.Pos()), id.Name, problem)
		})
	}
}

func checkExportDocs(files []*ast.File, report func(*ast.Ident, string)) {
	documented := make(map[string]bool)
	for _, f := range files {
		for _, decl := range f.Decls {
			g, ok := decl.(*ast.GenDecl)
			if !ok || g.Tok != token.TYPE {
				continue
			}
			for _, spec := range g.Specs {
				typ := spec.(*ast.TypeSpec)
				doc := typ.Doc
				if doc == nil {
					doc = g.Doc
				}
				name := typ.Name
				documented[name.Name] = doc.Text() != ""
				if name.IsExported() {
					checkDocName(name, doc, report)
				}
			}
		}
	}
	for _, f := range files {
		for _, d := range f.Decls {
			switch d := d.(type) {
			case *ast.FuncDecl:
				if !d.Name.IsExported() {
					continue
				}
				if d.Recv != nil {
					if !exportedReceiver(d.Recv.List[0].Type) {
						continue
					}
					// Standard interface methods inherit the interface contract.
					switch d.Name.Name {
					case "String", "GoString", "Format", "Error", "Unwrap", "Is", "As":
						if d.Doc == nil {
							continue
						}
					}
				}
				checkDocName(d.Name, d.Doc, report)
			case *ast.GenDecl:
				if d.Tok == token.CONST || d.Tok == token.VAR {
					checkValueDocs(d, documented, report)
				}
			}
		}
	}
}

func exportedReceiver(expr ast.Expr) bool {
	switch r := ast.Unparen(expr).(type) {
	case *ast.StarExpr:
		return exportedReceiver(r.X)
	case *ast.IndexExpr:
		return exportedReceiver(r.X)
	case *ast.IndexListExpr:
		return exportedReceiver(r.X)
	case *ast.Ident:
		return r.IsExported()
	}
	return false
}

func checkDocName(name *ast.Ident, doc *ast.CommentGroup, report func(*ast.Ident, string)) {
	text := doc.Text()
	if text == "" {
		report(name, "has no doc comment")
		return
	}
	// Match the first identifier, so documentation of SendAll cannot cover Send.
	end := strings.IndexFunc(text, func(r rune) bool { return r != '_' && !unicode.IsLetter(r) && !unicode.IsDigit(r) })
	if end < 0 {
		end = len(text)
	}
	if text[:end] != name.Name {
		report(name, "doc must start with its name")
	}
}

func checkValueDocs(g *ast.GenDecl, documented map[string]bool, report func(*ast.Ident, string)) {
	enum := false
	// An implicit const spec repeats both the type and the expression list.
	var enumType ast.Expr
	for _, spec := range g.Specs {
		entry := spec.(*ast.ValueSpec)
		if len(entry.Values) > 0 {
			enum = false
			enumType = entry.Type
			if g.Tok == token.CONST {
				for _, v := range entry.Values {
					for n := range ast.Preorder(v) {
						if id, ok := n.(*ast.Ident); ok && id.Name == "iota" {
							enum = true
						}
					}
				}
			}
		}
		if entry.Doc.Text() != "" || entry.Comment.Text() != "" || (g.Doc.Text() != "" && (enum || len(g.Specs) == 1)) {
			continue
		}
		if enum {
			if id, ok := ast.Unparen(enumType).(*ast.Ident); ok && documented[id.Name] {
				continue
			}
		}
		for _, id := range entry.Names {
			if id.IsExported() {
				report(id, "has no doc comment")
			}
		}
	}
}

func TestExportDocRules(t *testing.T) {
	var files []*ast.File
	for _, src := range []string{`package p
// Kind denotes a property.
type Kind int
// Pair holds two values.
type Pair[A,B any] struct{}
type private struct{}
`, `package p
type MissingType int
// OldType has a stale name.
type NewType int
func MissingFunc(){}
// SendAll has a stale name.
func Send(){}
func (*Pair[A,B]) MissingMethod(){}
func (Pair[A,B]) Error() string{return ""}
func (private) Ignored(){}
func Error(){}
var MissingVar int
var Typed Kind
const (First Kind = iota; Next; Explicit Kind = iota; Last; MissingConst Kind = 7; AlsoMissing)
const (FirstUntyped = iota; NextUntyped)
// Values describes both entries.
var (One int; Two int)
const (Three = 3 // The group shares a comment.
Four = 4)
`} {
		f, err := parser.ParseFile(token.NewFileSet(), "p.go", src, parser.ParseComments|parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, f)
	}
	var missing, stale []string
	checkExportDocs(files, func(id *ast.Ident, problem string) {
		if strings.Contains(problem, "start") {
			stale = append(stale, id.Name)
		} else {
			missing = append(missing, id.Name)
		}
	})
	if got := strings.Join(missing, " "); got != "MissingType MissingFunc MissingMethod Error MissingVar Typed MissingConst AlsoMissing FirstUntyped NextUntyped One Two Four" {
		t.Errorf("missing docs: %s", got)
	}
	if got := strings.Join(stale, " "); got != "NewType Send" {
		t.Errorf("stale docs: %s", got)
	}
}
