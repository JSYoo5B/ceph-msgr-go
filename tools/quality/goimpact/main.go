// Command goimpact indexes Go function references without loading packages or running tests.
package main

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"os"
)

type function struct {
	Name       string
	Digest     string
	References []string
	Calls      []string
	Method     bool
}

type index struct {
	Functions []function
	Other     string
	Names     []string
}

func parse(path, src string) (index, error) {
	set := token.NewFileSet()
	file, err := parser.ParseFile(set, path, src, parser.SkipObjectResolution)
	if err != nil {
		return index{}, err
	}
	out := index{Functions: []function{}, Names: []string{}}
	start := 0
	other := sha256.New()
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok {
			if group, ok := decl.(*ast.GenDecl); ok {
				for _, spec := range group.Specs {
					switch d := spec.(type) {
					case *ast.TypeSpec:
						out.Names = append(out.Names, d.Name.Name)
					case *ast.ValueSpec:
						for _, name := range d.Names {
							out.Names = append(out.Names, name.Name)
						}
					}
				}
			}
			continue
		}
		lo, hi := set.PositionFor(fn.Pos(), false).Offset, set.PositionFor(fn.End(), false).Offset
		other.Write([]byte(src[start:lo]))
		start = hi
		f := function{Name: fn.Name.Name, Method: fn.Recv != nil, Digest: fmt.Sprintf("%x", sha256.Sum256([]byte(src[lo:hi])))}
		refs := map[string]bool{}
		ast.Inspect(fn, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.Ident:
				if !refs[x.Name] {
					f.References = append(f.References, x.Name)
					refs[x.Name] = true
				}
			case *ast.CallExpr:
				if name, ok := x.Fun.(*ast.Ident); ok && types.Universe.Lookup(name.Name) == nil {
					f.Calls = append(f.Calls, name.Name)
				}
			}
			return true
		})
		out.Functions = append(out.Functions, f)
	}
	other.Write([]byte(src[start:]))
	out.Other = fmt.Sprintf("%x", other.Sum(nil))
	return out, nil
}

func main() {
	var sources map[string]string
	if err := json.NewDecoder(os.Stdin).Decode(&sources); err != nil {
		panic(err)
	}
	result := map[string]index{}
	for path, src := range sources {
		data, err := parse(path, src)
		if err != nil {
			panic(err)
		}
		result[path] = data
	}
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		panic(err)
	}
}
