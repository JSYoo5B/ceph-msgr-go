package main

import (
	"errors"
	"fmt"
	"go/ast"
	"io"
	"os"
	"unicode"
	"unicode/utf8"
)

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "testdecls:", err)
		os.Exit(1)
	}
}

func run(args []string, out io.Writer) error {
	if len(args) == 0 || args[0] != "-evidence" {
		return errors.New("usage: testdecls -evidence [area]")
	}
	return evidence(os.DirFS("../.."), args[1:], out)
}

// isTest follows cmd/go's test discovery (isTest and isTestFunc in
// cmd/go/internal/load/test.go): the name is Test or Test followed by a
// non-lowercase rune, there are no results and exactly one parameter of type
// *T or *x.T. Like cmd/go it cannot see how "testing" was imported, so any
// selector ending in T counts. A generic function is refused by go test.
func isTest(fn *ast.FuncDecl) bool {
	name := fn.Name.Name
	if len(name) < 4 || name[:4] != "Test" {
		return false
	}
	if len(name) > 4 {
		r, _ := utf8.DecodeRuneInString(name[4:])
		if unicode.IsLower(r) {
			return false
		}
	}
	typ := fn.Type
	if typ.TypeParams != nil && len(typ.TypeParams.List) > 0 {
		return false
	}
	if typ.Results != nil && len(typ.Results.List) > 0 {
		return false
	}
	if typ.Params == nil || len(typ.Params.List) != 1 || len(typ.Params.List[0].Names) > 1 {
		return false
	}
	ptr, ok := typ.Params.List[0].Type.(*ast.StarExpr)
	if !ok {
		return false
	}
	switch x := ptr.X.(type) {
	case *ast.Ident:
		return x.Name == "T"
	case *ast.SelectorExpr:
		return x.Sel.Name == "T"
	}
	return false
}
