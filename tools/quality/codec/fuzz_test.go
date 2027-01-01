package codec

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strings"
	"testing"
)

// TestPeerDecodersHaveFuzzCallers follows references within each package,
// including decoder functions passed to a generic test helper or selected
// by an existing dispatcher. Compiled fuzz roots are checked separately.
func TestPeerDecodersHaveFuzzCallers(t *testing.T) {
	dirs, err := filepath.Glob("../../../internal/proto/*")
	if err != nil || len(dirs) == 0 {
		t.Fatal("protocol packages", err)
	}
	for _, dir := range dirs {
		if filepath.Base(dir) == "codec" {
			continue
		} // primitive readers, no independent input
		files, err := filepath.Glob(filepath.Join(dir, "*.go"))
		if err != nil {
			t.Fatal(err)
		}
		functions := map[string]*ast.FuncDecl{}
		var pending, decoders []string
		for _, path := range files {
			file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
			if err != nil {
				t.Fatal(err)
			}
			for _, decl := range file.Decls {
				fn, ok := decl.(*ast.FuncDecl)
				if !ok || fn.Recv != nil {
					continue
				}
				name := fn.Name.Name
				functions[name] = fn
				if strings.HasSuffix(path, "_test.go") {
					if strings.HasPrefix(name, "Fuzz") {
						pending = append(pending, name)
					}
				} else if strings.HasPrefix(name, "Decode") || name == "CommandReply" || name == "TargetReply" || name == "TakeReply" || name == "PingReply" || name == "PGInfoPG" || name == "PGLogSPG" {
					decoders = append(decoders, name)
				}
			}
		}
		reached := map[string]bool{}
		for len(pending) > 0 {
			name := pending[0]
			pending = pending[1:]
			if reached[name] {
				continue
			}
			reached[name] = true
			ast.Inspect(functions[name].Body, func(n ast.Node) bool {
				if id, ok := n.(*ast.Ident); ok && functions[id.Name] != nil && !reached[id.Name] {
					pending = append(pending, id.Name)
				}
				return true
			})
		}
		for _, name := range decoders {
			if !reached[name] {
				t.Errorf("%s.%s has no fuzz caller", filepath.Base(dir), name)
			}
		}
	}
}
