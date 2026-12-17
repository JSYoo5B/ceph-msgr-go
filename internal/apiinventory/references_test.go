package apiinventory

import (
	"go/ast"
	"go/token"
	"regexp"
	"testing"
)

func TestDocumentationReferences(t *testing.T) {
	walkModuleFiles(t, true, true, func(fs *token.FileSet, _ string, f *ast.File) {
		checkReferences(t, fs, f)
	})
}

var forbiddenReference = regexp.MustCompile(`(?i)([\w.-]+\.go\b|https?://|\]\(|#\d+)`)

func checkReferences(t *testing.T, fs *token.FileSet, f *ast.File) {
	t.Helper()
	for node := range ast.Preorder(f) {
		var doc *ast.CommentGroup
		switch n := node.(type) {
		case *ast.File:
			doc = n.Doc
		case *ast.GenDecl:
			doc = n.Doc
		case *ast.FuncDecl:
			doc = n.Doc
		case *ast.TypeSpec:
			doc = n.Doc
		case *ast.ValueSpec:
			doc = n.Doc
		case *ast.Field:
			doc = n.Doc
		case *ast.ImportSpec:
			doc = n.Doc
		}
		if doc != nil {
			if bad := forbiddenReference.FindString(doc.Text()); bad != "" {
				t.Errorf("%s: replace %q with a symbol or behavior", fs.Position(doc.Pos()), bad)
			}
		}
	}
}

func TestReferenceRules(t *testing.T) {
	for _, s := range []string{"see pkg/source.go.", "issue #123", "https://example.org", "[detail](relative)"} {
		if !forbiddenReference.MatchString(s) {
			t.Errorf("accepted %q", s)
		}
	}
	for _, s := range []string{"pkg.Identifier", "# Session behavior", "Ceph v20.2.4"} {
		if forbiddenReference.MatchString(s) {
			t.Errorf("rejected %q", s)
		}
	}
}
