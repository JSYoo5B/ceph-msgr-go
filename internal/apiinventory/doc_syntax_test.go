package apiinventory

import (
	"go/ast"
	"go/doc/comment"
	"go/token"
	"regexp"
	"strings"
	"testing"
)

func TestDocCommentsUseGoDocSyntax(t *testing.T) {
	walkProductFiles(t, false, func(fset *token.FileSet, _ string, f *ast.File) {
		for node := range ast.Preorder(f) {
			var doc *ast.CommentGroup
			switch n := node.(type) {
			case *ast.File:
				doc = n.Doc
			case *ast.FuncDecl:
				doc = n.Doc
			case *ast.GenDecl:
				doc = n.Doc
			case *ast.TypeSpec:
				doc = n.Doc
			case *ast.ValueSpec:
				doc = n.Doc
			case *ast.ImportSpec:
				doc = n.Doc
			case *ast.Field:
				doc = n.Doc
			}
			if doc != nil {
				if issue := syntaxIssue(doc.Text(), doc == f.Doc); issue != "" {
					t.Errorf("%s: %s", fset.Position(doc.Pos()), issue)
				}
			}
		}
	})
}

var (
	listItem        = regexp.MustCompile("^([-*+•]|[0-9]+[.)])\\s")
	markdownHeading = regexp.MustCompile("^#{2,6}(\\s|$)")
)

// Judge the blocks that go doc sees. The parser flattens nested lists,
// so check their original indentation separately.
func syntaxIssue(text string, packageDoc bool) string {
	var parser comment.Parser
	doc := parser.Parse(text)
	if nestedList(text) {
		return "nested list"
	}
	return blockIssue(doc.Content, packageDoc)
}

func nestedList(text string) bool {
	// An indented block beginning with a non-item is code. A blank line
	// between list items does not end a list.
	depth := 0
	for line := range strings.SplitSeq(text, "\n") {
		if line == "" {
			continue
		}
		body := strings.TrimLeft(line, " \t")
		indent := len(line) - len(body)
		switch {
		case indent == 0:
			depth = 0
		case depth == 0:
			depth = -1
			if listItem.MatchString(body) {
				depth = indent
			}
		case depth > 0 && indent > depth && listItem.MatchString(body):
			return true
		}
	}
	return false
}

func blockIssue(blocks []comment.Block, packageDoc bool) string {
	var printer comment.Printer
	for _, block := range blocks {
		switch b := block.(type) {
		case *comment.List:
			for _, item := range b.Items {
				if issue := blockIssue(item.Content, packageDoc); issue != "" {
					return issue
				}
			}
		case *comment.Code:
			continue
		case *comment.Heading:
			if !packageDoc {
				return "heading outside a package doc"
			}
		case *comment.Paragraph:
			// Print just this paragraph without wrapping. List markers
			// that survived parsing as text would render literally.
			text := printer.Comment(&comment.Doc{Content: []comment.Block{b}})
			for line := range strings.SplitSeq(string(text), "\n") {
				line = strings.TrimSpace(line)
				switch {
				case listItem.MatchString(line):
					return "unindented list item: " + line
				case strings.HasPrefix(line, "|") && strings.HasSuffix(line, "|") && len(line) > 1:
					return "Markdown table row: " + line
				case strings.Contains(line, "**"):
					return "Markdown emphasis: " + line
				case strings.Contains(line, "```"):
					return "Markdown code fence: " + line
				case !packageDoc && strings.HasPrefix(line, "# "):
					return "heading outside a package doc: " + line
				case markdownHeading.MatchString(line):
					return "Markdown heading: " + line
				}
			}
		}
	}
	return ""
}

func TestDocSyntaxRules(t *testing.T) {
	for _, tc := range []struct {
		text string
		pkg  bool
		want string
	}{
		{"Items\n- first", false, "unindented list"},
		{"1) wrong", false, "unindented list"},
		{"| key | value |", false, "Markdown table"},
		{"Two **stars**", false, "Markdown emphasis"},
		{"```go", false, "Markdown code fence"},
		{"## Title", true, "Markdown heading"},
		{"# Title", false, "heading outside"},
		{"Thing performs a task.\n# Title", false, "heading outside"},
		{"Items\n\n  - first\n    - second", true, "nested list"},
		{"Items\n\n  - **first**", false, "Markdown emphasis"},
		{"# Title\n\nItems\n\n  - first\n  - second", true, ""},
		{"Code\n\n    example **literal**\n        - literal\n    ## Title", false, ""},
	} {
		if got := syntaxIssue(tc.text, tc.pkg); got != "" && tc.want == "" || !strings.HasPrefix(got, tc.want) {
			t.Errorf("syntaxIssue(%q, %t) = %q, want prefix %q", tc.text, tc.pkg, got, tc.want)
		}
	}
}
