package main

import (
	"bytes"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"maps"
	"slices"
	"strings"
)

// evidence lists source references even for profiles this machine cannot run.
func evidence(tree fs.FS, filters []string, out io.Writer) error {
	if len(filters) > 1 {
		return fmt.Errorf("usage: testdecls -evidence [area]")
	}
	spec, err := fs.ReadFile(tree, "SPEC.md")
	if err != nil {
		return err
	}
	_, section, _ := strings.Cut(strings.ReplaceAll(string(spec), "\r\n", "\n"), "\n## Implementation and evidence\n")
	section, _, _ = strings.Cut(section, "\n## ")
	_, table, _ := strings.Cut(section, "| Area | Contract | Remaining boundary |\n| --- | --- | --- |\n")
	areas := make(map[string][]string)
	for line := range strings.Lines(table) {
		if !strings.HasPrefix(line, "| ") {
			break
		}
		area, _, ok := strings.Cut(line[2:], " | ")
		if _, duplicate := areas[area]; !ok || area == "" || duplicate {
			return fmt.Errorf("invalid or duplicate SPEC.md area row %q", line)
		}
		areas[area] = nil
	}
	if len(areas) == 0 {
		return fmt.Errorf("missing SPEC.md implementation areas")
	}
	if len(filters) == 1 {
		if _, ok := areas[filters[0]]; !ok {
			return fmt.Errorf("unknown SPEC.md area %q", filters[0])
		}
	}

	err = fs.WalkDir(tree, ".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() && path != "." && (strings.HasPrefix(entry.Name(), ".") || entry.Name() == "vendor" || entry.Name() == "testdata") {
			return fs.SkipDir
		}
		if entry.IsDir() || !strings.HasSuffix(path, ".go") {
			return nil
		}
		src, err := fs.ReadFile(tree, path)
		if err != nil || !bytes.Contains(src, []byte("//spec:")) {
			return err
		}
		return collectEvidence(path, src, areas)
	})
	if err != nil {
		return err
	}
	for _, area := range slices.Sorted(maps.Keys(areas)) {
		lines := areas[area]
		if len(lines) == 0 {
			return fmt.Errorf("SPEC.md area %q has no evidence declarations", area)
		}
		if len(filters) == 1 && filters[0] != area {
			continue
		}
		slices.Sort(lines)
		for _, line := range lines {
			if _, err := fmt.Fprintf(out, "%s\t%s\n", area, line); err != nil {
				return err
			}
		}
	}
	return nil
}

func collectEvidence(path string, src []byte, areas map[string][]string) error {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, src, parser.ParseComments|parser.SkipObjectResolution)
	if err != nil {
		return err
	}
	owners := make(map[*ast.CommentGroup]string)
	for _, decl := range file.Decls {
		if fn, ok := decl.(*ast.FuncDecl); ok && fn.Doc != nil && fn.Recv == nil && isTest(fn) && strings.HasSuffix(path, "_test.go") {
			owners[fn.Doc] = fn.Name.Name
		}
	}
	for _, group := range file.Comments {
		seen := make(map[string]bool)
		cluster := false
		for _, c := range group.List {
			if strings.HasPrefix(c.Text, "//ceph:") || strings.HasPrefix(c.Text, "//mixed:") {
				cluster = true
			}
			body, ok := strings.CutPrefix(c.Text, "//spec:")
			if !ok {
				continue
			}
			loc := fset.PositionFor(c.Pos(), false)
			if cluster {
				return fmt.Errorf("%s: evidence must precede cluster declarations", loc)
			}
			name := owners[group]
			if name == "" || loc.Column != 1 {
				return fmt.Errorf("%s: expected a test function below the declaration", loc)
			}
			kind, area, _ := strings.Cut(body, " ")
			switch kind {
			case "unit", "vector", "live", "reference":
			default:
				return fmt.Errorf("%s: unknown evidence kind %q", loc, kind)
			}
			if _, ok := areas[area]; !ok {
				return fmt.Errorf("%s: unknown SPEC.md area %q", loc, area)
			}
			if seen[body] {
				return fmt.Errorf("%s: duplicate evidence declaration for %s", loc, name)
			}
			seen[body] = true
			areas[area] = append(areas[area], fmt.Sprintf("%s\t%s\t%s:%d", kind, name, path, loc.Line))
		}
	}
	return nil
}
