package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// osdLimitReceiptNames returns the JSON receipts that the OSD limit native
// tests read or write in the fixture output directory, taken from the
// filepath.Join arguments of TestCephOSDOmapServerCapsIntegration and
// TestCephOSDXattrServerLimitsIntegration.
func osdLimitReceiptNames(t *testing.T) []string {
	t.Helper()
	var names []string
	for _, path := range []string{"../osd_omap_caps_test.go", "../osd_xattr_limits_test.go"} {
		source, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(source, func(node ast.Node) bool {
			call, ok := node.(*ast.CallExpr)
			if !ok {
				return true
			}
			function, ok := call.Fun.(*ast.SelectorExpr)
			if !ok || function.Sel.Name != "Join" {
				return true
			}
			for _, arg := range call.Args {
				if literal, ok := arg.(*ast.BasicLit); ok && literal.Kind == token.STRING {
					if value, err := strconv.Unquote(literal.Value); err == nil && strings.HasSuffix(value, ".json") && !slices.Contains(names, value) {
						names = append(names, value)
					}
				}
			}
			return true
		})
	}
	slices.Sort(names)
	return names
}

// Every OSD limit receipt is declared for collection, so a failed native run
// keeps the cap settings and the native/Go page comparisons in its
// diagnostics, and saveMetadata copies them.
func TestOSDLimitReceiptsAreCollected(t *testing.T) {
	names := osdLimitReceiptNames(t)
	for _, want := range []string{"osd-omap-caps-results.json", "osd-omap-limits.json", "osd-xattr-limits.json"} {
		if !slices.Contains(names, want) {
			t.Fatal("OSD limit receipt inventory is incomplete", names)
		}
	}
	for _, name := range names {
		if !diagnosticFiles[name] {
			t.Errorf("%s is used by an OSD limit native test but no collectDiagnosticFiles declaration names it", name)
		}
	}
	out, diagnostics := t.TempDir(), t.TempDir()
	for _, name := range names {
		if err := os.WriteFile(filepath.Join(out, name), []byte("{}"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := saveMetadata(out, diagnostics); err != nil {
		t.Fatal(err)
	}
	for _, name := range names {
		if _, err := os.Stat(filepath.Join(diagnostics, name)); err != nil {
			t.Errorf("saveMetadata did not collect %s: %v", name, err)
		}
	}
}
