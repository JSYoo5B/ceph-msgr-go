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

// mgrServiceReceiptNames returns the JSON receipts the MGR service native
// tests (integration/mgr_service_*_test.go) write with WritePublicEvidence.
// Control requests such as start-mgrs are not receipts and are not returned.
func mgrServiceReceiptNames(t *testing.T) []string {
	t.Helper()
	files, err := filepath.Glob("../mgr_service_*_test.go")
	if err != nil || len(files) == 0 {
		t.Fatal("MGR service test inventory", files, err)
	}
	var names []string
	for _, path := range files {
		source, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(source, func(node ast.Node) bool {
			call, ok := node.(*ast.CallExpr)
			if !ok || len(call.Args) == 0 {
				return true
			}
			if function, ok := call.Fun.(*ast.SelectorExpr); !ok || function.Sel.Name != "WritePublicEvidence" {
				return true
			}
			ast.Inspect(call.Args[0], func(node ast.Node) bool {
				if literal, ok := node.(*ast.BasicLit); ok && literal.Kind == token.STRING {
					if value, err := strconv.Unquote(literal.Value); err == nil && strings.HasSuffix(value, ".json") && !slices.Contains(names, value) {
						names = append(names, value)
					}
				}
				return true
			})
			return true
		})
	}
	slices.Sort(names)
	return names
}

// Every MGR service lifecycle receipt is declared for collection, so a failed
// native run keeps it in its diagnostics, and saveMetadata copies it.
func TestMgrServiceReceiptsAreCollected(t *testing.T) {
	names := mgrServiceReceiptNames(t)
	if !slices.Contains(names, "mgr-service-open-outcome.json") || !slices.Contains(names, "mgr-service-close.json") {
		t.Fatal("MGR service receipt inventory is incomplete", names)
	}
	for _, name := range names {
		if !diagnosticFiles[name] {
			t.Errorf("%s is written by an MGR service native test but no collectDiagnosticFiles declaration names it", name)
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
