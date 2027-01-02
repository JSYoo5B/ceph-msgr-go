package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

func excludesProfile(cond ast.Expr) bool {
	switch v := cond.(type) {
	case *ast.ParenExpr:
		return excludesProfile(v.X)
	case *ast.BinaryExpr:
		return v.Op == token.LOR && (excludesProfile(v.X) || excludesProfile(v.Y))
	case *ast.UnaryExpr:
		if v.Op == token.NOT {
			cond = v.X
		}
	}
	call, ok := cond.(*ast.CallExpr)
	if !ok {
		return false
	}
	name, ok := call.Fun.(*ast.Ident)
	return ok && name.Name == "isReplicatedPGFixtureProfile"
}

// A guard such as "if !isReplicatedPGFixtureProfile() { t.Skip(...) }"
// requires just one profile. A choice between two implementations needs both.
func profileGuard(stmt *ast.IfStmt) bool {
	if stmt.Init != nil || stmt.Else != nil || len(stmt.Body.List) != 1 {
		return false
	}
	expr, ok := stmt.Body.List[0].(*ast.ExprStmt)
	if !ok {
		return false
	}
	call, ok := expr.X.(*ast.CallExpr)
	if !ok {
		return false
	}
	method, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	switch method.Sel.Name {
	case "Skip", "Skipf", "Fatal", "Fatalf":
		return excludesProfile(stmt.Cond)
	}
	return false
}

func osdScenarioCalls(body *ast.BlockStmt) []string {
	var calls []string
	ast.Inspect(body, func(n ast.Node) bool {
		if stmt, ok := n.(*ast.IfStmt); ok && profileGuard(stmt) {
			return false
		}
		if call, ok := n.(*ast.CallExpr); ok {
			if name, ok := call.Fun.(*ast.Ident); ok {
				calls = append(calls, name.Name)
			}
		}
		return true
	})
	return calls
}

func TestOSDScenarioCalls(t *testing.T) {
	for _, tc := range []struct {
		body   string
		branch bool
	}{
		{body: "if !isReplicatedPGFixtureProfile() { t.Skip(reason) }", branch: false},
		{body: "if !blueStore() || isReplicatedPGFixtureProfile() { t.Fatal(reason) }", branch: false},
		{body: "if isReplicatedPGFixtureProfile() { setup() }", branch: true},
		{body: "modern := isReplicatedPGFixtureProfile()", branch: true},
		{body: "if isReplicatedPGFixtureProfile() && wrongReply() { t.Fatal(reason) }", branch: true},
		{body: "t.Run(name, func() { if isReplicatedPGFixtureProfile() { send() } })", branch: true},
	} {
		src, err := parser.ParseExpr("func() {" + tc.body + "}")
		if err != nil {
			t.Fatal(err)
		}
		calls := osdScenarioCalls(src.(*ast.FuncLit).Body)
		if slices.Contains(calls, "isReplicatedPGFixtureProfile") != tc.branch {
			t.Errorf("%s: calls %v, want branch %t", tc.body, calls, tc.branch)
		}
	}
}

// Follow named scenario helpers as well as branches in the test itself.
// Multiple tests can cover different profiles of the same shared helper.
func TestOSDProfileBranchesHaveClusters(t *testing.T) {
	read, err := readDeclarations()
	if err != nil {
		t.Fatal(err)
	}
	files, err := filepath.Glob("../osd*_test.go")
	if err != nil || len(files) == 0 {
		t.Fatal("OSD tests", err)
	}
	calls := map[string][]string{}
	for _, file := range files {
		src, err := parser.ParseFile(token.NewFileSet(), file, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range src.Decls {
			if fn, ok := d.(*ast.FuncDecl); ok && fn.Recv == nil {
				calls[fn.Name.Name] = osdScenarioCalls(fn.Body)
			}
		}
	}
	// A test can run in a legacy suite as well as a dedicated replicated-PG
	// cluster. Check the fixture selector of every declaration.
	type profiles struct{ legacy, replicated bool }
	covered := map[string]profiles{}
	for name, edges := range calls {
		if slices.Contains(edges, "isReplicatedPGFixtureProfile") {
			covered[name] = profiles{}
		}
	}
	for _, cluster := range read.Clusters {
		if cluster.Params["osd"] != "1" {
			continue
		}
		p, err := cluster.profile()
		if err != nil {
			t.Fatal(cluster.ID, err)
		}
		run := regexp.MustCompile(p.testRun)
		visited := map[string]bool{}
		var visit func(string)
		visit = func(fn string) {
			if visited[fn] {
				return
			}
			visited[fn] = true
			if seen, ok := covered[fn]; ok {
				if strings.HasPrefix(cluster.Params["osd_profile"], "replicated-pg-") {
					seen.replicated = true
				} else {
					seen.legacy = true
				}
				covered[fn] = seen
			}
			for _, next := range calls[fn] {
				if _, ok := calls[next]; ok {
					visit(next)
				}
			}
		}
		for test := range read.Needs {
			if run.MatchString(test) {
				visit(test)
			}
		}
	}
	if len(covered) == 0 {
		t.Fatal("found no OSD profile branches")
	}
	for fn, p := range covered {
		if !p.legacy || !p.replicated {
			t.Errorf("%s selects OSD profiles but its clusters cover legacy=%t replicated=%t", fn, p.legacy, p.replicated)
		}
	}
}
