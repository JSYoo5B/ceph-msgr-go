package main

import (
	"bytes"
	"io"
	"os"
	"strings"
	"testing"
	"testing/fstest"
)

func TestRepositoryEvidence(t *testing.T) {
	if err := evidence(os.DirFS("../../.."), nil, io.Discard); err != nil {
		t.Fatal(err)
	}
}

func sampleTree(path, source string) fstest.MapFS {
	const spec = "# Spec\n## Implementation and evidence\n\n" +
		"| Area | Contract | Remaining boundary |\n| --- | --- | --- |\n" +
		"| One | xxx | yyy |\n| Two words | xxx | yyy |\n\n" +
		"## Other\n| Three | xxx | yyy |\n"
	return fstest.MapFS{
		"SPEC.md": {Data: []byte(strings.ReplaceAll(spec, "\n", "\r\n"))},
		path:      {Data: []byte(source)},
	}
}

func TestEvidenceByArea(t *testing.T) {
	tree := sampleTree("p/role_windows_test.go", `package p
const ignored = "//spec:unit Three"
//spec:vector Two words
//spec:live One
//spec:reference One
func TestRole(t *testing.T) {}
`)
	var out bytes.Buffer
	if err := evidence(tree, []string{"One"}, &out); err != nil {
		t.Fatal(err)
	}
	if got, want := out.String(), "One\tlive\tTestRole\tp/role_windows_test.go:4\nOne\treference\tTestRole\tp/role_windows_test.go:5\n"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
	out.Reset()
	if err := evidence(tree, nil, &out); err != nil || !strings.Contains(out.String(), "Two words\tvector\tTestRole") {
		t.Fatalf("all areas: %q, %v", out.String(), err)
	}
	if err := evidence(tree, []string{"Three"}, io.Discard); err == nil {
		t.Fatal("accepted a row outside the implementation table")
	}
}

func TestEvidenceRefusesInvalidReferences(t *testing.T) {
	const marker = "//spec:unit One\n"
	const test = "func TestMe(t *testing.T) {}\n"
	for _, tc := range []struct{ file, source, reason string }{
		{"p_test.go", marker + test, `area "Two words" has no evidence`},
		{"p_test.go", "//ceph:suite\n" + marker + test, "must precede"},
		{"p_test.go", "//mixed:cluster\n" + marker + test, "must precede"},
		{"p_test.go", marker + marker + test, "duplicate"},
		{"p_test.go", "//spec:unit Three\n" + test, "unknown SPEC.md area"},
		{"p_test.go", "//spec:other One\n" + test, "unknown evidence kind"},
		{"p_test.go", marker + "\n" + test, "expected a test"},
		{"p_test.go", " " + marker + test, "expected a test"},
		{"p_test.go", marker + "func TestMe() {}", "expected a test"},
		{"p_test.go", marker + "func (p T) TestMe(t *testing.T) {}", "expected a test"},
		{"p.go", marker + test, "expected a test"},
	} {
		tree := sampleTree(tc.file, "package p\n"+tc.source)
		if err := evidence(tree, nil, io.Discard); err == nil || !strings.Contains(err.Error(), tc.reason) {
			t.Errorf("%s %q: got %v, want %q", tc.file, tc.source, err, tc.reason)
		}
	}
}
