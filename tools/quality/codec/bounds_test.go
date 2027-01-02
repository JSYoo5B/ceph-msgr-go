// Package codec checks the complete set of bounded message encoders.
package codec

import (
	"bytes"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// TestEncoderLimits uses the successful inputs of the codec tests. An
// overlay keeps the probes out of production builds and measures the
// actual frame, including optional segments and the message header.
func TestEncoderLimits(t *testing.T) {
	root, err := filepath.Abs("../../..")
	if err != nil {
		t.Fatal(err)
	}
	files, err := filepath.Glob(filepath.Join(root, "internal/proto/*/*.go"))
	if err != nil {
		t.Fatal(err)
	}
	tmp := t.TempDir()
	replace := map[string]string{}
	var encoders []string
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		src, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		fs := token.NewFileSet()
		unit, err := parser.ParseFile(fs, file, src, 0)
		if err != nil {
			t.Fatal(err)
		}
		at := func(p token.Pos) int { return fs.Position(p).Offset }
		var out bytes.Buffer
		start := 0
		for _, decl := range unit.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || !fn.Name.IsExported() || fn.Type.Results == nil || len(fn.Type.Results.List) != 2 {
				continue
			}
			first := fn.Type.Results.List[0].Type
			if string(src[at(first.Pos()):at(first.End())]) != "message.Message" {
				continue
			}
			var args []string
			index := -1
			for _, field := range fn.Type.Params.List {
				for _, param := range field.Names {
					typ, ok := field.Type.(*ast.Ident)
					if ok && typ.Name == "uint32" && (param.Name == "l" || strings.Contains(strings.ToLower(param.Name), "limit")) {
						index = len(args)
					}
					args = append(args, param.Name)
				}
			}
			if index < 0 {
				continue
			}
			name := fn.Name.Name
			id := unit.Name.Name + "." + name
			call := "probe" + name
			if fn.Recv != nil {
				receiver := fn.Recv.List[0]
				id = unit.Name.Name + "." + string(src[at(receiver.Type.Pos()):at(receiver.Type.End())]) + "." + name
				call = receiver.Names[0].Name + "." + call
			}
			// The limit here bounds set deduplication only. daemon/mgr checks the completed frame.
			if id == "maps.EncodeMgrBeacon" {
				continue
			}
			encoders = append(encoders, id)
			if start == 0 {
				start = at(unit.Name.End())
				out.Write(src[:start])
				out.WriteString(`
 import probeErrors "errors"
 import probeWire "github.com/JSYoo5B/ceph-msgr-go/wire"
 `)
			}
			out.Write(src[start:at(fn.Body.Pos())])
			fmt.Fprintf(&out, "{ frame, failure := %s(%s)\n", call, strings.Join(args, ","))
			// The listing reply budget is local and does not change the
			// encoded bytes. Keep it admissible when reducing the frame limit.
			firstArg := fn.Type.Params.List[0].Type
			switch string(src[at(firstArg.Pos()):at(firstArg.End())]) {
			case "PGListRequest", "ScrubListRequest":
				fmt.Fprintf(&out, "%s.MaxOutputBytes = MinPGListBytes\n", args[0])
			}
			args[index] = "uint32(frame.FrameSize())"
			exact := strings.Join(args, ",")
			args[index] = "uint32(frame.FrameSize()-1)"
			fmt.Fprintf(&out, `if failure == nil {
 if same, err := %s(%s); err == nil && same.FrameSize() == frame.FrameSize() { println("exact %s") }
 if _, short := %s(%s); !probeErrors.Is(short, probeWire.ErrLimit) { panic("%s did not report wire.ErrLimit") }
 println("checked %s")
 }
 return frame, failure
 }
 %sprobe%s`, call, exact, id, call, strings.Join(args, ","), id, id, src[at(fn.Type.Func):at(fn.Name.Pos())], name)
			start = at(fn.Name.End())
		}
		if start == 0 {
			continue
		}
		out.Write(src[start:])
		target := filepath.Join(tmp, unit.Name.Name+"_"+filepath.Base(file))
		if err := os.WriteFile(target, out.Bytes(), 0600); err != nil {
			t.Fatal(err)
		}
		replace[file] = target
	}
	if len(encoders) == 0 {
		t.Fatal("no bounded encoders")
	}
	overlay := filepath.Join(tmp, "overlay.json")
	raw, err := json.Marshal(map[string]any{"Replace": replace})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(overlay, raw, 0600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("go", "test", "-overlay", overlay, "-count=1", "-timeout=2m", "-v", "./internal/proto/...")
	cmd.Dir = root
	log, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %s", err, log)
	}
	for _, name := range encoders {
		// An OSD call can need more space for its reply than for the
		// request. Require at least one sample where the frame itself
		// is the binding limit, and test every sample one byte short.
		if !bytes.Contains(log, []byte("exact "+name+"\n")) {
			t.Errorf("no exact frame limit success for %s", name)
		}
		if !bytes.Contains(log, []byte("checked "+name+"\n")) {
			t.Errorf("no successful encoding for %s", name)
		}
	}
	t.Logf("checked %d bounded encoders", len(encoders))
}
