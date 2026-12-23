package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func TestMountedOutputSurvivesLostExecStream(t *testing.T) {
	dir := t.TempDir()
	for _, limit := range []int64{0, 5, 4} {
		for _, cause := range []error{nil, context.Canceled, context.DeadlineExceeded} {
			target := diagnosticExec{run: func(args []string) (int, io.Reader, error) {
				if output, err := exec.CommandContext(t.Context(), args[0], args[1:]...).CombinedOutput(); err != nil || len(output) != 0 {
					t.Fatal(string(output), err)
				}
				return 0, nil, cause
			}}
			var got bytes.Buffer
			_, err := mountedExec(t.Context(), target, dir, dir, []string{"bash", "-c", `printf '%s' "$1" >&2`, "bash", "a b$c"}, &got, limit)
			if limit == 4 {
				if err == nil || !strings.Contains(err.Error(), "exceeds") || got.String() != "a b$" {
					t.Fatal(err, got.String())
				}
			} else if !errors.Is(err, cause) || got.String() != "a b$c" {
				t.Fatal(err, got.String())
			}
			if entries, err := os.ReadDir(dir); err != nil || len(entries) > 0 {
				t.Fatal(entries, err)
			}
		}
	}
}

// The producer refuses to exit until its short first write reaches the
// mount. Buffering until EOF would lose it on a deadline.
func TestEncoderOutputBeforeEOF(t *testing.T) {
	dir := t.TempDir()
	target := diagnosticExec{run: func(args []string) (int, io.Reader, error) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		args = append(args, args[3])
		output, err := exec.CommandContext(ctx, args[0], args[1:]...).CombinedOutput()
		if err != nil {
			t.Fatal(err, string(output))
		}
		return 0, nil, context.DeadlineExceeded
	}}
	var got bytes.Buffer
	_, err := mountedExec(t.Context(), target, dir, dir, []string{"bash", "-c", `printf early; for ((i=0;i<200;i++)); do if test -s "$1"; then exit 0; fi; sleep .02; done; exit 1`, "bash"}, &got, 2<<20)
	if !errors.Is(err, context.DeadlineExceeded) || got.String() != "early" {
		t.Fatal(err, got.String())
	}
}
