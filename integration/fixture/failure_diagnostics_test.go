package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/testcontainers/testcontainers-go"
	containerexec "github.com/testcontainers/testcontainers-go/exec"
)

func TestMetadataContinuesAfterIndependentFailures(t *testing.T) {
	out, dst := t.TempDir(), t.TempDir()
	for _, name := range []string{"command-oracle-mgr.json", "command-oracle-mon.json", "osd-soak-v1-invalid"} {
		if err := os.Mkdir(filepath.Join(out, name), 0700); err != nil {
			t.Fatal(err)
		}
	}
	names := []string{"command-oracle-summary.json", "osd-soak-v1-steady-worker-0.json"}
	for _, name := range names {
		if err := os.WriteFile(filepath.Join(out, name), []byte("ok"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	err := collectDiagnostics(nil, out, dst)
	for _, want := range []string{"command-oracle-mgr.json", "command-oracle-mon.json", "invalid or excessive soak"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatal(want, err)
		}
	}
	for _, name := range names {
		if data, err := os.ReadFile(filepath.Join(dst, name)); err != nil || string(data) != "ok" {
			t.Fatal(name, string(data), err)
		}
	}
}

func TestLogScanBoundary(t *testing.T) {
	for _, data := range []string{"abcd", "abcde", "abcdef"} {
		f := &containerLogFake{Reader: strings.NewReader(data)}
		var got bytes.Buffer
		err := scanContainerLog(t.Context(), containerLogFrom(f), 5, func(r io.Reader) error { _, err := io.Copy(&got, r); return err })
		if (len(data) > 5 && !errors.Is(err, errContainerLogExceedsBound)) || (len(data) <= 5 && err != nil) || got.String() != data[:min(5, len(data))] || f.closed != 1 {
			t.Fatal(data, got.String(), err)
		}
	}
}

func TestFixtureFailureCauses(t *testing.T) {
	cause := errors.New("query failed")
	if !errors.Is(checkFreshDirectory(nil, cause), cause) {
		t.Fatal("lost initial fs dump failure")
	}
	for input, want := range map[string]string{strings.Repeat(" ", mdsFreshJSONLimit+1): "exceeds", "{": "decode", "{}": "missing", `{"filesystems":[{}],"standbys":[]}`: "found 1"} {
		if err := checkFreshDirectory([]byte(input), nil); err == nil || !strings.Contains(err.Error(), want) {
			t.Fatal(want, err)
		}
	}
	if err := checkFreshDirectory([]byte(`{"filesystems":[],"standbys":[]}`), nil); err != nil {
		t.Fatal(err)
	}
	r := ceph.NativeCommandResult{ExitCode: 3, TimedOut: true, Stderr: []byte("reason\nmore")}
	err := recipeError("probe", r, cause)
	if !errors.Is(err, cause) || !strings.Contains(err.Error(), "probe exit=3 complete=false timed_out=true: reason") || strings.Contains(err.Error(), "more") {
		t.Fatal(err)
	}
	if err := recipeError("probe", ceph.NativeCommandResult{}, nil); err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		err := waitFixtureReady(ctx, func(context.Context) error { return cause })
		if !errors.Is(err, cause) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		err = waitJournalObject(ctx, "digest", func(context.Context) (string, error) { return "", cause })
		if !errors.Is(err, cause) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
	})
}

func TestJournalKeepUpElapsedOnBothOutcomes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := fixtureCluster{rbdBase: &rbdBaseScope{journalHeldPrimary: 2}}
		for _, cause := range []error{nil, errors.New("flag failed")} {
			r, err := c.keepJournalUp(t.Context(), func(_ context.Context, id int, commands *[]string) (rbdJournalOSDInfo, rbdJournalOSDInfo, error) {
				time.Sleep(50 * time.Millisecond)
				*commands = append(*commands, "flag")
				return rbdJournalOSDInfo{}, rbdJournalOSDInfo{Address: "observed"}, cause
			})
			if !errors.Is(err, cause) || r.ElapsedMS != 50 || r.OSD != 2 || len(r.Commands) != 1 {
				t.Fatal(r, err)
			}
		}
	})
}

type diagnosticExec struct {
	testcontainers.Container
	run func([]string) (int, io.Reader, error)
}

func (d diagnosticExec) Exec(_ context.Context, args []string, _ ...containerexec.ProcessOption) (int, io.Reader, error) {
	return d.run(args)
}

func TestFuseTailFailureAndLaterLog(t *testing.T) {
	calls := 0
	s := mdsRoleFuseScope{out: t.TempDir(), helper: diagnosticExec{run: func([]string) (int, io.Reader, error) {
		calls++
		if calls == 1 {
			return 1, strings.NewReader("missing log"), nil
		}
		if calls == 3 {
			return 0, strings.NewReader("x" + strings.Repeat("z", mdsRoleFuseOutputLimit)), nil
		}
		return 0, strings.NewReader("later"), nil
	}}}
	if err := s.saveLogTail(t.Context(), 1); err == nil || !strings.Contains(err.Error(), "tail exit=1: missing log") {
		t.Fatal(err)
	}
	if err := s.saveLogTail(t.Context(), 2); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(filepath.Join(s.out, "mds-role-fuse-2.log")); err != nil || string(data) != "later" {
		t.Fatal(err, string(data))
	}
	if err := s.saveLogTail(t.Context(), 3); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(filepath.Join(s.out, "mds-role-fuse-3.log")); err != nil || string(data) != "[truncated to last 256 KiB]\n"+strings.Repeat("z", mdsRoleFuseOutputLimit) {
		t.Fatal(err, len(data))
	}
}

func TestJournalCatchUpInterruptedRead(t *testing.T) {
	for _, mismatch := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 6500*time.Millisecond)
			defer cancel()
			cause := errors.New("rados: object not found")
			calls := 0
			err := waitJournalObject(ctx, "wanted", func(call context.Context) (string, error) {
				calls++
				select {
				case <-call.Done():
					return "", call.Err()
				case <-time.After(time.Second):
					if mismatch && calls == 2 {
						return "older", nil
					}
					return "", cause
				}
			})
			if calls != 3 || !errors.Is(err, context.DeadlineExceeded) || strings.Count(err.Error(), context.DeadlineExceeded.Error()) != 1 {
				t.Fatal(calls, err)
			}
			if mismatch {
				if errors.Is(err, cause) || !strings.Contains(err.Error(), "digest mismatch") {
					t.Fatal(err)
				}
			} else if !errors.Is(err, cause) {
				t.Fatal(err)
			}
		})
	}
}
