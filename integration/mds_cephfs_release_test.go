package integration_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/client/mds"
)

// Wait for a native observation after RELEASE, even if the last observation
// before RELEASE already reported zero. A vanished session is not a zero.
func waitForNativeCaps(ctx context.Context, before, target int64, observe func() *nativeMDSSession) ([]int64, error) {
	samples := []int64{before}
	deadline := time.Now().Add(30 * time.Second)
	for {
		n := observe()
		if n == nil {
			return samples, fmt.Errorf("session vanished before close after num_caps %v", samples)
		}
		samples = append(samples, n.Caps)
		if n.Caps >= 0 && n.Caps <= target {
			return samples, nil
		}
		if !pollAgainContext(ctx, deadline, 200*time.Millisecond) {
			if err := ctx.Err(); err != nil {
				return samples, err
			}
			return samples, fmt.Errorf("native num_caps did not reach %d: %v", target, samples)
		}
	}
}

func TestNativeCapReleaseObservations(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			after *nativeMDSSession
			want  string
		}{
			{"released", &nativeMDSSession{}, ""},
			{"lost", nil, "vanished"},
			{"partial", &nativeMDSSession{Caps: 1}, "did not reach 0"},
		} {
			reads := 0
			samples, err := waitForNativeCaps(t.Context(), 3, 0, func() *nativeMDSSession {
				reads++
				if reads <= 16 {
					return &nativeMDSSession{Caps: 2}
				}
				return tc.after
			})
			if tc.want == "" {
				if err != nil || samples[len(samples)-1] != 0 {
					t.Fatal(tc.name, samples, err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatal(tc.name, samples, err)
			}
		}
	})
}

// Read every rank in the same observation. A missing view must not
// contribute the zero value of a count to the release proof.
func (r nativeMDSCephFSRanksReceipt) releaseCounts(gid uint64, ranks []int32) ([]int64, error) {
	counts := make([]int64, len(ranks))
	for i, rank := range ranks {
		view := r.view(rank)
		if view == nil {
			return nil, fmt.Errorf("rank %d missing before close", rank)
		}
		n := view.session(gid)
		if n == nil || n.Caps < 0 {
			return nil, fmt.Errorf("rank %d lacks a valid session for %d before close", rank, gid)
		}
		counts[i] = n.Caps
	}
	return counts, nil
}

func waitForRankReleases(t *testing.T, ctx context.Context, gid uint64, ranks []int32, before []int64, observe func(*testing.T) nativeMDSCephFSRanksReceipt) [][]int64 {
	t.Helper()
	samples := [][]int64{before}
	deadline := time.Now().Add(30 * time.Second)
	for {
		counts, err := observe(t).releaseCounts(gid, ranks)
		if err != nil {
			t.Fatal(err)
		}
		samples = append(samples, counts)
		if slices.Max(counts) == 0 || !pollAgainOrFail(t, ctx, deadline, 200*time.Millisecond, "release caps on all ranks") {
			return samples
		}
	}
}

func TestRankReleaseNeedsEverySession(t *testing.T) {
	r := nativeMDSCephFSRanksReceipt{Views: []nativeMDSCephFSRanksView{{Rank: 0, Sessions: []nativeMDSSession{{ID: 9}}}}}
	ranks := []int32{0, 1}
	if _, err := r.releaseCounts(9, ranks); err == nil || !strings.Contains(err.Error(), "rank 1 missing") {
		t.Fatal(err)
	}
	r.Views = append(r.Views, nativeMDSCephFSRanksView{Rank: 1, Sessions: []nativeMDSSession{{ID: 10}}})
	if _, err := r.releaseCounts(9, ranks); err == nil || !strings.Contains(err.Error(), "session for 9") {
		t.Fatal(err)
	}
	r.Views[1].Sessions[0] = nativeMDSSession{ID: 9, Caps: 1}
	if got, err := r.releaseCounts(9, ranks); err != nil || !slices.Equal(got, []int64{0, 1}) {
		t.Fatal(got, err)
	}
}

func (a *cephfsCapAgent) checkEnd(t *testing.T, want error) cephfsAgentSnapshot {
	t.Helper()
	select {
	case <-a.done:
	case <-time.After(10 * time.Second):
		t.Fatal("capability agent did not stop")
	}
	s := a.snapshot()
	if err := s.validateEnd(a.endErr, want); err != nil {
		t.Fatal(err)
	}
	return s
}

func (s cephfsAgentSnapshot) validateEnd(end, want error) error {
	if len(s.Errors) > 0 {
		return fmt.Errorf("capability agent errors: %v", s.Errors)
	}
	if s.Pending != 0 {
		return fmt.Errorf("capability agent has %d pending pushes", s.Pending)
	}
	if want == nil || !errors.Is(end, want) {
		return fmt.Errorf("capability agent ended with %v, want %v", end, want)
	}
	return nil
}

func TestCapAgentEndEvidence(t *testing.T) {
	for _, tc := range []struct {
		snapshot cephfsAgentSnapshot
		end      error
		want     string
	}{
		{cephfsAgentSnapshot{Errors: []string{"release failed"}}, mds.ErrSessionClosed, "release failed"},
		{cephfsAgentSnapshot{Pending: 1}, mds.ErrSessionClosed, "pending pushes"},
		{cephfsAgentSnapshot{}, errors.New(mds.ErrSessionClosed.Error()), "ended with"},
	} {
		if err := tc.snapshot.validateEnd(tc.end, mds.ErrSessionClosed); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatal(tc.want, err)
		}
	}
}

func TestCephFSFencedReadRequiresOSDRefusal(t *testing.T) {
	for _, r := range []recoveryOSDResult{{Error: "timeout"}, {Error: "other", OSDErrCode: -1}, {Error: "blocked", OSDErrCode: cephEBLOCKLISTED, DataBytes: 1}} {
		if r.fenced() {
			t.Fatal("accepted as blocklisted", r)
		}
	}
	if !(recoveryOSDResult{Error: "blocked", OSDErrCode: cephEBLOCKLISTED}).fenced() {
		t.Fatal("valid blocklist refusal rejected")
	}
}
