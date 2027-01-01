package integration_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
)

// The refusal judgement accepts only the explicit CRUSH_MSR feature refusal,
// the attempt loop refuses an admission after a refusal and an unbounded
// admission, and the guard judgement needs a client missing CRUSH_MSR.
func TestErasureMSRAdmissionJudgement(t *testing.T) {
	refusal := fmt.Errorf("dial mon: %w: peer requires 0x%016x", ceph.ErrFeatures, crushMSRFeature)
	if err := judgeMissingCRUSHMSR(refusal); err != nil {
		t.Fatal("the CRUSH_MSR refusal was not accepted", err)
	}
	for name, err := range map[string]error{
		"admitted":      nil,
		"another bit":   fmt.Errorf("%w: peer requires 0x%016x", ceph.ErrFeatures, uint64(1)<<50),
		"two bits":      fmt.Errorf("%w: peer requires 0x%016x", ceph.ErrFeatures, crushMSRFeature|1<<50),
		"other error":   errors.New("peer requires 0x0000004000000000"),
		"timeout":       context.DeadlineExceeded,
		"no mask named": ceph.ErrFeatures,
	} {
		if judgeMissingCRUSHMSR(err) == nil {
			t.Fatal("accepted as the CRUSH_MSR refusal:", name)
		}
	}
	script := func(results ...error) func() error {
		i := 0
		return func() error {
			if i >= len(results) {
				return results[len(results)-1]
			}
			i++
			return results[i-1]
		}
	}
	if n, err := refusedForCRUSHMSR(script(nil, nil, refusal), time.Minute, 0); err != nil || n != 2 {
		t.Fatal("two admissions before a lasting refusal", n, err)
	}
	if _, err := refusedForCRUSHMSR(script(refusal, refusal, nil), time.Minute, 0); err == nil {
		t.Fatal("an admission after a refusal passed")
	}
	if _, err := refusedForCRUSHMSR(script(nil, context.DeadlineExceeded), time.Minute, 0); err == nil {
		t.Fatal("another error passed as the refusal")
	}
	if _, err := refusedForCRUSHMSR(script(nil), -time.Second, 0); err == nil {
		t.Fatal("an admission that never ends passed")
	}
	guard := &msrRuleRefusal{Code: -1, Status: "cannot set require_min_compat_client to squid: 1 connected client(s) look like luminous (missing 0x4000000000); add --yes-i-really-mean-it to do it anyway"}
	if err := judgeBaselineGuard(guard); err != nil {
		t.Fatal("the pinned guard text was refused", err)
	}
	for name, r := range map[string]*msrRuleRefusal{
		"absent":         nil,
		"accepted":       {Code: 0, Status: "set require_min_compat_client to squid"},
		"another reason": {Code: -1, Status: "osdmap current utilizes features that require squid"},
		"another bit":    {Code: -1, Status: "1 connected client(s) look like reef (missing 0x4000000000000)"},
	} {
		if judgeBaselineGuard(r) == nil {
			t.Fatal("accepted as the baseline guard:", name)
		}
	}
}
