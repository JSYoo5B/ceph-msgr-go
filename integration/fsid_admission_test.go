package integration_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

// fsidMismatch is the refusal Client.Dial reports for an authenticated
// MonMap whose FSID differs from Options.ExpectedFSID.
const fsidMismatch = "ceph: monitor FSID mismatch"

// countFSIDMismatches splits err's joined and wrapped leaf causes into FSID
// refusals and every other cause. An authentication rejection, an unknown
// outcome, a transport failure or a context error is another cause: none of
// them shows that the seed reached MonMap admission.
func countFSIDMismatches(err error) (mismatches, others int) {
	var walk func(error)
	walk = func(err error) {
		var rejected *ceph.AuthenticationError
		var unknown *messenger.OutcomeUnknownError
		if errors.As(err, &rejected) || errors.As(err, &unknown) {
			others++
			return
		}
		switch cause := err.(type) {
		case interface{ Unwrap() []error }:
			for _, child := range cause.Unwrap() {
				walk(child)
			}
		case interface{ Unwrap() error }:
			walk(cause.Unwrap())
		default:
			if err != nil && err.Error() == fsidMismatch {
				mismatches++
			} else {
				others++
			}
		}
	}
	walk(err)
	return mismatches, others
}

// fsidRefusedByEverySeed reports whether err is exactly one FSID refusal per
// seed with no other cause, so no seed was skipped, failed in transport or
// was refused twice.
func fsidRefusedByEverySeed(err error, seeds int) bool {
	mismatches, others := countFSIDMismatches(err)
	return seeds > 0 && mismatches == seeds && others == 0
}

func TestFSIDMismatchCounter(t *testing.T) {
	refusal := func() error { return errors.New(fsidMismatch) }
	if !fsidRefusedByEverySeed(errors.Join(refusal(), fmt.Errorf("seed 2: %w", refusal()), refusal()), 3) {
		t.Fatal("one wrapped refusal per seed was not accepted")
	}
	for name, err := range map[string]error{
		"one refusal and two transport failures": errors.Join(refusal(), io.EOF, syscall.ECONNREFUSED),
		"a refusal beside a timeout":             errors.Join(refusal(), refusal(), context.DeadlineExceeded),
		"a missing seed":                         errors.Join(refusal(), refusal()),
		"a repeated refusal":                     errors.Join(refusal(), refusal(), refusal(), refusal()),
		"an authentication rejection":            errors.Join(refusal(), refusal(), &ceph.AuthenticationError{Method: 2, Code: -13}),
		"a different message":                    errors.Join(refusal(), refusal(), errors.New(fsidMismatch+": extra")),
		"no error":                               nil,
	} {
		if fsidRefusedByEverySeed(err, 3) {
			t.Errorf("%s was accepted as three FSID refusals", name)
		}
	}
}

// TestCephWrongFSIDIntegration checks authenticated FSID admission against
// stock MONs. The fixture's own key authenticates normally, so every MON
// completes CephX and sends its MonMap; Options.ExpectedFSID names a cluster
// that differs from the fixture's in one hex digit. Dial must refuse each
// seed with the FSID mismatch of MonMap admission (never an authentication
// rejection or an unknown outcome), retry nothing, and return no client. The
// same options with the fixture's FSID are then admitted with a Tentacle
// minimum release, so the refusal is caused by the FSID alone.
//
// The other MonMap admission check, min_mon_release >= 20, has no native
// negative here: a pinned v20.2.4 MON writes its own release into the first
// MonMap unless the debug option mon_debug_no_initial_persistent_features is
// set, and raises min_mon_release to the quorum's release whenever every
// MonMap member is in quorum (MonmapMonitor::create_initial and
// apply_mon_features, ceph/ceph/blob/v20.2.4/src/mon/MonmapMonitor.cc). A
// cluster of Tentacle MONs therefore serves 20 to clients; the refusal is
// covered by TestMinimumReleaseAndPinnedFSID in client/control.
//
//scenario:covers Messenger/CephX
//fixture:shareable authenticates and is refused by MonMap admission; changes nothing
func TestCephWrongFSIDIntegration(t *testing.T) {
	options := integrationOptions(t)
	fsid := os.Getenv("CEPH_MSGR_FSID")
	if len(fsid) != 36 || options.ExpectedFSID.String() != fsid {
		t.Fatalf("the fixture exports no FSID: %q", fsid)
	}
	wrong := []byte(fsid)
	if wrong[0] == '0' {
		wrong[0] = '1'
	} else {
		wrong[0] = '0'
	}
	if err := options.ExpectedFSID.UnmarshalText([]byte(string(wrong))); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	started := time.Now()
	c, err := control.Dial(ctx, options)
	if c != nil {
		_ = c.Close()
		t.Fatal("a MON of another cluster was admitted")
	}
	mismatches, others := countFSIDMismatches(err)
	t.Logf("wrong FSID refused after %v: seeds=%d FSID refusals=%d other causes=%d", time.Since(started).Round(time.Millisecond), len(options.Monitors), mismatches, others)
	if !fsidRefusedByEverySeed(err, len(options.Monitors)) || ctx.Err() != nil {
		t.Fatal("wrong FSID was not refused by MonMap admission", err)
	}

	if err := options.ExpectedFSID.UnmarshalText([]byte(fsid)); err != nil {
		t.Fatal(err)
	}
	c, err = control.Dial(ctx, options)
	if err != nil {
		t.Fatal("the fixture FSID was refused", err)
	}
	defer cleanuptest.Close(c)
	if state := c.Snapshot(); state.FSID.String() != fsid || state.GlobalID == 0 || !state.Monitor.Ready || state.Monitor.MinimumRelease < 20 || state.AuthRejection != nil {
		t.Fatalf("fixture FSID admission: fsid=%s global_id=%d ready=%t min_mon_release=%d rejection=%v", state.FSID, state.GlobalID, state.Monitor.Ready, state.Monitor.MinimumRelease, state.AuthRejection)
	}
}
