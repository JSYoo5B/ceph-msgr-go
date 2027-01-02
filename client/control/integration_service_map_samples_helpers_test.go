package control_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
)

// What a failed ServiceMap read of the lifecycle cell is reported with. The
// MON's ServiceMap advances when the active MGR reports a dirty pending map
// (Ceph v20.2.4: DaemonServer marks it dirty on a daemon's registration or
// removal, src/mgr/DaemonServer.cc:609-618 and 705-706, and
// MgrStatMonitor::prepare_report commits it, src/mon/MgrStatMonitor.cc).
// `service dump` is answered by the MGR, but from its ClusterState copy
// (DaemonServer.cc:1682-1687), which only Mgr::handle_service_map sets on a
// MServiceMap received from a MON (src/mgr/Mgr.cc:567-572,
// src/mgr/ClusterState.cc:62-65). Its epoch is therefore a map some MON
// already published, not the MGR's unreported pending map.
//
// The observation is taken after the watch's read ended, on a fresh client
// session that may use another MON, and the MGR is sampled at yet another
// time. None of the three samples overlaps the original read, so the report
// states what each one saw and when, and names no cause: a map the fresh
// session reads later may have been published after the watch's deadline,
// and a fresh session behind the MGR's copy says nothing about the MGR's
// report to the MON. These consumer helpers are test-only.

// serviceLifecycleSamples is a failed read of the cell's watch and the later
// independent samples.
type serviceLifecycleSamples struct {
	// Watch is the last epoch the stream delivered in any phase of the cell;
	// Ended is when the failed read returned.
	Watch uint32
	Ended time.Time
	// MON is the last map epoch a fresh session read between MONStart and
	// MONEnd, MONHolds whether that map holds the wanted state, MONErr a
	// failed dial, subscription or read.
	MON              uint32
	MONHolds         bool
	MONStart, MONEnd time.Time
	MONErr           error
	// MGR is the epoch of the MGR's received copy (`service dump`), sampled
	// at MGRAt.
	MGR    uint32
	MGRAt  time.Time
	MGRErr error
}

// String reports the samples without a causal classification.
func (s serviceLifecycleSamples) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "watch last delivered epoch %d, its read ended %s; ", s.Watch, s.Ended.UTC().Format(time.RFC3339Nano))
	switch {
	case s.MONErr != nil:
		fmt.Fprintf(&b, "later fresh MON session unread (%v)", s.MONErr)
	case s.MON == 0:
		b.WriteString("later fresh MON session delivered no map")
	default:
		state := "without the wanted state"
		if s.MONHolds {
			state = "holding the wanted state"
		}
		fmt.Fprintf(&b, "later fresh MON session read epoch %d %s between %s and %s", s.MON, state,
			s.MONStart.UTC().Format(time.RFC3339Nano), s.MONEnd.UTC().Format(time.RFC3339Nano))
	}
	b.WriteString("; ")
	if s.MGRErr != nil {
		fmt.Fprintf(&b, "MGR's received ServiceMap unread (%v)", s.MGRErr)
	} else {
		fmt.Fprintf(&b, "MGR's received ServiceMap epoch %d at %s", s.MGR, s.MGRAt.UTC().Format(time.RFC3339Nano))
	}
	b.WriteString("; no sample overlaps the failed read, so no cause is classified")
	return b.String()
}

// serviceLifecycleMonMap reads the MON's ServiceMap on a fresh client session,
// independent of the watch under test, until a map satisfies accept or bound
// ends. It returns the last map read and whether it satisfied accept; err is
// a failed dial, subscription or read, or the bound with no map at all.
func serviceLifecycleMonMap(t *testing.T, ctx context.Context, bound time.Duration, accept func(control.ServiceMap) bool) (control.ServiceMap, bool, error) {
	t.Helper()
	read, cancel := context.WithTimeout(ctx, bound)
	defer cancel()
	c, err := control.Dial(read, controltest.NativeOptions(t))
	if err != nil {
		return control.ServiceMap{}, false, fmt.Errorf("fresh dial: %w", err)
	}
	defer cleanuptest.Close(c)
	watch, err := c.WatchServiceMap(read, control.ServiceMapOptions{})
	if err != nil {
		return control.ServiceMap{}, false, fmt.Errorf("fresh subscription: %w", err)
	}
	defer cleanuptest.Close(watch)
	var last control.ServiceMap
	for {
		m, err := watch.Next(read)
		if err != nil {
			if last.Epoch != 0 && errors.Is(err, context.DeadlineExceeded) {
				return last, false, nil
			}
			return last, false, fmt.Errorf("fresh read: %w", err)
		}
		last = m
		if accept(m) {
			return m, true, nil
		}
	}
}

// serviceLifecycleObserve takes the later samples: a fresh MON read bounded by
// bound and the MGR's received epoch through the holder token, on a context
// of its own so that it also runs after the cell's context ended.
func serviceLifecycleObserve(t *testing.T, controlDir, token string, s serviceLifecycleSamples, bound time.Duration, accept func(control.ServiceMap) bool) serviceLifecycleSamples {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), bound+30*time.Second)
	defer cancel()
	var m control.ServiceMap
	s.MONStart = time.Now()
	m, s.MONHolds, s.MONErr = serviceLifecycleMonMap(t, ctx, bound, accept)
	s.MONEnd, s.MON = time.Now(), m.Epoch
	r, err := observeNativeServiceHolder(ctx, controlDir, token, "observe")
	s.MGRAt = time.Now()
	switch {
	case err != nil:
		s.MGRErr = err
	case r.View == nil || r.View.Epoch == nil:
		s.MGRErr = errors.New("service dump view without an epoch")
	default:
		s.MGR = *r.View.Epoch
	}
	return s
}

// serviceLifecycleCursor is the last epoch the cell's one stream delivered,
// kept across its phases.
type serviceLifecycleCursor struct{ last uint32 }

// read returns the first map next delivers that satisfies accept. A failed
// read returns the samples with the cursor's epoch and the end time, for the
// caller's later samples.
func (c *serviceLifecycleCursor) read(next func() (control.ServiceMap, error), accept func(control.ServiceMap) bool) (control.ServiceMap, *serviceLifecycleSamples, error) {
	for {
		m, err := next()
		if err != nil {
			return control.ServiceMap{}, &serviceLifecycleSamples{Watch: c.last, Ended: time.Now()}, err
		}
		c.last = m.Epoch
		if accept(m) {
			return m, nil, nil
		}
	}
}
