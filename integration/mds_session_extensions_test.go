package integration_test

import (
	"context"
	"encoding/binary"
	"errors"
	"strconv"
	"testing"
	"time"

	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/mds"
)

// TestCephMDSSessionExtensionsIntegration compares explicit client metrics
// with stock rank-zero counters and ASYNC operations with libcephfs statx
// and listing. Quincy has no such counters, so only its session declaration
// covers the metrics there. A committed create loses its reply before rank restart.
// The test waits for replies and never speculates on local dentries.
// At v20.2.4 Locker::create_lock_cache requires a previously issued
// operation bit while Locker::issue_caps masks directory operation bits
// outside the lock cache. Record actual grants without claiming a cache
// right from acceptance of the wire flag.
//
//ceph:cluster key_type=aes connection_mode=crc runtime=host osd=1 osd_store=bluestore mds_fresh=1 mds_cephfs_completion=1 capabilities=mds-session-extensions
//scenario:covers CLIENT to MDS/CephFS
func TestCephMDSSessionExtensionsIntegration(t *testing.T) {
	runCephFSCompletion(t, true)
}

func checkSessionMetrics(t *testing.T, ctx context.Context, s *mds.Session, gid uint64, req func(*testing.T, string, ...string) nativeMDSCephFSCompletionReceipt) {
	t.Helper()
	payload := binary.LittleEndian.AppendUint64(nil, 8421)
	payload = binary.LittleEndian.AppendUint64(payload, 8432)
	payload = binary.LittleEndian.AppendUint64(payload, 0)
	// MetricsHandler clears the interval after forwarding each refresh.
	// Report throughout the admin socket observation, as a consumer would.
	batch := cephmds.ClientMetrics{Updates: []cephmds.ClientMetric{{Type: 0, Version: 1, Compat: 1, Payload: payload}}}
	reporting, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		tick := time.NewTicker(250 * time.Millisecond)
		defer tick.Stop()
		for {
			if err := s.SendMetrics(reporting, batch); err != nil {
				done <- err
				return
			}
			select {
			case <-reporting.Done():
				done <- nil
				return
			case <-tick.C:
			}
		}
	}()
	defer func() {
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Error("explicit metric reporting", err)
		}
	}()
	deadline := time.Now().Add(45 * time.Second)
	for {
		r := req(t, "client-counters", strconv.FormatUint(gid, 10))
		if r.GlobalID == gid && r.ClientCounters["cap_hits"] == 8421 && r.ClientCounters["cap_miss"] == 8432 {
			return
		}
		if !pollAgain(deadline, time.Second) {
			t.Fatal("stock rank-zero counters", r.ClientCounters)
		}
	}
}

func directoryGrant(t *testing.T, a *cephfsCapAgent, ino uint64) uint32 {
	t.Helper()
	a.mu.Lock()
	c := a.caps[ino]
	if c == nil {
		a.mu.Unlock()
		t.Fatal("directory cap missing")
	}
	_, _, err := a.checkCapsLocked(c, "request async directory caps")
	a.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(15 * time.Second)
	want := uint32(cephCapFileExcl)
	for {
		current, ok := a.cap(ino)
		if ok && current.Issued&want == want {
			return current.Issued
		}
		if !pollAgain(deadline, 20*time.Millisecond) {
			t.Fatalf("directory caps %x, need %x", current.Issued, want)
		}
	}
}

type asyncRestart struct {
	native  *mdsCephFSCompletionControl
	session *mds.Session
	agent   *cephfsCapAgent
	dirIno  uint64
	epoch   uint32
	create  func(uint64, string) mds.Request
	submit  func(string, mds.Request) (*mds.RequestCall, mds.Reply, cephmds.Trace)
	req     func(*testing.T, string, ...string) nativeMDSCephFSCompletionReceipt
	facts   map[string]any
}

// prepareAsyncRestart proves the normal namespace path, then leaves one
// journaled CREATE outstanding locally with its reply suppressed.
func (a asyncRestart) prepareAsyncRestart(t *testing.T, ctx context.Context) (*mds.RequestCall, uint64) {
	t.Helper()
	gid := a.session.Status().GlobalID
	var grant *mds.RequestCall
	var numbers []cephmds.InodeRange
	for _, name := range []string{"deleg-plain", "deleg-grant"} {
		call, first, trace := a.submit(name, a.create(a.dirIno, name))
		extra, err := first.DecodeCreateExtra()
		if err != nil || first.Result != 0 || trace.Target == nil || extra.Ino != trace.Target.Ino {
			t.Fatal("prime delegation", name, err, first.Result)
		}
		if len(extra.Delegated) > 0 {
			grant, numbers = call, extra.Delegated
		}
	}
	if grant == nil || numbers[0].Length < 2 {
		t.Fatal("missing delegated pair", numbers)
	}
	preset := numbers[0].Start
	async := func(name string, ino uint64) mds.Request {
		r := a.create(a.dirIno, name)
		r.Flags |= cephmds.RequestFlagAsync
		r.Ino, r.Delegation, r.MDSMapEpoch = ino, grant, a.epoch
		return r
	}
	a.agent.open(a.dirIno, cephFileModeRDWR)
	a.facts["create_directory_caps"] = directoryGrant(t, a.agent, a.dirIno)
	_, first, trace := a.submit("async create", async("deleg-held", preset))
	if first.Result != 0 || trace.Target == nil || trace.Target.Ino != preset {
		t.Fatal("async create", first.Result, trace.Target)
	}
	if st, err := a.native.stat(ctx, "deleg-held"); err != nil || !st.Exists || st.Ino != preset {
		t.Fatal("stock stat after create", st, err)
	}
	a.facts["unlink_directory_caps"] = directoryGrant(t, a.agent, a.dirIno)
	_, unlinked, _ := a.submit("async unlink", mds.Request{Op: cephmds.OpUnlink, Flags: cephmds.RequestFlagAsync, Path: cephmds.FilePath{Ino: a.dirIno, Path: "deleg-held"}})
	if st, err := a.native.stat(ctx, "deleg-held"); err != nil || unlinked.Result != 0 || st.Exists || st.Errno != 2 {
		t.Fatal("stock stat after unlink", unlinked.Result, st, err)
	}
	a.facts["resend_directory_caps"] = directoryGrant(t, a.agent, a.dirIno)
	a.req(t, "restart-arm")
	a.req(t, "early-reply-off")
	a.req(t, "log-pause")
	pending, err := a.session.Submit(ctx, async("lost-file", preset+1))
	if err != nil {
		t.Fatal(err)
	}
	// Blackholing also drops inbound frames. Prove the request reached
	// the journal before suppressing the outbound completion.
	sample := func(t *testing.T) mdsUnsafeWindowSample {
		sent := time.Now()
		r := a.req(t, "ops-in-flight", strconv.FormatUint(gid, 10))
		return mdsUnsafeWindowSample{MDSGID: r.MDSGID, SentAt: sent, ReturnedAt: time.Now(), Ops: r.Ops}
	}
	window, err := awaitMDSUnsafeWindow(t, sample, gid, map[uint64]string{pending.Transaction(): mdsRequestNoEarlyReply})
	if err != nil || window.Second.MDSGID != a.native.mds.GID {
		t.Fatal("async journal window", err)
	}
	a.req(t, "blackhole-on")
	a.req(t, "log-resume")
	a.req(t, "flush-journal")
	deadline := time.Now().Add(30 * time.Second)
	for {
		r := a.req(t, "observe", strconv.FormatUint(gid, 10))
		if record := r.record(gid); record != nil {
			if ino, ok := record.created(pending.Transaction()); ok {
				if ino != preset+1 {
					t.Fatal("completed inode differs", ino)
				}
				break
			}
		}
		if !pollAgain(deadline, 100*time.Millisecond) {
			t.Fatal("no completed async create")
		}
	}
	probe, stop := context.WithCancel(ctx)
	stop()
	if _, err := pending.Wait(probe); !errors.Is(err, context.Canceled) {
		t.Fatal("reply was not lost", err)
	}

	return pending, preset
}
