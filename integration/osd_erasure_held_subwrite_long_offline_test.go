package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

func TestCheckSubWriteHold(t *testing.T) {
	s, route := subWriteHoldSnapshot()
	if op, err := checkSubWriteHold(s, route, 4171, 91); err != nil || op.TID != 5 {
		t.Fatal("held write refused:", op, err)
	}
	for name, edit := range map[string]func(*opsInFlightSnapshot){
		"incomplete":              func(s *opsInFlightSnapshot) { s.Complete = false },
		"a recorded failure":      func(s *opsInFlightSnapshot) { s.Failures = []string{"placement or epoch changed"} },
		"claims absence":          func(s *opsInFlightSnapshot) { s.AbsenceEstablished = true },
		"placement moved":         func(s *opsInFlightSnapshot) { s.After.Epoch = 26 },
		"acting moved":            func(s *opsInFlightSnapshot) { s.After.Acting = []int32{3, 2, 1, crushItemNone} },
		"another primary":         func(s *opsInFlightSnapshot) { s.OSD = 2 },
		"another client":          func(s *opsInFlightSnapshot) { s.Client = "client.4171.90" },
		"two ops":                 func(s *opsInFlightSnapshot) { s.Ops = append(s.Ops, s.Ops[0]) },
		"identity of another tid": func(s *opsInFlightSnapshot) { s.Ops[0].Reqid = "client.4171.91:6" },
		"another shard":           func(s *opsInFlightSnapshot) { s.Ops[0].PGID = "3.7s2" },
		"another epoch":           func(s *opsInFlightSnapshot) { s.Ops[0].Epoch = 26 },
		"undecoded": func(s *opsInFlightSnapshot) {
			s.Ops[0].Description = "osd_op(client.4171.91:5 3.7s0 3.d6c2a1e7 (undecoded) ondisk+write+known_if_redirected e25)"
		},
		"another object": func(s *opsInFlightSnapshot) {
			s.Ops[0].Description = strings.Replace(s.Ops[0].Description, ":::obj:head", ":::other:head", 1)
		},
		"never executed":      func(s *opsInFlightSnapshot) { s.Ops[0].Events[len(s.Ops[0].Events)-1] = degradedWaitEvent },
		"delayed flag point":  func(s *opsInFlightSnapshot) { s.Ops[0].FlagPoint = degradedWaitEvent },
		"answered":            func(s *opsInFlightSnapshot) { s.Ops[0].Events = append(s.Ops[0].Events, "commit_sent") },
		"delayed after start": func(s *opsInFlightSnapshot) { s.Ops[0].Events = append(s.Ops[0].Events, "waiting for rw locks") },
		"never reached the PG": func(s *opsInFlightSnapshot) {
			s.Ops[0].Events = []string{"initiated", "queued_for_pg", subWriteHoldEvent}
		},
		"started before the PG": func(s *opsInFlightSnapshot) {
			s.Ops[0].Events = []string{"initiated", subWriteHoldEvent, "reached_pg", subWriteHoldEvent}
		},
	} {
		changed, _ := subWriteHoldSnapshot()
		edit(&changed)
		if _, err := checkSubWriteHold(changed, route, 4171, 91); err == nil {
			t.Error("snapshot accepted:", name)
		}
	}
	if _, err := checkSubWriteHold(s, route, 4171, 92); err == nil {
		t.Error("another incarnation accepted")
	}
}

func TestCheckSubWriteCommitted(t *testing.T) {
	s, route, key := subWriteReceiptSample()
	if w, rolls, err := checkSubWriteCommitted(s, route, 1, 2, key); err != nil || w.AtVersion != "25'3" || len(rolls) != 0 {
		t.Fatal("committed sub-write refused:", w, rolls, err)
	}
	rolled, _, _ := subWriteReceiptSample()
	roll := rolled.Writes[0]
	roll.TID, roll.AtVersion, roll.PGCommittedTo = 13, subWriteRollForward, "25'3"
	rolled.Writes = append(rolled.Writes, roll)
	w, rolls, err := checkSubWriteCommitted(rolled, route, 1, 2, key)
	if judged := judgeRollForward(w, rolls, errOpHistoryInsertionsUnbounded); err != nil || w.TID != 12 || judged != nil {
		t.Fatal("a write and its roll-forward refused:", w, rolls, err, judged)
	}
	before := slices.Clone(rolled.Writes)
	before[1].TID = 11
	if _, _, err := checkSubWriteCommitted(subWriteReceipt{OSD: 1, PGID: route.PGID, Epoch: route.Epoch, Reqid: key.String(), Writes: before}, route, 1, 2, key); err == nil {
		t.Error("a roll-forward before its write accepted")
	}
	only := subWriteReceipt{OSD: 1, PGID: route.PGID, Epoch: route.Epoch, Reqid: key.String(), Writes: []subWriteRecord{roll}}
	if _, _, err := checkSubWriteCommitted(only, route, 1, 2, key); err == nil {
		t.Error("a roll-forward without its write accepted")
	}
	for name, edit := range map[string]func(*subWriteReceipt){
		"another OSD":           func(s *subWriteReceipt) { s.OSD = 2 },
		"another PG":            func(s *subWriteReceipt) { s.PGID = "3.6" },
		"another request":       func(s *subWriteReceipt) { s.Reqid = "client.4171.91:6" },
		"an older epoch":        func(s *subWriteReceipt) { s.Epoch = route.Epoch - 1 },
		"none":                  func(s *subWriteReceipt) { s.Writes = nil },
		"two":                   func(s *subWriteReceipt) { s.Writes = append(s.Writes, s.Writes[0]) },
		"another shard":         func(s *subWriteReceipt) { s.Writes[0].Shard = 3 },
		"sent at another epoch": func(s *subWriteReceipt) { s.Writes[0].MapEpoch = route.Epoch + 1 },
		"min epoch after it":    func(s *subWriteReceipt) { s.Writes[0].MinEpoch = route.Epoch + 1 },
		"no min epoch":          func(s *subWriteReceipt) { s.Writes[0].MinEpoch = 0 },
		"zero tid":              func(s *subWriteReceipt) { s.Writes[0].TID = 0 },
		"not committed":         func(s *subWriteReceipt) { s.Writes[0].Committed = false },
		"not done":              func(s *subWriteReceipt) { s.Writes[0].Done = false },
		"a recovery write":      func(s *subWriteReceipt) { s.Writes[0].BackfillOrAsyncRecovery = true },
		"never started": func(s *subWriteReceipt) {
			s.Writes[0].Events = []string{"initiated", "sub_op_committed", "done"}
		},
		"committed before the start": func(s *subWriteReceipt) {
			s.Writes[0].Events = []string{"initiated", "sub_op_committed", "sub_op_started", "done"}
		},
	} {
		changed, _, _ := subWriteReceiptSample()
		edit(&changed)
		if _, _, err := checkSubWriteCommitted(changed, route, 1, 2, key); err == nil {
			t.Error("receipt accepted:", name)
		}
	}
	if _, _, err := checkSubWriteCommitted(s, route, 1, 1, key); err == nil {
		t.Error("a sub-write for another shard than asked accepted")
	}
}

func TestSameAtVersionAndHeldOnce(t *testing.T) {
	_, route := heldSnapshot()
	committed := map[int]subWriteRecord{1: {AtVersion: "25'3"}, 2: {AtVersion: "25'3"}}
	if err := sameAtVersion(committed, "25'3"); err != nil {
		t.Fatal(err)
	}
	committed[2] = subWriteRecord{AtVersion: "25'4"}
	if sameAtVersion(committed, "25'3") == nil {
		t.Error("a sub-write at another version accepted")
	}
	once := []pgHistoryLocation{{Tier: "log", Object: hobjectHead(route), Version: "25'3"}}
	if err := heldOnce(once, route, "25'3"); err != nil {
		t.Fatal(err)
	}
	for name, locations := range map[string][]pgHistoryLocation{
		"absent":          nil,
		"twice":           append(slices.Clone(once), once[0]),
		"a dup":           {{Tier: "dups", Object: hobjectHead(route), Version: "25'3"}},
		"another object":  {{Tier: "log", Object: "3:00000000:::other:head", Version: "25'3"}},
		"another version": {{Tier: "log", Object: hobjectHead(route), Version: "25'4"}},
	} {
		if heldOnce(locations, route, "25'3") == nil {
			t.Error("accepted:", name)
		}
	}
}

func TestOpHistoryWitness(t *testing.T) {
	// The review's counterexample: size 3, duration 60 s. At t=100 the
	// baseline keeps only B while O, initiated at t=42, is in flight. O
	// completes at t=101, then the write W and its short roll-forward R;
	// inserting R makes four ops, and the shortest, R, is dropped. At t=103
	// O expires by its initiation time. The second read keeps B and W, below
	// size, with every baseline op kept: the snapshot-only rule accepted
	// these reads, and no witness may.
	start := time.Unix(1700000100, 0)
	before := subWriteHistoryRead{subWriteReceipt: subWriteReceipt{OSD: 1, History: opHistoryRecord{Size: 3, Duration: 60, Ops: []string{"B"}}}, sent: start, read: start}
	after := subWriteHistoryRead{subWriteReceipt: subWriteReceipt{OSD: 1, History: opHistoryRecord{Size: 3, Duration: 60, Ops: []string{"B", "W"}}, Writes: []subWriteRecord{{TID: 12, AtVersion: "25'3"}}}, sent: start.Add(3 * time.Second), read: start.Add(3 * time.Second)}
	retained := opHistoryWitness(before, after)
	if !errors.Is(retained, errOpHistoryInsertionsUnbounded) {
		t.Fatal("the review's counterexample was not left unbounded:", retained)
	}
	if err := judgeNoRollForward(nil, retained); err != nil {
		t.Fatal("the counterexample proved an absence:", err)
	}
	if err := judgeRollForward(after.Writes[0], nil, retained); !errors.Is(err, errRollForwardUnproven) {
		t.Fatal("the counterexample's missing roll-forward was not left unproven:", err)
	}
	// Consistent reads that keep every op below size are still unbounded.
	if b, a := historyReads(); !errors.Is(opHistoryWitness(b, a), errOpHistoryInsertionsUnbounded) {
		t.Error("consistent reads were taken as a bounded window")
	}
	for name, edit := range map[string]func(b, a *subWriteHistoryRead){
		"another OSD":        func(b, a *subWriteHistoryRead) { a.OSD = 2 },
		"another size":       func(b, a *subWriteHistoryRead) { a.History.Size = 30 },
		"another duration":   func(b, a *subWriteHistoryRead) { a.History.Duration = 300 },
		"no size":            func(b, a *subWriteHistoryRead) { b.History.Size, a.History.Size = 0, 0 },
		"reads out of order": func(b, a *subWriteHistoryRead) { a.read = b.sent.Add(-time.Second) },
	} {
		b, a := historyReads()
		edit(&b, &a)
		if err := opHistoryWitness(b, a); err == nil || errors.Is(err, errOpHistoryInsertionsUnbounded) {
			t.Error("inconsistent reads were not refused first:", name, err)
		}
	}
}

func TestJudgeRollForward(t *testing.T) {
	write := subWriteRecord{TID: 12, AtVersion: "25'3"}
	roll := subWriteRecord{TID: 13, AtVersion: subWriteRollForward, PGCommittedTo: "25'3"}
	kept := []subWriteRecord{roll}
	unbounded := errOpHistoryInsertionsUnbounded
	if err := judgeRollForward(write, kept, unbounded); err != nil {
		t.Fatal(err)
	}
	if err := judgeRollForward(write, nil, unbounded); !errors.Is(err, errRollForwardUnproven) {
		t.Fatal("missing roll-forward", err)
	}
	for _, rolls := range [][]subWriteRecord{{roll, roll}, {{PGCommittedTo: "25'2"}}} {
		if err := judgeRollForward(write, rolls, unbounded); err == nil || errors.Is(err, errRollForwardUnproven) {
			t.Error("inconsistent roll-forward", rolls, err)
		}
	}
	if err := judgeNoRollForward(kept, unbounded); err == nil {
		t.Error("roll-forward during the hold")
	}
	bad := errors.New("out of order")
	if err := judgeRollForward(write, nil, bad); err == nil || errors.Is(err, errRollForwardUnproven) {
		t.Error("inconsistent history", err)
	}
	if err := judgeNoRollForward(nil, bad); err == nil {
		t.Error("inconsistent held history")
	}
}

// A stalled held-phase read must not keep the paused shard frozen. The
// fixture ends a lease by the deadline its pause request carries, beside a
// still running oracle request
// (TestDaemonLeaseExpiresBesideAStalledOwnedPoolOracle); on the test side the
// held phase ends the reserve before it, a read under it is abandoned there,
// and the test's resume is published and settled while the read is still
// outstanding. The test plays the fixture on a real control directory.
//
// Each read is proven started before the held phase ends: the stalled
// observation is a real owned-pool subwrites request, and the test waits
// for its envelope to be published; the stalled STAT is a send that signals
// its entry and then ignores its context until the test releases it, the
// worst case of a STAT under the held phase. After the resume settled, the
// observation's envelope is still pending, unclaimed and unanswered, and
// the STAT has still not returned. A read that started only after the
// resume fails the entry wait. The only waits are bounded polls for
// published files and channel receives.
func TestSubWriteHeldPhaseStallsEndThePauseByItsDeadline(t *testing.T) {
	for _, stall := range []string{"observation", "STAT"} {
		t.Run(stall, func(t *testing.T) {
			dir := t.TempDir()
			deadline := time.Now().Add(time.Minute)
			published := func(request string) []string {
				t.Helper()
				paths, err := filepath.Glob(filepath.Join(dir, request+".*.request"))
				if err != nil {
					t.Fatal(err)
				}
				return paths
			}
			// answer plays the fixture for one request of action: it claims
			// the oldest envelope and publishes record's acknowledgement. It
			// runs off the test goroutine, so it reports a failure on the
			// returned channel instead of failing the test itself.
			answer := func(action string, record func(r []string) testcluster.DaemonLeaseRecord) <-chan error {
				answered := make(chan error, 1)
				go func() {
					for range 10000 {
						paths, err := filepath.Glob(filepath.Join(dir, action+".*.request"))
						if err != nil {
							answered <- err
							return
						}
						if len(paths) != 0 {
							slices.Sort(paths)
							data, err := os.ReadFile(paths[0])
							if err == nil {
								err = os.Remove(paths[0])
							}
							var ack []byte
							r := record(strings.Fields(string(data)))
							if err == nil {
								ack, err = json.Marshal(r)
							}
							if err == nil {
								err = os.WriteFile(filepath.Join(dir, "daemon-lease-"+r.State+"."+r.Lease), ack, 0o600)
							}
							answered <- err
							return
						}
						time.Sleep(time.Millisecond)
					}
					answered <- fmt.Errorf("no %s request was published", action)
				}()
				return answered
			}
			paused := answer("pause-daemon", func(r []string) testcluster.DaemonLeaseRecord {
				return testcluster.DaemonLeaseRecord{Lease: r[1], Daemon: r[2] + "." + r[3], State: testcluster.DaemonLeasePaused, PausedAt: 1, Deadline: deadline.UnixNano()}
			})
			parent, end := context.WithCancel(context.Background())
			defer end()
			p := startHeldPause(t, parent, dir, "osd", "3", deadline, 10*time.Second)
			if err := <-paused; err != nil {
				t.Fatal(err)
			}
			entered := make(chan struct{})
			release := make(chan struct{})
			returned := make(chan error, 1)
			read := func() {
				if stall == "observation" {
					returned <- testcluster.ControlDaemonInput(p.held, dir, "verify", "osd-pool", "subwrites", testcluster.ControlInput{Name: "osd-pool-input.json", Data: []byte(`{"osd":3}`)})
					return
				}
				close(entered)
				<-release
				returned <- p.check("the STAT of another object of the PG")
			}
			go read()
			// The read has started: the observation's request is published,
			// or the STAT signalled its entry.
			started := false
			for attempt := 0; attempt < 5000 && !started; attempt++ {
				if stall == "observation" {
					started = len(published("verify-osd-pool")) == 1
				} else {
					select {
					case <-entered:
						started = true
					default:
					}
				}
				if !started {
					time.Sleep(time.Millisecond)
				}
			}
			endRecord := func(r []string) testcluster.DaemonLeaseRecord {
				return testcluster.DaemonLeaseRecord{Lease: r[1], State: testcluster.DaemonLeaseEnded, Reason: testcluster.DaemonLeaseResumed, PausedAt: 1, EndedAt: deadline.UnixNano() - int64(time.Second), Deadline: deadline.UnixNano()}
			}
			if !started {
				// The lease's cleanup end is answered as the fixture would.
				answer("end-daemon-lease", endRecord)
				t.Fatal("the read did not start before the held phase was to end")
			}
			// The held phase ends (here through its parent; its deadline
			// does the same) with the read outstanding, and the test
			// resumes: the end must be published and settled while the read
			// is still outstanding.
			end()
			resumed := answer("end-daemon-lease", endRecord)
			if left, err := p.resume(); err != nil || left != time.Second {
				t.Fatal("the resume with a read outstanding", left, err)
			}
			if err := <-resumed; err != nil {
				t.Fatal(err)
			}
			if stall == "observation" {
				// Abandoned by the test at the held phase's end, the request
				// is still pending in the fixture: neither claimed nor
				// answered.
				acks, _ := filepath.Glob(filepath.Join(dir, "osd-pool-verify.*"))
				if len(published("verify-osd-pool")) != 1 || len(acks) != 0 {
					t.Fatal("the observation was answered or withdrawn before the resume settled", acks)
				}
			} else {
				select {
				case err := <-returned:
					t.Fatal("the STAT returned before the resume settled:", err)
				default:
				}
			}
			if p.lease.Deadline != deadline {
				t.Fatal("the lease does not carry the deadline the fixture enforces", p.lease.Deadline, deadline)
			}
			close(release)
			if err := <-returned; err == nil {
				t.Fatal("a read that outlived the held phase was accepted")
			}
		})
	}
}
