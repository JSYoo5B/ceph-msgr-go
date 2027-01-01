package integration_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/mds"
	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

type pendingFlockWait struct {
	Safe              bool
	Started, Finished time.Time
	Reply             *mds.Reply
	Error             string `json:",omitempty"`
}

type pendingFlockRequest struct {
	Name               string
	Request            mds.Request
	Selected, Admitted time.Time
	Transaction        uint64
	SubmitError        string `json:",omitempty"`
	Waits              []pendingFlockWait
	applied            bool
}

type pendingFlockEvidence struct {
	Source                      string
	Observation                 string
	Ino, GlobalID               uint64
	BeforeSession, AfterSession mds.SessionStatus
	ResumesBefore, ResumesAfter uint64
	BeforeInode, AfterInode     *cephmds.InodeStat
	NativeBefore                *nativeMDSCephFSFlockState
	NativeBeforeSource          string
	NativeAfter                 *nativeMDSCephFSReceipt
	Requests                    []*pendingFlockRequest
	WaitTimeoutMillis           int64
	CleanupErrors               []string
	CleanupComplete             bool
}

// runFlockWaiter sends one acquire for B and lets a local wait expire.
// The ordered barrier proves progress on this session, not a native
// wait-queue entry. Keep A held through the interrupt or release A to
// grant the original call. Messenger resumes are recorded separately.
func (sc *cephfsScenario) runFlockWaiter(t *testing.T, interrupt bool) {
	t.Helper()
	ctx, conn, s, agent, ino := sc.ctx, sc.conn, sc.session, sc.agent, sc.fileIno
	label := "pending"
	observation := "same-session ordered requests and local wait expiry; no direct native wait-queue observation"
	if interrupt {
		label = "interrupt"
		observation = "same-session ordered barrier, local wait expiry, explicit interrupt and original acquire replies; no direct native wait-queue observation"
	}
	prefix := label + "-flock-"
	e := &pendingFlockEvidence{Source: testcluster.ReleaseOf(t, "mds").Commit,
		Observation: observation,
		Ino:         ino, GlobalID: s.Status().GlobalID, BeforeSession: s.Status(), ResumesBefore: conn.Resumes(), WaitTimeoutMillis: 750,
		NativeBeforeSource: "filelock_nonblocking_native_conflict", CleanupErrors: []string{}}
	sc.facts[label+"_flock"] = e
	previousNative, ok := sc.facts["flock_native_unchanged"].(*nativeMDSCephFSFlockState)
	if !ok || previousNative == nil || previousNative.Ino != ino {
		t.Fatal("flock requires the prior owned native file baseline")
	}
	copyNative := *previousNative
	e.NativeBefore = &copyNative

	request := func(name string, r mds.Request, admission context.Context) (*mds.RequestCall, *pendingFlockRequest, error) {
		r.MDSMapEpoch = sc.epoch
		r.Path = cephmds.FilePath{Ino: ino}
		step := &pendingFlockRequest{Name: name, Request: r, Selected: time.Now()}
		e.Requests = append(e.Requests, step)
		call, err := s.Submit(admission, r)
		if err != nil {
			step.SubmitError = err.Error()
			return call, step, err
		}
		step.Admitted, step.Transaction = time.Now(), call.Transaction()
		return call, step, nil
	}
	wait := func(call *mds.RequestCall, step *pendingFlockRequest, local context.Context, safe bool) (mds.Reply, error) {
		w := pendingFlockWait{Safe: safe, Started: time.Now()}
		var reply mds.Reply
		var err error
		if safe {
			reply, err = call.WaitSafe(local)
		} else {
			reply, err = call.Wait(local)
		}
		w.Finished = time.Now()
		if err != nil {
			w.Error = err.Error()
		} else {
			w.Reply = &reply
			if reply.Transaction != step.Transaction || reply.Op != step.Request.Op || safe && !reply.Safe {
				err = errors.New("flock reply identity or safe flag differs")
			} else if !step.applied {
				_, _, err = agent.applyReply(step.Name, reply)
				step.applied = err == nil
			}
			if err != nil {
				w.Error = err.Error()
			}
		}
		step.Waits = append(step.Waits, w)
		return reply, err
	}
	complete := func(name string, r mds.Request) mds.Reply {
		t.Helper()
		call, step, err := request(name, r, ctx)
		if err != nil {
			t.Fatal(name, err)
		}
		local, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		reply, err := wait(call, step, local, true)
		if err != nil || reply.Result != 0 {
			t.Fatal(name, reply.Result, err)
		}
		return reply
	}
	// Each unlock has one selection across the normal path and cleanup. A
	// timeout re-waits that call; it never creates another unlock request.
	type chosenUnlock struct {
		selected bool
		call     *mds.RequestCall
		step     *pendingFlockRequest
		err      error
	}
	var unlockA, unlockB chosenUnlock
	unlock := func(choice *chosenUnlock, name string, owner uint64, local context.Context) error {
		bounded, cancel := context.WithTimeout(local, 15*time.Second)
		defer cancel()
		if !choice.selected {
			choice.selected = true
			choice.call, choice.step, choice.err = request(name, mds.Request{Op: cephmds.OpSetFileLock,
				Args: cephfsFlockArgs(cephFlockUnlock, owner)}, bounded)
		}
		if choice.call == nil {
			return choice.err
		}
		reply, err := wait(choice.call, choice.step, bounded, true)
		if err == nil && reply.Result != 0 {
			err = fmt.Errorf("%s returned %d", name, reply.Result)
		}
		return err
	}
	ownerB := cephFlockGoOwner + 1
	var bCall *mds.RequestCall
	var bStep *pendingFlockRequest
	var iCall *mds.RequestCall
	var iStep *pendingFlockRequest
	var aAttempted, aReleased, bResolved, bGranted, bReleased, iAttempted, iResolved bool
	agent.open(ino, cephFileModeRDWR)
	opened := true
	closeRef := func() error {
		if !opened {
			return nil
		}
		// close drops the local reference before sending any cap update.
		// Do not drop that reference twice if the update itself fails.
		opened = false
		_, _, err := agent.close(ino, cephFileModeRDWR)
		return err
	}
	t.Cleanup(func() {
		clean, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		fail := func(err error) {
			if err != nil {
				e.CleanupErrors = append(e.CleanupErrors, err.Error())
				t.Error("flock cleanup", err)
			}
		}
		if aAttempted && !aReleased {
			err := unlock(&unlockA, prefix+"unlock-a", cephFlockGoOwner, clean)
			aReleased = err == nil
			fail(err)
		}
		// Release A before waiting for the original B. This avoids a separate
		// cancellation-before-server-admission race and never replays acquire.
		if bCall != nil && !bResolved {
			reply, err := wait(bCall, bStep, clean, true)
			bResolved, bGranted = err == nil, err == nil && reply.Result == 0
			fail(err)
		}
		if bGranted && !bReleased {
			err := unlock(&unlockB, prefix+"unlock-b", ownerB, clean)
			bReleased = err == nil
			fail(err)
		}
		// An interrupt never acquires a lock. Resolve its original call if
		// possible, without selecting another interrupt after uncertainty.
		if iCall != nil && !iResolved {
			reply, err := wait(iCall, iStep, clean, true)
			iResolved = err == nil
			if err == nil && reply.Result != 0 {
				err = fmt.Errorf("interrupt cleanup reply returned %d", reply.Result)
			}
			fail(err)
		}
		fail(closeRef())
		e.AfterSession, e.ResumesAfter = s.Status(), conn.Resumes()
		e.CleanupComplete = len(e.CleanupErrors) == 0 && (!aAttempted || aReleased) && (bCall == nil || bResolved) && (!bGranted || bReleased) && (!iAttempted || iResolved)
	})
	openedReply := complete(prefix+"open", mds.Request{Op: cephmds.OpOpen, Args: cephfsOpenArgs(cephOpenReadWrite, 0, 0)})
	before, err := openedReply.DecodeTrace()
	if err != nil || before.Target == nil || before.Target.Ino != ino {
		t.Fatal("flock OPEN omitted the owned inode", err)
	}
	e.BeforeInode = before.Target
	aAttempted = true
	complete(prefix+"acquire-a", mds.Request{Op: cephmds.OpSetFileLock, Args: cephfsFlockArgs(cephFlockExclusive, cephFlockGoOwner)})
	bArgs := cephfsFlockArgs(cephFlockExclusive, ownerB)
	bArgs[34] = 1 // wait on conflict; only the following local wait expires.
	bCall, bStep, err = request(prefix+"acquire-b-once", mds.Request{Op: cephmds.OpSetFileLock, Args: bArgs}, ctx)
	if err != nil {
		t.Fatal("flock B Submit", err)
	}
	originalTID := bCall.Transaction()
	// This reply proves progress of an application request queued after B on
	// the same ordered writer, not direct observation of the MDS wait queue.
	complete(prefix+"getattr-barrier", mds.Request{Op: cephmds.OpGetattr, Args: cephfsGetattrArgs(cephStatAll)})
	local, cancel := context.WithTimeout(ctx, time.Duration(e.WaitTimeoutMillis)*time.Millisecond)
	_, err = wait(bCall, bStep, local, false)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("B local Wait did not expire while A held the lock", err)
	}
	if interrupt {
		// Client::_interrupt_filelock copies all original arguments, including
		// wait=1, then changes only rule and type. Submit supplies a distinct TID.
		iRequest := bStep.Request
		iRequest.Args[0], iRequest.Args[1] = 4, cephFlockUnlock // FLOCK_INTR, UNLOCK
		iAttempted = true
		iCall, iStep, err = request(prefix+"interrupt-b-once", iRequest, ctx)
		if err != nil {
			t.Fatal("interrupt Submit", err)
		}
		if iCall.Transaction() == originalTID {
			t.Fatal("interrupt reused the acquire transaction", originalTID)
		}
		// The calls retain replies independently. Waiting for I first imposes
		// no ordering requirement on the arrival of I and B's replies.
		interruptWait, stopInterrupt := context.WithTimeout(ctx, 15*time.Second)
		iReply, err := wait(iCall, iStep, interruptWait, true)
		stopInterrupt()
		iResolved = err == nil
		if err != nil || iReply.Result != 0 {
			t.Fatal("explicit interrupt did not succeed", iReply, err)
		}
		originalWait, stopOriginal := context.WithTimeout(ctx, 15*time.Second)
		reply, err := wait(bCall, bStep, originalWait, true)
		stopOriginal()
		bResolved, bGranted = err == nil, err == nil && reply.Result == 0
		if err != nil || reply.Result != -4 || bCall.Transaction() != originalTID || reply.Transaction != originalTID {
			t.Fatal("original B call did not return safe EINTR", reply, err)
		}
		query := complete(prefix+"query-a-still-held", mds.Request{Op: cephmds.OpGetFileLock,
			Args: cephfsFlockArgs(cephFlockExclusive, ownerB)})
		lock, err := cephfsDecodeFilelock(query.Extra)
		if err != nil || lock != (cephfsFilelock{Client: e.GlobalID, Owner: cephFlockGoOwner, Type: cephFlockExclusive}) {
			t.Fatal("interrupt changed the original owner A's held lock", lock, err)
		}
		if err := unlock(&unlockA, prefix+"unlock-a", cephFlockGoOwner, ctx); err != nil {
			t.Fatal(err)
		}
		aReleased = true
	} else {
		if err := unlock(&unlockA, prefix+"unlock-a", cephFlockGoOwner, ctx); err != nil {
			t.Fatal(err)
		}
		aReleased = true
		late, stopLate := context.WithTimeout(ctx, 15*time.Second)
		reply, err := wait(bCall, bStep, late, true)
		stopLate()
		bResolved, bGranted = err == nil, err == nil && reply.Result == 0
		if err != nil || !bGranted || bCall.Transaction() != originalTID || reply.Transaction != originalTID {
			t.Fatal("original B call did not receive its late grant", reply, err)
		}
		query := complete(prefix+"query-b", mds.Request{Op: cephmds.OpGetFileLock,
			Args: cephfsFlockArgs(cephFlockExclusive, cephFlockGoOwner)})
		lock, err := cephfsDecodeFilelock(query.Extra)
		if err != nil || lock != (cephfsFilelock{Client: e.GlobalID, Owner: ownerB, Type: cephFlockExclusive}) {
			t.Fatal("late grant did not belong to owner B", lock, err)
		}
		if err := unlock(&unlockB, prefix+"unlock-b", ownerB, ctx); err != nil {
			t.Fatal(err)
		}
		bReleased = true
	}
	native, err := sc.control.request(ctx, "flock-ex-nb", "go-file")
	e.NativeAfter = &native
	if err != nil {
		t.Fatal("native probe after flock cleanup", err)
	}
	p := native.Native.Flock
	if p == nil || native.Mutation == nil || native.Mutation.State != "applied" || p.Errno != 0 || !p.Acquired || !p.Unlocked ||
		p.Owner != cephFlockNativeOwner || p.ElapsedNS <= 0 || p.Before != p.After || p.Before != *e.NativeBefore {
		t.Fatal("flock left a native conflict or changed the file", native.Native, native.Mutation)
	}
	afterReply := complete(prefix+"getattr-after", mds.Request{Op: cephmds.OpGetattr, Args: cephfsGetattrArgs(cephStatAll)})
	after, err := afterReply.DecodeTrace()
	e.AfterInode = after.Target
	if err != nil || after.Target == nil || after.Target.Ino != ino || after.Target.Size != e.BeforeInode.Size ||
		after.Target.ChangeAttr != e.BeforeInode.ChangeAttr || after.Target.MTime != e.BeforeInode.MTime ||
		e.BeforeInode.ChangeAttr != e.NativeBefore.Version {
		t.Fatal("flock changed inode content metadata", e.BeforeInode, after.Target, err)
	}
	if err := closeRef(); err != nil {
		e.CleanupErrors = append(e.CleanupErrors, err.Error())
		t.Fatal("close flock handle", err)
	}
}
