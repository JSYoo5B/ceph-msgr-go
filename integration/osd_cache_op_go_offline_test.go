package integration_test

import (
	"context"
	"testing"

	cephosd "github.com/JSYoo5B/ceph-msgr-go/ceph/osd"
	"github.com/JSYoo5B/ceph-msgr-go/client/osd"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
)

func TestCacheOpGoTryFlushOutcome(t *testing.T) {
	state := func(data []byte) tierOpsState {
		return tierOpsState{Data: data, Size: uint64(len(data)), Version: 3}
	}
	flag := func(v bool) *bool { return &v }
	zero := int32(0)
	observation := func(base []byte, dirty bool, polls ...bool) cacheOpGoObservation {
		var o cacheOpGoObservation
		o.Snapshot.Base, o.Snapshot.Tier = state(base), state(cachePoolChanged)
		o.Dirty = &tierOpsState{Dirty: flag(dirty), DirtyResult: &zero}
		for _, p := range polls {
			o.DirtyPolls = append(o.DirtyPolls, flag(p))
		}
		return o
	}
	if err := cacheOpGoTryFlushOutcome(0, observation(cachePoolChanged, false, true, false)); err != nil {
		t.Fatal("clean written-back try-flush refused", err)
	}
	for _, code := range []int32{-16} {
		for _, base := range [][]byte{cachePoolOriginal, cachePoolChanged} {
			if err := cacheOpGoTryFlushOutcome(code, observation(base, true, true, true)); err != nil {
				t.Fatal("in-progress try-flush outcome refused", code, err)
			}
		}
	}
	unread := observation(cachePoolChanged, false, false)
	unread.Dirty.DirtyResult = new(int32)
	*unread.Dirty.DirtyResult = -5
	badRead := observation(cachePoolChanged, false, false)
	badRead.Snapshot.Base.ReadResult = -5
	noPolls := observation(cachePoolChanged, false)
	tierChanged := observation(cachePoolOriginal, true, true)
	tierChanged.Snapshot.Tier = state(cachePoolOriginal)
	for name, c := range map[string]struct {
		code int32
		o    cacheOpGoObservation
	}{
		"internal EAGAIN is not a terminal reply": {code: -11, o: observation(cachePoolChanged, false, false)},
		"success with the base still A and clean": {code: 0, o: observation(cachePoolOriginal, false, false)},
		"success with every poll dirty":           {code: 0, o: observation(cachePoolChanged, true, true, true)},
		"success with a dirty final read":         {code: 0, o: observation(cachePoolChanged, true, false)},
		"success with a failed is_dirty read":     {code: 0, o: unread},
		"success with a failed base read":         {code: 0, o: badRead},
		"success without a poll":                  {code: 0, o: noPolls},
		"EBUSY with changed tier bytes":           {code: -16, o: tierChanged},
		"unclassified result":                     {code: -5, o: observation(cachePoolChanged, false, false)},
	} {
		if cacheOpGoTryFlushOutcome(c.code, c.o) == nil {
			t.Error("contradictory try-flush observation accepted:", name)
		}
	}
}

// TestCacheOpGoLostFlushClaims keeps the application and accounting claims of
// the lost-reply flush cell independent: each rejects evidence that would
// satisfy the other.
func TestCacheOpGoLostFlushClaims(t *testing.T) {
	flag := func(v bool) *bool { return &v }
	zero := int32(0)
	state := func(data []byte) tierOpsState {
		return tierOpsState{Data: data, Size: uint64(len(data)), Version: 4}
	}
	applied := func(polls ...cacheOpGoLostPoll) cacheOpGoObservation {
		var o cacheOpGoObservation
		o.Snapshot.Base, o.Snapshot.Tier = state(cachePoolChanged), state(cachePoolChanged)
		o.Dirty = &tierOpsState{Dirty: flag(false), DirtyResult: &zero}
		o.LostPolls, o.PollBudget, o.Applied = polls, []float64{cacheOpGoLostPolls, 0.5}, flag(true)
		return o
	}
	done := cacheOpGoLostPoll{BaseB: true, TierB: true, Dirty: flag(false)}
	pending := cacheOpGoLostPoll{TierB: true, Dirty: flag(true)}
	if err := cacheOpGoLostFlushApplied(applied(pending, done)); err != nil {
		t.Fatal("applied lost flush refused", err)
	}
	over := make([]cacheOpGoLostPoll, cacheOpGoLostPolls+1)
	over[len(over)-1] = done
	notApplied := applied(done)
	notApplied.Applied = flag(false)
	baseA := applied(done)
	baseA.Snapshot.Base = state(cachePoolOriginal)
	stillDirty := applied(done)
	stillDirty.Dirty.Dirty = flag(true)
	unread := applied(done)
	unread.Dirty.DirtyResult = new(int32)
	*unread.Dirty.DirtyResult = -5
	foreignBudget := applied(done)
	foreignBudget.PollBudget = []float64{100, 0.5}
	for name, o := range map[string]cacheOpGoObservation{
		"no poll":                applied(),
		"over budget":            applied(over...),
		"observer verdict false": notApplied,
		"last poll pending":      applied(done, pending),
		"base still A":           baseA,
		"dirty final read":       stillDirty,
		"failed is_dirty read":   unread,
		"foreign polling budget": foreignBudget,
	} {
		if cacheOpGoLostFlushApplied(o) == nil {
			t.Error("unapplied lost flush accepted:", name)
		}
	}

	one := cacheOpGoLostFlushAccount{CallerInvocations: 1, DialsWhileBlocked: 1, DialsAfterClose: 1, FlushTID: 7, ProbeTID: 8}
	if err := cacheOpGoCallerAccounting(one); err != nil {
		t.Fatal("single caller invocation refused", err)
	}
	for name, mutate := range map[string]func(*cacheOpGoLostFlushAccount){
		"second caller invocation":        func(a *cacheOpGoLostFlushAccount) { a.CallerInvocations = 2 },
		"redial while blocked":            func(a *cacheOpGoLostFlushAccount) { a.DialsWhileBlocked = 2 },
		"extra dial after close":          func(a *cacheOpGoLostFlushAccount) { a.DialsAfterClose = 2 },
		"dial to another OSD":             func(a *cacheOpGoLostFlushAccount) { a.OtherOSDDials = 1 },
		"transaction between flush/probe": func(a *cacheOpGoLostFlushAccount) { a.ProbeTID = 9 },
		"missing flush transaction":       func(a *cacheOpGoLostFlushAccount) { a.FlushTID, a.ProbeTID = 0, 1 },
	} {
		a := one
		mutate(&a)
		// Stable applied post-state holds in every case and must not
		// substitute for the accounting.
		if cacheOpGoLostFlushApplied(applied(done)) != nil || cacheOpGoCallerAccounting(a) == nil {
			t.Error("contradictory accounting accepted:", name)
		}
	}

	identity := osd.Reply{Submission: osd.Submission{Transaction: 7, GlobalID: 42, MapEpoch: 28}}
	canceled := &messenger.OutcomeUnknownError{Cause: context.Canceled}
	if err := cacheOpGoLostFlushUnknown(identity, canceled, 42, 28); err != nil {
		t.Fatal("withheld flush outcome refused", err)
	}
	fabricated := identity
	fabricated.Transaction, fabricated.Flags = 7, cephosd.FlagOnDisk
	lostTID := identity
	lostTID.Submission.Transaction = 0
	for name, c := range map[string]struct {
		reply osd.Reply
		err   error
	}{
		"plain cancellation":        {reply: identity, err: context.Canceled},
		"keepalive cause":           {reply: identity, err: &messenger.OutcomeUnknownError{Cause: messenger.ErrKeepaliveTimeout}},
		"nil error":                 {reply: identity, err: nil},
		"fabricated terminal reply": {reply: fabricated, err: canceled},
		"lost transaction":          {reply: lostTID, err: canceled},
	} {
		if cacheOpGoLostFlushUnknown(c.reply, c.err, 42, 28) == nil {
			t.Error("invalid withheld outcome accepted:", name)
		}
	}
	if cacheOpGoLostFlushUnknown(identity, canceled, 43, 28) == nil || cacheOpGoLostFlushUnknown(identity, canceled, 42, 27) == nil {
		t.Error("foreign identity or epoch accepted")
	}
}
