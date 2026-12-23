package integration_test

import (
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"
)

// rbdJournalHeldPendingClaims checks a pending-append record up to one
// stage. It keeps apart what the primary listed for each append while every
// caller was pending (held), what each caller was told about its one
// invocation (outcome), what the PG's interval history says around the
// fault and the restart (interval), and what native clients found in each
// append's journal object afterwards, up to native librbd's replay
// (journal). In the fenced pending modes it also keeps apart what the fence
// put into the OSDMap and what the primary then refused or still held
// (fence).
func rbdJournalHeldPendingClaims(r *rbdJournalLostAppendRecord, stage string) []string {
	var problems []string
	fail := func(format string, args ...any) { problems = append(problems, fmt.Sprintf(format, args...)) }
	text := rbdJournalHeldText
	h, e := r.Held, r.Entry
	stages, order := rbdJournalHeldPlan(h.Mode)
	reached := slices.Index(stages, stage)
	if reached < 0 {
		return []string{"unknown stage " + stage}
	}
	if r.PrimaryChange != nil || r.OwnerLoss != nil || r.Trim != nil || r.Inflight != nil || r.ForcedPending != nil || r.Consumer != nil {
		return []string{"record: a held-request record carries another variant's part"}
	}
	mode := rbdJournalHeldMode(h.Mode)
	rollback := mode == rbdJournalVariantRollback
	beforeDown := mode == rbdJournalVariantPrimaryRestartBeforeDown || rollback
	restart := mode == rbdJournalVariantPrimaryRestart || beforeDown
	between := mode == rbdJournalVariantFencedBetween
	spread := mode == rbdJournalVariantFencedSpread
	multi, multiFenced := rbdJournalMultiPGMode(mode), rbdJournalMultiPGFencedMode(mode)
	three := rbdJournalMultiPGThreeMode(mode)
	// lockPaused pauses PG A's primary, which reads nothing while held.
	lockPaused := mode == rbdJournalVariantMultiPGLockPaused
	fenced := mode == rbdJournalVariantFencedPendingHold || between || spread || multiFenced
	erasure := rbdJournalErasure(h.Mode)
	f := h.Fenced
	if multi != (h.Multi != nil) {
		return []string{"record: the multi-PG part does not match the mode"}
	}
	if fenced != (f != nil) || fenced && f.LockerAddress == "" {
		return []string{"record: the fenced part or the lock record's address does not match the mode"}
	}
	followed, journalIndex := []string{"rbd_header." + r.ImageID, e.ObjectName, r.JournalHeader}, 1
	pool, poolID := r.Pool, r.PoolID
	if erasure || multi {
		followed, journalIndex = []string{e.ObjectName}, 0
		pool, poolID = h.JournalPool, h.JournalPoolID
		if pool == "" || pool == r.Pool || poolID <= 0 || poolID == r.PoolID {
			return []string{"record: the separate journal pool is missing or aliases the image pool"}
		}
	}
	p := h.Pending
	holds := rbdJournalHeldPendingHolds[mode]
	if p == nil || len(p.Calls) != len(holds) {
		return []string{fmt.Sprintf("record: the pending appends are missing or not %d", len(holds))}
	}
	if !beforeDown && (p.KeepUp != nil || p.Dead != nil || p.AddressDead != "") || beforeDown && h.Lost != nil {
		return []string{"record: the pre-down restart's part does not match the mode"}
	}
	if rollback != (p.ShardKill != nil) || !rollback && p.ShardStartedUTC != "" || rollback && (h.Lease != nil || !erasure) {
		return []string{"record: the killed shard's part does not match the mode"}
	}
	// inventory is the setup observation's journal object count: every
	// later observation must list exactly as many objects, each with its
	// size, digest and existence, before any two of them are compared.
	inventory := -1
	view := func(name string, at int) *rbdJournalLostAppendView {
		if reached < at {
			return nil
		}
		v := r.Views[name]
		if v == nil || v.Action != name {
			fail("%s: native observation missing", name)
			return nil
		}
		if len(v.ObjectSizes) <= int(e.Object)+len(holds) || len(v.ObjectSHA256) != len(v.ObjectSizes) ||
			len(v.ObjectExists) != len(v.ObjectSizes) || inventory >= 0 && len(v.ObjectSizes) != inventory {
			fail("%s: native observation incomplete (%d journal objects, the setup listed %d)", name, len(v.ObjectSizes), inventory)
			return nil
		}
		if inventory < 0 {
			inventory = len(v.ObjectSizes)
		}
		return v
	}
	setup, locked := view("setup", 0), view("observe-locked", 0)
	var answered, recorded, restarted, replay *rbdJournalLostAppendView
	switch {
	case fenced:
		answered, replay = view("observe-fenced", 2), view("replay", 3)
	case beforeDown:
		restarted, replay = view("observe-restarted", 2), view("replay", 3)
	case restart:
		recorded, restarted, replay = view("observe-recorded", 1), view("observe-restarted", 2), view("replay", 3)
	default:
		answered, replay = view("observe-answered", 1), view("replay", 2)
	}
	if len(problems) != 0 {
		return problems
	}
	if want := order[:slices.Index(order, stage)+1]; !reflect.DeepEqual(r.Order, want) {
		fail("order: steps completed as %v, want %v", r.Order, want)
	}
	if e.Length <= 0 || len(e.SHA256) != 64 || e.Tag == 0 || r.SubjectGlobalID == 0 || r.SubjectGlobalID == r.ObserverGlobalID || r.WatchCookie == 0 {
		fail("identity: entry or client identity incomplete")
	}
	client := fmt.Sprintf("client.%d", r.SubjectGlobalID)
	// The entries: entry 0 is the record's, entry i is tag t entry i in
	// journal object i of the object set, at that object's size before the
	// appends, with an image extent of its own.
	prefix := strings.TrimSuffix(e.ObjectName, strconv.FormatUint(e.Object, 10))
	for i, c := range p.Calls {
		x := c.Entry
		if i == 0 && !reflect.DeepEqual(x, e) {
			fail("entries: entry 0 is not the record's entry")
		}
		o := e.Object + uint64(i)
		if x.Tag != e.Tag || x.EntryTID != uint64(i) || x.Object != o || x.ObjectName != prefix+strconv.FormatUint(o, 10) || x.Length <= 0 || len(x.SHA256) != 64 ||
			c.Hold != holds[i] || c.Label != fmt.Sprintf("journal_append_%d", i) || len(c.BeforeSHA256) != 64 || len(c.AppliedSHA256) != 64 || c.BeforeSHA256 == c.AppliedSHA256 {
			fail("entries: entry %d is not tag %d entry %d in journal object %d held as %s: %s", i, e.Tag, i, o, holds[i], text(c))
		}
		if c.BeforeSize != locked.ObjectSizes[o] || c.BeforeSHA256 != locked.ObjectSHA256[o] || uint64(x.Offset) != c.BeforeSize {
			fail("entries: entry %d's journal object before it differs from the native observation of the locked image", i)
		}
		for _, other := range p.Calls[:i] {
			if y := other.Entry; x.ImageOffset < y.ImageOffset+y.ImageLength && y.ImageOffset < x.ImageOffset+x.ImageLength {
				fail("entries: the image extents of entries %d and %d overlap", y.EntryTID, i)
			}
		}
		wantNamed := h.SentAtEpoch
		if c.Hold == rbdJournalHoldMap {
			wantNamed += rbdJournalForcedPendingEpochs
		}
		if c.NamedEpoch != wantNamed {
			fail("entries: entry %d names epoch %d, want %d", i, c.NamedEpoch, wantNamed)
		}
	}
	lockRecord := func(name string, v *rbdJournalLostAppendView, watch bool) {
		if v.LockFree || v.LockOwner != client || v.LockCookie != r.LockCookie || watch && !v.SubjectWatcher {
			fail("%s: the subject does not hold the lock (free=%v owner=%q cookie=%q watcher=%v)", name, v.LockFree, v.LockOwner, v.LockCookie, v.SubjectWatcher)
		}
	}
	unmoved := func(name string, v *rbdJournalLostAppendView) {
		if v.ImageHeadSHA256 != r.ExpectedHeadBefore || !reflect.DeepEqual(v.ImageCommit, setup.ImageCommit) || v.NextTag != e.Tag+1 || v.LastTag.TID != e.Tag {
			fail("%s: image, image client commit position or tags moved (head=%s commit=%v next tag=%d)", name, v.ImageHeadSHA256, v.ImageCommit, v.NextTag)
		}
	}
	// journal checks every journal object of one native observation: the
	// object of each applied entry is its earlier bytes followed by exactly
	// that entry, every other object is as the locked image left it.
	journal := func(name string, v *rbdJournalLostAppendView, applied []bool) {
		if len(v.ObjectSizes) != len(locked.ObjectSizes) {
			fail("%s: %d journal objects listed, the locked image had %d", name, len(v.ObjectSizes), len(locked.ObjectSizes))
			return
		}
		for i := range v.ObjectSizes {
			size, sum := locked.ObjectSizes[i], locked.ObjectSHA256[i]
			if k := i - int(e.Object); k >= 0 && k < len(p.Calls) && applied[k] {
				size, sum = p.Calls[k].BeforeSize+uint64(p.Calls[k].Entry.Length), p.Calls[k].AppliedSHA256
			}
			if v.ObjectSizes[i] != size || v.ObjectSHA256[i] != sum {
				what := "unchanged"
				if k := i - int(e.Object); k >= 0 && k < len(applied) && applied[k] {
					what = fmt.Sprintf("its earlier bytes followed by exactly entry %d", k)
				}
				fail("%s: journal object %d is not %s (size %d, want %d)", name, i, what, v.ObjectSizes[i], size)
			}
		}
	}
	every := func(applied bool) []bool {
		a := make([]bool, len(p.Calls))
		for i := range a {
			// An append sent after the fence is refused before it executes;
			// so is the three-PG fenced cell's entry 2 when C's PG had the
			// fenced map by the time it read it.
			o := p.Calls[i].Outcome
			a[i] = applied && holds[i] != rbdJournalHoldFenced && holds[i] != rbdJournalHoldRefused && (o == nil || o.Class != "refused")
		}
		return a
	}
	// held is the number of appends sent before the fence: every one but a
	// fenced-between cell's probe.
	held := len(p.Calls)
	if between || spread {
		held--
	}
	members := func(osds []int32) []int32 { sorted := slices.Clone(osds); slices.Sort(sorted); return sorted }
	placedOn := func(name string, read *nativeRBDJournalHeldRead, acting []int32, primary int32) {
		if len(read.Objects) != len(followed) || read.PGID == "" {
			fail("%s: the placements of the followed objects are missing: %s", name, text(read.Objects))
			return
		}
		for i, o := range read.Objects {
			if want := followed[i]; o.Object != want || o.Pool != pool || o.PoolID != poolID || o.PGID != read.PGID ||
				!slices.Equal(o.Acting, acting) || o.ActingPrimary != primary || o.Epoch == 0 || o.Epoch > read.Epoch {
				fail("%s: %s is not in the PG on acting set %v led by osd.%d: %s", name, want, acting, primary, text(o))
			}
		}
	}
	// readingA says whether PG A's primary holds entry 0 for its read of the
	// paused shard (the erasure-coded multi-PG pool only): PrimaryLogPG's
	// issue_repop projects the op's version onto the peers' infos
	// (PeeringState::pre_submit_op) before the RMW read, and the primary's
	// own info reaches it only when its log is appended after the read.
	readingA := multi && erasure && h.Held != nil && rbdJournalHeldReading(h.Held.Ops, fmt.Sprintf("client.%d", r.SubjectGlobalID), e.ObjectName)
	queried := func(name string, read *nativeRBDJournalHeldRead, state string, acting []int32) *nativeRBDJournalPGQuery {
		q := read.Query
		if q == nil {
			fail("%s: the PG query is missing", name)
			return nil
		}
		if problem := rbdJournalHeldQueryProblem(q, state, acting); problem != "" {
			fail("%s: the PG query %s: %s", name, problem, text(q))
			return nil
		}
		atIndex := func(shard *int32, osd int32) bool {
			index := slices.Index(acting, osd)
			return index >= 0 && shard != nil && *shard == int32(index)
		}
		if erasure && !atIndex(q.Shard, h.Primary) || !erasure && q.Shard != nil {
			fail("%s: query primary shard differs from placement: %s", name, text(q))
		}
		peers := []int32{}
		for _, peer := range q.Peers {
			if erasure && !atIndex(peer.Shard, peer.Peer) || !erasure && peer.Shard != nil {
				fail("%s: peer shard differs from placement: %s", name, text(peer))
			}
			peers = append(peers, peer.Peer)
			if (name != "observe-held" || !readingA) && state == "active+clean" && peer.LastUpdate != q.LastUpdate {
				fail("%s: peer osd.%d is at %s, the primary at %s", name, peer.Peer, peer.LastUpdate, q.LastUpdate)
			}
		}
		if want := slices.DeleteFunc(members(acting), func(o int32) bool { return o == h.Primary }); !slices.Equal(members(peers), want) {
			fail("%s: the PG query lists peers %v, want %v", name, peers, want)
		}
		if name == "observe-held" && readingA {
			// Every peer at the version projected for entry 0.
			if problem := rbdJournalProjectedProblem(q, p.Calls[0].NamedEpoch); problem != "" {
				fail("%s: the primary reads for entry 0, but %s: %s", name, problem, text(q))
			}
		}
		return q
	}
	g := r.Gate
	if g == nil {
		fail("transmission: gate state missing")
		return problems
	}

	// Held: before the appends, the PG on three members led by P, clean; P
	// leads from the first slot except under the fenced erasure cell's
	// primary override, which makes it the header's primary.
	pl := h.Placed
	if pl == nil || len(pl.Objects) != len(followed) {
		fail("observe-placed: the fixture's placement is missing: %s", text(pl))
		return problems
	}
	acting := pl.Objects[0].Acting
	if len(acting) != 3 || len(slices.Compact(members(acting))) != 3 || h.Primary < 0 || !slices.Contains(acting, h.Primary) || (!fenced || !erasure) && !multi && h.Primary != acting[0] ||
		!slices.Equal(h.GoActing, acting) {
		fail("observe-placed: the PG is not on three distinct members led by osd.%d as the subject placed it (%v): %v", h.Primary, h.GoActing, acting)
		return problems
	}
	if fenced && erasure && !multi {
		rbdJournalFencedAlignClaims(r, pl, acting, fail)
	} else if f != nil && f.Align != nil {
		fail("align-primary: the replicated cell aligned a primary: %s", text(f.Align))
	}
	placedOn("observe-placed", pl, acting, h.Primary)
	placedQuery := queried("observe-placed", pl, "active+clean", acting)
	if len(pl.Down) != 0 || !pl.Settled || pl.OSD != -1 || len(pl.Ops) != 0 {
		fail("observe-placed: an OSD is down or operations were read: %s", text(pl))
	}
	lockRecord("observe-locked", locked, true)
	unmoved("observe-locked", locked)
	if !reflect.DeepEqual(locked.ObjectSHA256, setup.ObjectSHA256) || !slices.Equal(locked.ObjectSizes, setup.ObjectSizes) {
		fail("observe-locked: journal objects changed before the appends")
	}
	if ping := h.PingBefore; ping == nil || ping.Class != "applied" || ping.Code != 0 || ping.Invocations != 1 {
		fail("ping: the subject's watch was not renewed before the fault: %s", text(ping))
	}
	hd := h.Held
	if hd == nil || len(hd.Objects) != len(followed) {
		fail("observe-held: the fixture's read is missing: %s", text(hd))
		return problems
	}
	if h.SentAtEpoch == 0 || h.SentAtEpoch < pl.Objects[journalIndex].Epoch || h.SentAtEpoch > hd.Objects[journalIndex].Epoch || h.NamedEpoch != h.SentAtEpoch {
		fail("append: the subject placed the appends at epoch %d, outside the fixture's reads around it", h.SentAtEpoch)
	}
	paused := acting[2]
	if paused == h.Primary {
		paused = acting[1]
	}
	if multi {
		// Neither PG's primary, or in the lock-paused cell PG A's.
		for _, member := range acting {
			if member != h.Primary && member != h.Multi.SecondPrimary {
				paused = member
			}
		}
		if lockPaused {
			paused = h.Primary
		}
	}
	if spread {
		// Neither P nor the header's primary.
		for _, member := range acting {
			if member != h.Primary && member != h.HeaderPrimary {
				paused = member
			}
		}
	}
	if rollback {
		// Killed instead of paused, before the appends were sent.
		k := p.ShardKill
		killed, killErr := time.Parse(time.RFC3339Nano, k.RequestedUTC)
		submitted, submitErr := time.Parse(time.RFC3339Nano, h.SubmittedUTC)
		if h.Replica != paused || k.Daemon != fmt.Sprintf("osd.%d", h.Replica) || k.ExitCode != rbdJournalHeldKilledExit || k.OOMKilled || killErr != nil || submitErr != nil ||
			!killed.Before(submitted) {
			fail("shard: the last acting member other than the primary, osd.%d, was not killed with SIGKILL before the appends: replica osd.%d, kill %s", paused, h.Replica, text(k))
		}
	} else if h.Replica != paused || h.Lease == nil || h.Lease.Daemon != fmt.Sprintf("osd.%d", h.Replica) || h.Lease.Deadline == 0 {
		fail("pause: the last acting member other than the primary, osd.%d, was not the one paused under a lease: replica osd.%d, lease %s", paused, h.Replica, text(h.Lease))
	}
	placedOn("observe-held", hd, acting, h.Primary)
	if lockPaused {
		// A's primary is paused: read for its placement only, still up in
		// the OSDMap at the epoch of the appends.
		if hd.Query != nil || hd.OSD != -1 || len(hd.Ops) != 0 || !hd.Settled || hd.Epoch < h.SentAtEpoch {
			fail("observe-held: PG A's paused primary was queried or its operations read, or the OSDMap is before the appends' epoch %d: %s", h.SentAtEpoch, text(hd))
		}
	} else if q := queried("observe-held", hd, "active+clean", acting); q != nil && placedQuery != nil && q.SameIntervalSince != placedQuery.SameIntervalSince {
		fail("observe-held: the PG's interval changed while the appends were held (%d, before %d)", q.SameIntervalSince, placedQuery.SameIntervalSince)
	}
	if len(hd.Down) != 0 {
		fail("observe-held: OSDs %v are down", hd.Down)
	}
	var mine []nativeRBDJournalHeldOp
	for _, o := range hd.Ops {
		if o.Client == client {
			mine = append(mine, o)
		}
	}
	// heldHere is the appends PG A's primary holds: on the multi-PG pool
	// entry 1 is PG B's, which its own primary lists.
	heldHere := held
	var secondMine []nativeRBDJournalHeldOp
	if multi {
		heldHere = 1
		if lockPaused {
			heldHere = 0
		}
		if hd.Second == nil {
			fail("observe-held: PG B's read is missing")
			return problems
		}
		for _, o := range hd.Second.Ops {
			if o.Client == client {
				secondMine = append(secondMine, o)
			}
		}
		if hd.Second.OSD != h.Multi.SecondPrimary || !hd.Second.Settled || len(secondMine) != 1 {
			fail("observe-held: PG B's primary osd.%d does not list exactly 1 operation of the subject: %s", h.Multi.SecondPrimary, text(hd.Second))
			return problems
		}
	}
	if !lockPaused && hd.OSD != h.Primary || !hd.Settled || len(mine) != heldHere {
		fail("observe-held: the primary osd.%d does not list exactly %d operations of the subject: %s", h.Primary, heldHere, text(hd))
		return problems
	}
	replicas := slices.DeleteFunc(members(acting), func(o int32) bool { return o == h.Primary })
	waiting := fmt.Sprintf("waiting for subops from %d,%d", replicas[0], replicas[1])
	// listed is the transaction the primary listed for each entry.
	listed := make([]uint64, len(p.Calls))
	for i, c := range p.Calls {
		if c.Hold == rbdJournalHoldFenced || c.Hold == rbdJournalHoldRefused || c.Hold == rbdJournalHoldUnread {
			// Not yet sent, the fence coming first, or sent to the paused
			// member, which reads it only once resumed: PG A's primary lists
			// nothing of it either.
			if slices.ContainsFunc(append(slices.Clone(mine), secondMine...), func(o nativeRBDJournalHeldOp) bool {
				return strings.Contains(o.Description, ":::"+c.Entry.ObjectName+":head ")
			}) {
				fail("observe-held: a primary lists an operation on %s, which is %s", c.Entry.ObjectName, c.Hold)
			}
			continue
		}
		ops, waiting := mine, waiting
		if multi && i == 1 {
			// PG B's primary, waiting for its own replicas.
			ops = secondMine
			others := slices.DeleteFunc(members(acting), func(o int32) bool { return o == h.Multi.SecondPrimary })
			waiting = fmt.Sprintf("waiting for subops from %d,%d", others[0], others[1])
		}
		at := slices.IndexFunc(ops, func(o nativeRBDJournalHeldOp) bool {
			return strings.Contains(o.Description, ":::"+c.Entry.ObjectName+":head [call journal.append")
		})
		if at < 0 {
			fail("observe-held: the primary lists no append of the subject to %s", c.Entry.ObjectName)
			continue
		}
		op := ops[at]
		if !strings.HasSuffix(op.Description, " e"+strconv.FormatUint(uint64(c.NamedEpoch), 10)+")") || op.Transaction == 0 || slices.Contains(listed, op.Transaction) {
			fail("observe-held: the subject's operation on %s is not one append at epoch %d: %s", c.Entry.ObjectName, c.NamedEpoch, text(op))
		}
		listed[i] = op.Transaction
		switch c.Hold {
		case rbdJournalHoldSubOps:
			if erasure {
				// On the multi-PG pool the PG's new primary may first read
				// the partial stripe from the paused shard: started, no
				// sub-write yet (osd/ECCommonL.cc RMWPipeline::try_state_to_reads).
				committed := op.FlagPoint == "started" && rbdJournalHeldEvents(op.Events, append(slices.Clone(rbdJournalHeldInPG), "sub_op_started"), "sub_op_committed")
				reading := multi && op.FlagPoint == "started" && rbdJournalHeldEvents(op.Events, rbdJournalHeldInPG)
				if !committed && !reading {
					fail("observe-held: entry %d does not show its primary shard commit, nor a read for the paused shard: %s", i, text(op))
				}
			} else if op.FlagPoint != rbdJournalHeldSubOpsFlag || !rbdJournalHeldEvents(op.Events, append(slices.Clone(rbdJournalHeldInPG), waiting), "op_commit", "sub_op_commit_rec") {
				fail("observe-held: entry %d is not waiting for one of its two replica commits on the primary: %s", i, text(op))
			}
		case rbdJournalHoldMap:
			if op.FlagPoint != rbdJournalHeldNoFlag || !rbdJournalHeldEvents(op.Events, nil) {
				fail("observe-held: entry %d, held for its map, has progressed into its PG: %s", i, text(op))
			}
		}
	}
	if multi {
		rbdJournalMultiPGClaims(r, reached, acting, pl, listed, fail)
	}
	if !h.PendingAfterHeld {
		fail("observe-held: a caller was not pending after the held observation")
	}
	// A fenced-between cell's probe is sent after the fence: judged at
	// observe-held, its write may not be counted yet; a fenced spread cell's
	// second append follows the probe, so not at refusal_recorded either.
	counted := 1
	if spread {
		counted = 2
	}
	if g.Bound || g.LargeWrites != len(p.Calls) && (reached >= counted || g.LargeWrites != held) || g.Error != "" {
		fail("transmission: not one write of the append size per entry sent, or the gate withheld a reply: %s", text(g))
	}
	if reached < 1 {
		return problems
	}
	if fenced {
		// Fence: the lock record's address goes into the MON's blocklist, P's
		// PG reaches a map with it, P still holds every append unchanged, and
		// P refuses the subject's next request on the same connection.
		mine := []nativeRBDJournalHeldOp{}
		for _, o := range hd.Ops {
			if o.Client == client {
				mine = append(mine, o)
			}
		}
		probe := "stat_fenced"
		if between {
			probe = p.Calls[rbdJournalFencedBetweenEntry].Label
		}
		rbdJournalFencedFenceClaims(r, pl.PGID, hd.Epoch, mine, probe, fail)
		if fc := f.Fence; spread && fc != nil {
			// The probe's PG, the image header's on another OSD, had the
			// fenced map too.
			if len(fc.Also) != 1 || fc.Also[0].PGID == "" || fc.Also[0].PGID == pl.PGID || fc.Also[0].Epoch < fc.Epoch || fc.Also[0].State != "active+clean" {
				fail("fence: the image header's PG did not reach the fenced epoch %d: %s", fc.Epoch, text(fc.Also))
			}
		} else if fc != nil && len(fc.Also) != 0 && !multiFenced {
			fail("fence: another PG was waited for outside the fenced spread cell: %s", text(fc.Also))
		}
		if reached < 2 {
			return problems
		}
		switch {
		case spread:
			// A new client's stats of the image header at H and of entry
			// 1's journal object at P, the two OSDs that refused the
			// subject.
			want := int32(-2)
			if o := e.Object + rbdJournalFencedSpreadEntry; int(o) < len(locked.ObjectExists) && locked.ObjectExists[o] {
				want = 0
			}
			routes := []rbdRoute{rbdJournalRequestRoute(r, probe), rbdJournalRequestRoute(r, p.Calls[rbdJournalFencedSpreadEntry].Label)}
			if routes[0].Primary != h.HeaderPrimary || routes[1].Primary != h.Primary || routes[1].Object != p.Calls[rbdJournalFencedSpreadEntry].Entry.ObjectName {
				fail("fence: the subject's refused requests are not one to the header's primary osd.%d and entry 1 to P osd.%d: %s", h.HeaderPrimary, h.Primary, text(routes))
			}
			rbdJournalFenceControlClaims(r, routes, []int32{0, want}, fail)
		case multiFenced:
			// The multi-PG claims judge it.
		case f.Control != nil:
			fail("control: a fence control outside the spread and multi-PG fenced cells: %s", text(f.Control))
		}
	}

	// Outcome: one invocation per entry, submitted as the transaction the
	// primary listed for it, at the epoch it names.
	for i, c := range p.Calls {
		o := c.Outcome
		if o == nil {
			fail("outcome: entry %d has no outcome", i)
			continue
		}
		if c.Hold == rbdJournalHoldRefused {
			// Sent once after the fence, a transaction after every one the
			// primary listed and after the probe's.
			if o.Label != c.Label || o.CallerInvocations != 1 || o.Submission.Transaction == 0 || o.Submission.GlobalID != r.SubjectGlobalID ||
				o.Submission.Transaction <= slices.Max(listed) || o.Submission.MapEpoch != c.NamedEpoch || o.RecordedUTC == "" || f == nil || f.Refusal == nil ||
				o.Submission.Transaction <= f.Refusal.Submission.Transaction {
				fail("outcome: entry %d is not one invocation sent after the fence's probe: %s", i, text(o))
			}
			continue
		}
		if c.Hold == rbdJournalHoldFenced {
			// The probe: one invocation, a transaction after every one the
			// primary listed, the fence's refusal.
			if o.Label != c.Label || o.CallerInvocations != 1 || o.Submission.Transaction == 0 || o.Submission.GlobalID != r.SubjectGlobalID ||
				o.Submission.Transaction <= slices.Max(listed) || o.Submission.MapEpoch != c.NamedEpoch || o.RecordedUTC == "" || f == nil || f.Refusal == nil ||
				f.Refusal.Submission != o.Submission {
				fail("outcome: entry %d is not the one probe of the fence, a transaction the primary did not list: %s", i, text(o))
			}
			continue
		}
		if c.Hold == rbdJournalHoldUnread {
			// Held unread by its paused primary: one invocation, a
			// transaction no primary listed, at the epoch it names.
			if o.Label != c.Label || o.CallerInvocations != 1 || o.Submission.Transaction == 0 || o.Submission.GlobalID != r.SubjectGlobalID ||
				slices.Contains(listed, o.Submission.Transaction) || o.Submission.MapEpoch != c.NamedEpoch || o.RecordedUTC == "" {
				fail("outcome: entry %d is not one invocation of a transaction no primary listed: %s", i, text(o))
			}
			// A PG executes an op only with a map at least as new as the one
			// it names (PrimaryLogPG::do_request queues it on
			// waiting_for_map until then; an MOSDOp's min epoch is its map
			// epoch, messages/MOSDFastDispatchOp.h), and answers with its own.
			if o.ReplyTransaction != 0 && o.ReplyMapEpoch < c.NamedEpoch {
				fail("outcome: entry %d was answered at map epoch %d, before the epoch %d it names", i, o.ReplyMapEpoch, c.NamedEpoch)
			}
			continue
		}
		if o.Label != c.Label || o.CallerInvocations != 1 || o.Submission.Transaction == 0 || o.Submission.GlobalID != r.SubjectGlobalID || o.Submission.Transaction != listed[i] ||
			o.Submission.MapEpoch != c.NamedEpoch || o.RecordedUTC == "" {
			fail("outcome: entry %d is not one invocation submitted as the transaction %d the primary listed: %s", i, listed[i], text(o))
		}
	}
	if r.Outcome == nil || !reflect.DeepEqual(r.Outcome, p.Calls[0].Outcome) {
		fail("outcome: the record's outcome is not entry 0's")
	}
	lease := func() *rbdJournalHeldLease {
		l := h.Lease
		submitted, err := time.Parse(time.RFC3339Nano, h.SubmittedUTC)
		if l == nil || l.Reason != "resumed" || l.LeftMS <= 0 || l.PausedAt == 0 || l.EndedAt <= l.PausedAt || l.EndedAt > l.Deadline || err != nil ||
			l.PausedAt >= submitted.UnixNano() {
			fail("replica_resumed: the replica was not paused before the appends were sent and resumed by the test before its deadline: %s", text(l))
			return nil
		}
		return l
	}
	recordedBefore := func(name, at string, l *rbdJournalHeldLease) {
		if l == nil {
			return
		}
		if t, err := time.Parse(time.RFC3339Nano, at); err != nil || l.EndedAt <= t.UnixNano() {
			fail("replica_resumed: the replica was resumed before %s", name)
		}
	}

	if !restart {
		if multi && !three && !fenced {
			lease()
		}
		for i, c := range p.Calls {
			o := c.Outcome
			if o == nil {
				continue
			}
			if c.Hold == rbdJournalHoldFenced || c.Hold == rbdJournalHoldRefused {
				// Refused at once, with the member still paused, at the
				// fenced epoch or later: the fence names the subject's one
				// address, whichever connection carries the append.
				if o.Class != "refused" || o.UnknownOutcome || o.Canceled || o.ReplyCode != rbdOSDBlocklisted || o.ReplyTransaction != o.Submission.Transaction ||
					f.Fence == nil || o.ReplyMapEpoch < f.Fence.Epoch {
					fail("outcome: entry %d, sent after the fence, is not one known refusal %d at the fenced epoch or later: %s", i, rbdOSDBlocklisted, text(o))
				}
				recordedBefore(fmt.Sprintf("entry %d's refusal was recorded", i), o.RecordedUTC, lease())
				continue
			}
			if c.Hold == rbdJournalHoldUnread && multiFenced {
				// Sent before the fence, read by C's paused primary only
				// after it: PrimaryLogPG::do_op checks the blocklist against
				// the PG's map at that moment. Admitted, it executes before
				// C's PG has the fenced map and is answered at an earlier
				// epoch; refused, the OSD answers with its own map, at the
				// fenced epoch or later (osd/OSD.cc OSDService::reply_op_error).
				// Which one is not chosen here; each is judged as itself.
				if fc := f.Fence; fc != nil && o.Class == "refused" {
					if o.UnknownOutcome || o.Canceled || o.ReplyCode != rbdOSDBlocklisted || o.ReplyTransaction != o.Submission.Transaction || o.ReplyMapEpoch < fc.Epoch {
						fail("outcome: entry %d, refused by C's primary, is not one known refusal %d at the fenced epoch or later: %s", i, rbdOSDBlocklisted, text(o))
					}
					if l := lease(); l != nil {
						if at, err := time.Parse(time.RFC3339Nano, o.RecordedUTC); err != nil || l.EndedAt >= at.UnixNano() {
							fail("replica_resumed: entry %d was answered before the member was resumed", i)
						}
					}
					continue
				} else if fc != nil && o.ReplyTransaction != 0 && o.ReplyMapEpoch >= fc.Epoch {
					fail("outcome: entry %d was executed by C's primary at the fenced epoch %d or later: %s", i, fc.Epoch, text(o))
				}
			}
			// The fenced cells cancel no wait: every append is answered.
			canceled := !fenced && !multi && i == rbdJournalHeldPendingCanceled
			if erasure && (canceled && o.OperationCode != nil || !canceled && (o.OperationCode == nil || *o.OperationCode != 0)) ||
				!canceled && o.OperationCode != nil && *o.OperationCode != 0 {
				fail("outcome: entry %d has the wrong operation result: %s", i, text(o))
			}
			if fenced || c.Hold == rbdJournalHoldUnread {
				// A fenced owner's append, and one its paused primary holds
				// unread, is answered only once the member resumed.
				if l := lease(); l != nil {
					if at, err := time.Parse(time.RFC3339Nano, o.RecordedUTC); err != nil || l.EndedAt >= at.UnixNano() {
						fail("replica_resumed: entry %d was answered before the member was resumed", i)
					}
				}
			}
			if canceled {
				if o.Class != "uncertain" || !o.UnknownOutcome || !o.Canceled || o.ReplyTransaction != 0 || o.ReplyCode != 0 {
					fail("outcome: entry %d is not an unknown outcome of a canceled wait: %s", i, text(o))
				}
				recordedBefore("the canceled wait was recorded", o.RecordedUTC, lease())
				if p.CanceledUTC == "" {
					fail("outcome: the canceled wait has no time")
				}
			} else if o.Class != "applied" || o.UnknownOutcome || o.Canceled || o.ReplyCode != 0 || o.ReplyTransaction != o.Submission.Transaction || o.Error != "" {
				fail("outcome: entry %d is not one known answer 0 to its held transaction: %s", i, text(o))
			}
		}
		// Interval: unchanged across the requests, every peer at the
		// primary's new last update.
		st := h.Settled
		if st == nil || len(st.Objects) != len(followed) {
			fail("observe-settled: the fixture's read is missing")
			return problems
		}
		placedOn("observe-settled", st, acting, h.Primary)
		if q := queried("observe-settled", st, "active+clean", acting); q != nil && placedQuery != nil &&
			(q.SameIntervalSince != placedQuery.SameIntervalSince || q.SameUpSince != placedQuery.SameUpSince || q.SamePrimarySince != placedQuery.SamePrimarySince ||
				q.LastUpdate == placedQuery.LastUpdate) {
			fail("observe-settled: the PG changed interval, or its last update did not move: %s, before %s", text(q), text(placedQuery))
		}
		if len(st.Down) != 0 {
			fail("observe-settled: OSDs %v are down", st.Down)
		}
		// Journal: every entry once, the canceled one included. A fenced
		// owner's lock record is still there, its watch gone and its address
		// blocklisted.
		journal(answered.Action, answered, every(true))
		lockRecord(answered.Action, answered, !fenced)
		unmoved(answered.Action, answered)
		if fenced && (answered.SubjectWatcher || !rbdJournalBlocked(answered.Blocklist, f.LockerAddress)) {
			fail("observe-fenced: the subject's watch is listed or the lock record's address is not blocklisted: watcher %v, blocklist %s", answered.SubjectWatcher,
				text(answered.Blocklist))
		}
	} else {
		if k := h.Kill; k == nil || k.Daemon != fmt.Sprintf("osd.%d", h.Primary) || k.ExitCode != rbdJournalHeldKilledExit || k.OOMKilled {
			fail("kill: the primary osd.%d was not killed with SIGKILL: %s", h.Primary, text(k))
		}
		var l *rbdJournalHeldLease
		if !rollback {
			l = lease()
		}
		for i, c := range p.Calls {
			o := c.Outcome
			if o == nil {
				continue
			}
			if o.Class != "uncertain" || !o.UnknownOutcome || o.Canceled || o.ReplyTransaction != 0 || o.ReplyCode != 0 {
				fail("outcome: entry %d is not an unknown outcome of a call whose connection was lost: %s", i, text(o))
			}
			recordedBefore(fmt.Sprintf("entry %d's outcome was recorded", i), o.RecordedUTC, l)
		}
		applied := []bool{true, false}
		if beforeDown {
			// Interval: the OSDMap kept P up at its old address through the
			// window, then P came back in a newer interval after a down
			// marking of its own boot.
			rbdJournalBeforeDownWindowClaims(r, acting, followed, fail)
			if reached < 2 {
				return problems
			}
			if !rbdJournalBeforeDownBackClaims(r, placedQuery, len(followed), fail) {
				return problems
			}
			placedOn("observe-primary-back", p.Back, acting, h.Primary)
			queried("observe-primary-back", p.Back, "active+clean", acting)
			// Journal: entry 0 survived on the members that committed it;
			// entry 1 never reached the PG. On the erasure-coded pool entry 0
			// may instead have been rolled back on every shard, which the
			// native readback shows and the replay must then agree with.
			applied = rbdJournalBeforeDownApplied(r, restarted, locked)
			if rollback && applied[0] {
				fail("observe-restarted: entry 0 was not rolled back: journal object %d is %d bytes, %d before the appends", e.Object, restarted.ObjectSizes[e.Object],
					locked.ObjectSizes[e.Object])
			}
			journal("observe-restarted", restarted, applied)
			lockRecord("observe-restarted", restarted, false)
			unmoved("observe-restarted", restarted)
			if reached < 3 {
				return problems
			}
			// The header's primary: P itself, or on the erasure-coded pool
			// the replicated header PG's primary, which the restart left in
			// place.
			header := h.Primary
			if erasure {
				header = h.HeaderPrimary
			}
			x := h.Reconnect
			if x == nil || x.Class != "applied" || x.Code != 0 || x.Invocations != 1 || h.HandoffPrimary != header || h.LockerAddress == "" || h.WatcherAddress == "" {
				fail("handoff: the watch was not reattached on the header's primary osd.%d with the lock record read there: %s (primary osd.%d, lock %q, watch %q)", header, text(x),
					h.HandoffPrimary, h.LockerAddress, h.WatcherAddress)
			}
		} else {
			// Interval: P down, the PG active again in a newer interval led by
			// one of the two others, without P.
			lost := h.Lost
			if lost == nil || len(lost.Objects) != 3 || lost.Query == nil {
				fail("observe-primary-lost: the fixture's read is missing: %s", text(lost))
				return problems
			}
			after := lost.Objects[0].Acting
			if !lost.Settled || !slices.Contains(lost.Down, h.Primary) || !slices.Equal(members(after), replicas) {
				fail("observe-primary-lost: osd.%d is not down with the PG on the two others: %s", h.Primary, text(lost))
			} else {
				placedOn("observe-primary-lost", lost, after, after[0])
				q := lost.Query
				if !strings.HasPrefix(q.State, "active") || !slices.Equal(q.Acting, after) || placedQuery != nil && (q.SameIntervalSince <= placedQuery.SameIntervalSince ||
					q.SamePrimarySince <= placedQuery.SamePrimarySince) || q.SameIntervalSince > q.Epoch {
					fail("observe-primary-lost: the PG is not active in a newer interval with a new primary: %s, before %s", text(q), text(placedQuery))
				}
			}
			// Journal: entry 0 survived on the member that committed it; entry
			// 1 never reached the PG.
			journal("observe-recorded", recorded, applied)
			lockRecord("observe-recorded", recorded, false)
			unmoved("observe-recorded", recorded)
			if reached < 2 {
				return problems
			}
			// Interval: P up again and leading the PG on its original members,
			// clean, in an interval newer than the one without P.
			back := p.Back
			if back == nil || len(back.Objects) != 3 || back.Query == nil || p.StartedUTC == "" {
				fail("observe-primary-back: the fixture's read is missing: %s", text(back))
				return problems
			}
			if !back.Settled || slices.Contains(back.Down, h.Primary) || len(back.Down) != 0 || back.OSD != -1 || len(back.Ops) != 0 {
				fail("observe-primary-back: osd.%d is not up again with every OSD up: %s", h.Primary, text(back))
			}
			placedOn("observe-primary-back", back, acting, h.Primary)
			if q := queried("observe-primary-back", back, "active+clean", acting); q != nil && lost.Query != nil &&
				(q.SameIntervalSince <= lost.Query.SameIntervalSince || q.SamePrimarySince <= lost.Query.SamePrimarySince) {
				fail("observe-primary-back: the PG is not in an interval newer than the one without osd.%d: %s, before %s", h.Primary, text(q), text(lost.Query))
			}
			if p.AddressBefore == "" || p.AddressAfter == "" || p.AddressAfter == p.AddressBefore {
				fail("observe-primary-back: the restarted osd.%d kept its address %q (now %q)", h.Primary, p.AddressBefore, p.AddressAfter)
			}
			// Journal: byte-identical to the observation without P.
			journal("observe-restarted", restarted, applied)
			if !slices.Equal(restarted.ObjectSHA256, recorded.ObjectSHA256) || !slices.Equal(restarted.ObjectSizes, recorded.ObjectSizes) {
				fail("observe-restarted: the journal objects differ from the observation without the primary")
			}
			lockRecord("observe-restarted", restarted, false)
			unmoved("observe-restarted", restarted)
			if reached < 3 {
				return problems
			}
			// The handoff on the restarted primary.
			x := h.Reconnect
			if x == nil || x.Class != "applied" || x.Code != 0 || x.Invocations != 1 || h.HandoffPrimary != h.Primary || h.LockerAddress == "" || h.WatcherAddress == "" {
				fail("handoff: the watch was not reattached on the restarted primary with the lock record read there: %s (primary osd.%d, lock %q, watch %q)", text(x), h.HandoffPrimary, h.LockerAddress, h.WatcherAddress)
			}
		}
	}
	if reached < len(stages)-1 {
		return problems
	}
	switch {
	case restart:
		// One connection to P before its death, and one to the header's
		// primary first when that is another OSD; one after the restart.
		before := 1
		if erasure && h.HeaderPrimary != h.Primary {
			before++
		}
		if r.DialsBeforeClose == nil || *r.DialsBeforeClose != before || r.DialsTotal == nil || *r.DialsTotal != before+1 || g.Connections != before+1 || h.AppendConnection != before {
			fail("transmission: not %d subject connections with the appends on the primary's before its death and one after its restart: gate %s, dials before close %s, in total %s",
				before, text(g), text(r.DialsBeforeClose), text(r.DialsTotal))
		}
	case three:
		// One connection to each of the three OSDs: the lock's carried entry
		// 0, the others entries 1 and 2, the one to PG C's primary dialled
		// before its pause. A connection the subject used to read journal
		// object 0 before an override of PG A is one of them.
		c := h.Multi.Connections
		if r.DialsTotal == nil || *r.DialsTotal != 3 || g.Connections != 3 || h.AppendConnection != 1 || len(c) != 3 || c[0] != 1 || c[1] == c[0] || c[2] == c[0] || c[2] == c[1] {
			fail("transmission: not one subject connection per OSD with entry 0 on the lock's: gate %s, dials %s, entries on %v", text(g), text(r.DialsTotal), c)
		}
	case multi:
		// The lock's connection carried entry 0, a second one, to PG B's
		// primary, entry 1; under an override of PG A the subject read
		// journal object 0 before it from A's CRUSH primary, a third
		// connection unless that is B's primary.
		want := 2
		if a := h.Multi.Align; a != nil && len(a.Commands) != 0 && a.Before.ActingPrimary != h.Multi.SecondPrimary {
			want = 3
		}
		if r.DialsTotal == nil || *r.DialsTotal != want || g.Connections != want || h.AppendConnection != 1 || len(h.Multi.Connections) != 2 || h.Multi.Connections[0] != 1 || h.Multi.Connections[1] == 1 {
			fail("transmission: not %d subject connections with entry 0 on the lock's and entry 1 on another: gate %s, dials %s, entries on %v", want, text(g), text(r.DialsTotal),
				h.Multi.Connections)
		}
	case spread:
		// The connection that took the lock carried the stat, the
		// second one, to P, the appends.
		if r.DialsTotal == nil || *r.DialsTotal != 2 || g.Connections != 2 || h.AppendConnection != 2 {
			fail("transmission: not two subject connections with the appends on the second: gate %s, dials %s, appends on %d", text(g), text(r.DialsTotal), h.AppendConnection)
		}
	case fenced:
		// The connection that took the lock carried the appends and the
		// stat. Under an override the subject read journal object 0 before
		// the alignment from its CRUSH primary, on a second connection.
		want := 1
		if erasure && f.Align != nil && len(f.Align.Commands) != 0 {
			want = 2
		}
		if r.DialsTotal == nil || *r.DialsTotal != want || g.Connections != want || h.AppendConnection != 1 {
			fail("transmission: not %d subject connections with the appends on the lock's: gate %s, dials %s, appends on %d", want, text(g), text(r.DialsTotal), h.AppendConnection)
		}
	default:
		want := 1
		if erasure && h.HeaderPrimary != h.Primary {
			want++
		}
		if r.DialsTotal == nil || *r.DialsTotal != want || g.Connections != want || h.AppendConnection != want {
			fail("transmission: not %d subject connections with the append on the data primary's: gate %s, dials %s", want, text(g), text(r.DialsTotal))
		}
	}
	if g.LargeWrites != len(p.Calls) {
		fail("transmission: %d writes of the append size for %d entries; an append may have been sent again", g.LargeWrites, len(p.Calls))
	}

	// Journal: native librbd's replay of the entries that exist.
	applied := every(true)
	switch {
	case beforeDown:
		applied = rbdJournalBeforeDownApplied(r, restarted, locked)
	case restart:
		applied = []bool{true, false}
	}
	journal("replay", replay, applied)
	var owned []rbdJournalLostAppendEvent
	last := uint64(0)
	for i, c := range p.Calls {
		if applied[i] {
			x := c.Entry
			owned = append(owned, rbdJournalLostAppendEvent{Type: "AioWrite", Offset: x.ImageOffset, Length: x.ImageLength,
				Timestamp: time.Unix(int64(x.Timestamp.Seconds), int64(x.Timestamp.Nanoseconds)/1000*1000).UTC().Format(time.RFC3339Nano)})
			last = x.EntryTID
		}
	}
	// The native inspection lists no owned entry as an empty list, which the
	// expectation of a rolled-back entry builds as nil.
	if replay.InspectTotal == nil || replay.InspectErrors == nil || setup.InspectTotal == nil || *replay.InspectTotal != *setup.InspectTotal+len(owned) || *replay.InspectErrors != 0 ||
		len(replay.InspectOwned) != len(owned) || len(owned) != 0 && !reflect.DeepEqual(replay.InspectOwned, owned) || !slices.Equal(replay.InspectOther, setup.InspectOther) {
		fail("replay: rbd journal inspect does not replay the setup entries and the %d existing entries in order (%v)", len(owned), replay.InspectOwned)
	}
	if !replay.LockFree || replay.SubjectWatcher {
		fail("replay: the lock is held or the subject's watch is listed after the replay")
	}
	if len(owned) == 0 {
		// Nothing of the subject's survived: the replay moves neither the
		// image nor the image client's position and allocates its own tag.
		if replay.ImageHeadSHA256 != r.ExpectedHeadBefore || !reflect.DeepEqual(replay.ImageCommit, setup.ImageCommit) || replay.LastTag.TID != e.Tag+1 || replay.NextTag != e.Tag+2 {
			fail("replay: native librbd's replay moved the image or the image client's position, or allocated no tag (head=%s commit=%v tag=%+v)", replay.ImageHeadSHA256,
				replay.ImageCommit, replay.LastTag)
		}
		return problems
	}
	if replay.ImageHeadSHA256 != r.ExpectedHeadAfter || r.ExpectedHeadAfter == r.ExpectedHeadBefore || len(r.ExpectedCommitAfter) == 0 ||
		r.ExpectedCommitAfter[0] != (rbdJournalPosition{e.Object + last, e.Tag, last}) || !reflect.DeepEqual(replay.ImageCommit, r.ExpectedCommitAfter) {
		fail("replay: image or image client commit position differs from one native replay of the existing entries (head=%s commit=%v)", replay.ImageHeadSHA256, replay.ImageCommit)
	}
	if replay.LastTag != (rbdJournalLostAppendTag{e.Tag + 1, true, e.Tag, last}) || replay.NextTag != e.Tag+2 {
		fail("replay: native tag differs (tag=%+v next=%d)", replay.LastTag, replay.NextTag)
	}
	return problems
}

// rbdJournalRequestRoute is the route of the one subject request of a label,
// or the zero route when there is not exactly one.
func rbdJournalRequestRoute(r *rbdJournalLostAppendRecord, label string) rbdRoute {
	var found []rbdRoute
	for _, q := range r.Requests {
		if q.Label == label {
			found = append(found, q.Route)
		}
	}
	if len(found) != 1 {
		return rbdRoute{}
	}
	return found[0]
}
