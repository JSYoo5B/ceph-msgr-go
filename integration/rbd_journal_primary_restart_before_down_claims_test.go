package integration_test

import (
	"fmt"
	"slices"
	"time"
)

// rbdJournalBeforeDownWindowClaims checks the pre-down restart cell from the
// nodown flag to the end of the window after the kill: the fixture flagged
// exactly P nodown before the appends, and for the whole window, which began
// after the kill request and ended rbdJournalBeforeDownWindow or more after
// it, every OSDMap read listed P up, flagged, at the address the subject
// routed to before the kill, with every followed object on the original
// acting set led by P and no OSD down. Every sample is judged, so a change
// that recovers before the window ends is still refused. The subject's own
// reread in the window found that address too. The caller outcomes and the
// kill itself are the restart cell's claims.
func rbdJournalBeforeDownWindowClaims(r *rbdJournalLostAppendRecord, acting []int32, followed []string, fail func(string, ...any)) {
	h, p := r.Held, r.Held.Pending
	text := rbdJournalHeldText
	address := p.AddressBefore
	k := p.KeepUp
	rollback := rbdJournalHeldMode(h.Mode) == rbdJournalVariantRollback
	commands := []string{fmt.Sprintf("osd add-nodown %d", h.Primary)}
	if rollback {
		commands = append(commands, fmt.Sprintf("osd add-nodown %d", h.Replica))
	}
	if k == nil || k.OSD != h.Primary || !slices.Equal(k.Commands, commands) || !k.Before.Up || slices.Contains(k.Before.State, "nodown") ||
		!k.After.Up || !slices.Contains(k.After.State, "nodown") || k.After.Epoch <= k.Before.Epoch || address == "" || k.Before.Address != address || k.After.Address != address ||
		k.Before.OSD != h.Primary || k.After.OSD != h.Primary || len(k.After.Down) != 0 {
		fail("keep-up: osd.%d at %s was not flagged nodown by exactly the commands %v, up before and after: %s", h.Primary, address, commands, text(k))
		return
	}
	if rollback {
		// The killed shard is flagged after the primary, up before and after.
		sb, sa := k.ShardBefore, k.ShardAfter
		if k.Shard == nil || *k.Shard != h.Replica || sb == nil || sa == nil || sb.OSD != h.Replica || sa.OSD != h.Replica || !sb.Up || slices.Contains(sb.State, "nodown") ||
			!sa.Up || !slices.Contains(sa.State, "nodown") || sa.Epoch <= k.After.Epoch || len(sa.Down) != 0 {
			fail("keep-up: the shard osd.%d was not flagged nodown after the primary, up before and after: %s", h.Replica, text(k))
			return
		}
		if h.SentAtEpoch < sa.Epoch {
			fail("keep-up: the appends were placed at epoch %d, before the shard's flag at epoch %d", h.SentAtEpoch, sa.Epoch)
		}
	} else if k.Shard != nil || k.ShardBefore != nil || k.ShardAfter != nil {
		fail("keep-up: a shard was flagged outside the rollback cell: %s", text(k))
	}
	if h.SentAtEpoch < k.After.Epoch {
		fail("keep-up: the appends were placed at epoch %d, before the flag's epoch %d", h.SentAtEpoch, k.After.Epoch)
	}
	d := p.Dead
	if d == nil || h.Kill == nil {
		fail("observe-primary-dead: the fixture's read or the kill is missing: %s", text(d))
		return
	}
	if d.OSD != h.Primary || d.Address != address || len(d.Samples) < 2 {
		fail("observe-primary-dead: not a window of two or more reads of osd.%d at %s: %s", h.Primary, address, text(d))
		return
	}
	// Every sample is judged on its own: a state that changed and
	// recovered within the window is a violation like one that lasted.
	killed, killErr := time.Parse(time.RFC3339Nano, h.Kill.RequestedUTC)
	var previous time.Time
	var epoch uint32
	for i, sample := range d.Samples {
		at, err := time.Parse(time.RFC3339Nano, sample.UTC)
		if err != nil || killErr != nil || !at.After(killed) || i > 0 && at.Before(previous) {
			fail("observe-primary-dead: sample %d at %q is not after the kill (%s) and the sample before it", i, sample.UTC, h.Kill.RequestedUTC)
		}
		previous = at
		info := sample.Info
		if info.OSD != h.Primary || !info.Up || info.Address != address || !slices.Contains(info.State, "nodown") || len(info.Down) != 0 || info.Epoch < k.After.Epoch ||
			info.Epoch < epoch {
			fail("observe-primary-dead: sample %d (epoch %d) does not list osd.%d up and flagged at %s with every OSD up: %s", i, info.Epoch, h.Primary, address, text(info))
		}
		epoch = max(epoch, info.Epoch)
		if len(sample.Objects) != len(followed) {
			fail("observe-primary-dead: sample %d has %d placements, want %d", i, len(sample.Objects), len(followed))
			continue
		}
		for j, o := range sample.Objects {
			if o.Object != followed[j] || !slices.Equal(o.Acting, acting) || !slices.Equal(o.Up, acting) || o.ActingPrimary != h.Primary || o.Epoch < k.After.Epoch {
				fail("observe-primary-dead: sample %d (epoch %d) places %s off the original acting set %v led by osd.%d: %s", i, info.Epoch, followed[j], acting, h.Primary, text(o))
			}
		}
	}
	if last, err := time.Parse(time.RFC3339Nano, d.Samples[len(d.Samples)-1].UTC); err != nil || killErr != nil || last.Sub(killed) < rbdJournalBeforeDownWindow {
		fail("observe-primary-dead: the window did not last %v after the kill (killed %s, last sample %s)", rbdJournalBeforeDownWindow, h.Kill.RequestedUTC,
			d.Samples[len(d.Samples)-1].UTC)
	}
	if p.AddressDead != address {
		fail("observe-primary-dead: the subject's reread routes osd.%d to %q, not the killed instance's %q", h.Primary, p.AddressDead, address)
	}
}

// rbdJournalBeforeDownBackClaims checks how P came back: started after the
// window, then its entry in the OSDMap shows the old instance marked down at
// an epoch after every read of the window and the new one up from a later
// epoch, at a new address, which the subject's reread found; the PG is
// clean in an interval that began no earlier than that and later than the
// one the lock was taken in. It returns false if the read is missing.
func rbdJournalBeforeDownBackClaims(r *rbdJournalLostAppendRecord, placed *nativeRBDJournalPGQuery, followed int, fail func(string, ...any)) bool {
	h, p := r.Held, r.Held.Pending
	text := rbdJournalHeldText
	back := p.Back
	if back == nil || len(back.Objects) != followed || back.Query == nil || back.OSDInfo == nil || p.Dead == nil || len(p.Dead.Samples) == 0 {
		fail("observe-primary-back: the fixture's read is missing: %s", text(back))
		return false
	}
	started, err := time.Parse(time.RFC3339Nano, p.StartedUTC)
	// The window ends with its last sample, at its highest epoch.
	end := p.Dead.Samples[len(p.Dead.Samples)-1]
	var windowEpoch uint32
	for _, sample := range p.Dead.Samples {
		windowEpoch = max(windowEpoch, sample.Info.Epoch)
	}
	windowEnd, endErr := time.Parse(time.RFC3339Nano, end.UTC)
	if err != nil || endErr != nil || !started.After(windowEnd) {
		fail("observe-primary-back: osd.%d was not started after the window (started %q, window to %q)", h.Primary, p.StartedUTC, end.UTC)
	}
	if rbdJournalHeldMode(h.Mode) == rbdJournalVariantRollback {
		// The killed shard came back first, after the window.
		shard, shardErr := time.Parse(time.RFC3339Nano, p.ShardStartedUTC)
		if shardErr != nil || endErr != nil || !shard.After(windowEnd) || err != nil || !shard.Before(started) {
			fail("observe-primary-back: the shard osd.%d was not started after the window and before osd.%d (shard %q, primary %q, window to %q)", h.Replica, h.Primary,
				p.ShardStartedUTC, p.StartedUTC, end.UTC)
		}
	} else if p.ShardStartedUTC != "" {
		fail("observe-primary-back: a shard was started outside the rollback cell")
	}
	if !back.Settled || len(back.Down) != 0 || back.OSD != -1 || len(back.Ops) != 0 {
		fail("observe-primary-back: osd.%d is not up again with every OSD up: %s", h.Primary, text(back))
	}
	info := back.OSDInfo
	if info.OSD != h.Primary || !info.Up || info.DownAt <= windowEpoch || info.UpFrom <= info.DownAt || info.Epoch < info.UpFrom {
		fail("observe-primary-back: osd.%d was not marked down after the window (last read at epoch %d) and up again later: %s", h.Primary, windowEpoch, text(info))
	}
	if p.AddressAfter == "" || p.AddressAfter == p.AddressBefore || info.Address != p.AddressAfter {
		fail("observe-primary-back: the restarted osd.%d kept its address %q (now %q, OSDMap %q)", h.Primary, p.AddressBefore, p.AddressAfter, info.Address)
	}
	if q := back.Query; placed != nil && (q.SameIntervalSince <= placed.SameIntervalSince || q.SamePrimarySince <= placed.SamePrimarySince || q.SameIntervalSince < info.UpFrom) {
		fail("observe-primary-back: the PG is not in an interval that began once osd.%d was up again (epoch %d): %s, before %s", h.Primary, info.UpFrom, text(q), text(placed))
	}
	return true
}

// rbdJournalBeforeDownApplied is which pending entries a pre-down restart
// left in the journal: entry 0, which the members that committed it kept,
// and never entry 1, which was held for its map. On the erasure-coded pool
// the restarted observation decides entry 0: a journal object 0 unchanged
// from the locked image is the rolled-back branch, anything else is judged
// as the surviving one.
func rbdJournalBeforeDownApplied(r *rbdJournalLostAppendRecord, restarted, locked *rbdJournalLostAppendView) []bool {
	applied := []bool{true, false}
	if o := r.Entry.Object; rbdJournalErasure(r.Held.Mode) && restarted != nil && locked != nil && int(o) < len(restarted.ObjectSizes) && int(o) < len(locked.ObjectSizes) &&
		restarted.ObjectSizes[o] == locked.ObjectSizes[o] && restarted.ObjectSHA256[o] == locked.ObjectSHA256[o] {
		applied[0] = false
	}
	return applied
}
