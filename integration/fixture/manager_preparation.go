package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// This backend observes native fixture state only. It never handles a Go
// authentication attempt or repeats the mutation under test.
type managerPreparationBackend struct {
	observe   func(context.Context) (ceph.ManagerStatus, error)
	rejection func(context.Context, string) (managerRefusal, error)
	stop      func(context.Context, string) error
	start     func(context.Context, string) error
	record    func(managerPreparationReceipt) error
	wait      func(context.Context) error
}

// managerRefusal is one latest-process refusal observation for an owned
// daemon: its latest exact MonClient -13 line, and the global IDs whose
// reclaim the owned MONs refused for that daemon's entity since the same
// process started. A ceph-mgr runs several MonClients (the beacon client whose
// global_id is the MgrMap GID, and module clients), so the line alone does not
// say which client lost its MON session. Start is the line where that process
// begins (diagnostics.ProcessLog.Start).
type managerRefusal struct {
	Line    string
	Refused []uint64
	Start   string
}

type managerPreparationReceipt struct {
	ObservedAt       time.Time `json:"observed_at"`
	Daemon           string    `json:"daemon"`
	NativeRejection  string    `json:"native_rejection"`
	RefusedGlobalIDs []uint64  `json:"refused_global_ids"`
	Registered       bool      `json:"registered"`
	GID              uint64    `json:"gid"`
	Action           string    `json:"action"`
	ceph.ManagerStatus
}

const (
	managerActionRegisteredRefusal = "observe native refusal in registered slot before independent failover"
	managerActionRestoreMissing    = "restore missing native daemon before independent failover"
	managerActionOtherClient       = "observe native refusal of a non-registered MonClient; registered slot retained"
)

func managerPreparationIdentities(state ceph.ManagerStatus, names map[string]bool) (map[string]uint64, error) {
	if state.Epoch == 0 || (state.ActiveName == "") != (state.ActiveGID == 0) || state.Available && state.ActiveGID == 0 {
		return nil, errors.New("invalid native MGR preparation map identity")
	}
	identities := make(map[string]uint64)
	gids := make(map[uint64]bool)
	add := func(name string, gid uint64) error {
		if !names[name] || gid == 0 || identities[name] != 0 || gids[gid] {
			return errors.New("native MGR preparation map has outside or duplicate identity")
		}
		identities[name], gids[gid] = gid, true
		return nil
	}
	if state.ActiveGID != 0 {
		if err := add(state.ActiveName, state.ActiveGID); err != nil {
			return nil, err
		}
	}
	for _, standby := range state.Standbys {
		if err := add(standby.Name, standby.GID); err != nil {
			return nil, err
		}
	}
	return identities, nil
}

// prepareManagerFailoverWithBackend brings both owned managers to an
// unrefused active and standby slot before an independent failover. Stale
// registered slots occur after MON elections under short tickets: a daemon is
// refused AUTH reclaim while the MgrMap still lists it. A daemon whose latest
// process logged a MonClient -13 line is judged by the global IDs the MONs
// refused it since that process started: if they include its registered GID
// the slot is stale, preparation waits for actual map absence (MgrMonitor
// keeps a registration until beacon expiry) and then restarts the daemon once;
// if they name only other IDs the refusal belongs to a module client and the
// slot is retained; if the MONs attribute nothing it stays blocked until a
// late attribution or its bound. A missing daemon with a refusal is restarted
// once. Afterwards a clean process log and a GID distinct from every refused
// one are required. Native map reads, not sleeps, decide absence.
func prepareManagerFailoverWithBackend(parent context.Context, owned []string, backend managerPreparationBackend, budget time.Duration) error {
	if len(owned) != 2 || owned[0] == "" || owned[1] == "" || owned[0] == owned[1] || budget <= 0 || budget > 45*time.Second {
		return errors.New("ordinary MGR failover requires two unique owned daemons and a bounded preparation")
	}
	ctx, cancel := context.WithTimeout(parent, budget)
	defer cancel()
	names := map[string]bool{owned[0]: true, owned[1]: true}
	tracker := managerRefusals{backend: backend, refused: map[string]*managerRefusalState{}, retained: map[string]string{}}
	wait := backend.wait
	if wait == nil {
		wait = func(call context.Context) error { return sleepContext(call, 250*time.Millisecond) }
	}
	for {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("native MGR preparation never restored unrefused active and standby: %w", err)
		}

		refusals, err := backend.readManagerRefusals(ctx, owned)
		if err != nil {
			return fmt.Errorf("read manager refusals: %w", err)
		}
		state, err := backend.observe(ctx)
		if err != nil {
			return fmt.Errorf("observe manager membership: %w", err)
		}
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("observe manager membership: %w", err)
		}
		identities, err := managerPreparationIdentities(state, names)
		if err != nil {
			return fmt.Errorf("observe manager membership: %w", err)
		}
		blocked := false

		for _, name := range owned {
			pending, err := tracker.reconcile(ctx, name, identities[name], refusals[name], state)
			if err != nil {
				return fmt.Errorf("reconcile mgr.%s: %w", name, err)
			}
			blocked = blocked || pending
		}
		if !blocked && managerFailoverReady(state, names) {
			return nil
		}
		if err := wait(ctx); err != nil {
			return fmt.Errorf("native MGR preparation never restored unrefused active and standby: %w", err)
		}
	}
}

func (backend managerPreparationBackend) readManagerRefusals(ctx context.Context, owned []string) (map[string]managerRefusal, error) {
	// A grace-retained map entry is not a live MonClient health observation.
	// Read latest-process refusals before considering membership ready.
	refusals := make(map[string]managerRefusal)
	for _, name := range owned {
		refusal, err := backend.rejection(ctx, name)
		if err != nil {
			return nil, err
		}
		if refusal.Line == "" && len(refusal.Refused) != 0 || slices.Contains(refusal.Refused, 0) {
			return nil, fmt.Errorf("invalid native refusal attribution for mgr.%s", name)
		}
		refusals[name] = refusal
	}

	return refusals, nil
}

type managerRefusals struct {
	backend  managerPreparationBackend
	refused  map[string]*managerRefusalState
	retained map[string]string
}
type managerRefusalState struct {
	first           managerRefusal
	observedPresent bool
	stale           bool // The MONs refused the registered GID itself.
	restarted       bool
	gids            map[uint64]bool
}

func (t managerRefusals) reconcile(ctx context.Context, name string, gid uint64, refusal managerRefusal, state ceph.ManagerStatus) (bool, error) {
	backend, refused, retained := t.backend, t.refused, t.retained
	line := refusal.Line
	entry := refused[name]
	record := func(evidence managerRefusal, action string) error {
		return backend.record(managerPreparationReceipt{
			ObservedAt: time.Now().UTC(), Daemon: "mgr." + name, NativeRejection: evidence.Line,
			RefusedGlobalIDs: evidence.Refused, Registered: gid != 0, GID: gid,
			Action: action, ManagerStatus: state,
		})
	}
	if line == "" {
		// A clean respawn with an old map GID cannot claim restoration.
		return entry != nil && (gid == 0 || entry.gids[gid]), nil
	}
	registeredRefused := slices.Contains(refusal.Refused, gid)
	// CephxServiceHandler.cc:111-143 names the global_id whose reclaim
	// a MON refused. When every refused ID belongs to another MonClient
	// of this process, the registered beacon client was not refused.
	// Unattributed (empty) evidence never takes this branch, and neither
	// does a slot already proven stale or a daemon already restarted.
	if gid != 0 && len(refusal.Refused) != 0 && !registeredRefused && (entry == nil || !entry.stale && !entry.restarted) {
		if key := fmt.Sprint(line, refusal.Refused); retained[name] != key {
			retained[name] = key
			if err := record(refusal, managerActionOtherClient); err != nil {
				return false, err
			}
		}
		return false, nil
	}
	if entry == nil {
		entry = &managerRefusalState{first: refusal, observedPresent: gid != 0, gids: make(map[uint64]bool)}
		refused[name] = entry
		action := managerActionRegisteredRefusal
		if gid == 0 {
			action = managerActionRestoreMissing
		}
		if err := record(refusal, action); err != nil {
			return false, err
		}
	}
	entry.stale = entry.stale || registeredRefused
	if gid != 0 {
		entry.gids[gid] = true
	}
	// A registered GID the MONs refused, or a refusal they did not
	// attribute, cannot satisfy readiness. A new GID in a process still
	// carrying such a -13 cannot claim it either.
	if gid != 0 || entry.restarted {
		return true, nil
	}
	// MgrMonitor.cc:747-798 retains registrations until beacon expiry.
	// Actual map absence, rather than a fixed grace sleep, is the barrier.
	if entry.observedPresent {
		if err := record(entry.first, managerActionRestoreMissing); err != nil {
			return true, err
		}
	}
	entry.restarted = true // Never replay a failed or uncertain Stop/Start.

	return true, backend.restartRefusedManager(ctx, name)
}

func (backend managerPreparationBackend) restartRefusedManager(ctx context.Context, name string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := backend.stop(ctx, name); err != nil {
		return fmt.Errorf("stop refused native mgr.%s: %w", name, err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := backend.start(ctx, name); err != nil {
		return fmt.Errorf("start refused native mgr.%s: %w", name, err)
	}
	return nil
}
