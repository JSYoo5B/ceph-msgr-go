package mds

import (
	"context"
	"errors"
	"slices"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
)

// ErrStandbyMismatch means the supplied full FSMap does not confirm the
// requested unranked standby at the exact v2 address.
var ErrStandbyMismatch = errors.New("ceph: standby GID or address differs from full FSMap")

// StandbyTarget selects one unranked daemon by its nonzero GID and one
// complete v2 address from FSMapUpdate.Standbys, including the nonce.
type StandbyTarget struct {
	GID     uint64
	Address ceph.Address
}

// StandbyCommandResult preserves raw output and signed status even on a
// ceph.CommandError. GlobalID identifies the client. A nonzero Transaction
// identifies a local attempt and does not establish remote execution.
type StandbyCommandResult struct {
	ceph.Result
	Target                                      StandbyTarget
	Epoch                                       uint32
	Transaction, GlobalID, ConnectionGeneration uint64
}

// StandbyCommand sends one raw MCommand using an unchanged WatchFSMap
// snapshot from owner. The caller chooses the snapshot and its freshness.
// The map binds the GID to the address. CephX authenticates the MDS service
// and SERVER_IDENT must include that address and present MDS_RANK_NONE.
// Neither proves the GID or prevents a transition after identification.
// ErrStandbyMismatch rejects a missing or mismatched entry before dialing.
//
// EnableMDS is required. The call reserves one MaxMDSConnections slot and
// closes its transport before returning. Occupied addresses are refused as
// by Open. It never opens a metadata session, resumes or retries a command,
// even with EnableCephFS. Input and output follow Connection.Command.
// ctx bounds setup and the local wait. Cancellation or reply loss after
// transmission starts leaves a messenger.OutcomeUnknownError.
func (u FSMapUpdate) StandbyCommand(ctx context.Context, owner *control.Client, target StandbyTarget, input ceph.Command) (StandbyCommandResult, error) {
	var result StandbyCommandResult
	if err := ctx.Err(); err != nil {
		return result, err
	}
	c := refOf(owner)
	if !c.options.EnableMDS {
		return result, ErrDisabled
	}
	if !u.containsStandby(target) {
		return result, ErrStandbyMismatch
	}
	m, err := c.openTarget(ctx, &Connection{client: c, address: target.Address, standbyGID: target.GID})
	if err != nil {
		return result, err
	}
	defer func() { _ = m.Close() }()
	result.Target, result.Epoch = target, u.Epoch
	result.Result, err = m.tell(ctx, input, func(tid uint64) {
		result.Transaction, result.GlobalID, result.ConnectionGeneration = tid, m.globalID, m.generation
	})
	return result, err
}

func (u FSMapUpdate) containsStandby(target StandbyTarget) bool {
	a := target.Address
	if u.Epoch == 0 || target.GID == 0 || a.Type != ceph.AddressMsgr2 || !a.Endpoint.IsValid() || a.Endpoint.Port() == 0 ||
		a.Endpoint.Addr().IsUnspecified() || a.Endpoint.Addr().Zone() != "" || a.ScopeID != 0 || a.FlowInfo != 0 {
		return false
	}
	return slices.ContainsFunc(u.Standbys, func(d cephmds.Daemon) bool {
		return d.GID == target.GID && d.Rank == -1 && d.State == cephmds.StateStandby && slices.Contains(d.Addresses, a)
	})
}
