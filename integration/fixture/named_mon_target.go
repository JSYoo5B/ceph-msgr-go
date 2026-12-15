package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
)

// capNamedMonTarget admits the named-MON target-change acceptance on the
// ordinary two-MGR container fixture without OSDs. Its control changes the
// MON membership natively, in two requests, while the test holds a
// MonTellTo dial:
//
//   - freeze: MON c is frozen, the quorum continues with a and b, "mon rm c"
//     and "mon add d <c's address>" give c's address the new name d. The
//     process stays frozen.
//   - thaw: the process started as mon.c is thawed. Pinned v20.2.4 ceph-mon
//     finds its rank by address (MonMap::get_rank(entity_addrvec_t) in
//     ceph/ceph/blob/v20.2.4/src/mon/MonMap.h, Monitor::bootstrap in
//     ceph/ceph/blob/v20.2.4/src/mon/Monitor.cc), so it rejoins as rank 2,
//     and when its election finishes (Monitor::finish_election) it finds its
//     address named d instead of its own name c and sends MMonJoin, which
//     the leader applies by renaming that address back to c
//     (MonmapMonitor::prepare_join in
//     ceph/ceph/blob/v20.2.4/src/mon/MonmapMonitor.cc). The request returns
//     once that process serves the restored map from the quorum.
//
// The membership ends as it began, at a later monmap epoch.
var capNamedMonTarget = defineCapability("named-mon-target-change",
	"rename MON c's address to d with c frozen, then let the thawed c rename it back, while one test holds a MonTellTo dial",
	"OSD=0 MGR_COUNT=2 RUNTIME=container MAPPED_IPV6=0", nil)

const (
	namedMonTargetFrom = "c"
	namedMonTargetTo   = "d"
	// namedMonTargetBound bounds one request, including an election that
	// drops the frozen MON from quorum or the thawed process's rejoin.
	namedMonTargetBound = 4 * time.Minute
)

// namedMonTargetFreeze is the freeze between the freeze and thaw requests.
// A freeze that thaw never ends is thawed by the cluster at Terminate.
var namedMonTargetFreeze struct {
	sync.Mutex
	lease   *fault.PauseLease
	renamed namedMonMap
	raw     json.RawMessage
}

type namedMonAddress struct {
	Type  string `json:"type"`
	Addr  string `json:"addr"`
	Nonce uint32 `json:"nonce"`
}

type namedMonMember struct {
	Rank        uint32 `json:"rank"`
	Name        string `json:"name"`
	PublicAddrs struct {
		Addrvec []namedMonAddress `json:"addrvec"`
	} `json:"public_addrs"`
}

type namedMonMap struct {
	Epoch uint32           `json:"epoch"`
	FSID  string           `json:"fsid"`
	Mons  []namedMonMember `json:"mons"`
}

func (m namedMonMap) member(name string) (namedMonMember, bool) {
	i := slices.IndexFunc(m.Mons, func(member namedMonMember) bool { return member.Name == name })
	if i < 0 {
		return namedMonMember{}, false
	}
	return m.Mons[i], true
}

func (m namedMonMap) names() []string {
	var names []string
	for _, member := range m.Mons {
		names = append(names, member.Name)
	}
	return names
}

// namedMonAddArgument returns the "mon add" address that reproduces addrvec
// exactly: the bare IP address for the default pair v2 3300 and v1 6789,
// or an endpoint on port 3300 for a lone default v2 address (MonmapMonitor "mon add" in
// ceph/ceph/blob/v20.2.4/src/mon/MonmapMonitor.cc expands the bare address
// to that pair and gives port 3300 alone the msgr2 type). Bracket IPv6
// only for the endpoint, as parsed by CephIPAddr in src/pybind/ceph_argparse.py.
func namedMonAddArgument(addrvec []namedMonAddress) (string, error) {
	parse := func(a namedMonAddress, kind string, port uint16) (netip.Addr, bool) {
		ap, err := netip.ParseAddrPort(a.Addr)
		return ap.Addr(), err == nil && a.Type == kind && a.Nonce == 0 && ap.Port() == port &&
			ap.Addr().Zone() == "" && !ap.Addr().Is4In6()
	}
	switch len(addrvec) {
	case 1:
		if ip, ok := parse(addrvec[0], "v2", 3300); ok {
			return netip.AddrPortFrom(ip, 3300).String(), nil
		}
	case 2:
		v2, ok2 := parse(addrvec[0], "v2", 3300)
		v1, ok1 := parse(addrvec[1], "v1", 6789)
		if ok2 && ok1 && v1 == v2 {
			return v2.String(), nil
		}
	}
	return "", fmt.Errorf("MON address vector %v is not a default MON address", addrvec)
}

// namedMonRenamed checks a later native map against an earlier one: name
// from is gone, name to has exactly from's address vector and rank, and the
// other members are unchanged.
func namedMonRenamed(before, after namedMonMap, from, to string) error {
	source, ok := before.member(from)
	if !ok || slices.Contains(before.names(), to) {
		return fmt.Errorf("the earlier map lacks MON %s or already has MON %s", from, to)
	}
	if _, still := after.member(from); still || after.Epoch <= before.Epoch || after.FSID != before.FSID || len(after.Mons) != len(before.Mons) {
		return fmt.Errorf("the later map still has MON %s or changed size, epoch or FSID: %+v", from, after)
	}
	moved, ok := after.member(to)
	if !ok || moved.Rank != source.Rank || !slices.Equal(moved.PublicAddrs.Addrvec, source.PublicAddrs.Addrvec) {
		return fmt.Errorf("MON %s does not hold MON %s's rank and address vector: %+v", to, from, moved)
	}
	for _, member := range before.Mons {
		if member.Name == from {
			continue
		}
		other, ok := after.member(member.Name)
		if !ok || other.Rank != member.Rank || !slices.Equal(other.PublicAddrs.Addrvec, member.PublicAddrs.Addrvec) {
			return fmt.Errorf("MON %s changed: %+v", member.Name, other)
		}
	}
	return nil
}

// namedMonProcessStatus is the part of the admin-socket mon_status of the
// process started as mon.c that thaw waits for.
type namedMonProcessStatus struct {
	Name   string      `json:"name"`
	Rank   int         `json:"rank"`
	State  string      `json:"state"`
	MonMap namedMonMap `json:"monmap"`
}

// namedMonProcessServes reports whether the process serves the map m from
// inside the quorum under its own name c.
func namedMonProcessServes(status namedMonProcessStatus, m namedMonMap) bool {
	own, ok := m.member(namedMonTargetFrom)
	return ok && status.Name == namedMonTargetFrom && (status.State == "leader" || status.State == "peon") && status.Rank == int(own.Rank) &&
		status.MonMap.Epoch == m.Epoch && slices.Equal(status.MonMap.names(), m.names())
}

// namedMonTargetReceipt is the public receipt of one named-mon-target
// request. Every field but Label and Admitted is unmodified native output:
// "mon dump" and "quorum_status" of the fixture's CLI, and the admin socket
// of the process started as mon.c ("mon_status", "config get debug_none"),
// which reaches that process through its local Unix socket, never through a
// Messenger connection. Status and Debug are absent while it is frozen.
// They hold names, ranks, epochs and addresses, no key material.
type namedMonTargetReceipt struct {
	Label    string          `json:"label"`
	Admitted bool            `json:"admitted"`
	Before   json.RawMessage `json:"before,omitempty"`
	Dump     json.RawMessage `json:"dump,omitempty"`
	Quorum   json.RawMessage `json:"quorum,omitempty"`
	Status   json.RawMessage `json:"status,omitempty"`
	Debug    json.RawMessage `json:"debug,omitempty"`
}

// namedMonTarget answers "<id> observe <label>" with one native observation
// and "<id> freeze" and "<id> thaw" with the two halves of the membership
// change, each replacing named-mon-target.json atomically. An observation
// of a run that did not declare capNamedMonTarget only reports that, so the
// broad suites that also select the test skip it; freeze and thaw are
// refused there.
func (c *fixtureCluster) namedMonTarget(ctx context.Context, out string, fields []string) error {
	valid := len(fields) == 3 && fields[1] == "observe" || len(fields) == 2 && (fields[1] == "freeze" || fields[1] == "thaw")
	if !valid {
		return errors.New("invalid named MON target request")
	}
	receipt := namedMonTargetReceipt{Label: fields[len(fields)-1], Admitted: c.profile.admits(capNamedMonTarget)}
	if !receipt.Admitted && fields[1] != "observe" {
		return errors.New("the named MON target change requires fixture capability named-mon-target-change")
	}
	if receipt.Admitted {
		call, cancel := context.WithTimeout(ctx, namedMonTargetBound)
		defer cancel()
		monitors, err := c.cluster.Monitors(call)
		if err != nil {
			return err
		}
		i := slices.IndexFunc(monitors, func(m *ceph.MonitorContainer) bool { return m.DaemonName == namedMonTargetFrom })
		if i < 0 {
			return errors.New("the fixture owns no MON c")
		}
		process := monitors[i]
		namedMonTargetFreeze.Lock()
		defer namedMonTargetFreeze.Unlock()
		switch fields[1] {
		case "freeze":
			receipt.Before, receipt.Dump, err = c.freezeNamedMonTarget(call, process)
		case "thaw":
			receipt.Before, receipt.Dump, err = c.thawNamedMonTarget(call, process)
		default:
			receipt.Dump, err = c.cluster.Ceph(call, "mon", "dump", "--format", "json")
		}
		if err != nil {
			return err
		}
		if receipt.Quorum, err = c.cluster.Ceph(call, "quorum_status", "--format", "json"); err != nil {
			return fmt.Errorf("native quorum_status: %w", err)
		}
		if namedMonTargetFreeze.lease == nil {
			if receipt.Status, err = process.AdminSocket(call, "mon_status"); err != nil {
				return fmt.Errorf("admin socket mon_status of the process started as mon.c: %w", err)
			}
			if receipt.Debug, err = process.AdminSocket(call, "config", "get", "debug_none"); err != nil {
				return fmt.Errorf("admin socket config get of the process started as mon.c: %w", err)
			}
		}
		for _, raw := range []json.RawMessage{receipt.Before, receipt.Dump, receipt.Quorum, receipt.Status, receipt.Debug} {
			if raw != nil && !json.Valid(raw) {
				return errors.New("native named MON observation is not JSON")
			}
		}
	}
	data, err := json.MarshalIndent(receipt, "", "  ")
	if err != nil {
		return err
	}
	temporary := filepath.Join(out, "named-mon-target.tmp")
	if err := os.WriteFile(temporary, data, 0o644); err != nil {
		return err
	}
	return os.Rename(temporary, filepath.Join(out, "named-mon-target.json"))
}

func (c *fixtureCluster) namedMonDump(ctx context.Context) (json.RawMessage, namedMonMap, error) {
	raw, err := c.cluster.Ceph(ctx, "mon", "dump", "--format", "json")
	var m namedMonMap
	if err == nil {
		err = json.Unmarshal(raw, &m)
	}
	if err != nil {
		return nil, m, fmt.Errorf("native mon dump: %w", err)
	}
	return raw, m, nil
}

func (c *fixtureCluster) namedMonQuorum(ctx context.Context) ([]string, error) {
	raw, err := c.cluster.Ceph(ctx, "quorum_status", "--format", "json")
	var status struct {
		QuorumNames []string `json:"quorum_names"`
	}
	if err == nil {
		err = json.Unmarshal(raw, &status)
	}
	slices.Sort(status.QuorumNames)
	return status.QuorumNames, err
}

func namedMonPoll(ctx context.Context, what string, done func() (bool, error)) error {
	for {
		ok, err := done()
		if ok || err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%s: %w", what, ctx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// freezeNamedMonTarget freezes MON c, waits until the quorum is a and b,
// and runs "mon rm c" and "mon add d <c's address>" once each. A failed
// command is returned as it failed and never repeated. A failure before
// "mon rm c" is sent thaws the freeze again, bounded by
// daemonLeaseResumeBound (namedMonResumeAfterFailure). A later one leaves MON c frozen
// until the cluster thaws it at Terminate: thawed while its address is in no
// monmap, its election pings crash the other MONs at pinned v20.2.4
// (Elector::handle_ping passes the rank -1 of an unknown address to
// begin_peer_ping, whose MonMap::get_addrs asserts; Elector.cc in
// ceph/ceph/blob/v20.2.4/src/mon/), which would hide the failure that
// stopped the change. The caller holds namedMonTargetFreeze.
func (c *fixtureCluster) freezeNamedMonTarget(ctx context.Context, process *ceph.MonitorContainer) (before, after json.RawMessage, err error) {
	if namedMonTargetFreeze.lease != nil || namedMonTargetFreeze.renamed.Epoch != 0 {
		return nil, nil, errors.New("the named MON target change runs once per fixture")
	}
	before, initial, err := c.namedMonDump(ctx)
	if err != nil {
		return nil, nil, err
	}
	source, ok := initial.member(namedMonTargetFrom)
	if !ok || !slices.Equal(initial.names(), []string{"a", "b", namedMonTargetFrom}) {
		return nil, nil, fmt.Errorf("the named MON target change needs MONs a, b and c: %v", initial.names())
	}
	address, err := namedMonAddArgument(source.PublicAddrs.Addrvec)
	if err != nil {
		return nil, nil, err
	}
	lease, err := fault.Pause(ctx, c.cluster, process.Container)
	if lease == nil {
		return nil, nil, fmt.Errorf("freeze MON c: %w", err)
	}
	removing := false
	defer func() {
		if err != nil && !removing {
			err = errors.Join(err, namedMonResumeAfterFailure(ctx, daemonLeaseResumeBound, lease.Resume))
		}
	}()
	if err != nil {
		return nil, nil, fmt.Errorf("freeze MON c: %w", err)
	}
	if err := namedMonPoll(ctx, "quorum without the frozen MON c", func() (bool, error) {
		quorum, err := c.namedMonQuorum(ctx)
		return err == nil && slices.Equal(quorum, []string{"a", "b"}), nil
	}); err != nil {
		return nil, nil, err
	}
	removing = true
	if _, err := c.cluster.Ceph(ctx, "mon", "rm", namedMonTargetFrom); err != nil {
		return nil, nil, fmt.Errorf("native mon rm c: %w", err)
	}
	if _, err := c.cluster.Ceph(ctx, "mon", "add", namedMonTargetTo, address); err != nil {
		return nil, nil, fmt.Errorf("native mon add d: %w", err)
	}
	after, renamed, err := c.namedMonDump(ctx)
	if err != nil {
		return nil, nil, err
	}
	if err := namedMonRenamed(initial, renamed, namedMonTargetFrom, namedMonTargetTo); err != nil {
		return nil, nil, err
	}
	namedMonTargetFreeze.lease, namedMonTargetFreeze.renamed, namedMonTargetFreeze.raw = lease, renamed, after
	return before, after, nil
}

// namedMonResumeAfterFailure thaws MON c after a freeze that failed before
// "mon rm c". The call outlives the request's cancellation, so a canceled
// request still thaws, but like a daemon-lease resume it is bounded by bound:
// a resume that fails or outlives it returns its error, and the lease, still
// held, stays registered with the cluster, which resumes it at Terminate.
func namedMonResumeAfterFailure(ctx context.Context, bound time.Duration, resume func(context.Context) error) error {
	call, cancel := context.WithTimeout(context.WithoutCancel(ctx), bound)
	defer cancel()
	if err := resume(call); err != nil {
		return fmt.Errorf("thaw MON c after the failed freeze: %w", err)
	}
	return nil
}

// thawNamedMonTarget thaws the frozen process and waits until the native
// map names its address c again, the quorum is a, b and c, and the process
// itself serves that map from the quorum. The caller holds
// namedMonTargetFreeze.
func (c *fixtureCluster) thawNamedMonTarget(ctx context.Context, process *ceph.MonitorContainer) (before, after json.RawMessage, err error) {
	lease, renamed := namedMonTargetFreeze.lease, namedMonTargetFreeze.renamed
	if lease == nil {
		return nil, nil, errors.New("thaw requires a preceding freeze")
	}
	if err := lease.Resume(ctx); err != nil {
		return nil, nil, fmt.Errorf("thaw MON c: %w", err)
	}
	namedMonTargetFreeze.lease = nil
	if err := namedMonPoll(ctx, "MON c renaming its address back from the quorum", func() (bool, error) {
		raw, m, err := c.namedMonDump(ctx)
		if err != nil || m.Epoch == renamed.Epoch {
			return false, nil
		}
		if err := namedMonRenamed(renamed, m, namedMonTargetTo, namedMonTargetFrom); err != nil {
			return false, fmt.Errorf("the map after the thaw: %w", err)
		}
		quorum, err := c.namedMonQuorum(ctx)
		if err != nil || !slices.Equal(quorum, []string{"a", "b", namedMonTargetFrom}) {
			return false, nil
		}
		status, err := process.AdminSocket(ctx, "mon_status")
		var parsed namedMonProcessStatus
		if err != nil || json.Unmarshal(status, &parsed) != nil || !namedMonProcessServes(parsed, m) {
			return false, nil
		}
		after = raw
		return true, nil
	}); err != nil {
		return nil, nil, err
	}
	return namedMonTargetFreeze.raw, after, nil
}

var _ = defineRequestControl("named-mon-target", controlAfterRanked, (*fixtureCluster).namedMonTarget)

var _ = collectDiagnosticFiles("named-mon-target.json")
