package integration_test

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/cephmsgr"
)

// nativeMDSCephFSRanksLock is one SimpleLock::dump; "sync" for an unlocked
// lock in sync, which the MDS dumps as an empty object.
type nativeMDSCephFSRanksLock struct {
	State     string `json:"state"`
	GatherSet []int  `json:"gather_set"`
	Leased    bool   `json:"is_leased"`
	Rdlocks   int    `json:"num_rdlocks"`
	Wrlocks   int    `json:"num_wrlocks"`
	Xlocks    int    `json:"num_xlocks"`
	Xlocked   bool   `json:"xlocked"`
}

// nativeMDSCephFSRanksInode is one rank's `dump inode` of one owned inode and
// that daemon's runtime mds_forward_all_requests_to_auth.
type nativeMDSCephFSRanksInode struct {
	Rank          int32                               `json:"rank"`
	Daemon        nativeMDSCephFSRanksDaemon          `json:"daemon"`
	Ino           uint64                              `json:"ino"`
	Path          string                              `json:"path"`
	IsAuth        bool                                `json:"is_auth"`
	Authority     [2]int32                            `json:"authority"`
	Replicas      map[string]uint64                   `json:"replicas"`
	ReplicaNonce  uint64                              `json:"replica_nonce"`
	AuthPins      int64                               `json:"auth_pins"`
	Frozen        bool                                `json:"is_frozen"`
	Freezing      bool                                `json:"is_freezing"`
	States        []string                            `json:"states"`
	Locks         map[string]nativeMDSCephFSRanksLock `json:"locks"`
	ClientCaps    []nativeMDSCephFSRanksClientCap     `json:"client_caps"`
	Loner         int64                               `json:"loner"`
	WantLoner     int64                               `json:"want_loner"`
	MDSCapsWanted []struct {
		Rank int32  `json:"rank"`
		Cap  string `json:"cap"`
	} `json:"mds_caps_wanted"`
	ForwardAllToAuth string `json:"mds_forward_all_requests_to_auth"`
}

type nativeMDSCephFSRanksClientCap struct {
	ClientID int64  `json:"client_id"`
	Pending  string `json:"pending"`
	Issued   string `json:"issued"`
	Wanted   string `json:"wanted"`
	LastSent uint64 `json:"last_sent"`
}

// ranksReplicaObservation is what both ranks and both cap agents report while
// a probe request has no reply.
type ranksReplicaObservation struct {
	AfterMillis  int64
	InFlight     [2][]nativeMDSCephFSHistoricOp
	Inode        [2]*nativeMDSCephFSRanksInode
	AgentPending [2]int
	AgentErrors  [2][]string
	PushSequence [2]uint64
	SessionState [2]cephmsgr.MDSSessionState
}

// ranksReplicaProbe is one identified request and what became of it: a reply,
// a forward resubmitted under the same TID, or no reply within its bound.
type ranksReplicaProbe struct {
	Name        string
	Op          uint32
	Rank        int32
	TargetGID   uint64
	ClientGID   uint64
	Ino         uint64
	Mask        uint32 `json:",omitempty"`
	Transaction uint64
	MDSMapEpoch uint32
	Outcome     string
	Result      int32
	Arrival     uint64
	Micros      int64
	TargetIno   uint64 `json:",omitempty"`
	TargetCaps  string `json:",omitempty"`
	Forwarded   bool
	ForwardedTo int32 `json:",omitempty"`
	Forward     int32 `json:",omitempty"`
	MustResend  bool  `json:",omitempty"`
	// ResubmittedRank and ResubmittedTransaction describe the
	// ResubmitForwarded call; the transaction equals Transaction.
	ResubmittedRank        int32  `json:",omitempty"`
	ResubmittedTransaction uint64 `json:",omitempty"`
	Pending                []ranksReplicaObservation
	Historic               [2][]nativeMDSCephFSHistoricOp
	Error                  string `json:",omitempty"`
	call                   *cephmsgr.MDSRequestCall
	reply                  cephmsgr.MDSReply
	began                  time.Time
}

// replied reports a first reply, directly or after one resubmission.
func (e *ranksReplicaProbe) replied() bool {
	return e.Outcome == "reply" || e.Outcome == "forwarded-reply"
}

// ranksReplicaProber sends identified requests on the two rank sessions of
// one client and observes them with the fixture's read-only diagnostics.
type ranksReplicaProber struct {
	ctx      context.Context
	control  *mdsCephFSRanksControl
	sessions *[2]*cephmsgr.MDSSession
	agent    func(int32) *cephfsCapAgent
	epoch    func() uint32
	gid      uint64
	// observeAfter is when a request without a reply is first observed;
	// limit bounds the whole local wait.
	observeAfter, limit time.Duration
}

func (p ranksReplicaProber) inode(rank int32, ino uint64) (*nativeMDSCephFSRanksInode, error) {
	r, err := p.control.request(p.ctx, "inode", strconv.Itoa(int(rank)), strconv.FormatUint(ino, 10))
	if err != nil {
		return nil, err
	}
	return r.Inode, nil
}

// ops returns the tracked ops of one transaction of the probing client.
func (p ranksReplicaProber) ops(action string, rank int32, tid uint64) ([]nativeMDSCephFSHistoricOp, error) {
	r, err := p.control.request(p.ctx, action, strconv.Itoa(int(rank)), strconv.FormatUint(p.gid, 10))
	if err != nil {
		return nil, err
	}
	all := r.HistoricOps
	if action == "ops-in-flight" {
		all = r.InFlightOps
	}
	prefix := fmt.Sprintf("client_request(client.%d:%d ", p.gid, tid)
	out := []nativeMDSCephFSHistoricOp{}
	for _, op := range all {
		if strings.HasPrefix(op.Description, prefix) {
			out = append(out, op)
		}
	}
	return out, nil
}

func (p ranksReplicaProber) observe(e *ranksReplicaProbe) error {
	o := ranksReplicaObservation{AfterMillis: time.Since(e.began).Milliseconds()}
	var errs []error
	for _, rank := range []int32{0, 1} {
		ops, err := p.ops("ops-in-flight", rank, e.Transaction)
		errs = append(errs, err)
		o.InFlight[rank] = ops
		in, err := p.inode(rank, e.Ino)
		errs = append(errs, err)
		o.Inode[rank] = in
		s := p.agent(rank).snapshot()
		o.AgentPending[rank], o.AgentErrors[rank] = s.Pending, s.Errors
		status := p.sessions[rank].Status()
		o.PushSequence[rank], o.SessionState[rank] = status.PushSequence, status.State
	}
	e.Pending = append(e.Pending, o)
	return errors.Join(errs...)
}

// reply returns the call's first reply within the probe's limit, observing
// once when observeAfter passes without one and again at the limit. A local
// deadline leaves the call tracked.
func (p ranksReplicaProber) reply(e *ranksReplicaProbe, call *cephmsgr.MDSRequestCall) (cephmsgr.MDSReply, error) {
	first, stop := context.WithDeadline(p.ctx, e.began.Add(p.observeAfter))
	reply, err := call.Wait(first)
	stop()
	if !errors.Is(err, context.DeadlineExceeded) || p.ctx.Err() != nil {
		return reply, err
	}
	if oErr := p.observe(e); oErr != nil {
		e.Error = oErr.Error()
	}
	rest, stop := context.WithDeadline(p.ctx, e.began.Add(p.limit))
	defer stop()
	reply, err = call.Wait(rest)
	if errors.Is(err, context.DeadlineExceeded) && p.ctx.Err() == nil {
		if oErr := p.observe(e); oErr != nil && e.Error == "" {
			e.Error = oErr.Error()
		}
	}
	return reply, err
}

// start submits one request on rank's session. ino names the inode whose
// state an observation reads.
func (p ranksReplicaProber) start(t *testing.T, name string, rank int32, targetGID, ino uint64, request cephmsgr.MDSRequest) *ranksReplicaProbe {
	t.Helper()
	request.MDSMapEpoch = p.epoch()
	e := &ranksReplicaProbe{Name: name, Op: request.Op, Rank: rank, TargetGID: targetGID, ClientGID: p.gid, Ino: ino, MDSMapEpoch: request.MDSMapEpoch, began: time.Now()}
	call, err := p.sessions[rank].Submit(p.ctx, request)
	if err != nil {
		t.Fatal("submit", name, err)
	}
	e.Transaction, e.call = call.Transaction(), call
	return e
}

// finish obtains the first reply. A forward is resubmitted once to its
// destination with ResubmitForwarded, under the same TID; resubmitted runs
// between that resubmission and the reply. Historic ops of the TID are read
// from both ranks afterwards. Nothing is applied to an agent.
func (p ranksReplicaProber) finish(t *testing.T, e *ranksReplicaProbe, resubmitted func()) {
	t.Helper()
	reply, err := p.reply(e, e.call)
	var forwarded *cephmsgr.MDSRequestForwardedError
	if errors.As(err, &forwarded) {
		e.Forwarded, e.ForwardedTo, e.Forward, e.MustResend = true, forwarded.DestinationMDS, forwarded.Forward, forwarded.MustResend
		if forwarded.Transaction != e.Transaction || forwarded.DestinationMDS < 0 || forwarded.DestinationMDS > 1 || forwarded.DestinationMDS == e.Rank {
			t.Fatalf("unexpected forward of %s: %+v", e.Name, forwarded)
		}
		resent, rerr := p.sessions[forwarded.DestinationMDS].ResubmitForwarded(p.ctx, e.call)
		if rerr != nil {
			t.Fatal("resubmit", e.Name, rerr)
		}
		e.ResubmittedRank, e.ResubmittedTransaction, e.call = forwarded.DestinationMDS, resent.Transaction(), resent
		if resent.Transaction() != e.Transaction {
			t.Fatalf("%s was resubmitted under another TID: %d %d", e.Name, resent.Transaction(), e.Transaction)
		}
		if resubmitted != nil {
			resubmitted()
		}
		reply, err = p.reply(e, resent)
	}
	e.Micros = time.Since(e.began).Microseconds()
	switch {
	case err == nil:
		e.Outcome, e.Result, e.reply, e.Arrival = "reply", reply.Result, reply, reply.Arrival
		if e.Forwarded {
			e.Outcome = "forwarded-reply"
		}
	case errors.Is(err, context.DeadlineExceeded) && p.ctx.Err() == nil:
		e.Outcome = "no-reply"
	default:
		e.Outcome, e.Error = "error", err.Error()
	}
	for _, r := range []int32{0, 1} {
		ops, oErr := p.ops("ops", r, e.Transaction)
		if oErr != nil && e.Error == "" {
			e.Error = oErr.Error()
		}
		e.Historic[r] = ops
	}
}

// apply hands the first reply to the agent of the rank that answered it, as
// the consumer does with every reply that carries a trace.
func (p ranksReplicaProber) apply(t *testing.T, e *ranksReplicaProbe) cephmsgr.MDSTrace {
	t.Helper()
	rank := e.Rank
	if e.Forwarded {
		rank = e.ResubmittedRank
	}
	trace, _, err := p.agent(rank).applyReply(e.Name, e.reply)
	if err != nil {
		t.Fatal("apply reply", e.Name, err)
	}
	if trace.Target != nil {
		e.TargetIno, e.TargetCaps = trace.Target.Ino, cephCapString(trace.Target.Cap.Caps)
	}
	return trace
}

// getattr sends one GETATTR of ino to rank and applies its reply.
func (p ranksReplicaProber) getattr(t *testing.T, name string, rank int32, targetGID, ino uint64, mask uint32) (*ranksReplicaProbe, cephmsgr.MDSTrace) {
	t.Helper()
	e := p.start(t, name, rank, targetGID, ino, cephmsgr.MDSRequest{Op: cephmsgr.MDSOpGetattr, Args: cephfsGetattrArgs(mask), Path: cephmsgr.MDSFilePath{Ino: ino}})
	e.Mask = mask
	p.finish(t, e, nil)
	var trace cephmsgr.MDSTrace
	if e.replied() {
		trace = p.apply(t, e)
	}
	return e, trace
}

// historicOp is the one historic record of a probe on rank, or nil.
func (e *ranksReplicaProbe) historicOp(rank int32) *nativeMDSCephFSHistoricOp {
	if len(e.Historic[rank]) != 1 {
		return nil
	}
	return &e.Historic[rank][0]
}

// deferredRevoke reports whether the agent deferred a push for ino until the
// reply that issued seq is applied (mds_cephfs_agent_test.go).
func (a *cephfsCapAgent) deferredRevoke(ino uint64, seq uint32) bool {
	note := fmt.Sprintf("deferred until the reply that issued seq %d is applied", seq)
	for _, r := range a.snapshot().Records {
		if r.Kind == "caps" && r.Ino == ino && strings.HasPrefix(r.Note, note) {
			return true
		}
	}
	return false
}
