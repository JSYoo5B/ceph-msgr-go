package integration_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/mds"
)

// cephfsConsumer applies a first reply once, on the answering rank. A nil
// agent leaves trace interpretation to the caller (notably snapshot inodes).
type cephfsConsumer struct {
	session *mds.Session
	agent   *cephfsCapAgent
	realms  map[uint64]cephmds.SnapRealm
}

type cephfsResponse struct {
	call        *mds.RequestCall
	first, safe mds.Reply
	trace       cephmds.Trace
	listing     *cephmds.Readdir
	snaps       []cephmds.SnapRealm
	flushed     bool
}

func (r cephfsResponse) tid() uint64 {
	if r.call == nil {
		return 0
	}
	return r.call.Transaction()
}

func (r cephfsResponse) checkIdentity(op uint32, reply mds.Reply) error {
	if reply.Transaction != r.tid() || reply.Op != op {
		return fmt.Errorf("reply tid %d op %#x, want tid %d op %#x", reply.Transaction, reply.Op, r.tid(), op)
	}
	return nil
}

func (r *cephfsResponse) apply(c cephfsConsumer, name string, op uint32) error {
	if err := r.checkIdentity(op, r.first); err != nil {
		return err
	}
	var err error
	if c.agent != nil {
		r.trace, r.listing, err = c.agent.applyReply(name, r.first)
		if err != nil {
			return fmt.Errorf("decode trace: %w", err)
		}
	}
	r.snaps, err = r.first.DecodeSnapTrace()
	if err != nil {
		return fmt.Errorf("decode snap trace: %w", err)
	}
	if c.realms != nil {
		for _, realm := range r.snaps {
			c.realms[realm.Ino] = realm
		}
	}
	return nil
}

// complete also handles calls whose first reply was already safe. A nil
// session waits for durability without requesting a journal flush.
func (r *cephfsResponse) complete(wait context.Context, session *mds.Session, op uint32) error {
	r.safe = r.first
	if !r.first.Safe {
		if session != nil {
			if err := session.FlushJournal(wait); err != nil {
				return fmt.Errorf("flush journal: %w", err)
			}
			r.flushed = true
		}
		var err error
		r.safe, err = r.call.WaitSafe(wait)
		if err != nil {
			return fmt.Errorf("safe reply: %w", err)
		}
	}
	return r.checkSafe(op)
}

func (r cephfsResponse) checkSafe(op uint32) error {
	if err := r.checkIdentity(op, r.safe); err != nil {
		return err
	}
	if !r.safe.Safe || r.safe.Result != r.first.Result {
		return fmt.Errorf("safe=%t result=%d, first result=%d", r.safe.Safe, r.safe.Result, r.first.Result)
	}
	return nil
}

// request handles ordinary single-rank calls. Tests that intervene between
// replies, forward, or replay use the same apply and complete steps separately.
func (c cephfsConsumer) request(ctx context.Context, name string, req mds.Request, accepted func(uint64)) (cephfsResponse, error) {
	var r cephfsResponse
	var err error
	r.call, err = c.session.Submit(ctx, req)
	if err != nil {
		return r, fmt.Errorf("submit: %w", err)
	}
	wait, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	r.first, err = awaitAcceptedMDSCall(wait, r.call, accepted, nil)
	if err != nil {
		return r, fmt.Errorf("first reply: %w", err)
	}
	if err := r.apply(c, name, req.Op); err != nil {
		return r, err
	}
	err = r.complete(wait, c.session, req.Op)
	return r, err
}

func TestCephFSResponseIdentity(t *testing.T) {
	r := cephfsResponse{first: mds.Reply{Op: cephmds.OpCreate, Safe: true}}
	r.safe = r.first
	if err := r.checkSafe(r.first.Op); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*mds.Reply){
		"op":          func(v *mds.Reply) { v.Op = cephmds.OpLookup },
		"transaction": func(v *mds.Reply) { v.Transaction++ },
		"unsafe":      func(v *mds.Reply) { v.Safe = false },
		"result":      func(v *mds.Reply) { v.Result = -1 },
	} {
		t.Run(name, func(t *testing.T) {
			bad := r
			change(&bad.safe)
			if bad.checkSafe(r.first.Op) == nil {
				t.Fatal("accepted a mismatched safe reply")
			}
		})
	}
	r.first.SnapTrace = []byte{1}
	if err := r.apply(cephfsConsumer{}, "replay", r.first.Op); err == nil {
		t.Fatal("ignored malformed snap trace")
	}
}
