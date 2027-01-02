package integration_test

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"testing"
	"time"

	cephmds "github.com/JSYoo5B/ceph-msgr-go/ceph/mds"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/client/mds"
)

type restartStatus func() *nativeMDSCephFSRankStatus

func (status restartStatus) replacement(t *testing.T, armed nativeMDSCephFSDaemon, fresh nativeMDSFresh) *nativeMDSCephFSDaemon {
	t.Helper()
	deadline := time.Now().Add(time.Minute)
	for {
		s := status()
		next := s.Rank0
		if next != nil && next.GID != armed.GID && fresh.successor(armed.Name, next.Name, next.GID) && next.State != "up:replay" {
			if next.State != "up:reconnect" || next.Nonce == 0 || next.Nonce == armed.Nonce || next.Incarnation == armed.Incarnation {
				t.Fatal("unexpected replacement at reconnect", next)
			}
			return next
		}
		if !pollAgain(deadline, 100*time.Millisecond) {
			t.Fatal("owned MDS did not reach reconnect", s)
		}
	}
}

func (status restartStatus) awaitActive(t *testing.T, next *nativeMDSCephFSDaemon, limit time.Duration) {
	t.Helper()
	deadline := time.Now().Add(limit)
	for {
		s := status()
		if s.Rank0 != nil && s.Rank0.GID == next.GID && s.Rank0.State == "up:active" {
			return
		}
		if !pollAgain(deadline, 100*time.Millisecond) {
			t.Fatal("replacement MDS did not become active", s)
		}
	}
}

// The caller supplies replay and lock state and checks the scenario-specific
// outcome. Keep the original session even after closing its connection.
type cephfsReconnect struct {
	client  *control.Client
	target  mds.Target
	lost    *mds.Session
	state   mds.ReconnectState
	options mds.SessionOptions
}

func (r cephfsReconnect) open(ctx context.Context, slot **mds.Connection) (*mds.Session, []*mds.RequestCall, error) {
	conn, err := mds.Open(ctx, r.client, r.target)
	if err != nil {
		return nil, nil, fmt.Errorf("open replacement MDS: %w", err)
	}
	*slot = conn
	opening, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	session, calls, err := conn.ReconnectSession(opening, r.lost, r.state, r.options)
	if err != nil {
		return nil, nil, err
	}
	st := session.Status()
	if st.State != mds.SessionOpen || st.ReconnectedFrom != r.lost.Status().Generation || st.GlobalID != r.lost.Status().GlobalID || st.Target != r.target || len(calls) != len(r.state.Resubmit) {
		return nil, nil, fmt.Errorf("unexpected reconnect status %+v with %d calls", st, len(calls))
	}
	return session, calls, nil
}

type dataRestart struct {
	native     *mdsCephFSDataControl
	client     *control.Client
	dials      *recoveryDials
	connection *mds.Connection
	session    *mds.Session
	agent      *cephfsCapAgent
	realms     map[uint64]cephmds.SnapRealm
	metadata   map[string]string
	io         *cephfsDataIO
	facts      map[string]any
}

func (d dataRestart) request(t *testing.T, ctx context.Context) func(string, ...string) nativeMDSCephFSDataReceipt {
	t.Helper()
	return func(action string, args ...string) nativeMDSCephFSDataReceipt {
		t.Helper()
		r, err := d.native.request(ctx, action, args...)
		if err != nil {
			t.Fatal("data restart", action, err)
		}
		return r
	}
}
func (d dataRestart) countIO() int {
	d.io.mu.Lock()
	defer d.io.mu.Unlock()
	return len(d.io.log)
}

type dataReplacement struct {
	connection *mds.Connection
	session    *mds.Session
	agent      *cephfsCapAgent
	target     mds.Target
	started    time.Time
}

func (d dataRestart) reconnect(t *testing.T, ctx context.Context, armed *nativeMDSCephFSRestart, ino uint64, identity control.State, beforeIO int, check func(cephmds.CapReconnect)) dataReplacement {
	t.Helper()
	request := d.request(t, ctx)
	var timeline []*nativeMDSCephFSRankStatus
	status := restartStatus(func() *nativeMDSCephFSRankStatus {
		s := request("restart-status").RankStatus
		timeline = append(timeline, s)
		return s
	})
	next := status.replacement(t, armed.Armed, d.native.fresh)
	d.facts["status_timeline"] = timeline
	result := dataReplacement{started: time.Now(), target: mds.Target{FilesystemID: d.native.fresh.FSCID, Rank: 0, Address: fmt.Sprintf("v2:%s/%d", next.Endpoint, next.Nonce)}}
	caps, realms, err := d.agent.reconnectState(d.realms)
	i := slices.IndexFunc(caps, func(c cephmds.CapReconnect) bool { return c.Ino == ino })
	if err != nil || i < 0 {
		t.Fatal("reconnect state lacks inode", ino, caps, err)
	}
	if check != nil {
		check(caps[i])
	}
	d.facts["reconnect_caps"], d.facts["reconnect_realms"] = caps, realms
	if err := d.connection.Close(); err != nil {
		t.Fatal(err)
	}
	d.dials.allowMDS(next.Endpoint)
	reconnect := cephfsReconnect{client: d.client, target: result.target, lost: d.session, state: mds.ReconnectState{Caps: caps, Realms: realms},
		options: mds.SessionOptions{Metadata: d.metadata, RenewInterval: 2 * time.Second, MaxEvents: 1024}}
	result.session, _, err = reconnect.open(ctx, &result.connection)
	if err != nil || result.session.Status().GlobalID != identity.GlobalID {
		if result.connection != nil {
			_ = result.connection.Close()
		}
		t.Fatal("data reconnect", err)
	}
	result.agent = startCephFSCapAgentFrom(ctx, result.session, d.agent)
	t.Cleanup(func() { d.facts["agent_after_reconnect"] = result.agent.snapshot() })
	d.facts["reconnected"] = result.session.Status()
	status.awaitActive(t, next, time.Minute)
	d.facts["adopted"] = request("restart-adopt").Restart
	var recorded nativeMDSCephFSTarget
	native := d.native
	if err := readMDSFreshJSON(filepath.Join(native.dir, "mds-cephfs-data-target.json"), &recorded); err != nil ||
		recorded.Source != native.fresh.MDSSource || recorded.Token != native.oracle.Token || recorded.FSID != native.fresh.FSID || recorded.FSCID != native.fresh.FSCID ||
		recorded.FSName != native.fresh.FSName || recorded.Adopted != 1 || recorded.MDS.GID != next.GID || recorded.MDS.Nonce != next.Nonce || recorded.MDS.State != "up:active" {
		t.Fatal("recorded data target differs from adopted incarnation", recorded, err)
	}
	if d.countIO() != beforeIO || d.client.Snapshot().GlobalID != identity.GlobalID || d.client.Snapshot().AddressNonce != identity.AddressNonce {
		t.Fatal("reconnect repeated object I/O or changed client identity")
	}
	return result
}
