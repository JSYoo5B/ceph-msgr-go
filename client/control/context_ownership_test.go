package control

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
)

// deadlineRecord is one socket deadline the client set: which deadline, its
// value, and the wall time of the call.
type deadlineRecord struct {
	kind     string // "both", "read" or "write"
	deadline time.Time
	at       time.Time
}

// deadlineRecordingConn records every deadline the client sets on a socket,
// so a test can tell a deadline that came from a context from one that came
// from the client's own write timeout.
type deadlineRecordingConn struct {
	net.Conn
	endpoint string
	mu       sync.Mutex
	records  []deadlineRecord
}

func (c *deadlineRecordingConn) record(kind string, deadline time.Time) {
	c.mu.Lock()
	c.records = append(c.records, deadlineRecord{kind: kind, deadline: deadline, at: time.Now()})
	c.mu.Unlock()
}

func (c *deadlineRecordingConn) SetDeadline(d time.Time) error {
	c.record("both", d)
	return c.Conn.SetDeadline(d)
}

func (c *deadlineRecordingConn) SetReadDeadline(d time.Time) error {
	c.record("read", d)
	return c.Conn.SetReadDeadline(d)
}

func (c *deadlineRecordingConn) SetWriteDeadline(d time.Time) error {
	c.record("write", d)
	return c.Conn.SetWriteDeadline(d)
}

func (c *deadlineRecordingConn) snapshot() []deadlineRecord {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]deadlineRecord(nil), c.records...)
}

// requireOnlyOwnDeadlines fails unless every deadline on conn is bounded by
// the client's own setup or write timeout and the setup deadline was cleared
// when the session was published: no deadline of the Dial context or of a
// call context reached the shared socket.
func requireOnlyOwnDeadlines(t *testing.T, conn *deadlineRecordingConn, timeout time.Duration) {
	t.Helper()
	records := conn.snapshot()
	cleared := -1
	for i, r := range records {
		if r.kind == "read" {
			t.Fatalf("%s: a read deadline %v was set on the shared socket", conn.endpoint, r.deadline)
		}
		if r.kind == "both" && r.deadline.IsZero() {
			cleared = i
			continue
		}
		if !r.deadline.IsZero() && r.deadline.Sub(r.at) > timeout {
			t.Fatalf("%s: %s deadline %v after the call exceeds the client's own %v bound", conn.endpoint, r.kind, r.deadline.Sub(r.at), timeout)
		}
		if r.kind == "both" && cleared >= 0 {
			t.Fatalf("%s: a setup deadline was set again after publication", conn.endpoint)
		}
	}
	if cleared < 0 {
		t.Fatalf("%s: the setup deadline was never cleared (%d deadlines recorded)", conn.endpoint, len(records))
	}
}

// TestDialAndCallContextsDoNotOwnSharedConnections checks SPEC "Go API
// requirements": the Dial context bounds setup only, and a call's context
// bounds only that call. After Dial returns its context is canceled; the MON
// session it admitted must stay the client's, background recovery must still
// replace a lost MON session, and the MGR session a later call opened must
// outlive that call's context. The Dial and call contexts carry deadlines far
// beyond the client's ConnectTimeout, so any deadline of theirs reaching a
// shared socket is recognized.
func TestDialAndCallContextsDoNotOwnSharedConnections(t *testing.T) {
	options := mockOptions(t, 20, [16]byte{1})
	dial := options.DialContext
	var mu sync.Mutex
	var conns []*deadlineRecordingConn
	var monDials, mgrDials atomic.Int32
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		conn, err := dial(ctx, network, endpoint)
		if err != nil {
			return nil, err
		}
		if strings.HasSuffix(endpoint, ":6800") {
			mgrDials.Add(1)
		} else {
			monDials.Add(1)
		}
		recorded := &deadlineRecordingConn{Conn: conn, endpoint: endpoint}
		mu.Lock()
		conns = append(conns, recorded)
		mu.Unlock()
		return recorded, nil
	}
	start := time.Now()
	setup, cancelSetup := context.WithDeadline(context.Background(), start.Add(30*time.Minute))
	c, err := Dial(setup, options)
	cancelSetup()
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	c.core.Mu.Lock()
	mon := c.core.Mon
	c.core.Mu.Unlock()

	call, cancelCall := context.WithDeadline(context.Background(), start.Add(2*time.Hour))
	if _, err := c.MonCommand(call, ceph.Command{JSON: []byte(`{"prefix":"status"}`)}); err != nil {
		t.Fatal("MON command after the Dial context ended", err)
	}
	if _, err := c.MgrCommand(call, ceph.Command{JSON: []byte(`{"prefix":"pg stat"}`)}); err != nil {
		t.Fatal("MGR command after the Dial context ended", err)
	}
	c.core.Mu.Lock()
	current, mgr := c.core.Mon, c.core.Mgr
	c.core.Mu.Unlock()
	if current != mon || mon.Err() != nil {
		t.Fatal("canceling the Dial context ended or replaced the admitted MON session", mon.Err())
	}
	if mgr == nil || mgr.Err() != nil {
		t.Fatal("the MGR session opened by the call is not live")
	}
	// The call that opened the MGR session ends; the session is shared.
	cancelCall()
	next, cancelNext := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelNext()
	if _, err := c.MgrCommand(next, ceph.Command{JSON: []byte(`{"prefix":"pg stat"}`)}); err != nil {
		t.Fatal("MGR command after the opening call's context ended", err)
	}
	c.core.Mu.Lock()
	reused := c.core.Mgr
	c.core.Mu.Unlock()
	if reused != mgr || mgr.Err() != nil || mgrDials.Load() != 1 {
		t.Fatal("canceling the opening call's context ended or replaced the shared MGR session", mgr.Err(), mgrDials.Load())
	}

	// Background recovery belongs to the client, not to the ended Dial
	// context: a lost MON session is replaced and serves the next call.
	mon.Fail(errors.New("test: injected MON connection loss"))
	for {
		c.core.Mu.Lock()
		recovered := c.core.Mon != mon && c.core.MonReady
		changed := c.core.Changed
		c.core.Mu.Unlock()
		if recovered {
			break
		}
		select {
		case <-changed:
		case <-next.Done():
			t.Fatal("MON recovery after the Dial context ended", next.Err())
		}
	}
	if _, err := c.MonCommand(next, ceph.Command{JSON: []byte(`{"prefix":"status"}`)}); err != nil {
		t.Fatal("MON command on the recovered session", err)
	}
	if monDials.Load() != 2 {
		t.Fatal("MON dials", monDials.Load())
	}

	mu.Lock()
	recorded := append([]*deadlineRecordingConn(nil), conns...)
	mu.Unlock()
	if len(recorded) != 3 {
		t.Fatal("recorded connections", len(recorded))
	}
	for _, conn := range recorded {
		requireOnlyOwnDeadlines(t, conn, options.ConnectTimeout)
	}
}
