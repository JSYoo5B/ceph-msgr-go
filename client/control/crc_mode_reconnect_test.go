package control

import (
	"context"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/messenger"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest"
)

// Every connection a CRC-mode client opens offers CRC alone: the initial MON
// and MGR sessions and the MON and MGR connections reopened after both are
// lost and the client reauthenticates with new tickets. Each synthetic peer
// accepts only a single CRC offer and keeps CRC framing, so any secure offer
// or extra mode fails the call that needed that connection. The live
// counterpart, TestCephCRCConnectionModeIntegration, checks the initial and
// independent named Tell connections against real daemons but does not force
// reconnection.
func TestCRCModeHoldsAcrossReconnectAndRenewal(t *testing.T) {
	options := mockOptions(t, 20, [16]byte{1})
	options.ConnectionMode = messenger.CRCMode
	var mu sync.Mutex
	dials := map[uint8]int{}
	options.DialContext = func(ctx context.Context, _, endpoint string) (net.Conn, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		role, id := uint8(1), uint64(0)
		if strings.HasSuffix(endpoint, ":6800") {
			role, id = 16, 99
		}
		mu.Lock()
		dials[role]++
		mu.Unlock()
		client, peer := net.Pipe()
		cfg := clienttest.Peer{Role: role, ID: id, Mode: 1}
		if role == 1 {
			cfg.FSID, cfg.Release = [16]byte{1}, 20
		}
		clienttest.DaemonUntilDisconnect(t, peer, cfg)
		return client, nil
	}
	count := func(role uint8) int { mu.Lock(); defer mu.Unlock(); return dials[role] }
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	status := ceph.Command{JSON: []byte(`{"prefix":"status"}`)}
	for name, call := range map[string]func(context.Context, ceph.Command) (ceph.Result, error){
		"MonCommand": c.MonCommand, "MgrCommand": c.MgrCommand, "MonTell": c.MonTell, "MgrTell": c.MgrTell,
	} {
		if _, err := call(ctx, status); err != nil {
			t.Fatalf("%s over CRC: %v", name, err)
		}
	}
	monBefore, mgrBefore := count(1), count(16)

	c.core.Mu.Lock()
	oldAuth, mon, mgr := c.core.Auth, c.core.Mon, c.core.Mgr
	c.core.Mu.Unlock()
	mon.Fail(io.EOF)
	mgr.Fail(io.EOF)
	c.core.WakeMonitor()
	for {
		c.core.Mu.Lock()
		renewed, changed := c.core.MonReady && c.core.Auth != oldAuth, c.core.Changed
		c.core.Mu.Unlock()
		if renewed {
			break
		}
		select {
		case <-changed:
		case <-ctx.Done():
			t.Fatal("CRC-mode MON session was not reestablished", ctx.Err())
		}
	}
	for name, call := range map[string]func(context.Context, ceph.Command) (ceph.Result, error){
		"MonCommand": c.MonCommand, "MgrCommand": c.MgrCommand,
	} {
		if _, err := call(ctx, status); err != nil {
			t.Fatalf("%s after reconnection: %v", name, err)
		}
	}
	if count(1) <= monBefore || count(16) <= mgrBefore {
		t.Fatalf("reconnection opened no new connection: MON %d->%d, MGR %d->%d", monBefore, count(1), mgrBefore, count(16))
	}
}
