package control_test

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/JSYoo5B/ceph-msgr-go/ceph"
	"github.com/JSYoo5B/ceph-msgr-go/client/control"
	"github.com/JSYoo5B/ceph-msgr-go/internal/cleanuptest"
	"github.com/JSYoo5B/ceph-msgr-go/internal/client"
	"github.com/JSYoo5B/ceph-msgr-go/internal/clienttest/controltest"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-msgr-go/internal/testcluster"
)

type commandWriteProbe struct {
	net.Conn
	writes *atomic.Int32
}

func (c *commandWriteProbe) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if n >= 4096 {
		c.writes.Add(1)
	}
	return n, err
}

// TestCephManagerSetupFailoverIntegration checks setup recovery and the
// observed balancer mode for a failover during connection establishment.
//
//scenario:covers CLIENT to MON/MGR
//fixture:isolated runs mgr fail; balancer mode restore is unverified and may leave an explicit config entry
func TestCephManagerSetupFailoverIntegration(t *testing.T) {
	observer, ctx := fixtureClient(t, time.Minute)
	status := ceph.Command{JSON: []byte(`{"prefix":"balancer status"}`)}
	result, err := observer.MgrCommand(ctx, status)
	if err != nil {
		t.Fatal("read initial balancer mode", err)
	}
	var original struct {
		Mode string `json:"mode"`
	}
	if err := json.Unmarshal(result.Data, &original); err != nil || original.Mode == "" {
		t.Fatal("decode initial balancer mode", err)
	}
	wanted := "upmap"
	if original.Mode == wanted {
		wanted = "none"
	}
	defer func() {
		restore, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		encoded, _ := json.Marshal(map[string]string{"prefix": "balancer mode", "mode": original.Mode})
		if _, err := observer.MgrCommand(restore, ceph.Command{JSON: encoded}); err != nil {
			t.Error("restore balancer mode", err)
		}
	}()
	options := controltest.NativeOptions(t)
	options.ConnectTimeout = 30 * time.Second
	dial := options.DialContext
	started, release := make(chan struct{}), make(chan struct{}, 1)
	defer close(release)
	var stalled atomic.Bool
	var writes atomic.Int32
	options.DialContext = func(ctx context.Context, network, endpoint string) (net.Conn, error) {
		_, role, err := testcluster.SplitPeer(endpoint)
		manager := err == nil && (role == "mgr.a" || role == "mgr.b")
		if manager && stalled.CompareAndSwap(false, true) {
			close(started)
			select {
			case <-release:
				return nil, io.EOF
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		conn, err := dial(ctx, network, endpoint)
		if err == nil && manager {
			return &commandWriteProbe{Conn: conn, writes: &writes}, nil
		}
		return conn, err
	}
	c, err := control.Dial(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanuptest.Close(c)
	// Valid trailing JSON whitespace identifies the command frame: handshake
	// and probe frames are smaller than 4 KiB. The command has no bulk input.
	mutation, _ := json.Marshal(map[string]string{"prefix": "balancer mode", "mode": wanted})
	mutation = append(mutation, bytes.Repeat([]byte{' '}, 40<<10)...)
	finished := make(chan error, 1)
	go func() {
		_, err := c.MgrCommand(ctx, ceph.Command{JSON: mutation})
		finished <- err
	}()
	select {
	case <-started:
	case err := <-finished:
		t.Fatal("command ended before the old MGR setup fault", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	client.Of(c).Mu.Lock()
	name, id := client.Of(c).MgrMap.Name, client.Of(c).MgrMap.GlobalID
	client.Of(c).Mu.Unlock()
	encoded, _ := json.Marshal(map[string]string{"prefix": "mgr fail", "who": name})
	if _, err := observer.MonCommand(ctx, ceph.Command{JSON: encoded}); err != nil {
		t.Fatal("switch MGR while another client's setup is pending", err)
	}
	for {
		client.Of(c).Mu.Lock()
		changed, signal := client.Of(c).MgrMap.Available && client.Of(c).MgrMap.GlobalID != id, client.Of(c).Changed
		client.Of(c).Mu.Unlock()
		if changed {
			break
		}
		select {
		case <-signal:
		case err := <-finished:
			t.Fatal("setup ended before the new MGR was available", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if writes.Load() != 0 {
		t.Fatal("mutation was submitted before old MGR setup completed")
	}
	release <- struct{}{}
	select {
	case err := <-finished:
		if err != nil {
			t.Fatal("obsolete setup failure prevented current MGR mutation", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	result, err = observer.MgrCommand(ctx, status)
	var current struct {
		Mode string `json:"mode"`
	}
	if err != nil || json.Unmarshal(result.Data, &current) != nil || current.Mode != wanted || writes.Load() != 1 {
		t.Fatal("independent observer did not confirm one submitted mode change", err, current.Mode, writes.Load())
	}
	t.Logf("MGR setup overlapped active replacement: obsolete EOF discarded, command writes=%d, independent mode=%s", writes.Load(), current.Mode)
}
